from __future__ import annotations  # allow newer type syntax until 3.10 is our minimum

import codecs
import contextlib
import json
import os
import stat
import sys
import tempfile
import uuid
import traceback

from collections.abc import Mapping
from functools import wraps
from threading import Event, RLock, Thread

import ansible_runner
from ansible_runner.exceptions import ConfigurationError
from ansible_runner.loader import ArtifactLoader
import ansible_runner.plugins
from ansible_runner.utils import register_for_cleanup
from ansible_runner.utils.streaming import (
    stream_dir,
    unstream_dir,
    build_directory_archive,
    stream_archive,
    extract_archive,
)
from ansible_runner.streaming_auth import (
    AUTH_FAILURE_PREFIX,
    JOB_AUTH_KEY,
    JOB_ID,
    JOB_REPLAY_DB,
    DuplicateJobId,
    JobStreamAuthError,
    ReplayLedger,
    ReplayLedgerError,
    build_auth_envelope,
    parse_auth_envelope,
    read_base64_archive,
    read_json_record,
    validate_stream_auth,
    verify_auth_envelope,
)


class UUIDEncoder(json.JSONEncoder):
    def default(self, o):
        if isinstance(o, uuid.UUID):
            return o.hex
        return json.JSONEncoder.default(self, o)


class MockConfig:
    def __init__(self, settings):
        self.settings = settings
        self.command = None
        self.cwd = None
        self.env = None


class Transmitter:
    def __init__(self, _output=None, **kwargs):
        if _output is None:
            _output = sys.stdout.buffer
        self._output = _output

        # Validate the optional authenticated-transmit parameters before any
        # stream is produced; raises ValueError for every invalid combination.
        auth = validate_stream_auth('transmit', kwargs)
        self._auth_key = auth.key if auth is not None else None
        self._job_id = auth.job_id if auth is not None else None
        if auth is not None:
            # The shared secret and job number travel out-of-band / inside the
            # authenticated envelope, never inside the plaintext kwargs record.
            kwargs.pop(JOB_AUTH_KEY, None)
            kwargs.pop(JOB_ID, None)

        self.private_data_dir = os.path.abspath(kwargs.pop('private_data_dir'))
        self.only_transmit_kwargs = kwargs.pop('only_transmit_kwargs', False)
        if 'keepalive_seconds' in kwargs:
            kwargs.pop('keepalive_seconds')  # don't confuse older runners with this Worker-only arg

        self.kwargs = kwargs

        self.status = "unstarted"
        self.rc = None

    def run(self):
        if self._auth_key is not None:
            return self._run_authenticated()
        return self._run_legacy()

    def _run_legacy(self):
        self._output.write(
            json.dumps({'kwargs': self.kwargs}, cls=UUIDEncoder).encode('utf-8')
        )
        self._output.write(b'\n')
        self._output.flush()

        if not self.only_transmit_kwargs:
            stream_dir(self.private_data_dir, self._output)

        self._output.write(json.dumps({'eof': True}).encode('utf-8'))
        self._output.write(b'\n')
        self._output.flush()

        return self.status, self.rc

    def _run_authenticated(self):
        # Build the exact directory package that will be sent and bind its
        # digest to the authentication tag before writing any stream record.
        archive_path, dir_size, dir_digest = build_directory_archive(self.private_data_dir)
        try:
            envelope = build_auth_envelope(
                self._auth_key, self._job_id, self.kwargs, dir_digest, dir_size
            )

            # Record 1: authentication envelope (job id + bound digests + tag)
            self._output.write(json.dumps(envelope, cls=UUIDEncoder).encode('utf-8'))
            self._output.write(b'\n')
            self._output.flush()

            # Record 2: exactly one sender-parameters record
            self._output.write(
                json.dumps({'kwargs': self.kwargs}, cls=UUIDEncoder).encode('utf-8')
            )
            self._output.write(b'\n')
            self._output.flush()

            # Record 3: exactly one directory package (header + base64 payload)
            stream_archive(archive_path, dir_size, self._output)

            # Record 4: the complete end marker, with no job data after it
            self._output.write(json.dumps({'eof': True}).encode('utf-8'))
            self._output.write(b'\n')
            self._output.flush()
        finally:
            with contextlib.suppress(OSError):
                os.unlink(archive_path)

        return self.status, self.rc


class Worker:
    def __init__(self, _input=None, _output=None, keepalive_seconds: float | None = None, **kwargs):
        if _input is None:
            _input = sys.stdin.buffer
        if _output is None:
            _output = sys.stdout.buffer

        if keepalive_seconds is None:  # if we didn't get an explicit int value, fall back to envvar
            # FIXME: emit/log a warning and silently continue if this value won't parse
            keepalive_seconds = float(os.environ.get('ANSIBLE_RUNNER_KEEPALIVE_SECONDS', 0))

        self._keepalive_interval_sec = keepalive_seconds
        self._keepalive_thread: Thread | None = None
        self._output_event = Event()
        self._output_lock = RLock()

        self._input = _input
        self._output = _output

        # Validate the optional authenticated-worker parameters; ValueError for
        # a half-populated group, the transmit-only job_id, or bad values.
        auth = validate_stream_auth('worker', kwargs)
        self._auth_key: bytes | None = None
        self._replay_db: str | None = None
        self._replay_ledger: ReplayLedger | None = None
        if auth is not None:
            self._auth_key = auth.key
            self._replay_db = auth.replay_db
            self._replay_ledger = ReplayLedger(auth.replay_db)
            # Auth material must never be forwarded into the nested local run.
            kwargs.pop(JOB_AUTH_KEY, None)
            kwargs.pop(JOB_REPLAY_DB, None)

        self.kwargs = kwargs
        self.job_kwargs = None

        private_data_dir = kwargs.get('private_data_dir')
        if private_data_dir is None:
            private_data_dir = tempfile.mkdtemp()
            register_for_cleanup(private_data_dir)
        self.private_data_dir = private_data_dir

        self.status = "unstarted"
        self.rc = None

    def _begin_keepalive(self):
        """Starts a keepalive thread at most once"""
        if not self._keepalive_thread:
            self._keepalive_thread = Thread(target=self._keepalive_loop, daemon=True)
            self._keepalive_thread.start()

    def _end_keepalive(self):
        """Disable the keepalive interval and notify the keepalive thread to shut down"""
        self._keepalive_interval_sec = 0
        self._output_event.set()

    def _keepalive_loop(self):
        """Main loop for keepalive injection thread; exits when keepalive interval is <= 0"""

        # pylint: disable=R1732

        while self._keepalive_interval_sec > 0:
            # block until output has occurred or keepalive interval elapses
            if self._output_event.wait(timeout=self._keepalive_interval_sec):
                # output was sent before keepalive timeout; reset the event and start waiting again
                self._output_event.clear()
                continue

            # keepalive interval elapsed; try to send a keepalive...
            # pre-acquire the output lock without blocking
            if not self._output_lock.acquire(blocking=False):
                # something else has the lock; output is imminent, so just skip this keepalive
                # NB: a long-running operation under an event handler that's holding this lock but not actually moving
                # output could theoretically block keepalives long enough to cause problems, but it's probably not
                # worth the added locking hassle to be pedantic about it
                continue

            try:
                # were keepalives recently disabled?
                if self._keepalive_interval_sec <= 0:
                    # we're probably shutting down; don't risk corrupting output by writing now, just bail out
                    return
                # output a keepalive event
                # FIXME: this could be a lot smaller (even just `{}`) if a short-circuit discard was guaranteed in
                #  Processor or if other layers were more defensive about missing event keys and/or unknown dictionary
                #  values...
                self.event_handler({'event': 'keepalive', 'counter': 0, 'uuid': 0})
            finally:
                # always release the output lock (
                self._output_lock.release()

    # NOTE: This should be decorated with staticmethod, but until our minimum supported
    # Python is 3.10 (which allows static methods to be called as regular functions), we
    # cannot decorate it as such, and must ignore typing errors at call locations.
    def _synchronize_output_reset_keepalive(wrapped_method):
        """
        Utility decorator to synchronize event writes and flushes to avoid keepalives splatting in the middle of
        mid-write events, and reset keepalive interval on write completion.
        """
        # pylint: disable=E0213,E1102,W0212
        @wraps(wrapped_method)
        def wrapper(self, *args, **kwargs):
            with self._output_lock:
                ret = wrapped_method(self, *args, **kwargs)
                # signal the keepalive thread last, so the timeout restarts after the last write, not before the first
                self._output_event.set()
                return ret

        return wrapper

    def update_paths(self, kwargs):
        if kwargs.get('envvars'):
            if 'ANSIBLE_ROLES_PATH' in kwargs['envvars']:
                roles_path = kwargs['envvars']['ANSIBLE_ROLES_PATH']
                roles_dir = os.path.join(self.private_data_dir, 'roles')
                kwargs['envvars']['ANSIBLE_ROLES_PATH'] = os.path.join(roles_dir, roles_path)
        if kwargs.get('inventory'):
            kwargs['inventory'] = os.path.join(self.private_data_dir, kwargs['inventory'])

        return kwargs

    def run(self):
        self._begin_keepalive()
        try:
            if self._auth_key is not None:
                return self._run_authenticated()
            return self._run_legacy()
        finally:
            self._end_keepalive()

    def _emit_worker_error(self, job_explanation, include_traceback=False):
        """Emit the historical worker error status followed by the eof marker."""
        status_data = {'status': 'error', 'job_explanation': job_explanation}
        if include_traceback:
            status_data['result_traceback'] = traceback.format_exc()
        self.status_handler(status_data, None)
        self.finished_callback(None)  # send eof line
        return self.status, self.rc

    def _start_job_from_verified_kwargs(self, job_kwargs):
        """Merge the stream-verified parameters and launch the job entry point."""
        self.job_kwargs = self.update_paths(job_kwargs)
        self.kwargs.update(self.job_kwargs)
        self.kwargs['quiet'] = True
        self.kwargs['suppress_ansible_output'] = True
        self.kwargs['private_data_dir'] = self.private_data_dir
        self.kwargs['status_handler'] = self.status_handler
        self.kwargs['event_handler'] = self.event_handler
        self.kwargs['artifacts_handler'] = self.artifacts_handler
        self.kwargs['finished_callback'] = self.finished_callback

        r = ansible_runner.interface.run(**self.kwargs)
        self.status, self.rc = r.status, r.rc

    def _run_legacy(self):
        while True:
            try:
                line = self._input.readline()
                data = json.loads(line)
            except (json.decoder.JSONDecodeError, IOError):
                return self._emit_worker_error('Failed to JSON parse a line from transmit stream.')

            if 'kwargs' in data:
                self.job_kwargs = self.update_paths(data['kwargs'])
            elif 'zipfile' in data:
                try:
                    unstream_dir(self._input, data['zipfile'], self.private_data_dir)
                except Exception:
                    return self._emit_worker_error(
                        'Failed to extract private data directory on worker.',
                        include_traceback=True,
                    )
            elif 'eof' in data:
                break

        self._start_job_from_verified_kwargs(self.job_kwargs)

        # FIXME: do cleanup on the tempdir

        return self.status, self.rc

    def _run_authenticated(self):
        archive_path = None
        try:
            # --- Read and structurally validate the complete stream first. ---
            # The stream is read sequentially so non-seekable inputs (pipes,
            # sockets) work; nothing is written into private_data_dir yet.
            envelope = parse_auth_envelope(read_json_record(self._input))

            params_record = read_json_record(self._input)
            if (
                not isinstance(params_record, dict)
                or set(params_record.keys()) != {'kwargs'}
                or not isinstance(params_record['kwargs'], dict)
            ):
                raise JobStreamAuthError(
                    f'{AUTH_FAILURE_PREFIX}: expected exactly one parameters record'
                )
            verified_params = params_record['kwargs']

            zip_record = read_json_record(self._input)
            if (
                not isinstance(zip_record, dict)
                or set(zip_record.keys()) != {'zipfile'}
                or isinstance(zip_record['zipfile'], bool)
                or not isinstance(zip_record['zipfile'], int)
                or zip_record['zipfile'] < 0
            ):
                raise JobStreamAuthError(
                    f'{AUTH_FAILURE_PREFIX}: expected exactly one directory package record'
                )

            archive_path, dir_size, dir_digest = read_base64_archive(
                self._input, zip_record['zipfile']
            )

            eof_record = read_json_record(self._input)
            if eof_record != {'eof': True}:
                raise JobStreamAuthError(
                    f'{AUTH_FAILURE_PREFIX}: stream must end with a complete {{"eof": true}} '
                    'marker and no extra job data before it'
                )

            # --- Verify the tag binding job id, parameters and directory. ---
            verify_auth_envelope(
                self._auth_key, envelope, verified_params, dir_digest, dir_size
            )

            # --- Only a fully verified job consumes its job id. ---
            # The ledger claim is atomic and persistent; a duplicate or any
            # ledger I/O failure is reported like an authentication failure and
            # must prevent extraction and job startup.
            job_id = envelope['job_id']
            try:
                self._replay_ledger.claim(job_id)
            except DuplicateJobId as exc:
                return self._emit_worker_error(
                    f'{AUTH_FAILURE_PREFIX}: {exc} (job id was already consumed by this ledger)'
                )
            except ReplayLedgerError as exc:
                return self._emit_worker_error(
                    f'{AUTH_FAILURE_PREFIX}: replay ledger failure: {exc}',
                    include_traceback=True,
                )

            # --- The id is recorded; only now may private_data_dir be touched. ---
            try:
                os.makedirs(self.private_data_dir, exist_ok=True)
                extract_archive(archive_path, self.private_data_dir)
            except Exception:
                # The job id stays consumed even if writing the directory fails.
                return self._emit_worker_error(
                    'Failed to extract authenticated private data directory on worker.',
                    include_traceback=True,
                )

            try:
                self._start_job_from_verified_kwargs(verified_params)
            except Exception:
                # The job id stays consumed even if launching the job entry raises.
                return self._emit_worker_error(
                    'Failed to start the authenticated job on worker.',
                    include_traceback=True,
                )
        except JobStreamAuthError as exc:
            return self._emit_worker_error(str(exc))
        except Exception:
            return self._emit_worker_error(
                f'{AUTH_FAILURE_PREFIX}: rejected malformed authenticated job stream',
                include_traceback=True,
            )
        finally:
            if archive_path is not None:
                with contextlib.suppress(OSError):
                    os.unlink(archive_path)

        return self.status, self.rc

    @_synchronize_output_reset_keepalive  # type: ignore
    def status_handler(self, status_data, runner_config):
        # pylint: disable=W0613
        self.status = status_data['status']
        self._output.write(json.dumps(status_data).encode('utf-8'))
        self._output.write(b'\n')
        self._output.flush()

    @_synchronize_output_reset_keepalive  # type: ignore
    def event_handler(self, event_data):
        self._output.write(json.dumps(event_data).encode('utf-8'))
        self._output.write(b'\n')
        self._output.flush()

    @_synchronize_output_reset_keepalive  # type: ignore
    def artifacts_handler(self, artifact_dir):
        stream_dir(artifact_dir, self._output)
        self._output.flush()

    @_synchronize_output_reset_keepalive  # type: ignore
    def finished_callback(self, runner_obj):
        # pylint: disable=W0613
        self._end_keepalive()  # ensure that we can't splat a keepalive event after the eof event
        self._output.write(json.dumps({'eof': True}).encode('utf-8'))
        self._output.write(b'\n')
        self._output.flush()


class Processor:
    def __init__(self, _input=None, status_handler=None, event_handler=None,
                 artifacts_handler=None, cancel_callback=None, finished_callback=None, **kwargs):
        if _input is None:
            _input = sys.stdin.buffer
        self._input = _input

        self.quiet = kwargs.get('quiet')

        private_data_dir = kwargs.get('private_data_dir')
        if private_data_dir is None:
            private_data_dir = tempfile.mkdtemp()
        self.private_data_dir = private_data_dir
        self._loader = ArtifactLoader(self.private_data_dir)

        settings = kwargs.get('settings')
        if settings is None:
            try:
                settings = self._loader.load_file('env/settings', Mapping)
            except ConfigurationError:
                settings = {}
        self.config = MockConfig(settings)

        if kwargs.get('artifact_dir'):
            self.artifact_dir = os.path.abspath(kwargs.get('artifact_dir'))
        else:
            project_artifacts = os.path.abspath(os.path.join(self.private_data_dir, 'artifacts'))
            if ident := kwargs.get('ident'):
                self.artifact_dir = os.path.join(project_artifacts, str(ident))
            else:
                self.artifact_dir = project_artifacts

        self.status_handler = status_handler
        self.event_handler = event_handler
        self.artifacts_handler = artifacts_handler

        self.cancel_callback = cancel_callback  # FIXME: unused
        self.finished_callback = finished_callback

        self.status = "unstarted"
        self.rc = None

    def status_callback(self, status_data):
        self.status = status_data['status']
        if self.status == 'starting':
            self.config.command = status_data.get('command')
            self.config.env = status_data.get('env')
            self.config.cwd = status_data.get('cwd')

        for plugin in ansible_runner.plugins:
            ansible_runner.plugins[plugin].status_handler(self.config, status_data)
        if self.status_handler is not None:
            self.status_handler(status_data, runner_config=self.config)

    def event_callback(self, event_data):
        # FIXME: this needs to be more defensive to not blow up on "malformed" events or new values it doesn't recognize
        counter = event_data.get('counter')
        uuid_val = event_data.get('uuid')

        if not counter or not uuid_val:
            # FIXME: log a warning about a malformed event?
            return

        full_filename = os.path.join(self.artifact_dir,
                                     'job_events',
                                     f'{counter}-{uuid_val}.json')

        if not self.quiet and 'stdout' in event_data:
            print(event_data['stdout'])

        if self.event_handler is not None:
            should_write = self.event_handler(event_data)
        else:
            should_write = True
        for plugin in ansible_runner.plugins:
            ansible_runner.plugins[plugin].event_handler(self.config, event_data)
        if should_write:
            with codecs.open(full_filename, 'w', encoding='utf-8') as write_file:
                os.chmod(full_filename, stat.S_IRUSR | stat.S_IWUSR)
                json.dump(event_data, write_file)

    def artifacts_callback(self, artifacts_data):
        length = artifacts_data['zipfile']
        unstream_dir(self._input, length, self.artifact_dir)

        if self.artifacts_handler is not None:
            self.artifacts_handler(self.artifact_dir)

    def run(self):
        job_events_path = os.path.join(self.artifact_dir, 'job_events')
        if not os.path.exists(job_events_path):
            os.makedirs(job_events_path, 0o700, exist_ok=True)

        while True:
            try:
                line = self._input.readline()
                data = json.loads(line)
            except (json.decoder.JSONDecodeError, IOError) as exc:
                self.status_callback({
                    'status': 'error',
                    'job_explanation': (
                        f'Failed to JSON parse a line from worker stream. Error: {exc} Line with invalid JSON data: {line[:1000]}'
                    )
                })
                break

            if 'status' in data:
                self.status_callback(data)
            elif 'zipfile' in data:
                self.artifacts_callback(data)
            elif 'eof' in data:
                break
            elif data.get('event') == 'keepalive':
                # just ignore keepalives
                continue
            else:
                self.event_callback(data)

        if self.finished_callback is not None:
            self.finished_callback(self)

        return self.status, self.rc
