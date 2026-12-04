"""End-to-end tests for authenticated transmit/worker streaming.

These tests use the repository's ``project_fixtures`` transport fixture (the
same ``test/fixtures/projects/debug`` project used by
``test_transmit_worker_process.py``) and drive the public
``ansible_runner.run(streamer=...)`` API exactly as documented:

* sender: ``run(streamer="transmit", job_auth_key=key, job_id=job_id, ...)``
* receiver: ``run(streamer="worker", job_auth_key=key, job_replay_db=path, ...)``

They cover the happy path (the verified parameters and directory really start
the debug playbook), replay protection across new Worker instances, malformed
and tampered streams, concurrent workers sharing one ledger, and a
non-seekable socket input.
"""

import io
import json
import socket
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

import ansible_runner
from ansible_runner.streaming import Processor, Worker, Transmitter


# 32 bytes, shared out-of-band by both ends (the same value in production).
SHARED_KEY = b'0123456789abcdef0123456789abcdef'
WRONG_KEY = b'11111111111111111111111111111111'


def transmit_authenticated(project_fixtures, job_id, key=SHARED_KEY, **options):
    """Run the transmit end of the documented two-end example into a buffer."""
    outgoing = io.BytesIO()
    transmitter = ansible_runner.run(
        streamer='transmit',
        _output=outgoing,
        private_data_dir=str(project_fixtures / 'debug'),
        playbook='debug.yml',
        envvars={'MY_ENV_VAR': 'bogus'},
        job_auth_key=key,
        job_id=job_id,
        **options,
    )
    assert transmitter.status == 'unstarted'
    return outgoing.getvalue()


def worker_authenticated(wire, worker_dir, replay_db, key=SHARED_KEY, output=None):
    """Run the worker end of the documented two-end example."""
    if output is None:
        output = io.BytesIO()
    worker = ansible_runner.run(
        streamer='worker',
        _input=io.BytesIO(wire),
        _output=output,
        private_data_dir=str(worker_dir),
        job_auth_key=key,
        job_replay_db=str(replay_db),
        keepalive_seconds=0,
    )
    return worker, output


def ledger_ids(replay_db):
    return [json.loads(line) for line in replay_db.read_text(encoding='utf-8').splitlines() if line]


def collect_process_stdout(worker_output, process_dir):
    """Run the process stage over the worker output and collect playbook stdout."""
    process_dir.mkdir(parents=True, exist_ok=True)
    worker_output.seek(0)
    processor = Processor(_input=worker_output, private_data_dir=str(process_dir))
    processor.run()

    events_dir = process_dir / 'artifacts' / 'job_events'
    stdout_parts = []
    for event_file in sorted(events_dir.glob('*.json')):
        if event_file.name in ('status', 'rc'):
            continue
        event = json.loads(event_file.read_text(encoding='utf-8'))
        if 'stdout' in event:
            stdout_parts.append(event['stdout'])
    return '\n'.join(stdout_parts)


def first_output_record(output):
    return json.loads(output.getvalue().split(b'\n', 1)[0])


class TestAuthenticatedStreaming:

    def test_two_end_example_runs_job_with_verified_params_and_dir(self, tmp_path, project_fixtures):
        """The canonical transmit+worker example starts the fixture job successfully."""
        job_id = 'example-job-001'
        replay_db = tmp_path / 'job_replay.db'
        worker_dir = tmp_path / 'for_worker'
        worker_dir.mkdir()
        process_dir = tmp_path / 'for_process'

        # --- sender end (holds the key, assigns the job number) ---
        wire = transmit_authenticated(project_fixtures, job_id)

        envelope = json.loads(wire.split(b'\n', 1)[0])['job_auth']
        assert envelope['job_id'] == job_id
        assert envelope['v'] == 1
        assert len(envelope['tag']) == 64
        # The secret itself is never placed on the wire.
        assert SHARED_KEY not in wire

        # --- receiver end (same key, persistent ledger) ---
        worker, worker_output = worker_authenticated(wire, worker_dir, replay_db)

        assert worker.status == 'successful', worker_output.getvalue()[-2000:].decode('utf-8', 'replace')
        assert worker.rc == 0
        # The verified directory package was extracted and the playbook ran.
        assert (worker_dir / 'project' / 'debug.yml').is_file()
        assert ledger_ids(replay_db) == [job_id]

        # The worker result stream can still be consumed by the process stage,
        # proving the verified job really executed the fixture playbook and that
        # the worker's artifact package round-trips through the buffer.
        stdout = collect_process_stdout(worker_output, process_dir)
        assert 'Hello world!' in stdout
        assert (process_dir / 'artifacts' / 'status').is_file()
        assert (process_dir / 'artifacts' / 'job_events').is_dir()

    def test_same_job_id_rejected_by_new_worker_after_restart(self, tmp_path, project_fixtures):
        """A consumed id stays rejected when a brand-new Worker opens the ledger."""
        job_id = 'replay-after-restart'
        wire = transmit_authenticated(project_fixtures, job_id)
        replay_db = tmp_path / 'replay.db'

        first_dir = tmp_path / 'worker-first'
        first_dir.mkdir()
        first_worker, first_output = worker_authenticated(wire, first_dir, replay_db)
        assert first_worker.status == 'successful', first_output.getvalue()[-1000:]
        assert ledger_ids(replay_db) == [job_id]

        # Simulate a worker restart: a new Worker object and a fresh private dir,
        # but the same persistent ledger path and the same transmitted bytes.
        restarted_dir = tmp_path / 'worker-restarted'  # intentionally not created
        restarted_output = io.BytesIO()
        restarted_worker, restarted_output = worker_authenticated(
            wire, restarted_dir, replay_db, output=restarted_output
        )
        assert restarted_worker.status == 'error'
        record = first_output_record(restarted_output)
        assert record['status'] == 'error'
        assert 'already been consumed' in record['job_explanation']
        # No extracted files and not even the private dir are created on rejection.
        assert not restarted_dir.exists()
        assert ledger_ids(replay_db) == [job_id]

        # A third delivery of the same number is rejected the same way.
        third_dir = tmp_path / 'worker-third'
        third_dir.mkdir()
        third_worker, third_output = worker_authenticated(wire, third_dir, replay_db)
        assert third_worker.status == 'error'
        assert first_output_record(third_output)['status'] == 'error'
        assert not (third_dir / 'project').exists()
        assert ledger_ids(replay_db) == [job_id]

    @pytest.mark.parametrize('tamper_case', [
        'wrong_key',
        'legacy_unauthenticated_stream',
        'tampered_tag',
        'truncated_stream',
        'extra_record_before_eof',
        'missing_envelope',
    ])
    def test_invalid_inputs_return_error_and_leave_private_dir_untouched(
        self, tmp_path, project_fixtures, mocker, tamper_case
    ):
        job_id = f'invalid-{tamper_case}'
        wire = transmit_authenticated(project_fixtures, job_id)
        key = SHARED_KEY

        if tamper_case == 'wrong_key':
            key = WRONG_KEY
        elif tamper_case == 'legacy_unauthenticated_stream':
            legacy = io.BytesIO()
            Transmitter(
                _output=legacy,
                private_data_dir=str(project_fixtures / 'debug'),
                playbook='debug.yml',
            ).run()
            wire = legacy.getvalue()
        elif tamper_case == 'tampered_tag':
            newline = wire.index(b'\n')
            envelope_record = json.loads(wire[:newline])
            old_tag = envelope_record['job_auth']['tag']
            envelope_record['job_auth']['tag'] = '0' * 64 if old_tag != '0' * 64 else '1' * 64
            wire = json.dumps(envelope_record).encode('utf-8') + b'\n' + wire[newline + 1:]
        elif tamper_case == 'truncated_stream':
            wire = wire[: len(wire) // 3]
        elif tamper_case == 'extra_record_before_eof':
            marker = b'{"eof": true}'
            insert_at = wire.rindex(marker)
            wire = wire[:insert_at] + b'{"status": "rogue-extra-data"}\n' + wire[insert_at:]
        elif tamper_case == 'missing_envelope':
            wire = b'{"kwargs": {"playbook": "debug.yml"}}\n' + wire.split(b'\n', 1)[1]

        replay_db = tmp_path / f'{tamper_case}.db'
        worker_dir = tmp_path / f'worker-{tamper_case}'
        worker_dir.mkdir()
        sentinel = worker_dir / 'preexisting.txt'
        sentinel.write_text('do not touch', encoding='utf-8')

        job_entry = mocker.patch('ansible_runner.interface.run')

        output = io.BytesIO()
        worker = Worker(
            _input=io.BytesIO(wire),
            _output=output,
            private_data_dir=str(worker_dir),
            job_auth_key=key,
            job_replay_db=str(replay_db),
            keepalive_seconds=0,
        )
        worker.run()

        record = first_output_record(output)
        assert record['status'] == 'error'
        assert worker.status == 'error'
        # The job entry point is never invoked and no id is consumed.
        job_entry.assert_not_called()
        assert not replay_db.exists()
        # The receiver's private data dir is not modified by the rejected input.
        assert sentinel.read_text() == 'do not touch'
        assert not (worker_dir / 'project').exists()
        assert not (worker_dir / 'env').exists()

    def test_concurrent_workers_sharing_ledger_consume_same_id_once(
        self, tmp_path, project_fixtures
    ):
        """Two workers with one ledger and the same job id: exactly one starts."""
        job_id = 'concurrent-same-number'
        wire = transmit_authenticated(project_fixtures, job_id)
        replay_db = tmp_path / 'shared-replay.db'

        def run_worker(index):
            worker_dir = tmp_path / f'concurrent-worker-{index}'
            worker_dir.mkdir()
            output = io.BytesIO()
            worker = Worker(
                _input=io.BytesIO(wire),
                _output=output,
                private_data_dir=str(worker_dir),
                job_auth_key=SHARED_KEY,
                job_replay_db=str(replay_db),
                keepalive_seconds=0,
            )
            worker.run()
            first_bytes = output.getvalue().split(b'\n', 1)[0]
            first = json.loads(first_bytes) if first_bytes else {}
            return {
                'index': index,
                'status': worker.status,
                'explanation': first.get('job_explanation'),
                'dir': worker_dir,
            }

        with ThreadPoolExecutor(max_workers=2) as executor:
            outcomes = list(executor.map(run_worker, range(2)))

        successful = [o for o in outcomes if o['status'] == 'successful']
        duplicates = [
            o for o in outcomes
            if o['status'] == 'error' and 'already been consumed' in (o['explanation'] or '')
        ]
        assert len(successful) == 1, outcomes
        assert len(duplicates) == 1, outcomes
        assert ledger_ids(replay_db) == [job_id]

        extracted = [o['dir'] for o in outcomes if (o['dir'] / 'project' / 'debug.yml').exists()]
        assert len(extracted) == 1
        # The losing worker's directory stays empty.
        loser = next(o['dir'] for o in outcomes if o not in successful)
        assert not list(loser.iterdir())

    def test_authenticated_stream_over_non_seekable_socket(self, tmp_path, project_fixtures):
        """The worker reads the authenticated stream from a socketpair (no seeking)."""
        job_id = 'socket-job-001'
        wire = transmit_authenticated(project_fixtures, job_id)
        replay_db = tmp_path / 'socket-replay.db'
        worker_dir = tmp_path / 'socket-worker'
        worker_dir.mkdir()

        transmit_socket_write, transmit_socket_read = socket.socketpair()
        write_file = transmit_socket_write.makefile('wb')
        read_file = transmit_socket_read.makefile('rb')

        def send_stream():
            try:
                write_file.write(wire)
                write_file.flush()
            finally:
                # Deliberately keep the write side open, like a live receptor pipe;
                # the worker must finish from the complete markers without EOF.
                pass

        sender = threading.Thread(target=send_stream)
        sender.start()

        output = io.BytesIO()
        try:
            worker = Worker(
                _input=read_file,
                _output=output,
                private_data_dir=str(worker_dir),
                job_auth_key=SHARED_KEY,
                job_replay_db=str(replay_db),
                keepalive_seconds=0,
            )
            worker.run()
            sender.join(timeout=10)
            assert not sender.is_alive()
        finally:
            read_file.close()
            write_file.close()
            transmit_socket_read.close()
            transmit_socket_write.close()

        assert worker.status == 'successful', output.getvalue()[-2000:].decode('utf-8', 'replace')
        assert (worker_dir / 'project' / 'debug.yml').is_file()
        assert ledger_ids(replay_db) == [job_id]
