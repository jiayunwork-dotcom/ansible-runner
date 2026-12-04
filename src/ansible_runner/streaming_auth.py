"""Authenticated, replay-protected streaming for the transmit/worker pipeline.

The legacy stream format (one ``{"kwargs": ...}`` record, one
``{"zipfile": ...}`` directory package, one ``{"eof": true}`` marker) is
unchanged when none of the new parameters are supplied.  When authentication
is requested on both ends, the transmitter prepends an HMAC envelope that
binds the shared key, the job id, the exact sender parameters and the exact
directory package that is put on the wire.  The worker verifies the complete
stream before touching ``private_data_dir`` and atomically consumes the job
id in a persistent replay ledger so the same job id can only ever start once.

This module deliberately depends only on the Python standard library so the
validation and framing helpers can be unit tested in isolation.
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import fcntl
import hashlib
import hmac
import json
import os
import re
import tempfile
import threading
import uuid
from dataclasses import dataclass
from typing import Any

#: Name of the shared-secret parameter accepted by both streamer roles.
JOB_AUTH_KEY = 'job_auth_key'
#: Transmit-only job number parameter.
JOB_ID = 'job_id'
#: Worker-only persistent replay ledger path parameter.
JOB_REPLAY_DB = 'job_replay_db'

AUTH_PARAM_NAMES = (JOB_AUTH_KEY, JOB_ID, JOB_REPLAY_DB)

#: Bumped whenever the authenticated wire format changes incompatibly.
AUTH_PROTOCOL_VERSION = 1

#: Minimum accepted length (in bytes) for the shared authentication key.
AUTH_KEY_MIN_BYTES = 32

#: Domain separation prefix for the HMAC transcript.
AUTH_TRANSCRIPT_DOMAIN = b'ansible-runner:job-stream-auth:v1'

_HEX_DIGEST = re.compile(r'^[0-9a-f]{64}$')

#: Explanation prefix used by the worker when an authenticated job is rejected.
AUTH_FAILURE_PREFIX = 'Job stream authentication failed'


class JobStreamAuthError(Exception):
    """The authenticated stream is missing, malformed or failed verification."""


class DuplicateJobId(Exception):
    """Raised by :class:`ReplayLedger` when a job id was already consumed."""

    def __init__(self, job_id: str):
        self.job_id = job_id
        super().__init__(f'job id {job_id!r} has already been consumed')


class ReplayLedgerError(Exception):
    """The replay ledger could not be opened, read or written."""


@dataclass(frozen=True)
class TransmitAuth:
    key: bytes
    job_id: str


@dataclass(frozen=True)
class WorkerAuth:
    key: bytes
    replay_db: str


class CanonicalJSONEncoder(json.JSONEncoder):
    """JSON encoder matching :class:`ansible_runner.streaming.UUIDEncoder` for UUIDs."""

    def default(self, o: Any) -> Any:
        if isinstance(o, uuid.UUID):
            return o.hex
        return super().default(o)


def _validate_key(key: Any) -> bytes:
    if not isinstance(key, bytes):
        raise ValueError(
            f'{JOB_AUTH_KEY} must be bytes (got {type(key).__name__}); '
            f'the shared secret must be at least {AUTH_KEY_MIN_BYTES} bytes'
        )
    if len(key) < AUTH_KEY_MIN_BYTES:
        raise ValueError(
            f'{JOB_AUTH_KEY} must be at least {AUTH_KEY_MIN_BYTES} bytes long '
            f'(got {len(key)})'
        )
    return key


def _validate_job_id(job_id: Any) -> str:
    if not isinstance(job_id, str) or not job_id:
        raise ValueError(f'{JOB_ID} must be a non-empty string')
    return job_id


def _validate_replay_db(replay_db: Any) -> str:
    if isinstance(replay_db, str) and replay_db:
        return replay_db
    if isinstance(replay_db, os.PathLike):
        path_str = os.fspath(replay_db)
        if isinstance(path_str, str) and path_str:
            return path_str
    raise ValueError(f'{JOB_REPLAY_DB} must be a non-empty string path')


def validate_stream_auth(streamer: str | None, kwargs: dict[str, Any]):
    """Validate the authenticated-streaming parameters for one ``run`` call.

    Returns ``None`` when none of the new parameters were supplied, which
    selects the original, unauthenticated streaming behavior.  Otherwise
    returns a :class:`TransmitAuth` or :class:`WorkerAuth` configuration.

    Every invalid combination - a half-populated parameter group, the other
    role's parameter, an illegal value, or authenticated transmit together
    with ``only_transmit_kwargs=True`` - raises :class:`ValueError`.
    """
    present = {name for name in AUTH_PARAM_NAMES if name in kwargs}
    if not present:
        return None

    if streamer == 'transmit':
        if JOB_REPLAY_DB in kwargs:
            raise ValueError(
                f'{JOB_REPLAY_DB} is only valid with streamer="worker"; '
                f'streamer="transmit" accepts {JOB_AUTH_KEY} and {JOB_ID}'
            )
        missing = [name for name in (JOB_AUTH_KEY, JOB_ID) if name not in kwargs]
        if missing:
            raise ValueError(
                f'authenticated transmit requires both {JOB_AUTH_KEY} and {JOB_ID}; '
                f'missing: {", ".join(missing)}'
            )
        key = _validate_key(kwargs[JOB_AUTH_KEY])
        job_id = _validate_job_id(kwargs[JOB_ID])
        if kwargs.get('only_transmit_kwargs'):
            raise ValueError(
                f'{JOB_AUTH_KEY} authentication binds the directory package, so it cannot '
                'be combined with only_transmit_kwargs=True (which sends parameters only)'
            )
        return TransmitAuth(key=key, job_id=job_id)

    if streamer == 'worker':
        if JOB_ID in kwargs:
            raise ValueError(
                f'{JOB_ID} is only valid with streamer="transmit"; '
                f'streamer="worker" accepts {JOB_AUTH_KEY} and {JOB_REPLAY_DB}'
            )
        missing = [name for name in (JOB_AUTH_KEY, JOB_REPLAY_DB) if name not in kwargs]
        if missing:
            raise ValueError(
                f'authenticated worker requires both {JOB_AUTH_KEY} and {JOB_REPLAY_DB}; '
                f'missing: {", ".join(missing)}'
            )
        key = _validate_key(kwargs[JOB_AUTH_KEY])
        replay_db = _validate_replay_db(kwargs[JOB_REPLAY_DB])
        return WorkerAuth(key=key, replay_db=replay_db)

    raise ValueError(
        'job authentication parameters ('
        + ', '.join(AUTH_PARAM_NAMES)
        + f') require streamer="transmit" or streamer="worker" (got streamer={streamer!r})'
    )


def canonical_params_bytes(params: dict[str, Any]) -> bytes:
    """Return the stable canonical JSON bytes covered by the authentication tag."""
    return json.dumps(
        params,
        cls=CanonicalJSONEncoder,
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
    ).encode('utf-8')


def params_digest(params: dict[str, Any]) -> str:
    return hashlib.sha256(canonical_params_bytes(params)).hexdigest()


def compute_auth_tag(
    key: bytes,
    job_id: str,
    params_digest_hex: str,
    dir_digest_hex: str,
    dir_size: int,
) -> str:
    """Compute the HMAC-SHA256 tag binding job id, parameters and directory."""
    transcript = b'\n'.join((
        AUTH_TRANSCRIPT_DOMAIN,
        b'transmit-worker-v1',
        job_id.encode('utf-8'),
        params_digest_hex.encode('ascii'),
        dir_digest_hex.encode('ascii'),
        str(dir_size).encode('ascii'),
        b'end-marker=eof',
    ))
    return hmac.new(key, transcript, hashlib.sha256).hexdigest()


def build_auth_envelope(
    key: bytes,
    job_id: str,
    params: dict[str, Any],
    dir_digest_hex: str,
    dir_size: int,
) -> dict[str, Any]:
    """Build the first wire record of an authenticated transmit stream."""
    p_digest = params_digest(params)
    tag = compute_auth_tag(key, job_id, p_digest, dir_digest_hex, dir_size)
    return {
        'job_auth': {
            'v': AUTH_PROTOCOL_VERSION,
            'job_id': job_id,
            'params_sha256': p_digest,
            'dir_sha256': dir_digest_hex,
            'dir_size': dir_size,
            'tag': tag,
        }
    }


def _is_hex_digest(value: Any) -> bool:
    return isinstance(value, str) and _HEX_DIGEST.match(value) is not None


def parse_auth_envelope(record: Any) -> dict[str, Any]:
    """Validate the shape of the authentication envelope record."""
    if not isinstance(record, dict) or set(record.keys()) != {'job_auth'}:
        raise JobStreamAuthError(
            f'{AUTH_FAILURE_PREFIX}: stream does not begin with a job authentication envelope'
        )
    envelope = record['job_auth']
    if not isinstance(envelope, dict):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: authentication envelope is not an object')

    required = {'v', 'job_id', 'params_sha256', 'dir_sha256', 'dir_size', 'tag'}
    if set(envelope.keys()) != required:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: authentication envelope has invalid fields')
    if envelope['v'] != AUTH_PROTOCOL_VERSION:
        raise JobStreamAuthError(
            f'{AUTH_FAILURE_PREFIX}: unsupported authentication protocol version {envelope["v"]!r}'
        )
    if not isinstance(envelope['job_id'], str) or not envelope['job_id']:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: envelope carries an invalid job id')
    if not _is_hex_digest(envelope['params_sha256']):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: invalid parameters digest')
    if not _is_hex_digest(envelope['dir_sha256']):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: invalid directory digest')
    if isinstance(envelope['dir_size'], bool) or not isinstance(envelope['dir_size'], int) or envelope['dir_size'] < 0:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: invalid directory size')
    if not _is_hex_digest(envelope['tag']):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: invalid authentication tag')
    return envelope


def verify_auth_envelope(
    key: bytes,
    envelope: dict[str, Any],
    params: dict[str, Any],
    dir_digest_hex: str,
    dir_size: int,
) -> None:
    """Verify the tag and all bound digests; raise :class:`JobStreamAuthError` on failure."""
    expected_params_digest = params_digest(params)
    expected_tag = compute_auth_tag(
        key,
        envelope['job_id'],
        expected_params_digest,
        dir_digest_hex,
        dir_size,
    )
    if not hmac.compare_digest(envelope['tag'], expected_tag):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: HMAC tag mismatch (wrong key or tampered stream)')
    if not hmac.compare_digest(envelope['params_sha256'], expected_params_digest):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: sender parameters do not match the authenticated digest')
    if not hmac.compare_digest(envelope['dir_sha256'], dir_digest_hex):
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: directory package does not match the authenticated digest')
    if envelope['dir_size'] != dir_size:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: directory package size does not match the authenticated size')


def read_json_record(stream: Any) -> Any:
    """Read one newline-delimited JSON record from a possibly non-seekable stream."""
    line = stream.readline()
    if not line:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: unexpected end of stream while reading a record')
    try:
        return json.loads(line)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: failed to parse a JSON record: {exc}') from exc


def read_exact(stream: Any, size: int) -> bytes:
    """Read exactly ``size`` bytes, looping over short reads (pipes/sockets included)."""
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = stream.read(remaining)
        if not chunk:
            raise JobStreamAuthError(
                f'{AUTH_FAILURE_PREFIX}: unexpected end of stream while reading {size} payload bytes'
            )
        if not isinstance(chunk, bytes):
            raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: stream returned non-bytes payload data')
        chunks.append(chunk)
        remaining -= len(chunk)
    return b''.join(chunks)


def base64_encoded_length(raw_size: int) -> int:
    """Length of the standard padded base64 encoding of ``raw_size`` bytes."""
    return 4 * ((raw_size + 2) // 3)


def read_base64_archive(stream: Any, declared_size: int) -> tuple[str, int, str]:
    """Read the exact base64 directory payload, decode and stage it in a temp file.

    The payload is read by its exact encoded length so the following end marker
    line can never be swallowed by buffered base64 decoding.  Returns
    ``(archive_temp_path, raw_size, sha256_hex)``.  The caller owns the temp
    file and must unlink it.
    """
    if isinstance(declared_size, bool) or not isinstance(declared_size, int) or declared_size < 0:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: invalid zipfile length in directory record')

    encoded = read_exact(stream, base64_encoded_length(declared_size))
    try:
        raw = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError) as exc:
        raise JobStreamAuthError(f'{AUTH_FAILURE_PREFIX}: directory package is not valid base64: {exc}') from exc

    if len(raw) != declared_size:
        raise JobStreamAuthError(
            f'{AUTH_FAILURE_PREFIX}: directory package length {len(raw)} != declared {declared_size}'
        )

    digest = hashlib.sha256(raw).hexdigest()
    fd, archive_path = tempfile.mkstemp(prefix='ansible-runner-auth-dir-', suffix='.zip')
    try:
        with os.fdopen(fd, 'wb') as target:
            target.write(raw)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(archive_path)
        raise
    return archive_path, len(raw), digest


#: Process-wide locks serializing claims on the same ledger path within a
#: process; ``fcntl.flock`` additionally serializes separate processes.
_ledger_path_locks: dict[str, threading.Lock] = {}
_ledger_locks_guard = threading.Lock()


def _ledger_lock_for(path: str) -> threading.Lock:
    real_path = os.path.realpath(os.path.abspath(path))
    with _ledger_locks_guard:
        lock = _ledger_path_locks.get(real_path)
        if lock is None:
            lock = threading.Lock()
            _ledger_path_locks[real_path] = lock
        return lock


class ReplayLedger:
    """Append-only JSON-lines ledger of consumed job ids.

    Each record is one JSON-encoded job id followed by a newline.  Claiming an
    id is atomic across threads and processes thanks to an exclusive
    ``flock`` held for the read-check-append-fsync critical section.  Once an
    id is appended it is never removed, even if extracting the directory or
    starting the job afterwards fails.
    """

    def __init__(self, path: str):
        self.path = path

    def claim(self, job_id: str) -> None:
        """Record ``job_id`` as consumed.

        Raises :class:`DuplicateJobId` if it is already present and
        :class:`ReplayLedgerError` if any ledger open/lock/read/write/fsync
        step fails.
        """
        lock = _ledger_lock_for(self.path)
        with lock:
            try:
                ledger_file = open(self.path, 'a+', encoding='utf-8')
            except OSError as exc:
                raise ReplayLedgerError(
                    f'cannot open replay ledger {self.path!r}: {exc}'
                ) from exc

            with ledger_file as ledger:
                try:
                    fcntl.flock(ledger.fileno(), fcntl.LOCK_EX)
                except OSError as exc:
                    raise ReplayLedgerError(
                        f'cannot lock replay ledger {self.path!r}: {exc}'
                    ) from exc

                try:
                    ledger.seek(0)
                    for line in ledger:
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            recorded_id = json.loads(line)
                        except json.JSONDecodeError as exc:
                            raise ReplayLedgerError(
                                f'replay ledger {self.path!r} contains a corrupt record'
                            ) from exc
                        if recorded_id == job_id:
                            raise DuplicateJobId(job_id)

                    ledger.write(json.dumps(job_id, ensure_ascii=False) + '\n')
                    ledger.flush()
                    os.fsync(ledger.fileno())
                except OSError as exc:
                    raise ReplayLedgerError(
                        f'cannot write replay ledger {self.path!r}: {exc}'
                    ) from exc
                finally:
                    with contextlib.suppress(OSError):
                        fcntl.flock(ledger.fileno(), fcntl.LOCK_UN)

    def consumed_ids(self) -> list[str]:
        """Return the ids currently recorded in the ledger (for tests/inspection)."""
        ids: list[str] = []
        with open(self.path, 'r', encoding='utf-8') as ledger:
            for line in ledger:
                line = line.strip()
                if line:
                    ids.append(json.loads(line))
        return ids
