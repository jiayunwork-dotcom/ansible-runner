"""Unit tests for authenticated transmit/worker streaming and the replay ledger.

These tests exercise the new parameter validation, HMAC framing/verification and
the atomic job-id ledger without running Ansible.  End-to-end coverage with the
repository's transport fixtures lives in
``test/integration/test_transmit_worker_auth.py``.
"""

import io
import json
import hashlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from ansible_runner.streaming import Transmitter, Worker
from ansible_runner.streaming_auth import (
    AUTH_KEY_MIN_BYTES,
    DuplicateJobId,
    JobStreamAuthError,
    ReplayLedger,
    ReplayLedgerError,
    build_auth_envelope,
    canonical_params_bytes,
    compute_auth_tag,
    parse_auth_envelope,
    validate_stream_auth,
    verify_auth_envelope,
)
import ansible_runner.interface


KEY = b'unit-test-shared-secret-key-32b!'  # exactly 32 bytes
OTHER_KEY = b'another-shared-secret-key-32byte'  # exactly 32 bytes
JOB_ID = 'unit-job-001'


def build_wire(project_fixtures, key=KEY, job_id=JOB_ID, **auth_kwargs):
    """Produce a complete authenticated transmit stream using the debug fixture."""
    output = io.BytesIO()
    transmitter = Transmitter(
        _output=output,
        private_data_dir=str(project_fixtures / 'debug'),
        playbook='debug.yml',
        job_auth_key=key,
        job_id=job_id,
        **auth_kwargs,
    )
    status, rc = transmitter.run()
    assert status == 'unstarted'
    assert rc is None
    return output.getvalue()


def run_worker(wire, tmp_path, key=KEY, db_name='replay.db', worker_dir=None,
               db_path=None, output=None):
    """Run an authenticated Worker over in-memory bytes; return (worker, output, db, dir)."""
    if db_path is None:
        db_path = tmp_path / db_name
    if worker_dir is None:
        worker_dir = tmp_path / 'worker'
        worker_dir.mkdir(exist_ok=True)
    if output is None:
        output = io.BytesIO()

    worker = Worker(
        _input=io.BytesIO(wire),
        _output=output,
        private_data_dir=str(worker_dir),
        job_auth_key=key,
        job_replay_db=str(db_path),
        keepalive_seconds=0,
    )
    worker.run()
    return worker, output, db_path, worker_dir


def first_output_record(output):
    return json.loads(output.getvalue().split(b'\n', 1)[0])


# ---------------------------------------------------------------------------
# Parameter validation
# ---------------------------------------------------------------------------

def test_no_auth_params_selects_legacy():
    assert validate_stream_auth('transmit', {'playbook': 'debug.yml'}) is None
    assert validate_stream_auth('worker', {'private_data_dir': '/tmp/x'}) is None
    assert validate_stream_auth(None, {}) is None


@pytest.mark.parametrize('kwargs', [
    {'job_auth_key': KEY},                       # missing job_id
    {'job_id': JOB_ID},                          # missing key
    {'job_auth_key': KEY, 'job_id': JOB_ID, 'job_replay_db': '/tmp/db'},  # other role's param
])
def test_transmit_invalid_parameter_groups(kwargs):
    with pytest.raises(ValueError):
        validate_stream_auth('transmit', kwargs)


@pytest.mark.parametrize('key', [
    'not-bytes',
    b'short',
    b'x' * (AUTH_KEY_MIN_BYTES - 1),
    bytearray(KEY),
    None,
    12345,
])
def test_transmit_invalid_key(key):
    with pytest.raises(ValueError, match='job_auth_key'):
        validate_stream_auth('transmit', {'job_auth_key': key, 'job_id': JOB_ID})


@pytest.mark.parametrize('job_id', ['', None, 123, b'bytes-id'])
def test_transmit_invalid_job_id(job_id):
    with pytest.raises(ValueError, match='job_id'):
        validate_stream_auth('transmit', {'job_auth_key': KEY, 'job_id': job_id})


def test_transmit_valid_config():
    auth = validate_stream_auth('transmit', {'job_auth_key': KEY, 'job_id': JOB_ID})
    assert auth.key is KEY
    assert auth.job_id == JOB_ID


def test_transmit_auth_with_only_transmit_kwargs_rejected():
    with pytest.raises(ValueError, match='only_transmit_kwargs'):
        validate_stream_auth('transmit', {
            'job_auth_key': KEY,
            'job_id': JOB_ID,
            'only_transmit_kwargs': True,
        })


@pytest.mark.parametrize('kwargs', [
    {'job_auth_key': KEY},                       # missing replay db
    {'job_replay_db': '/tmp/replay.db'},         # missing key
    {'job_auth_key': KEY, 'job_replay_db': '/tmp/replay.db', 'job_id': JOB_ID},
])
def test_worker_invalid_parameter_groups(kwargs):
    with pytest.raises(ValueError):
        validate_stream_auth('worker', kwargs)


@pytest.mark.parametrize('db_path', ['', None, 123, b'/tmp/db'])
def test_worker_invalid_replay_db(db_path):
    with pytest.raises(ValueError, match='job_replay_db'):
        validate_stream_auth('worker', {'job_auth_key': KEY, 'job_replay_db': db_path})


def test_worker_invalid_key():
    with pytest.raises(ValueError):
        validate_stream_auth('worker', {'job_auth_key': b'too-short', 'job_replay_db': '/tmp/db'})


def test_worker_valid_config():
    auth = validate_stream_auth('worker', {'job_auth_key': KEY, 'job_replay_db': '/tmp/replay.db'})
    assert auth.key is KEY
    assert auth.replay_db == '/tmp/replay.db'


def test_worker_accepts_pathlike_replay_db(tmp_path):
    db_path = tmp_path / 'replay.db'
    auth = validate_stream_auth('worker', {'job_auth_key': KEY, 'job_replay_db': db_path})
    assert auth.replay_db == str(db_path)
    ReplayLedger(auth.replay_db).claim('path-id')
    assert ReplayLedger(str(db_path)).consumed_ids() == ['path-id']


@pytest.mark.parametrize('streamer', ['process', None, 'run'])
def test_auth_params_require_streamer_role(streamer):
    with pytest.raises(ValueError):
        validate_stream_auth(streamer, {'job_auth_key': KEY, 'job_id': JOB_ID})


@pytest.mark.parametrize('streamer,extra', [
    ('transmit', {'job_auth_key': KEY}),                                   # half group
    ('transmit', {'job_auth_key': b'short', 'job_id': JOB_ID}),            # bad key
    ('transmit', {'job_auth_key': KEY, 'job_id': ''}),                     # bad id
    ('transmit', {'job_auth_key': KEY, 'job_id': JOB_ID, 'job_replay_db': '/tmp/db'}),
    ('transmit', {'job_auth_key': KEY, 'job_id': JOB_ID, 'only_transmit_kwargs': True}),
    ('worker', {'job_auth_key': KEY}),                                     # half group
    ('worker', {'job_auth_key': b'short', 'job_replay_db': '/tmp/db'}),    # bad key
    ('worker', {'job_auth_key': KEY, 'job_replay_db': ''}),               # bad db path
    ('worker', {'job_auth_key': KEY, 'job_replay_db': '/tmp/db', 'job_id': JOB_ID}),
])
def test_interface_run_raises_value_error_for_bad_auth(tmp_path, streamer, extra):
    with pytest.raises(ValueError):
        ansible_runner.interface.run(
            streamer=streamer,
            _output=io.BytesIO(),
            private_data_dir=str(tmp_path),
            **extra,
        )


def test_interface_run_rejects_half_group_before_side_effects(tmp_path):
    output = io.BytesIO()
    with pytest.raises(ValueError):
        ansible_runner.interface.run(
            streamer='transmit',
            _output=output,
            private_data_dir=str(tmp_path),
            job_auth_key=KEY,
        )
    assert output.getvalue() == b''


def test_legacy_transmitter_stream_has_no_auth_envelope(project_fixtures):
    output = io.BytesIO()
    transmitter = Transmitter(
        _output=output,
        private_data_dir=str(project_fixtures / 'debug'),
        playbook='debug.yml',
    )
    transmitter.run()
    wire = output.getvalue()
    first = json.loads(wire.split(b'\n', 1)[0])
    assert 'kwargs' in first
    assert b'job_auth' not in wire


# ---------------------------------------------------------------------------
# HMAC envelope construction / verification
# ---------------------------------------------------------------------------

def test_envelope_roundtrip_and_binding():
    params = {'playbook': 'debug.yml', 'envvars': {'A': 'b'}}
    canonical = canonical_params_bytes(params)
    assert canonical == json.dumps(params, sort_keys=True, separators=(',', ':')).encode()

    envelope = build_auth_envelope(KEY, JOB_ID, params, dir_digest_hex='a' * 64, dir_size=42)
    parsed = parse_auth_envelope(envelope)
    verify_auth_envelope(KEY, parsed, params, 'a' * 64, 42)  # does not raise

    expected_tag = compute_auth_tag(
        KEY, JOB_ID,
        hashlib.sha256(canonical).hexdigest(),
        'a' * 64, 42,
    )
    assert parsed['tag'] == expected_tag


def test_envelope_rejects_wrong_key():
    params = {'playbook': 'debug.yml'}
    envelope = parse_auth_envelope(build_auth_envelope(KEY, JOB_ID, params, 'd' * 64, 10))
    with pytest.raises(JobStreamAuthError, match='HMAC'):
        verify_auth_envelope(OTHER_KEY, envelope, params, 'd' * 64, 10)


def test_envelope_rejects_tampered_params():
    envelope = parse_auth_envelope(
        build_auth_envelope(KEY, JOB_ID, {'playbook': 'a.yml'}, 'd' * 64, 10)
    )
    with pytest.raises(JobStreamAuthError):
        verify_auth_envelope(KEY, envelope, {'playbook': 'evil.yml'}, 'd' * 64, 10)


def test_envelope_rejects_tampered_directory_digest():
    # The tag binds the directory digest, so changing it invalidates the tag;
    # either verification layer must reject the tampered envelope.
    envelope = parse_auth_envelope(build_auth_envelope(KEY, JOB_ID, {}, 'd' * 64, 10))
    with pytest.raises(JobStreamAuthError):
        verify_auth_envelope(KEY, envelope, {}, 'e' * 64, 10)


def test_envelope_tampered_digest_field_caught_after_tag_check():
    # Payload and tag are intact, but an attacker rewrote the digest field.
    true_digest = 'd' * 64
    envelope = parse_auth_envelope(
        build_auth_envelope(KEY, JOB_ID, {'playbook': 'a.yml'}, true_digest, 10)
    )
    envelope['dir_sha256'] = 'e' * 64
    with pytest.raises(JobStreamAuthError, match='directory package does not match'):
        verify_auth_envelope(KEY, envelope, {'playbook': 'a.yml'}, true_digest, 10)


def test_envelope_tampered_params_digest_field_caught_after_tag_check():
    params = {'playbook': 'a.yml'}
    envelope = parse_auth_envelope(build_auth_envelope(KEY, JOB_ID, params, 'd' * 64, 10))
    envelope['params_sha256'] = '0' * 64
    with pytest.raises(JobStreamAuthError, match='sender parameters do not match'):
        verify_auth_envelope(KEY, envelope, params, 'd' * 64, 10)


@pytest.mark.parametrize('record', [
    {'kwargs': {}},
    {'job_auth': {}},
    {'job_auth': {'v': 99, 'job_id': JOB_ID, 'params_sha256': 'a' * 64,
                  'dir_sha256': 'b' * 64, 'dir_size': 1, 'tag': 'c' * 64}},
    {'job_auth': {'v': 1, 'job_id': '', 'params_sha256': 'a' * 64,
                  'dir_sha256': 'b' * 64, 'dir_size': 1, 'tag': 'c' * 64}},
    {'job_auth': {'v': 1, 'job_id': JOB_ID, 'params_sha256': 'nope',
                  'dir_sha256': 'b' * 64, 'dir_size': -1, 'tag': 'c' * 64}},
])
def test_parse_envelope_rejects_bad_shapes(record):
    with pytest.raises(JobStreamAuthError):
        parse_auth_envelope(record)


# ---------------------------------------------------------------------------
# Replay ledger
# ---------------------------------------------------------------------------

def test_ledger_claim_and_restart_persistence(tmp_path):
    db = tmp_path / 'replay.db'
    ledger = ReplayLedger(str(db))
    ledger.claim('job-1')
    ledger.claim('job-2')
    assert ledger.consumed_ids() == ['job-1', 'job-2']

    # A "restarted" worker opens the same ledger file and sees consumed ids.
    restarted = ReplayLedger(str(db))
    with pytest.raises(DuplicateJobId):
        restarted.claim('job-1')
    assert restarted.consumed_ids() == ['job-1', 'job-2']

    # The on-disk format is one JSON-encoded id per line.
    lines = db.read_text(encoding='utf-8').splitlines()
    assert lines == [json.dumps('job-1'), json.dumps('job-2')]


def test_ledger_accepts_ids_with_special_characters(tmp_path):
    db = tmp_path / 'replay.db'
    weird_id = 'job\nwith-newline-and-"quotes"'
    ReplayLedger(str(db)).claim(weird_id)
    assert ReplayLedger(str(db)).consumed_ids() == [weird_id]
    with pytest.raises(DuplicateJobId):
        ReplayLedger(str(db)).claim(weird_id)


def test_ledger_duplicate_is_not_rewritten(tmp_path):
    db = tmp_path / 'replay.db'
    ReplayLedger(str(db)).claim('job-1')
    with pytest.raises(DuplicateJobId):
        ReplayLedger(str(db)).claim('job-1')
    assert db.read_text().count('job-1') == 1


def test_ledger_open_failure_is_reported(tmp_path):
    db_as_dir = tmp_path / 'ledger-dir'
    db_as_dir.mkdir()
    with pytest.raises(ReplayLedgerError):
        ReplayLedger(str(db_as_dir)).claim('job-1')


def test_ledger_missing_parent_directory_is_reported(tmp_path):
    db = tmp_path / 'no-such-parent' / 'replay.db'
    with pytest.raises(ReplayLedgerError):
        ReplayLedger(str(db)).claim('job-1')


def test_ledger_corrupt_record_fails_closed(tmp_path):
    db = tmp_path / 'replay.db'
    db.write_text('not-json\n', encoding='utf-8')
    with pytest.raises(ReplayLedgerError):
        ReplayLedger(str(db)).claim('job-1')


def test_ledger_concurrent_claims_consume_id_once(tmp_path):
    db = tmp_path / 'replay.db'

    def claim_once(_):
        try:
            ReplayLedger(str(db)).claim('concurrent-job')
            return 'claimed'
        except DuplicateJobId:
            return 'duplicate'

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(claim_once, range(8)))

    assert outcomes.count('claimed') == 1
    assert outcomes.count('duplicate') == 7
    assert ReplayLedger(str(db)).consumed_ids() == ['concurrent-job']


def test_ledger_concurrent_claims_across_threads(tmp_path):
    db = tmp_path / 'replay.db'
    results = []
    results_lock = threading.Lock()
    start = threading.Barrier(4)

    def worker():
        start.wait()
        try:
            ReplayLedger(str(db)).claim('race-id')
            outcome = 'claimed'
        except DuplicateJobId:
            outcome = 'duplicate'
        with results_lock:
            results.append(outcome)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert sorted(results) == ['claimed', 'duplicate', 'duplicate', 'duplicate']
    assert ReplayLedger(str(db)).consumed_ids() == ['race-id']


# ---------------------------------------------------------------------------
# Worker authenticated stream handling (job entry mocked where appropriate)
# ---------------------------------------------------------------------------

def test_worker_accepts_valid_stream_and_uses_verified_params(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures)
    mock_run = mocker.patch(
        'ansible_runner.interface.run',
        return_value=SimpleNamespace(status='successful', rc=0),
    )
    worker, _output, db_path, worker_dir = run_worker(wire, tmp_path)

    assert worker.status == 'successful'
    assert mock_run.call_count == 1
    assert mock_run.call_args.kwargs['playbook'] == 'debug.yml'
    assert (worker_dir / 'project' / 'debug.yml').exists()
    assert json.loads(db_path.read_text().strip()) == JOB_ID
    # The auth material never reaches the nested job run.
    assert 'job_auth_key' not in mock_run.call_args.kwargs
    assert 'job_replay_db' not in mock_run.call_args.kwargs


def test_worker_wrong_key_returns_error_without_job_or_disk_write(
    project_fixtures, tmp_path, mocker
):
    wire = build_wire(project_fixtures, key=KEY)
    mock_run = mocker.patch('ansible_runner.interface.run')
    worker, output, db_path, worker_dir = run_worker(wire, tmp_path, key=OTHER_KEY)

    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'HMAC' in record['job_explanation']
    assert worker.status == 'error'
    mock_run.assert_not_called()
    assert not db_path.exists()
    assert not (worker_dir / 'project').exists()


def test_worker_legacy_stream_with_auth_config_is_rejected(project_fixtures, tmp_path, mocker):
    legacy_output = io.BytesIO()
    Transmitter(
        _output=legacy_output,
        private_data_dir=str(project_fixtures / 'debug'),
        playbook='debug.yml',
    ).run()
    mock_run = mocker.patch('ansible_runner.interface.run')
    _worker, output, db_path, worker_dir = run_worker(legacy_output.getvalue(), tmp_path)

    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'envelope' in record['job_explanation']
    mock_run.assert_not_called()
    assert not db_path.exists()
    assert not (worker_dir / 'project').exists()


def test_worker_empty_stream_is_rejected(tmp_path, mocker):
    mock_run = mocker.patch('ansible_runner.interface.run')
    _worker, output, db_path, _worker_dir = run_worker(b'', tmp_path)
    assert first_output_record(output)['status'] == 'error'
    mock_run.assert_not_called()
    assert not db_path.exists()


def test_worker_truncated_stream_is_rejected(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures)
    mock_run = mocker.patch('ansible_runner.interface.run')
    _worker, output, db_path, worker_dir = run_worker(wire[: len(wire) // 2], tmp_path)
    assert first_output_record(output)['status'] == 'error'
    mock_run.assert_not_called()
    assert not db_path.exists()
    assert not (worker_dir / 'project').exists()


def test_worker_tampered_tag_is_rejected(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures)
    newline = wire.index(b'\n')
    envelope_record = json.loads(wire[:newline])
    old_tag = envelope_record['job_auth']['tag']
    envelope_record['job_auth']['tag'] = '0' * 64 if old_tag != '0' * 64 else '1' * 64
    tampered = json.dumps(envelope_record).encode('utf-8') + b'\n' + wire[newline + 1:]

    mock_run = mocker.patch('ansible_runner.interface.run')
    _worker, output, db_path, _worker_dir = run_worker(tampered, tmp_path)
    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'HMAC' in record['job_explanation']
    mock_run.assert_not_called()
    assert not db_path.exists()


def test_worker_extra_record_before_eof_is_rejected(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures)
    marker = b'{"eof": true}'
    assert wire.endswith(marker + b'\n')
    injected = b'{"event": "unexpected-extra-job-data"}\n'
    insert_at = wire.rindex(marker)
    tampered = wire[:insert_at] + injected + wire[insert_at:]

    mock_run = mocker.patch('ansible_runner.interface.run')
    _worker, output, db_path, worker_dir = run_worker(tampered, tmp_path)
    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'eof' in record['job_explanation'] or 'marker' in record['job_explanation']
    mock_run.assert_not_called()
    assert not db_path.exists()
    assert not (worker_dir / 'project').exists()


def test_worker_ledger_open_failure_returns_error_like_auth_failure(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures)
    db_dir = tmp_path / 'ledger-is-a-directory'
    db_dir.mkdir()
    worker_dir = tmp_path / 'worker'
    worker_dir.mkdir()
    mock_run = mocker.patch('ansible_runner.interface.run')

    output = io.BytesIO()
    worker = Worker(
        _input=io.BytesIO(wire),
        _output=output,
        private_data_dir=str(worker_dir),
        job_auth_key=KEY,
        job_replay_db=str(db_dir),
        keepalive_seconds=0,
    )
    worker.run()
    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'replay ledger failure' in record['job_explanation']
    assert record.get('result_traceback')
    mock_run.assert_not_called()
    assert not (worker_dir / 'project').exists()


def test_worker_extraction_failure_keeps_job_id_consumed(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures, job_id='extract-fail')
    db_path = tmp_path / 'replay.db'
    # private_data_dir is an existing FILE: creating/extracting into it fails
    blocked_dir = tmp_path / 'not-a-directory'
    blocked_dir.write_text('blocker', encoding='utf-8')
    mock_run = mocker.patch('ansible_runner.interface.run')

    output = io.BytesIO()
    worker = Worker(
        _input=io.BytesIO(wire),
        _output=output,
        private_data_dir=str(blocked_dir),
        job_auth_key=KEY,
        job_replay_db=str(db_path),
        keepalive_seconds=0,
    )
    worker.run()
    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'extract' in record['job_explanation'].lower()
    mock_run.assert_not_called()
    # The id was recorded before the failed directory write and is not rolled back.
    assert ReplayLedger(str(db_path)).consumed_ids() == ['extract-fail']

    # A retry with a valid directory is still rejected as a duplicate.
    retry_output = io.BytesIO()
    good_dir = tmp_path / 'worker-retry'
    good_dir.mkdir()
    retry = Worker(
        _input=io.BytesIO(wire),
        _output=retry_output,
        private_data_dir=str(good_dir),
        job_auth_key=KEY,
        job_replay_db=str(db_path),
        keepalive_seconds=0,
    )
    retry.run()
    retry_record = json.loads(retry_output.getvalue().split(b'\n', 1)[0])
    assert retry_record['status'] == 'error'
    assert 'already been consumed' in retry_record['job_explanation']
    assert not (good_dir / 'project').exists()
    mock_run.assert_not_called()


def test_worker_launch_failure_keeps_job_id_consumed(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures, job_id='launch-fail')
    db_path = tmp_path / 'replay.db'
    worker_dir = tmp_path / 'worker'
    worker_dir.mkdir()
    mocker.patch('ansible_runner.interface.run', side_effect=RuntimeError('launch boom'))

    output = io.BytesIO()
    worker = Worker(
        _input=io.BytesIO(wire),
        _output=output,
        private_data_dir=str(worker_dir),
        job_auth_key=KEY,
        job_replay_db=str(db_path),
        keepalive_seconds=0,
    )
    worker.run()
    record = first_output_record(output)
    assert record['status'] == 'error'
    assert 'start the authenticated job' in record['job_explanation']
    assert ReplayLedger(str(db_path)).consumed_ids() == ['launch-fail']
    assert (worker_dir / 'project' / 'debug.yml').exists()  # directory written before launch


def test_concurrent_workers_sharing_ledger_consume_once(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures, job_id='concurrent-worker')
    db_path = tmp_path / 'replay.db'
    mocker.patch(
        'ansible_runner.interface.run',
        side_effect=lambda **kwargs: (
            time.sleep(0.05),
            SimpleNamespace(status='successful', rc=0),
        )[1],
    )

    def run_one(index):
        output = io.BytesIO()
        worker_dir = tmp_path / f'worker-{index}'
        worker_dir.mkdir()
        worker = Worker(
            _input=io.BytesIO(wire),
            _output=output,
            private_data_dir=str(worker_dir),
            job_auth_key=KEY,
            job_replay_db=str(db_path),
            keepalive_seconds=0,
        )
        worker.run()
        first_bytes = output.getvalue().split(b'\n', 1)[0]
        first = json.loads(first_bytes) if first_bytes else {}
        return worker.status, first.get('job_explanation'), worker_dir

    with ThreadPoolExecutor(max_workers=4) as pool:
        outcomes = list(pool.map(run_one, range(4)))

    successes = [o for o in outcomes if o[0] == 'successful']
    duplicates = [
        o for o in outcomes
        if o[0] == 'error' and 'already been consumed' in (o[1] or '')
    ]
    assert len(successes) == 1
    assert len(duplicates) == 3
    assert ReplayLedger(str(db_path)).consumed_ids() == ['concurrent-worker']
    extracted_dirs = [o[2] for o in outcomes if (o[2] / 'project' / 'debug.yml').exists()]
    assert len(extracted_dirs) == 1


def test_worker_reads_non_seekable_pipe_stream(project_fixtures, tmp_path, mocker):
    wire = build_wire(project_fixtures, job_id='pipe-job')
    db_path = tmp_path / 'replay.db'
    worker_dir = tmp_path / 'worker'
    worker_dir.mkdir()
    mocker.patch(
        'ansible_runner.interface.run',
        return_value=SimpleNamespace(status='successful', rc=0),
    )

    read_fd, write_fd = os.pipe()
    read_stream = os.fdopen(read_fd, 'rb')
    write_stream = os.fdopen(write_fd, 'wb')

    def writer():
        write_stream.write(wire)
        write_stream.close()

    writer_thread = threading.Thread(target=writer)
    writer_thread.start()

    output = io.BytesIO()
    try:
        worker = Worker(
            _input=read_stream,
            _output=output,
            private_data_dir=str(worker_dir),
            job_auth_key=KEY,
            job_replay_db=str(db_path),
            keepalive_seconds=0,
        )
        worker.run()
    finally:
        writer_thread.join()
        read_stream.close()

    assert worker.status == 'successful'
    assert (worker_dir / 'project' / 'debug.yml').exists()
    assert ReplayLedger(str(db_path)).consumed_ids() == ['pipe-job']
