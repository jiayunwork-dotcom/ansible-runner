"""Integration tests for the public_event_types redaction allowlist."""
import glob
import json
from pathlib import Path

import pytest

from ansible_runner import run, run_async

SECRET = 'Hello world!'


def _redacted_event_keys():
    return {'uuid', 'counter', 'start_line', 'end_line', 'redacted', 'stdout', 'runner_ident'}


def _assert_public_tree_clean(artifact_dir, secret=SECRET):
    for path in Path(artifact_dir).rglob('*'):
        if path.is_file():
            assert secret not in path.read_text(errors='replace'), path
    assert not glob.glob(f'{artifact_dir}/job_events/*partial*')
    assert not glob.glob(f'{artifact_dir}/job_events/*.tmp')


def test_only_allowed_event_types_are_published(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    r = run(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=['playbook_on_stats'],
        quiet=True,
    )
    assert r.status == 'successful'

    events = list(r.events)
    assert events
    for event in events:
        if event.get('event') == 'playbook_on_stats':
            assert 'redacted' not in event
            assert 'event_data' in event
        else:
            assert event.get('redacted') is True
            assert set(event) == _redacted_event_keys()

    _assert_public_tree_clean(r.config.artifact_dir)
    stdout = Path(r.config.artifact_dir, 'stdout').read_text()
    assert SECRET not in stdout
    assert '[redacted]' in stdout


def test_empty_allowlist_redacts_every_event(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    r = run(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=[],
        quiet=True,
    )
    assert r.status == 'successful'
    events = list(r.events)
    assert events and all(event.get('redacted') is True for event in events)
    _assert_public_tree_clean(r.config.artifact_dir)


def test_allowed_task_event_keeps_its_payload(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    r = run(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=['runner_on_ok'],
        quiet=True,
    )
    assert r.status == 'successful'
    okay_events = [e for e in r.events if e.get('event') == 'runner_on_ok']
    assert okay_events
    for event in okay_events:
        assert 'redacted' not in event
        assert event['event_data']['res']['msg'] == SECRET
    # everything else stays redacted
    others = [e for e in r.events if e.get('event') != 'runner_on_ok']
    assert others and all(e.get('redacted') for e in others)


def test_json_mode_redaction(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    r = run(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=['playbook_on_stats'],
        json_mode=True,
        quiet=True,
    )
    assert r.status == 'successful'
    stdout_text = Path(r.config.artifact_dir, 'stdout').read_text()
    assert SECRET not in stdout_text
    for line in stdout_text.splitlines():
        if not line:
            continue
        event = json.loads(line)
        # any event carrying the redaction marker must be flagged redacted;
        # the allowed stats frame keeps its real text and is never flagged
        if event.get('redacted') is not None:
            assert event.get('redacted') is True
            assert set(event) == {'uuid', 'counter', 'start_line', 'end_line',
                                  'redacted', 'stdout'}
    _assert_public_tree_clean(r.config.artifact_dir)


def test_async_run_applies_allowlist(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    thread, r = run_async(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=['playbook_on_stats'],
        quiet=True,
    )
    thread.join()
    assert r.status == 'successful'
    assert all(
        e.get('redacted') for e in r.events if e.get('event') != 'playbook_on_stats'
    )
    _assert_public_tree_clean(r.config.artifact_dir)


def test_event_handler_receives_redacted_copies(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    seen = []

    def handler(event):
        seen.append(event)
        event['tampered'] = True
        return True

    r = run(
        private_data_dir=private_data_dir,
        playbook='debug.yml',
        public_event_types=['playbook_on_stats'],
        event_handler=handler,
        quiet=True,
    )
    assert r.status == 'successful'
    assert seen and all('tampered' in event for event in seen)
    # mutations never reach the on-disk events
    for path in Path(r.config.artifact_dir, 'job_events').glob('[0-9]*.json'):
        assert 'tampered' not in json.loads(path.read_text())


def test_unsupported_configuration_raises_before_starting(project_fixtures):
    private_data_dir = project_fixtures / 'debug'
    with pytest.raises(ValueError):
        run(
            private_data_dir=private_data_dir,
            playbook='debug.yml',
            public_event_types=['playbook_on_stats'],
            runner_mode='subprocess',
        )
    with pytest.raises(ValueError):
        run(
            private_data_dir=private_data_dir,
            playbook='debug.yml',
            public_event_types=['playbook_on_stats'],
            process_isolation=True,
        )
