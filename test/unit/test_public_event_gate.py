# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# pylint: disable=W0621

import glob
import json
import os

import pytest

from ansible_runner.public_event_gate import (
    PublicEventGate,
    REDACTION_MARKER,
    redacted_stdout,
    validate_public_event_types,
)


FRAME_EVENT = {
    'uuid': 'aaaa1111-bbbb-cccc-dddd-eeeeeeeeeeee',
    'counter': 7,
    'start_line': 2,
    'end_line': 4,
    'stdout': 'line one\nline two',
}


@pytest.mark.parametrize('value, runner_mode, process_isolation, streamer', [
    (['ok'], 'subprocess', False, None),
    (['ok'], 'pexpect', True, None),
    (['ok'], 'subprocess', True, None),
    (['ok'], 'pexpect', False, 'worker'),
    (['ok'], 'pexpect', False, 'process'),
])
def test_validate_rejects_unsupported_configuration(value, runner_mode, process_isolation, streamer):
    with pytest.raises(ValueError):
        validate_public_event_types(value, runner_mode, process_isolation, streamer=streamer)


@pytest.mark.parametrize('value', [
    'playbook_on_stats',
    ('playbook_on_stats',),
    {'playbook_on_stats': True},
    ['playbook_on_stats', ''],
    [1, 'runner_on_ok'],
    [None],
])
def test_validate_rejects_bad_value_shape(value):
    with pytest.raises(ValueError):
        validate_public_event_types(value, 'pexpect', False)


def test_validate_accepts_none_and_lists():
    assert validate_public_event_types(None, 'subprocess', process_isolation=True) is None
    assert validate_public_event_types([], 'pexpect', False) == ()
    assert validate_public_event_types(['runner_on_ok'], 'pexpect', False) == ('runner_on_ok',)


def test_redacted_stdout_line_semantics():
    assert redacted_stdout('') == ''
    assert redacted_stdout('a') == REDACTION_MARKER
    assert redacted_stdout('a\n') == REDACTION_MARKER
    assert redacted_stdout('a\nb') == f'{REDACTION_MARKER}\n{REDACTION_MARKER}'
    assert redacted_stdout('a\nb\n') == f'{REDACTION_MARKER}\n{REDACTION_MARKER}'
    assert redacted_stdout('\n\n') == f'{REDACTION_MARKER}\n{REDACTION_MARKER}'


@pytest.fixture
def gate(tmp_path):
    return PublicEventGate(('runner_on_ok',), str(tmp_path))


def _write_partial(gate, uuid, data):
    with open(os.path.join(gate.partial_dir, f'{uuid}-partial.json'), 'w') as f:
        json.dump(data, f)


def test_private_handoff_dir_lives_outside_artifact_dir(gate, tmp_path):
    assert not gate.private_data_dir.startswith(str(tmp_path))
    assert os.path.isdir(gate.partial_dir)
    mode = os.stat(gate.private_data_dir).st_mode & 0o777
    assert mode == 0o700


def test_missing_partial_details_are_redacted(gate):
    redacted = gate.merge_and_redact(dict(FRAME_EVENT))
    assert redacted['redacted'] is True
    assert set(redacted) == {'uuid', 'counter', 'start_line', 'end_line', 'redacted', 'stdout'}
    assert redacted['stdout'] == f'{REDACTION_MARKER}\n{REDACTION_MARKER}'


def test_corrupt_partial_details_are_redacted(gate):
    with open(os.path.join(gate.partial_dir, f"{FRAME_EVENT['uuid']}-partial.json"), 'w') as f:
        f.write('{this is not json')
    redacted = gate.merge_and_redact(dict(FRAME_EVENT))
    assert redacted['redacted'] is True
    assert 'event_data' not in redacted


def test_disallowed_event_type_is_redacted(gate):
    _write_partial(gate, FRAME_EVENT['uuid'],
                   {'event': 'runner_on_failed', 'event_data': {'secret': 'shh'}})
    redacted = gate.merge_and_redact(dict(FRAME_EVENT))
    assert redacted['redacted'] is True
    assert 'shh' not in json.dumps(redacted)
    assert 'event_data' not in redacted


def test_allowed_event_keeps_full_merged_payload(gate):
    details = {'event': 'runner_on_ok', 'event_data': {'res': {'msg': 'hello'}}}
    _write_partial(gate, FRAME_EVENT['uuid'], details)
    public = gate.merge_and_redact(dict(FRAME_EVENT))
    assert 'redacted' not in public
    assert public['event'] == 'runner_on_ok'
    assert public['event_data'] == details['event_data']
    # frame fields are retained
    assert public['counter'] == FRAME_EVENT['counter']
    assert public['stdout'] == FRAME_EVENT['stdout']


def test_decision_is_cached_and_consistent_across_calls(gate):
    _write_partial(gate, FRAME_EVENT['uuid'], {'event': 'runner_on_ok'})
    first = gate.public_event(dict(FRAME_EVENT))
    # the partial file is consumed on first decision...
    assert not glob.glob(os.path.join(gate.partial_dir, '*partial*'))
    # ...but later calls still return the same positive verdict
    second = gate.merge_and_redact(dict(FRAME_EVENT))
    assert first['uuid'] == second['uuid']
    assert 'redacted' not in second


def test_unclosed_event_is_redacted_even_when_allowed(gate):
    _write_partial(gate, FRAME_EVENT['uuid'], {'event': 'runner_on_ok'})
    gate.mark_unclosed(FRAME_EVENT['uuid'])
    assert gate.public_event(dict(FRAME_EVENT))['redacted'] is True


def test_outlets_receive_independent_copies(gate):
    _write_partial(gate, FRAME_EVENT['uuid'],
                   {'event': 'runner_on_ok', 'event_data': {'nested': {'x': 1}}})
    first = gate.merge_and_redact(dict(FRAME_EVENT))
    first['event_data'] = {'tampered': True}
    second = gate.merge_and_redact(dict(FRAME_EVENT))
    assert second.get('event_data') == {'nested': {'x': 1}}


def test_partial_file_removed_after_consumption(gate):
    _write_partial(gate, FRAME_EVENT['uuid'], {'event': 'runner_on_ok'})
    gate.is_public(FRAME_EVENT['uuid'])
    assert not os.path.exists(os.path.join(gate.partial_dir, f"{FRAME_EVENT['uuid']}-partial.json"))


def test_partial_file_kept_when_remove_partials_disabled(tmp_path):
    gate = PublicEventGate(('runner_on_ok',), str(tmp_path), remove_partials=False)
    _write_partial(gate, FRAME_EVENT['uuid'], {'event': 'runner_on_ok'})
    gate.is_public(FRAME_EVENT['uuid'])
    assert os.path.exists(os.path.join(gate.partial_dir, f"{FRAME_EVENT['uuid']}-partial.json"))


def test_cleanup_removes_private_dir(gate):
    path = gate.private_data_dir
    gate.cleanup()
    assert not os.path.exists(path)
