# pylint: disable=W0621

import base64
import json
from io import StringIO
from pprint import pprint

import pytest

from ansible_runner.utils import OutputEventFilter
from ansible_runner.public_event_gate import PublicEventGate, REDACTION_MARKER

MAX_WIDTH = 78
EXAMPLE_UUID = '890773f5-fe6d-4091-8faf-bdc8021d65dd'


def write_encoded_event_data(fileobj, data):
    b64data = base64.b64encode(json.dumps(data).encode('utf-8')).decode()
    # pattern corresponding to OutputEventFilter expectation
    fileobj.write('\x1b[K')
    for offset in range(0, len(b64data), MAX_WIDTH):
        chunk = b64data[offset:offset + MAX_WIDTH]
        escaped_chunk = f'{chunk}\x1b[{len(chunk)}D'
        fileobj.write(escaped_chunk)
    fileobj.write('\x1b[K')


@pytest.fixture
def fake_callback():
    return []


@pytest.fixture
def fake_cache():
    return {}


@pytest.fixture
def wrapped_handle(job_event_callback):
    # Preliminary creation of resources usually done in tasks.py
    return OutputEventFilter(StringIO(), job_event_callback)


@pytest.fixture
def job_event_callback(fake_callback, fake_cache):
    def method(event_data):
        print('fake callback called')
        if 'uuid' in event_data:
            cache_event = fake_cache.get(f":1:ev-{event_data['uuid']}", None)
            if cache_event is not None:
                event_data.update(cache_event)
        fake_callback.append(event_data)
    return method


def test_event_recomb(fake_callback, fake_cache, wrapped_handle):
    # Pretend that this is done by the Ansible callback module
    fake_cache[f':1:ev-{EXAMPLE_UUID}'] = {'event': 'foo'}
    write_encoded_event_data(wrapped_handle, {
        'uuid': EXAMPLE_UUID
    })
    wrapped_handle.write('\r\nTASK [Gathering Facts] *********************************************************\n')
    wrapped_handle.write('\u001b[0;33mchanged: [localhost]\u001b[0m\n')
    write_encoded_event_data(wrapped_handle, {})
    # stop pretending

    assert len(fake_callback) == 1
    recomb_data = fake_callback[0]
    assert 'event' in recomb_data
    assert recomb_data['event'] == 'foo'


def test_separate_verbose_events(fake_callback, wrapped_handle):
    # Pretend that this is done by the Ansible callback module
    wrapped_handle.write('Using /etc/ansible/ansible.cfg as config file\n')
    wrapped_handle.write('SSH password: \n')
    write_encoded_event_data(wrapped_handle, {  # associated with _next_ event
        'uuid': EXAMPLE_UUID
    })
    # stop pretending

    assert len(fake_callback) == 2
    for event_data in fake_callback:
        assert 'event' in event_data
        assert event_data['event'] == 'verbose'


def test_large_data_payload(fake_callback, fake_cache, wrapped_handle):
    # Pretend that this is done by the Ansible callback module
    fake_cache[f':1:ev-{EXAMPLE_UUID}'] = {'event': 'foo'}
    event_data_to_encode = {
        'uuid': EXAMPLE_UUID,
        'host': 'localhost',
        'role': 'some_path_to_role'
    }
    assert len(json.dumps(event_data_to_encode)) > MAX_WIDTH
    write_encoded_event_data(wrapped_handle, event_data_to_encode)
    wrapped_handle.write('\r\nTASK [Gathering Facts] *********************************************************\n')
    wrapped_handle.write('\u001b[0;33mchanged: [localhost]\u001b[0m\n')
    write_encoded_event_data(wrapped_handle, {})
    # stop pretending

    assert len(fake_callback) == 1
    recomb_data = fake_callback[0]
    assert 'role' in recomb_data
    assert recomb_data['role'] == 'some_path_to_role'
    assert 'event' in recomb_data
    assert recomb_data['event'] == 'foo'


def test_event_lazy_parsing(fake_callback, fake_cache, wrapped_handle):
    # Pretend that this is done by the Ansible callback module
    fake_cache[f':1:ev-{EXAMPLE_UUID}'] = {'event': 'foo'}
    buff = StringIO()
    event_data_to_encode = {
        'uuid': EXAMPLE_UUID,
        'host': 'localhost',
        'role': 'some_path_to_role'
    }
    write_encoded_event_data(buff, event_data_to_encode)

    # write the data to the event filter in chunks to test lazy event matching
    buff.seek(0)
    start_token_chunk = buff.read(1)  # \x1b
    start_token_remainder = buff.read(2)  # [K
    body = buff.read(15)  # next 15 bytes of base64 data
    remainder = buff.read()  # the remainder
    for chunk in (start_token_chunk, start_token_remainder, body, remainder):
        wrapped_handle.write(chunk)

    wrapped_handle.write('\r\nTASK [Gathering Facts] *********************************************************\n')
    wrapped_handle.write('\u001b[0;33mchanged: [localhost]\u001b[0m\n')
    write_encoded_event_data(wrapped_handle, {})
    # stop pretending

    assert len(fake_callback) == 1
    recomb_data = fake_callback[0]
    assert 'role' in recomb_data
    assert recomb_data['role'] == 'some_path_to_role'
    assert 'event' in recomb_data
    assert recomb_data['event'] == 'foo'


@pytest.mark.timeout(1)
def test_large_stdout_blob():
    def _callback(*args, **kw):
        # pylint: disable=W0613
        pass

    f = OutputEventFilter(StringIO(), _callback)
    for _ in range(1024 * 10):
        f.write('x' * 1024)


def test_verbose_line_buffering():
    events = []

    def _callback(event_data):
        events.append(event_data)

    f = OutputEventFilter(StringIO(), _callback)
    f.write('one two\r\n\r\n')

    assert len(events) == 2
    assert events[0]['start_line'] == 0
    assert events[0]['end_line'] == 1
    assert events[0]['stdout'] == 'one two'

    assert events[1]['start_line'] == 1
    assert events[1]['end_line'] == 2
    assert events[1]['stdout'] == ''

    f.write('three')
    assert len(events) == 2
    f.write('\r\nfou')

    # three is not pushed to buffer until its line completes
    assert len(events) == 3
    assert events[2]['start_line'] == 2
    assert events[2]['end_line'] == 3
    assert events[2]['stdout'] == 'three'

    f.write('r\r')
    f.write('\nfi')

    assert events[3]['start_line'] == 3
    assert events[3]['end_line'] == 4
    assert events[3]['stdout'] == 'four'

    f.write('ve')
    f.write('\r\n')

    assert len(events) == 5
    assert events[4]['start_line'] == 4
    assert events[4]['end_line'] == 5
    assert events[4]['stdout'] == 'five'

    f.close()

    pprint(events)
    assert len(events) == 6

    assert events[5]['event'] == 'EOF'


@pytest.fixture
def gate(tmp_path):
    return PublicEventGate(('runner_on_ok',), str(tmp_path))


class RecordingHandle(StringIO):
    """StringIO that retains its text after the filter closes it."""

    def __init__(self):
        super().__init__()
        self.captured = ''

    def write(self, s):
        self.captured += s
        return super().write(s)


def _allow_event(gate, uuid, event='runner_on_ok'):
    with open(f'{gate.partial_dir}/{uuid}-partial.json', 'w') as f:
        json.dump({'event': event, 'event_data': {'detail': 'public'}}, f)


def test_redacted_frame_event_only_emits_markers(gate):
    handle = RecordingHandle()
    events = []
    f = OutputEventFilter(handle, events.append, public_event_gate=gate)
    # frame for an event whose partial details are missing -> always redacted
    write_encoded_event_data(f, {'uuid': EXAMPLE_UUID})
    f.write('secret output line one\nsecret output line two\n')
    write_encoded_event_data(f, {})
    f.close()

    text = handle.captured
    assert 'secret' not in text
    assert text == f'{REDACTION_MARKER}\n{REDACTION_MARKER}\n'
    # the frame event reached the callback carrying its original uuid; the
    # publication decision itself is applied by Runner.event_callback via the
    # gate, while the filter only ever wrote redacted text to its handle
    frame_events = [e for e in events if e.get('uuid') == EXAMPLE_UUID]
    assert len(frame_events) == 1
    assert frame_events[0]['counter'] == 1


def test_allowed_frame_event_keeps_original_text(gate):
    _allow_event(gate, EXAMPLE_UUID)
    handle = RecordingHandle()
    f = OutputEventFilter(handle, lambda e: None, public_event_gate=gate)
    write_encoded_event_data(f, {'uuid': EXAMPLE_UUID})
    f.write('visible output\n')
    write_encoded_event_data(f, {})
    f.close()
    assert handle.captured == 'visible output\n'


def test_verbose_lines_outside_frames_are_redacted(gate):
    handle = RecordingHandle()
    f = OutputEventFilter(handle, lambda e: None, public_event_gate=gate)
    f.write('a plain verbose line\n')
    f.close()
    assert handle.captured == f'{REDACTION_MARKER}\n'


def test_redaction_is_chunk_independent(gate):
    # build the encoded stream directly instead of writing to a handle
    b64 = base64.b64encode(json.dumps({'uuid': EXAMPLE_UUID}).encode()).decode()
    frame = '\x1b[K' + ''.join(
        f'{b64[o:o + MAX_WIDTH]}\x1b[{len(b64[o:o + MAX_WIDTH])}D'
        for o in range(0, len(b64), MAX_WIDTH)
    ) + '\x1b[K'
    stream = frame + 'secret line one\nsecret line two\n'

    outputs = []
    for chunk_size in (1, 3, 7, len(stream)):
        handle = RecordingHandle()
        f = OutputEventFilter(handle, lambda e: None, public_event_gate=gate)
        for i in range(0, len(stream), chunk_size):
            f.write(stream[i:i + chunk_size])
        f.close()
        outputs.append(handle.captured)
    assert outputs == [f'{REDACTION_MARKER}\n{REDACTION_MARKER}\n'] * len(outputs)


def test_json_mode_emits_redacted_json(gate):
    handle = RecordingHandle()
    f = OutputEventFilter(handle, lambda e: None, output_json=True, public_event_gate=gate)
    write_encoded_event_data(f, {'uuid': EXAMPLE_UUID})
    f.write('secret\n')
    write_encoded_event_data(f, {})
    f.close()
    payload = json.loads(handle.captured)
    assert payload['redacted'] is True
    assert set(payload) == {'uuid', 'counter', 'start_line', 'end_line', 'redacted', 'stdout'}
    assert 'secret' not in json.dumps(payload)


def test_unclosed_event_at_close_is_redacted(gate):
    handle = RecordingHandle()
    f = OutputEventFilter(handle, lambda e: None, public_event_gate=gate)
    # opening frame with no closing frame before close()
    write_encoded_event_data(f, {'uuid': EXAMPLE_UUID})
    f.write('orphan secret line\n')
    f.close()
    assert 'secret' not in handle.captured
    assert handle.captured == f'{REDACTION_MARKER}\n'


def test_no_gate_preserves_legacy_behavior():
    handle = RecordingHandle()
    f = OutputEventFilter(handle, lambda e: None)
    f.write('plain legacy line\n')
    f.close()
    assert handle.captured == 'plain legacy line\n'
