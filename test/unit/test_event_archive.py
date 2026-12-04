# -*- coding: utf-8 -*-
"""
Tests for the streaming job-event archive reader used by ``Runner.events``.

These tests cover the asynchronous reading contract:

* an iterator started immediately after ``run_async`` /
  ``run_command_async`` returns waits through preparation and never ends
  before the job's archive is complete;
* events are delivered in counter order as formal files are published;
* cancel, timeout and non-zero exit drain the final batch;
* every iterator has an independent cursor (parallel readers, late
  starters, early close and caller mutation are isolated);
* ``event_handler`` returning falsey simply omits the event (counter gaps
  are allowed);
* worker crashes, archive write ``OSError``, unreadable/corrupt formal
  files surface ``EventArchiveError`` only after complete events;
* callbacks iterating ``Runner.events`` get a one-shot snapshot so the
  worker cannot wait for itself;
* ``host_events`` / ``stats`` and the ``public_event_types`` redaction
  still work through the same reader;
* temporary and partial files are never read.
"""

# pylint: disable=W0621,W0212

import json
import os
import queue
import stat
import sys
import threading
import time
import uuid
from pathlib import Path

import pexpect
import pytest

from ansible_runner import Runner, run_async, run_command_async
from ansible_runner.config.runner import RunnerConfig
from ansible_runner.exceptions import EventArchiveError


def slow_print_code(count, delay):
    """Python source that prints ``count`` numbered lines with ``delay`` gaps."""
    return (
        "import time\n"
        f"for i in range({count}):\n"
        "    print(f'archive-line-{i}', flush=True)\n"
        f"    time.sleep({delay!r})\n"
    )


def wait_until(predicate, timeout=15.0, interval=0.02):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def write_event_file(events_dir, counter, event, uuid_value=None):
    events_dir = Path(events_dir)
    events_dir.mkdir(parents=True, exist_ok=True)
    uuid_value = uuid_value or str(uuid.uuid4())
    path = events_dir / f"{counter}-{uuid_value}.json"
    payload = {"counter": counter, "uuid": uuid_value}
    payload.update(event)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


class ReaderOutcome:
    """Collects a ``Runner.events`` iteration from a helper thread."""

    def __init__(self):
        self.events = []
        self.error = None
        self.thread = None

    def start(self, runner):
        self.thread = threading.Thread(target=self._run, args=(runner,))
        self.thread.start()
        return self

    def _run(self, runner):
        try:
            for event in runner.events:
                self.events.append(event)
        except BaseException as exc:  # noqa: BLE001 - captured for assertions
            self.error = exc

    def join(self, timeout=30.0):
        self.thread.join(timeout)
        assert not self.thread.is_alive(), "event reader thread did not finish"
        return self


@pytest.fixture
def rc(tmp_path):
    rc = RunnerConfig(str(tmp_path))
    rc.suppress_ansible_output = True
    rc.expect_passwords = {
        pexpect.TIMEOUT: None,
        pexpect.EOF: None,
    }
    rc.cwd = str(tmp_path)
    rc.env = {}
    rc.job_timeout = 30
    rc.idle_timeout = 0
    rc.pexpect_timeout = 0.1
    rc.pexpect_use_poll = True
    return rc


def start_runner_thread(runner):
    # Mirror ansible_runner.interface._run_async_worker: Runner.run records the
    # terminal failure in its archive; the thread target contains the
    # exception so it does not escape as an unhandled thread exception.
    def target():
        try:
            runner.run()
        except BaseException:  # noqa: BLE001 - the archive already captured it
            pass

    thread = threading.Thread(target=target, name="test-ansible-runner")
    thread.start()
    return thread


def formal_counters(runner):
    return [counter for counter, _name in runner._event_archive.list_event_files()]


# ---------------------------------------------------------------------------
# Core regression: reading immediately after the async entry returns
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("_repeat", range(6))
@pytest.mark.timeout(60)
def test_immediate_reader_gets_every_event(rc, _repeat):
    # Repeated because the original bug was a scheduling race between the
    # reader's first status/directory check and the worker reaching
    # "running".  Starting the iterator in the main thread immediately after
    # thread start maximizes the overlap.
    rc.command = [sys.executable, "-c", slow_print_code(6, 0.05)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)

    # The reader is started before any event exists and while the worker is
    # still in its starting phase.  list() blocks until the archive is done.
    events = list(runner.events)
    worker.join(timeout=30)

    assert not worker.is_alive()
    assert runner.status == "successful"
    assert [event["counter"] for event in events] == list(range(1, 7))
    assert [event["stdout"] for event in events] == [f"archive-line-{i}" for i in range(6)]
    assert formal_counters(runner) == list(range(1, 7))


@pytest.mark.timeout(60)
def test_reader_waits_while_directory_missing_then_streams(rc):
    runner = Runner(config=rc)
    archive = runner._event_archive
    event_path = archive.event_path
    assert event_path == str(Path(rc.artifact_dir) / "job_events")

    outcome = ReaderOutcome().start(runner)
    # The directory does not exist yet; the reader must be blocked waiting,
    # not exhausted with an empty result.
    time.sleep(0.2)
    assert outcome.thread.is_alive()
    assert not outcome.events

    Path(event_path).mkdir(parents=True, exist_ok=True)
    write_event_file(event_path, 1, {"event": "verbose", "stdout": "first"})
    assert wait_until(lambda: len(outcome.events) == 1)
    write_event_file(event_path, 2, {"event": "verbose", "stdout": "second"})
    assert wait_until(lambda: len(outcome.events) == 2)

    archive.finish_run()
    outcome.join()
    assert outcome.error is None
    assert [event["counter"] for event in outcome.events] == [1, 2]


# ---------------------------------------------------------------------------
# Independent cursors / concurrency / mutation / early close
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_parallel_and_late_readers_each_read_from_beginning(rc):
    rc.command = [sys.executable, "-c", slow_print_code(8, 0.05)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)

    readers = [ReaderOutcome().start(runner) for _ in range(3)]

    # One reader closes its iterator after the first event; it must not
    # disturb the archive or the other readers.
    early_gen = runner.events
    first = next(early_gen)
    assert first["counter"] == 1
    early_gen.close()

    worker.join(timeout=30)
    assert not worker.is_alive()

    late = ReaderOutcome().start(runner)
    late.join()

    for reader in readers + [late]:
        reader.join()
        assert reader.error is None
        assert [event["counter"] for event in reader.events] == list(range(1, 9))

    # The early-closed iterator's first event came from the same archive and
    # a fresh iterator still reads everything from the start.
    assert [event["counter"] for event in list(runner.events)] == list(range(1, 9))


@pytest.mark.timeout(60)
def test_mutating_received_dicts_does_not_leak_between_readers(rc):
    rc.command = [sys.executable, "-c", slow_print_code(6, 0.05)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)

    mutating = ReaderOutcome()

    def mutate_then_collect():
        try:
            for event in runner.events:
                event["reader_marker"] = "mutated-by-reader-a"
                mutating.events.append(event)
        except BaseException as exc:  # noqa: BLE001
            mutating.error = exc

    mutating.thread = threading.Thread(target=mutate_then_collect)
    mutating.thread.start()

    independent = ReaderOutcome().start(runner)
    worker.join(timeout=30)
    mutating.join()
    independent.join()

    assert mutating.error is None and independent.error is None
    assert len(mutating.events) == 6 and len(independent.events) == 6
    assert all(event["reader_marker"] == "mutated-by-reader-a" for event in mutating.events)
    assert all("reader_marker" not in event for event in independent.events)
    # The on-disk archive is never mutated by reader dictionaries.
    for path in Path(rc.artifact_dir, "job_events").glob("[0-9]*.json"):
        assert "reader_marker" not in path.read_text(encoding="utf-8")


@pytest.mark.timeout(60)
def test_events_property_returns_independent_generators(rc):
    rc.command = [sys.executable, "-c", "print('first-line'); print('second-line')"]
    runner = Runner(config=rc)
    status, rc_value = runner.run()
    assert status == "successful" and rc_value == 0

    gen1 = runner.events
    first_from_gen1 = next(gen1)
    gen2 = runner.events
    first_from_gen2 = next(gen2)
    assert first_from_gen1["counter"] == first_from_gen2["counter"] == 1
    # Advancing one cursor does not advance the other.
    assert next(gen1)["counter"] == 2
    assert next(gen2)["counter"] == 2
    gen1.close()
    gen2.close()

    events_a = list(runner.events)
    events_b = list(runner.events)
    assert [e["counter"] for e in events_a] == [1, 2]
    assert [e["counter"] for e in events_b] == [1, 2]
    assert events_a is not events_b
    assert events_a[0] is not events_b[0]


# ---------------------------------------------------------------------------
# Live delivery while the job is still running
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_events_are_delivered_live_before_job_ends(rc):
    rc.command = [sys.executable, "-c", slow_print_code(5, 0.2)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)

    received = queue.Queue()

    def consume():
        try:
            for event in runner.events:
                received.put(event)
        except BaseException as exc:  # noqa: BLE001
            received.put(exc)

    reader = threading.Thread(target=consume)
    reader.start()

    first = received.get(timeout=15)
    assert isinstance(first, dict)
    assert first["counter"] == 1
    # The first event is archived while the worker is still producing lines.
    assert worker.is_alive()

    counters = [first["counter"]]
    while len(counters) < 5:
        item = received.get(timeout=15)
        assert isinstance(item, dict), item
        counters.append(item["counter"])
    reader.join(timeout=15)
    worker.join(timeout=30)
    assert not reader.is_alive() and not worker.is_alive()
    assert counters == [1, 2, 3, 4, 5]


# ---------------------------------------------------------------------------
# Terminal job states drain the final batch
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_cancel_drains_all_archived_events(rc):
    code = (
        "import time\n"
        "for i in range(20):\n"
        "    print(f'cancel-line-{i}', flush=True)\n"
        "    time.sleep(0.05)\n"
        "input('waiting')\n"
    )
    started = time.monotonic()
    rc.command = [sys.executable, "-c", code]
    runner = Runner(
        config=rc,
        cancel_callback=lambda: time.monotonic() - started > 0.35,
    )
    worker = start_runner_thread(runner)
    events = list(runner.events)
    worker.join(timeout=30)

    assert not worker.is_alive()
    assert runner.status == "canceled"
    assert events, "canceled job should still archive its emitted events"
    assert [e["counter"] for e in events] == formal_counters(runner)
    assert all(e["stdout"].startswith("cancel-line-") for e in events)


@pytest.mark.timeout(60)
def test_timeout_drains_all_archived_events(rc):
    rc.job_timeout = 0.5
    rc.command = [sys.executable, "-c", slow_print_code(30, 0.05)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)
    events = list(runner.events)
    worker.join(timeout=30)

    assert not worker.is_alive()
    assert runner.status == "timeout"
    assert events
    assert [e["counter"] for e in events] == formal_counters(runner)


@pytest.mark.timeout(60)
def test_nonzero_exit_drains_events(rc):
    code = (
        "print('before-failure', flush=True)\n"
        "import sys\n"
        "sys.exit(3)\n"
    )
    rc.command = [sys.executable, "-c", code]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)
    events = list(runner.events)
    worker.join(timeout=30)

    assert not worker.is_alive()
    assert runner.status == "failed"
    assert runner.rc == 3
    assert [e["stdout"] for e in events] == ["before-failure"]
    assert formal_counters(runner) == [1]


# ---------------------------------------------------------------------------
# event_handler falsey => no archive file; counter gaps are allowed
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_falsey_event_handler_leaves_counter_gaps(rc):
    rc.command = [sys.executable, "-c", slow_print_code(8, 0.03)]

    def drop_even(event):
        return event["counter"] % 2 == 1

    runner = Runner(config=rc, event_handler=drop_even)
    status, _rc = runner.run()
    assert status == "successful"

    events = list(runner.events)
    assert [event["counter"] for event in events] == [1, 3, 5, 7]
    assert formal_counters(runner) == [1, 3, 5, 7]
    # No formal files exist for the dropped (even) counters.
    archived_names = [name for _counter, name in runner._event_archive.list_event_files()]
    assert all(not name.startswith(f"{counter}-") for counter in (2, 4, 6, 8) for name in archived_names)


# ---------------------------------------------------------------------------
# Error reporting
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_worker_crash_after_drain_raises_archive_error_after_join(rc, mocker):
    runner = Runner(config=rc)
    events_dir = Path(rc.artifact_dir) / "job_events"
    write_event_file(events_dir, 1, {"event": "runner_on_start"})
    write_event_file(events_dir, 2, {"event": "runner_on_ok"})

    mocker.patch.object(runner, "_run", side_effect=RuntimeError("worker kaboom"))
    worker = start_runner_thread(runner)
    worker.join(timeout=10)
    assert not worker.is_alive()

    # Reading only after the thread exited still delivers complete events
    # first and then reports the archive failure.
    gen = runner.events
    assert next(gen)["counter"] == 1
    assert next(gen)["counter"] == 2
    with pytest.raises(EventArchiveError) as exc_info:
        next(gen)
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert "worker kaboom" in str(exc_info.value.__cause__)

    with pytest.raises(EventArchiveError):
        list(runner.events)


@pytest.mark.timeout(60)
def test_worker_exception_in_callback_drains_then_raises(rc):
    rc.command = [sys.executable, "-c", slow_print_code(6, 0.03)]

    def explode(event):
        if event.get("counter") == 3:
            raise RuntimeError("callback exploded")
        return True

    runner = Runner(config=rc, event_handler=explode)
    worker = start_runner_thread(runner)

    collected = []
    with pytest.raises(EventArchiveError) as exc_info:
        for event in runner.events:
            collected.append(event["counter"])

    worker.join(timeout=30)
    assert not worker.is_alive()
    # Every event that reached the formal archive (including a possible
    # final flush of the filter buffer during crash cleanup) was delivered
    # before the terminal archive error.
    assert collected == formal_counters(runner)
    assert {1, 2}.issubset(set(collected))
    assert isinstance(exc_info.value.__cause__, RuntimeError)
    assert "callback exploded" in str(exc_info.value.__cause__)


@pytest.mark.timeout(30)
def test_write_oserror_is_recorded_and_reported_after_drain(rc, mocker):
    runner = Runner(config=rc)
    mocker.patch("ansible_runner.runner.os.rename", side_effect=OSError("rename failed"))

    # Directly exercise the write path with a failing atomic rename.
    runner.event_callback({"uuid": "00000000-0000-4000-8000-000000000001", "counter": 7})

    assert isinstance(runner._event_archive._write_error, OSError)
    # The failed event was not archived; an earlier complete event is.
    write_event_file(Path(rc.artifact_dir) / "job_events", 1, {"event": "verbose"})
    # Mark the run terminal without resetting the recorded write failure.
    runner._event_archive.finish_run()

    events = []
    with pytest.raises(EventArchiveError) as exc_info:
        for event in runner.events:
            events.append(event)
    assert [event["counter"] for event in events] == [1]
    assert isinstance(exc_info.value.__cause__, OSError)


@pytest.mark.timeout(30)
def test_corrupt_json_file_raises_event_archive_error(rc):
    runner = Runner(config=rc)
    events_dir = Path(rc.artifact_dir) / "job_events"
    write_event_file(events_dir, 1, {"event": "verbose", "stdout": "ok"})
    bad = events_dir / f"2-{uuid.uuid4()}.json"
    bad.write_text("{this is not json", encoding="utf-8")

    gen = runner.events
    assert next(gen)["counter"] == 1
    with pytest.raises(EventArchiveError, match=bad.name):
        next(gen)


@pytest.mark.timeout(30)
def test_unreadable_event_file_raises_event_archive_error(rc):
    runner = Runner(config=rc)
    events_dir = Path(rc.artifact_dir) / "job_events"
    path = write_event_file(events_dir, 1, {"event": "verbose"})
    os.chmod(path, 0o000)
    try:
        with pytest.raises(EventArchiveError, match=path.name):
            list(runner.events)
    finally:
        os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)


@pytest.mark.timeout(30)
def test_listdir_failure_raises_event_archive_error(rc, mocker):
    runner = Runner(config=rc)
    mocker.patch("ansible_runner.event_archive.os.listdir", side_effect=PermissionError("denied"))
    with pytest.raises(EventArchiveError, match="job event archive"):
        list(runner.events)


# ---------------------------------------------------------------------------
# Non-formal files are ignored; counter ordering with equal counters
# ---------------------------------------------------------------------------


@pytest.mark.timeout(30)
def test_temp_and_partial_files_are_ignored(rc):
    runner = Runner(config=rc)
    events_dir = Path(rc.artifact_dir) / "job_events"
    events_dir.mkdir(parents=True, exist_ok=True)

    write_event_file(events_dir, 1, {"event": "verbose", "stdout": "one"},
                     uuid_value="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    write_event_file(events_dir, 2, {"event": "runner_on_ok", "host": "h1"},
                     uuid_value="bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
    write_event_file(events_dir, 2, {"event": "runner_on_failed", "host": "h2"},
                     uuid_value="cccccccc-cccc-4ccc-8ccc-cccccccccccc")

    # Partial handoff file (name happens to start with digits here).
    (events_dir / "12345678-1234-4123-8123-123456789012-partial.json").write_text(
        json.dumps({"event": "runner_on_ok"}), encoding="utf-8"
    )
    # Atomic-write temporary file.
    (events_dir / "3-dddd.json.tmp").write_text("{}", encoding="utf-8")
    # Unrelated files.
    (events_dir / "notes.txt").write_text("hello", encoding="utf-8")
    (events_dir / "random.json").write_text("{}", encoding="utf-8")

    # No Runner.run() drove this archive; mark the job terminal so the
    # reader performs its final drain instead of tailing forever.
    runner._event_archive.finish_run()

    events = list(runner.events)
    assert [event["counter"] for event in events] == [1, 2, 2]
    assert [event.get("host") for event in events if "host" in event] == ["h1", "h2"]


# ---------------------------------------------------------------------------
# Re-entrant reads from the worker's own callbacks are snapshots
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_callback_events_read_is_one_shot_snapshot(rc):
    snapshots = []
    snapshot_lock = threading.Lock()

    def event_handler(event):
        counter = event.get("counter")
        if counter in (2, 4, 6):
            # Iterating Runner.events on the worker thread must return only
            # files already committed and must not wait for the current or
            # future events (which would self-deadlock).
            snapshot = list(runner.events)
            with snapshot_lock:
                snapshots.append((counter, [item["counter"] for item in snapshot]))
            # The convenience accessors obey the same snapshot rule.
            assert runner.stats is None
            assert not list(runner.host_events("localhost"))
        return True

    rc.command = [sys.executable, "-c", slow_print_code(8, 0.05)]
    runner = Runner(config=rc, event_handler=event_handler)
    worker = start_runner_thread(runner)
    worker.join(timeout=30)

    assert not worker.is_alive(), "callback iteration deadlocked the worker"
    assert runner.status == "successful"
    assert snapshots == [
        (2, [1]),
        (4, [1, 2, 3]),
        (6, [1, 2, 3, 4, 5]),
    ]
    # The job itself archived every event.
    assert formal_counters(runner) == list(range(1, 9))


# ---------------------------------------------------------------------------
# stats / host_events through the new reader
# ---------------------------------------------------------------------------


@pytest.mark.timeout(30)
def test_stats_and_host_events_filter_archived_events(rc):
    runner = Runner(config=rc)
    events_dir = Path(rc.artifact_dir) / "job_events"

    write_event_file(
        events_dir,
        1,
        {
            "event": "runner_on_ok",
            "event_data": {"host": "localhost", "task_action": "debug"},
        },
    )
    write_event_file(
        events_dir,
        2,
        {
            "event": "runner_on_ok",
            "event_data": {"host": "other-host", "task_action": "debug"},
        },
    )
    write_event_file(
        events_dir,
        3,
        {
            "event": "playbook_on_stats",
            "event_data": {
                "ok": {"localhost": 2, "other-host": 1},
                "skipped": {"localhost": 1},
                "failures": {},
                "dark": {},
                "ignored": {},
                "rescued": {},
                "processed": {"localhost": 3},
                "changed": {"localhost": 1},
            },
        },
    )
    runner._event_archive.begin_run()
    runner._event_archive.finish_run()

    stats = runner.stats
    assert stats == {
        "skipped": {"localhost": 1},
        "ok": {"localhost": 2, "other-host": 1},
        "dark": {},
        "failures": {},
        "ignored": {},
        "rescued": {},
        "processed": {"localhost": 3},
        "changed": {"localhost": 1},
    }

    host_events = list(runner.host_events("localhost"))
    assert len(host_events) == 1
    assert host_events[0]["event_data"]["host"] == "localhost"
    assert not list(runner.host_events("nobody"))


@pytest.mark.timeout(60)
def test_stats_none_when_no_stats_event_after_async(rc):
    rc.command = [sys.executable, "-c", slow_print_code(3, 0.02)]
    runner = Runner(config=rc)
    worker = start_runner_thread(runner)
    events = list(runner.events)
    worker.join(timeout=30)
    assert len(events) == 3
    assert runner.stats is None


# ---------------------------------------------------------------------------
# public_event_types: readers consume the redacted public archive
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_public_event_types_reader_sees_redacted_archive(rc):
    rc.command = [sys.executable, "-c", "print('super_secret_archive_value', flush=True)"]
    runner = Runner(config=rc, public_event_types=[])
    worker = start_runner_thread(runner)
    events = list(runner.events)
    worker.join(timeout=30)

    assert not worker.is_alive()
    assert runner.status == "successful"
    assert events, "the echo line is archived as a verbose event even when redacted"
    for event in events:
        assert event.get("redacted") is True
        assert "super_secret_archive_value" not in json.dumps(event)
    for path in Path(rc.artifact_dir, "job_events").glob("[0-9]*.json"):
        assert "super_secret_archive_value" not in path.read_text(encoding="utf-8")


# ---------------------------------------------------------------------------
# Synchronous entry returns a Runner that reads the complete archive
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_sync_runner_reads_complete_archive(rc):
    rc.command = [sys.executable, "-c", slow_print_code(4, 0.02)]
    runner = Runner(config=rc)
    status, rc_value = runner.run()
    assert status == "successful" and rc_value == 0

    events = list(runner.events)
    assert [event["counter"] for event in events] == [1, 2, 3, 4]
    assert [event["stdout"] for event in events] == [
        f"archive-line-{i}" for i in range(4)
    ]


# ---------------------------------------------------------------------------
# Interface-level async entry points
# ---------------------------------------------------------------------------


@pytest.mark.timeout(60)
def test_run_command_async_returned_runner_streams_immediately(tmp_path):
    code = slow_print_code(5, 0.15)
    worker, runner = run_command_async(
        sys.executable,
        ["-c", code],
        private_data_dir=str(tmp_path),
    )

    outcome = ReaderOutcome().start(runner)
    # Give the reader a head start before the worker finishes.
    assert wait_until(lambda: len(outcome.events) >= 1, timeout=15)
    assert worker.is_alive()

    worker.join(timeout=30)
    outcome.join()
    assert not worker.is_alive()
    assert outcome.error is None
    assert [event["counter"] for event in outcome.events] == [1, 2, 3, 4, 5]
    assert runner.status == "successful" and runner.rc == 0
    assert formal_counters(runner) == [1, 2, 3, 4, 5]


@pytest.mark.timeout(60)
def test_run_async_returned_runner_streams_from_fake_ansible(tmp_path, monkeypatch):
    fake_bin = tmp_path / "fake-bin"
    fake_bin.mkdir()
    fake_ansible = fake_bin / "ansible"
    fake_ansible.write_text(
        "#!/bin/sh\n"
        "i=0\n"
        "while [ \"$i\" -lt 5 ]; do\n"
        "    echo \"fake-ansible-line-$i\"\n"
        "    sleep 0.1\n"
        "    i=$((i + 1))\n"
        "done\n",
        encoding="utf-8",
    )
    fake_ansible.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake_bin}{os.pathsep}{os.environ['PATH']}")

    worker, runner = run_async(
        private_data_dir=str(tmp_path),
        module="debug",
        host_pattern="localhost",
        envvars={"PATH": f"{fake_bin}{os.pathsep}{os.environ['PATH']}"},
    )

    outcome = ReaderOutcome().start(runner)
    worker.join(timeout=30)
    outcome.join()

    assert not worker.is_alive()
    assert outcome.error is None, outcome.error
    stdout_lines = [event.get("stdout", "") for event in outcome.events]
    for i in range(5):
        assert f"fake-ansible-line-{i}" in stdout_lines
    assert runner.status == "successful"
