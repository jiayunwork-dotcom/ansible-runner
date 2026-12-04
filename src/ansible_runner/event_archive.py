"""
Streaming access to a Runner's on-disk job event archive.

A :class:`~ansible_runner.runner.Runner` writes one formal JSON file per
archived event into ``<artifact_dir>/job_events``.  Files are written to a
``<counter>-<uuid>.json.tmp`` temporary name and atomically renamed to
``<counter>-<uuid>.json`` only after the data is fully flushed and closed,
so the presence of a formal file means the event is complete.

This module provides :class:`EventArchive`, the per-Runner coordination
point between the single worker thread that writes events and the arbitrary
number of reader threads that iterate ``Runner.events`` (directly, or via
``Runner.host_events`` / ``Runner.stats``).

Design constraints honored here:

* Every iterator keeps its own cursor (a set of delivered file names) and
  reads each event file itself, so readers started at different times,
  running in parallel, closed early or mutating the dictionaries they
  receive can never affect each other.
* Event *contents* are never accumulated in memory: each file is parsed,
  yielded and then dropped by the iterator.  Only file names/counters are
  tracked.
* Temporary (``*.tmp``) and partial (``*-partial.json``) files are never
  considered.
* When the worker thread is itself iterating the archive from inside one of
  its callbacks, the iterator takes a one-shot snapshot of the files that
  were complete when iteration started and stops immediately; otherwise the
  worker would block waiting for events it is itself responsible for
  writing.
* Terminal worker failures and archive write errors are recorded and
  surfaced as :class:`~ansible_runner.exceptions.EventArchiveError` only
  after all currently complete events have been delivered.
"""

from __future__ import annotations

import codecs
import json
import os
import re
import threading
from typing import Iterator, Optional

from .exceptions import EventArchiveError

#: Formal archived event file: ``<counter>-<uuid>.json``.
EVENT_FILE_RE = re.compile(r"^(?P<counter>[0-9]+)-(?P<uuid>.+)\.json$")

#: Fallback re-scan interval.  Waiting readers are woken immediately through
#: the condition when an event is committed or the run reaches a terminal
#: state; this timeout only covers state changes made without the archive
#: coordinator (for example files created directly by tests or user code).
POLL_INTERVAL_SECONDS = 0.05


class EventArchive:
    """
    Coordinate archival lifecycle state and stream formal event files.

    One instance exists per :class:`~ansible_runner.runner.Runner` and hence
    per job artifact directory.
    """

    def __init__(self, event_path: str) -> None:
        self.event_path = event_path
        self._condition = threading.Condition()
        self._run_thread_ident: Optional[int] = None
        # True while the Runner.run() call that owns this archive is on the
        # stack (including its callbacks).
        self._run_active = False
        # True once Runner.run() has returned or raised; stays true even if
        # the thread has not fully exited yet.
        self._run_finished = False
        # The unhandled exception that ended the run, if any.
        self._worker_error: Optional[BaseException] = None
        # The first OSError observed while writing a formal event file.
        self._write_error: Optional[OSError] = None

    # ------------------------------------------------------------------
    # Writer / Runner.run lifecycle (invoked by the Runner worker thread)
    # ------------------------------------------------------------------
    def begin_run(self) -> None:
        """Mark the start of a ``Runner.run()`` invocation."""
        with self._condition:
            self._run_thread_ident = threading.get_ident()
            self._run_active = True
            self._run_finished = False
            self._worker_error = None
            self._write_error = None
            self._condition.notify_all()

    def finish_run(self) -> None:
        """Mark a normally completed ``Runner.run()`` invocation."""
        with self._condition:
            self._run_active = False
            self._run_finished = True
            self._condition.notify_all()

    def fail_run(self, exc: BaseException) -> None:
        """Record an unhandled exception that ended ``Runner.run()``."""
        with self._condition:
            self._run_active = False
            self._run_finished = True
            if self._worker_error is None:
                self._worker_error = exc
            self._condition.notify_all()

    def record_write_error(self, exc: OSError) -> None:
        """Record an OSError raised while archiving a formal event file."""
        with self._condition:
            if self._write_error is None:
                self._write_error = exc
            self._condition.notify_all()

    def notify_event_committed(self) -> None:
        """Wake readers after a formal event file has been atomically renamed."""
        with self._condition:
            self._condition.notify_all()

    # ------------------------------------------------------------------
    # Reader support
    # ------------------------------------------------------------------
    def is_on_job_thread(self) -> bool:
        """
        Return whether the calling thread is the one currently running the job.

        An iterator started from that thread (typically from an
        ``event_handler``, plugin or ``finished_callback``) must use
        snapshot semantics rather than live tailing.
        """
        return (
            self._run_thread_ident is not None
            and threading.get_ident() == self._run_thread_ident
            and self._run_active
        )

    def list_event_files(self) -> list[tuple[int, str]]:
        """
        List formal event files as ``(counter, file_name)`` tuples.

        The result is sorted by ``counter`` and then by file name so equal
        counters (possible when separate stdout/stderr filters restart
        their counters in subprocess mode) keep a deterministic order.

        Raises :class:`EventArchiveError` if the archive directory itself
        cannot be listed.  A not-yet-created directory yields an empty list;
        readers wait for it to appear instead of failing.
        """
        try:
            names = os.listdir(self.event_path)
        except FileNotFoundError:
            return []
        except OSError as exc:
            raise EventArchiveError(
                f"Cannot list job event archive directory {self.event_path}: {exc}"
            ) from exc

        entries: list[tuple[int, str]] = []
        for name in names:
            # The atomic-write temporary suffix and the callback partial
            # handoff files are never part of the formal archive.
            if name.endswith('.tmp') or '-partial' in name:
                continue
            match = EVENT_FILE_RE.match(name)
            if match is None:
                continue
            entries.append((int(match.group('counter')), name))
        entries.sort(key=lambda entry: (entry[0], entry[1]))
        return entries

    @staticmethod
    def read_event_file(path: str) -> dict:
        """
        Read and parse one formal event file.

        Raises :class:`EventArchiveError` when the file cannot be opened or
        read, its contents are not valid JSON, or the JSON value is not an
        object.
        """
        try:
            with codecs.open(path, 'r', encoding='utf-8') as handle:
                event = json.load(handle)
        except (OSError, ValueError) as exc:
            raise EventArchiveError(f"Failed to read archived event file {path}: {exc}") from exc
        if not isinstance(event, dict):
            raise EventArchiveError(f"Archived event file {path} does not contain a JSON object")
        return event

    def wait_for_change(self, timeout: float = POLL_INTERVAL_SECONDS) -> None:
        """Wait briefly for a commit or lifecycle notification."""
        with self._condition:
            self._condition.wait(timeout=timeout)

    def terminal_failure(self) -> Optional[BaseException]:
        """
        Return the terminal archive failure, if the run has ended in error.

        This is the worker's unhandled exception (if any), otherwise the
        first recorded event-file write ``OSError``.  Returns ``None`` while
        the run is still active or when it finished successfully.
        """
        with self._condition:
            if not self._run_finished:
                return None
            if self._worker_error is not None:
                return self._worker_error
            return self._write_error

    def iter_events(self) -> Iterator[dict]:
        """
        Yield archived events in counter order from the beginning of the job.

        Each call creates an independent iterator with its own delivery
        cursor.  See the module docstring for the waiting, snapshot and
        error semantics.
        """
        # Evaluated when iteration starts (the generator body runs on the
        # first next()), so a callback that obtains the property earlier is
        # still classified correctly.
        snapshot = self.is_on_job_thread()
        seen: set[str] = set()

        while True:
            entries = self.list_event_files()
            pending = [(counter, name) for counter, name in entries if name not in seen]

            read_error: Optional[EventArchiveError] = None
            for _counter, name in pending:
                path = os.path.join(self.event_path, name)
                try:
                    event = self.read_event_file(path)
                except EventArchiveError as exc:
                    # Events with lower counters have already been delivered;
                    # stop ordered delivery and report the archive damage.
                    read_error = exc
                    break
                seen.add(name)
                yield event

            if read_error is not None:
                raise read_error

            if snapshot:
                # One-shot callback read: only the files that were complete
                # when this iterator started were listed above.
                return

            if pending:
                # A batch was delivered; re-scan immediately so files that
                # appeared while yielding are picked up without waiting.
                continue

            failure = self.terminal_failure()
            if failure is not None or self._is_finished():
                # Terminal state reached.  Re-scan once more to drain files
                # committed concurrently with the final lifecycle transition.
                entries = self.list_event_files()
                if any(name not in seen for _counter, name in entries):
                    continue
                failure = self.terminal_failure()
                if failure is not None:
                    raise EventArchiveError(
                        "Job event archive ended with an error after all complete "
                        "events were read"
                    ) from failure
                return

            # No complete events are available yet; wait for the writer or
            # for the next poll tick. The directory may not even exist yet.
            self.wait_for_change()

    def _is_finished(self) -> bool:
        with self._condition:
            return self._run_finished
