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
"""
Public-event redaction support.

When a job is started with a ``public_event_types`` allowlist, only the job
events whose ``event`` name appears in that list may be exposed through the
public outputs (console, the ``stdout``/``stderr`` artifact files, event
callbacks, plugins and the ``job_events`` directory consumed by
``Runner.events``).

The :class:`PublicEventGate` is the single place that decides whether a given
event may be published.  Every public outlet receives a fresh copy of the
event from the gate, so a user callback mutating (or dropping) an event can
never affect the other outlets.

The Ansible stdout callback plugin writes its per-event "partial" handoff data
to the directory pointed at by ``AWX_ISOLATED_DATA_DIR``.  When redaction is
active that directory is created *outside* of the public artifact directory so
that unapproved event details never land in a public location.
"""

from __future__ import annotations

import codecs
import copy
import datetime
import json
import logging
import os
import shutil
import stat
import tempfile

logger = logging.getLogger('ansible-runner')

#: Marker emitted in place of every redacted output line.
REDACTION_MARKER = '[redacted]'


def validate_public_event_types(public_event_types, runner_mode, process_isolation, streamer=None):
    """
    Validate a ``public_event_types`` value against the job configuration.

    A non-empty allowlist is only supported for local (non-isolated) jobs
    driven through ``pexpect``.  Validation happens before the job starts and
    failures raise :class:`ValueError`.

    :param public_event_types: The raw value supplied by the caller; ``None``
        means redaction is disabled and the job behaves exactly as before.
    :param str runner_mode: The configured runner mode (``pexpect`` or
        ``subprocess``).
    :param bool process_isolation: Whether process isolation is enabled.
    :param str streamer: The streaming mode (``transmit``/``worker``/
        ``process``) if any, else ``None``.
    :returns: ``None`` when redaction is disabled, otherwise a tuple of the
        allowed event names.
    :rtype: tuple[str, ...] | None
    """
    if public_event_types is None:
        return None

    if not isinstance(public_event_types, list) or not all(
        isinstance(event_type, str) and event_type for event_type in public_event_types
    ):
        raise ValueError(
            'public_event_types must be a list of non-empty strings, or None to disable redaction'
        )

    if streamer:
        raise ValueError(
            'public_event_types is only supported for local pexpect jobs; '
            f'it cannot be combined with streamer={streamer!r}'
        )
    if runner_mode != 'pexpect':
        raise ValueError(
            'public_event_types is only supported for jobs running with runner_mode="pexpect"; '
            f'got runner_mode={runner_mode!r}'
        )
    if process_isolation:
        raise ValueError(
            'public_event_types is only supported for jobs without process isolation'
        )

    return tuple(public_event_types)


def redacted_stdout(stdout):
    """
    Return the public placeholder text for a redacted chunk of output.

    Every line of the original output is replaced by
    :data:`REDACTION_MARKER`; a trailing line without a newline counts as a
    line as well.  Empty output produces an empty string.
    """
    line_count = len(stdout.splitlines())
    if not line_count:
        return ''
    return '\n'.join([REDACTION_MARKER] * line_count)


class PublicEventGate:
    """
    Coordinates redaction for every outlet of a single :class:`Runner` run.

    One gate instance is created per job, so parallel jobs each keep their own
    allowlist and decision cache.

    :param tuple[str, ...] public_event_types: The allowed event names.
    :param str artifact_dir: The public artifact directory of the job.
    :param bool remove_partials: Whether partial handoff files are deleted
        once their event has been closed.
    """

    def __init__(self, public_event_types, artifact_dir, remove_partials=True):
        self.public_event_types = tuple(public_event_types)
        self.artifact_dir = artifact_dir
        self.remove_partials = remove_partials
        # uuid -> decision mapping, cached so every chunk of a multi-chunk
        # event (and every public outlet) sees the same verdict.  The value is
        # a tuple of (allowed, partial_event_data); the partial data loaded
        # from the job-private handoff directory is kept here because the
        # handoff file itself is deleted on first read.
        self._decisions = {}
        # Directory used for the job-private handoff data.  It deliberately
        # lives outside of the public artifact directory.
        self.private_data_dir = tempfile.mkdtemp(prefix='ansible-runner-events-')
        os.chmod(self.private_data_dir, stat.S_IRWXU)
        self.partial_dir = os.path.join(self.private_data_dir, 'job_events')
        os.mkdir(self.partial_dir, stat.S_IRWXU)

    def cleanup(self):
        """Remove the job-private handoff directory."""
        shutil.rmtree(self.private_data_dir, ignore_errors=True)

    def _partial_filename(self, event_uuid):
        return os.path.join(self.partial_dir, f'{event_uuid}-partial.json')

    def _load_partial(self, event_uuid):
        """
        Load and (optionally) remove the partial handoff data for an event.

        Returns ``None`` when the partial data is missing or unreadable, in
        which case the event cannot be proven complete and is redacted.
        """
        partial_filename = self._partial_filename(event_uuid)
        try:
            with codecs.open(partial_filename, 'r', encoding='utf-8') as read_file:
                partial_event_data = json.load(read_file)
        except (IOError, ValueError) as exc:
            logger.debug(
                'Public event gate could not read partial data for %s: %s', event_uuid, exc
            )
            return None
        if not isinstance(partial_event_data, dict):
            logger.debug('Partial data for %s is not a JSON object, redacting', event_uuid)
            return None
        if self.remove_partials:
            try:
                os.remove(partial_filename)
            except OSError as exc:
                logger.debug('Could not remove partial data for %s: %s', event_uuid, exc)
        return partial_event_data

    def _decision(self, event_uuid):
        """
        Resolve and cache the (allowed, partial_event_data) verdict for an
        event.  Missing or corrupted partial data yields a negative verdict.
        """
        cached = self._decisions.get(event_uuid)
        if cached is not None:
            return cached
        partial_event_data = self._load_partial(event_uuid)
        if partial_event_data is None:
            decision = (False, None)
        else:
            decision = (partial_event_data.get('event') in self.public_event_types,
                        partial_event_data)
        self._decisions[event_uuid] = decision
        return decision

    def mark_unclosed(self, event_uuid):
        """
        Record that an event never received its closing frame.

        Unclosed events are always redacted, regardless of what their partial
        details would have allowed.
        """
        if event_uuid is not None:
            self._decisions[event_uuid] = (False, None)

    def is_public(self, event_uuid):
        """
        Return whether the event identified by ``event_uuid`` is publishable.

        The verdict is cached per uuid.  Missing, corrupted or frameless
        events are never public, nor are events marked unclosed via
        :meth:`mark_unclosed` because they never received a closing frame.
        """
        if event_uuid is None:
            return False
        allowed, _ = self._decision(event_uuid)
        return allowed

    def _redacted_event(self, event_data):
        redacted = {
            'uuid': event_data['uuid'],
            'counter': event_data['counter'],
            'start_line': event_data['start_line'],
            'end_line': event_data['end_line'],
            'redacted': True,
            'stdout': redacted_stdout(event_data.get('stdout', '')),
        }
        return redacted

    def public_event(self, event_data):
        """
        Return an independent, publication-safe copy of an event.

        Approved events keep their full merged payload; everything else is
        reduced to ``uuid``, ``counter``, ``start_line``, ``end_line``,
        ``redacted=True`` and a placeholder ``stdout``.
        """
        if self.is_public(event_data.get('uuid')):
            return copy.deepcopy(event_data)
        return self._redacted_event(event_data)

    def merge_and_redact(self, event_data):
        """
        Merge the private partial details into a closed frame event and apply
        the publication decision.

        Returns a fresh dict that is safe to hand to any public outlet.  The
        job-private merged event is never returned from this method.
        """
        event_uuid = event_data.get('uuid')
        if self.is_public(event_uuid):
            _, partial_event_data = self._decision(event_uuid)
            merged = copy.deepcopy(event_data)
            if partial_event_data:
                merged.update(partial_event_data)
            if 'created' not in merged:
                merged['created'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            return copy.deepcopy(merged)
        return self._redacted_event(event_data)
