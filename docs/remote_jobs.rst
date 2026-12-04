.. _remote_jobs:

Remote job execution
====================

Ansible Runner supports the concept that a job run may be requested on one host but executed on another.
This capability is primarily intended to be used by `Receptor <http://www.github.com/project-receptor/receptor>`_.

Support for this in Runner involves a three phase process.

- **Transmit**: Convert the job to a binary format that can be sent to the worker node.
- **Worker**: Actually execute the job.
- **Process**: Receive job results and process them.

The following command illustrates how the three phases work together::

  $ ansible-runner transmit ./demo -p test.yml | ansible-runner worker | ansible-runner process ./demo

In this example, the ``ansible-runner transmit`` command is given a private data directory of ``./demo`` and told to select
the ``test.yml`` playbook from it.  Instead of executing the playbook as ``ansible-runner run`` would do, the data dir
and command line parameters are converted to a compressed binary stream that is emitted as stdout.  The ``transmit``
command generally takes the same command line parameters as the ``run`` command.

The ``ansible-runner worker`` command accepts this stream, runs the playbook, and generates a new compressed binary
stream of the resulting job events and artifacts.
This command optionally accepts the ``--private-data-dir`` option.
If provided, it will extract the contents sent from ``ansible-runner transmit`` into that directory.

The ``ansible-runner process`` command accepts the result stream from the worker, and fires all the normal callbacks
and does job event processing.  In the command above, this results in printing the playbook output and saving
artifacts to the data dir.  The ``process`` command takes a data dir as a parameter, to know where to save artifacts.

Using Receptor as the remote executor
-------------------------------------

A full expansion on how Receptor works is out of the scope of this document. We can set up a basic receptor node with a simple configuration file::

  ---
  - node:
      id: primary

  - log-level:
      level: Debug

  - local-only:

  - control-service:
      service: control
      filename: ./control.sock

  - work-command:
      worktype: ansible-runner
      command: ansible-runner
      params: worker
      allowruntimeparams: true

We can then start that local receptor node::

  $ receptor --config ./receptor.yml

Now we can repeat the ``transmit``/``worker``/``process`` example above, but instead of piping the output of ``transmit`` to ``worker``, we can use the ``receptorctl`` command to send it to the receptor node we just started::

  $ ansible-runner transmit ./demo -p test.yml | receptorctl --socket ./control.sock work submit -f --node primary -p - ansible-runner | ansible-runner process ./demo


Cleanup of Resources Used by Jobs
---------------------------------

The transmit and process commands do not offer any automatic deletion of the
private data directory or artifacts, because these are how the user interacts with runner.

When running ``ansible-runner worker``, if no ``--private-data-dir`` is given,
it will extract the contents to a temporary directory which is deleted at the end of execution.
If the ``--private-data-dir`` option is given, then the directory will persist after the run finishes
unless the ``--delete`` flag is also set. In that case, the private data directory will be deleted before execution if it exists and also removed after execution.

The following command offers out-of-band cleanup ::

    $ ansible-runner worker cleanup --file-pattern=/tmp/foo_*

This would assure that old directories that fit the file glob ``/tmp/foo_*`` are deleted,
which would could be used to assure cleanup of paths created by commands like
``ansible-runner worker --private_data_dir=/tmp/foo_3``, for example.
NOTE: see the ``--grace-period`` option, which sets the time window.

This command also takes a ``--remove-images`` option to run the podman or docker ``rmi`` command.
There is otherwise no automatic cleanup of images used by a run,
even if ``container_auth_data`` is used to pull from a private container registry.
To be sure that layers are deleted as well, the ``--image-prune`` flag is necessary.

Artifact Directory Specification
--------------------------------

The ``worker`` command does not write artifacts, these are streamed instead, and
the ``process`` command is what ultimately writes the artifacts folder contents.

With the default behavior, ``ansible-runner process ./demo`` would write artifacts to ``./demo/artifacts``.
If you wish to better align with normal ansible-runner use, you can pass the
``--ident`` option to save to a subfolder, so ``ansible-runner process ./demo --ident=43``
would extract artifacts to the folder ``./demo/artifacts/43``.

Python API
----------

Python code importing Ansible Runner can make use of these facilities by setting the ``streamer`` parameter to
``ansible_runner.interface.run``.  This parameter can be set to ``transmit``, ``worker`` or ``process`` to invoke
each of the three stages.  Other parameters are as normal in the CLI.

Authenticated and replay-protected jobs
---------------------------------------

By default the transmit stream is unauthenticated and a worker will execute any well-formed stream it receives.
For deployments where the worker input comes from an untrusted transport, the transmit and worker stages can
instead opt into an authenticated protocol using a shared secret.  When **none** of the new parameters is passed,
Runner behaves exactly as before.

The new parameters are two role-specific groups:

- Transmit (the sending machine): ``job_auth_key`` and ``job_id``.
- Worker (the executing machine): ``job_auth_key`` and ``job_replay_db``.

``job_auth_key`` must be the same ``bytes`` value on both ends and at least 32 bytes long (for example
``secrets.token_bytes(32)``).  ``job_id`` is a non-empty string numbering the job, and ``job_replay_db`` is a
non-empty path to a persistent ledger file shared by the workers that may receive the same number.  Passing only
half of a group, passing the other role's parameter (for example ``job_replay_db`` to ``streamer="transmit"``),
or supplying an illegal value raises ``ValueError`` before any job starts.  Authenticated transmit cannot be
combined with ``only_transmit_kwargs=True``, because the authentication tag binds the actual directory package
that that flag would omit.

The authenticated stream begins with an HMAC-SHA256 envelope (keyed with ``job_auth_key``) that binds the job
id, the exact sender parameters and a SHA-256 digest of the exact directory package that is sent.  The stream
then contains exactly one parameters record, one directory package and the complete ``{"eof": true}`` end marker;
no extra job data may appear before the marker.  The worker reads the whole non-seekable stream (pipes and
sockets work), verifies the tag and every bound digest, and only then creates or writes ``private_data_dir``.
Any missing authentication, tag/digest mismatch, malformed framing or incomplete end marker makes the worker
return the usual ``error`` status (with an eof marker on its output stream), never invoke the job entry point and
leave ``private_data_dir`` untouched.

A job number is consumed only after the complete stream has verified.  The worker atomically appends the
verified ``job_id`` to ``job_replay_db`` (a JSON-lines ledger protected by an exclusive file lock); only after
that record is durable does it extract the directory and start the job.  The ledger makes the "same number
starts once" guarantee hold across worker restarts and across concurrent workers sharing one ledger: at most one
delivery of a given ``job_id`` can consume it.  Duplicate numbers and any failure while opening or writing the
ledger are reported as authentication failures.  A number that has been recorded is never returned to the pool -
if extracting the directory or launching the job raises afterwards, the id stays consumed and later deliveries
of the same number are rejected.

Both ends must use the same key.  A minimal in-process example with file-like buffers (in real deployments the
buffers are pipes, sockets or the Receptor work-command streams) looks like this:

Sender (the machine holding the private data directory and the key):

.. code-block:: python

    import io
    import secrets
    import ansible_runner

    key = secrets.token_bytes(32)  # share this out-of-band with the worker; both ends need the identical bytes
    job_id = "job-2026-0001"

    stream = io.BytesIO()
    transmitter = ansible_runner.run(
        streamer="transmit",
        _output=stream,
        private_data_dir="/path/to/sender/private_data_dir",
        playbook="test.yml",
        job_auth_key=key,
        job_id=job_id,
        # ...any other ansible_runner.run options, exactly as for an unauthenticated transmit...
    )
    # ``stream.getvalue()`` is the authenticated byte stream to deliver to the worker,
    # e.g. written to a socket/pipe or handed to receptorctl.

Receiver (the worker machine, with its own private data directory and the persistent ledger):

.. code-block:: python

    import io
    import ansible_runner

    worker = ansible_runner.run(
        streamer="worker",
        _input=io.BytesIO(stream_bytes),  # or sys.stdin.buffer / a socket makefile("rb")
        _output=io.BytesIO(),              # or sys.stdout.buffer / a socket makefile("wb")
        private_data_dir="/path/to/worker/private_data_dir",
        job_auth_key=key,                  # the identical 32+ byte secret
        job_replay_db="/var/lib/ansible-runner/job-replay.db",
    )

    if worker.status == "error":
        # The first output line is the {"status": "error", ...} record; no job ran and
        # private_data_dir was not modified for an authentication/replay rejection.
        ...
    else:
        # The verified parameters and directory were extracted and the job ran.
        ...

With the CLI-style pipeline the same protection is available through the Python API above; the ordinary
``ansible-runner transmit | ansible-runner worker | ansible-runner process`` pipeline remains supported unchanged
when the authentication parameters are omitted.  The worker's result stream can still be fed to
``ansible_runner.run(streamer="process", ...)`` exactly as in the unauthenticated flow.

