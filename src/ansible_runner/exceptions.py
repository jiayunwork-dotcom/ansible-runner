
class AnsibleRunnerException(Exception):
    """ Generic Runner Error """


class ConfigurationError(AnsibleRunnerException):
    """ Misconfiguration of Runner """


class CallbackError(AnsibleRunnerException):
    """ Exception occurred in Callback """


class EventArchiveError(AnsibleRunnerException):
    """
    The job event archive (the ``job_events`` directory of an artifact) could
    not be consumed completely.

    Readers of :attr:`ansible_runner.runner.Runner.events` raise this after
    delivering every event that was fully archived when one of the following
    happens:

    * the Runner worker thread exited because of an unhandled exception at
      any point of the run;
    * any step of writing a formal event file (temporary file creation,
      permissions change, JSON serialization or the atomic rename) raised
      an :class:`OSError`;
    * a formal event file is unreadable or does not contain valid JSON.

    Events whose ``event_handler`` returned a falsey value are intentionally
    absent from the archive and are never the cause of this error; gaps in
    ``counter`` values are expected.
    """
