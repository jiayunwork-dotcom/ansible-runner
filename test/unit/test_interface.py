import pytest

from ansible_runner.interface import init_runner


def test_default_callback_set(mocker):
    mocker.patch('ansible_runner.interface.signal_handler', side_effect=AttributeError('Raised intentionally'))

    with pytest.raises(AttributeError, match='Raised intentionally'):
        init_runner(ignore_logging=True)


def test_set_cancel_callback(mocker):
    mock_runner = mocker.patch('ansible_runner.interface.Runner', side_effect=AttributeError('Raised intentionally'))
    mock_runner_config = mocker.patch('ansible_runner.interface.RunnerConfig')
    mock_runner_config.prepare.return_value = None

    def custom_cancel_callback():
        return 'custom'

    with pytest.raises(AttributeError, match='Raised intentionally'):
        init_runner(ignore_logging=True, cancel_callback=custom_cancel_callback)

    assert mock_runner.call_args.kwargs['cancel_callback'] is custom_cancel_callback


@pytest.mark.parametrize('public_event_types', [
    'runner_on_ok',
    ('runner_on_ok',),
    {'runner_on_ok': True},
    ['runner_on_ok', ''],
    [1, 2],
])
def test_public_event_types_invalid_shape(public_event_types):
    with pytest.raises(ValueError):
        init_runner(ignore_logging=True, public_event_types=public_event_types)


def test_public_event_types_rejects_subprocess():
    with pytest.raises(ValueError):
        init_runner(ignore_logging=True,
                    public_event_types=['playbook_on_stats'],
                    runner_mode='subprocess')


def test_public_event_types_rejects_process_isolation():
    with pytest.raises(ValueError):
        init_runner(ignore_logging=True,
                    public_event_types=['playbook_on_stats'],
                    process_isolation=True)


def test_public_event_types_rejects_streamer(tmp_path):
    with pytest.raises(ValueError):
        init_runner(ignore_logging=True,
                    private_data_dir=str(tmp_path),
                    public_event_types=['playbook_on_stats'],
                    streamer='worker')


def test_public_event_types_none_is_accepted(mocker):
    mock_runner = mocker.patch('ansible_runner.interface.Runner', side_effect=AttributeError('Raised intentionally'))
    mock_config = mocker.patch('ansible_runner.interface.RunnerConfig')
    mock_config.return_value.runner_mode = 'pexpect'
    mock_config.return_value.process_isolation = False
    with pytest.raises(AttributeError, match='Raised intentionally'):
        init_runner(ignore_logging=True, public_event_types=None)
    assert mock_runner.call_args.kwargs['public_event_types'] is None


def test_public_event_types_empty_list_is_accepted_and_passed(mocker):
    mock_runner = mocker.patch('ansible_runner.interface.Runner', side_effect=AttributeError('Raised intentionally'))
    mock_config = mocker.patch('ansible_runner.interface.RunnerConfig')
    mock_config.return_value.runner_mode = 'pexpect'
    mock_config.return_value.process_isolation = False
    with pytest.raises(AttributeError, match='Raised intentionally'):
        init_runner(ignore_logging=True, runner_mode='pexpect', public_event_types=[])
    assert mock_runner.call_args.kwargs['public_event_types'] == []


def test_public_event_types_revalidated_after_settings_enable_isolation(mocker):
    # process_isolation can be toggled on through env/settings during prepare()
    mock_config = mocker.patch('ansible_runner.interface.RunnerConfig')
    mock_config.return_value.runner_mode = 'pexpect'
    mock_config.return_value.process_isolation = True
    with pytest.raises(ValueError):
        init_runner(ignore_logging=True, public_event_types=['playbook_on_stats'])
