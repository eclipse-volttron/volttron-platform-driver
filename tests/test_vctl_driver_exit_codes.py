"""vctl driver and vdrv exit statuses, as vctl's own commands use them: 0 success, 10 refused here, 20 the driver or
platform reported a failure."""
import argparse
from types import SimpleNamespace

import pytest

from volttron.plugins.vctl.driver import parser


class RemoteError(Exception):              # matched by name, as both lines' RemoteError are
    def __init__(self, message):
        super().__init__(message)
        self.message = message


class FakeDriver:
    def __init__(self, results=None, running=True, raises=None):
        self.results, self.raises = results or {}, raises
        peers = [parser.PEER] if running else ['platform.control']
        self.server = SimpleNamespace(vip=SimpleNamespace(peerlist=lambda: SimpleNamespace(get=lambda timeout: peers)))
        self.calls = []

    def call(self, method, *args, **kwargs):
        self.calls.append(method)
        if self.raises:
            raise self.raises
        return self.results.get(method)


@pytest.fixture
def driver(monkeypatch):
    def install(**kw):
        fake = FakeDriver(**kw)
        monkeypatch.setattr(parser, 'connection', lambda opts=None: fake)
        return fake
    return install


def vdrv(*args):
    return parser.main(['driver', *args])


def test_success_is_0_and_the_result_is_printed(driver, capsys):
    driver(results={'get': [{'campus/b/dev/p': 1}, {}]})
    assert vdrv('get', 'campus/b/dev/p') == 0
    assert "{'campus/b/dev/p': 1}" in capsys.readouterr().out


def test_point_errors_from_get_set_and_revert_are_20(driver, capsys):
    driver(results={'get': [{}, {'campus/b/dev/p': 'timeout'}], 'set': [{}, {'p': 'refused'}],
                    'revert': {'campus/b/dev/p': 'read only'}})
    assert vdrv('get', 'campus/b/dev/p') == parser.FAILED
    assert vdrv('set', 'campus/b/dev/p', '1') == parser.FAILED
    assert vdrv('revert', 'campus/b/dev/p') == parser.FAILED
    captured = capsys.readouterr()
    assert "'timeout'" in captured.out and captured.err.count('the driver reported errors') == 3


def test_an_empty_revert_and_start_stop_are_0(driver):
    driver(results={'revert': {}})
    assert vdrv('revert', 'campus') == 0 and vdrv('start', 'campus') == 0 and vdrv('stop', 'campus') == 0


def test_a_node_the_driver_could_not_add_or_remove_is_20(driver):
    driver(results={'add_node': False, 'remove_node': False})
    assert vdrv('node', 'add', 'campus/b/new', '-c', '{"driver_type": "fake"}') == parser.FAILED
    assert vdrv('node', 'remove', 'campus/b/new') == parser.FAILED


def test_the_driver_not_running_is_10(driver, capsys):
    driver(running=False)
    assert vdrv('get', 'campus') == parser.REFUSED
    assert 'driver get: error: Platform Driver Agent must be running' in capsys.readouterr().err


def test_the_platform_not_running_is_10(monkeypatch, capsys):
    def no_credentials(opts=None):
        raise parser.CommandError('no control credentials. Is the platform running', parser.REFUSED)
    monkeypatch.setattr(parser, 'connection', no_credentials)
    assert vdrv('status', 'campus') == parser.REFUSED
    assert 'Is the platform running' in capsys.readouterr().err


def test_a_remote_error_is_20_with_its_message(driver, capsys):
    driver(raises=RemoteError('KeyError: no such equipment'))
    assert vdrv('health', 'campus') == parser.FAILED
    assert 'driver health: error: KeyError: no such equipment' in capsys.readouterr().err


def test_bad_arguments_are_10(driver, tmp_path, capsys):
    driver()
    assert vdrv('call', 'campus/b/dev', 'read', '-k', '{not json') == parser.REFUSED
    assert vdrv('node', 'add', 'campus/b/new', '-p', str(tmp_path / 'missing.json')) == parser.REFUSED
    err = capsys.readouterr().err
    assert '--kwargs is not valid JSON' in err and 'cannot read --config-path' in err


def test_other_exceptions_are_not_hidden(driver):
    driver(raises=KeyError('a bug'))
    with pytest.raises(KeyError):
        vdrv('get', 'campus')


def test_under_vctl_the_command_function_returns_the_status(driver):
    """vctl exits with what the command function returns (sys.exit(main())), so the wrapped function returns it."""
    driver(results={'get': [{}, {'p': 'timeout'}]})
    cli = argparse.ArgumentParser()
    subs = cli.add_subparsers(dest='driver_command', required=True)
    parser.build_driver_commands(subs, lambda name, **kw: subs.add_parser(name, **kw))
    opts = cli.parse_args(['get', 'campus'])
    assert opts.func(opts) == parser.FAILED
