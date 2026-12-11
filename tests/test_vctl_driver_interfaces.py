"""vctl driver interface install / remove (also vdrv): the command does the work, through the control service on
modular and with pip on Monolithic (platform-driver #89)."""
import argparse
import sys
import types

import pytest

from volttron.plugins.vctl.driver import parser


class Conn:
    """A control connection that records each call with the peer it was addressed to."""

    def __init__(self):
        self.peer = parser.PEER
        self.calls = []

    def call(self, method, *args, **kwargs):
        self.calls.append((self.peer, method, args, kwargs))
        return None


@pytest.fixture
def conn(monkeypatch):
    c = Conn()
    monkeypatch.setattr(parser, 'connection', lambda opts=None: c)
    return c


@pytest.fixture
def install_lib(monkeypatch):
    """vctl's install_lib_vctl, without importing volttron.client.commands (which patches gevent on import)."""
    seen = []

    def install_lib_vctl(opts):
        seen.append((opts.connection.peer, opts.install_path, opts.force, opts.pre_release))
        if opts.install_path == 'volttron-lib-broken-driver':
            raise ValueError('Library was not installed properly.')

    commands = types.ModuleType('volttron.client.commands')
    install_parser = types.ModuleType('volttron.client.commands.install_parser')
    install_parser.install_lib_vctl = install_lib_vctl
    monkeypatch.setitem(sys.modules, 'volttron.client.commands', commands)
    monkeypatch.setitem(sys.modules, 'volttron.client.commands.install_parser', install_parser)
    return seen


def run(func, options):
    """A command run as vctl and vdrv run it: its exit status."""
    return parser._command(func)(options)


def opts(name, force=False, pre_release=False):
    return argparse.Namespace(name=name, force=force, pre_release=pre_release, connection=None)


def test_short_and_full_names():
    assert parser.interface_package('modbus') == 'volttron-lib-modbus-driver'
    assert parser.interface_package('volttron-lib-bacnet-driver') == 'volttron-lib-bacnet-driver'


def test_sources(tmp_path):
    poetry = tmp_path / 'poetry'; poetry.mkdir()
    (poetry / 'pyproject.toml').write_text('[tool.poetry]\nname = "volttron-lib-x-driver"\n')
    pep621 = tmp_path / 'pep621'; pep621.mkdir()
    (pep621 / 'pyproject.toml').write_text('[project]\nname = "volttron-lib-y-driver"\n')
    wheel = tmp_path / 'volttron_lib_z_driver-2.0.0-py3-none-any.whl'; wheel.write_bytes(b'')
    assert parser.interface_source(str(poetry)) == ('volttron-lib-x-driver', str(poetry.resolve()))
    assert parser.interface_source(str(pep621)) == ('volttron-lib-y-driver', str(pep621.resolve()))
    assert parser.interface_source(str(wheel)) == ('volttron-lib-z-driver', str(wheel.resolve()))
    assert parser.interface_source('modbus') == ('volttron-lib-modbus-driver', 'volttron-lib-modbus-driver')


def test_modular_install_goes_through_the_control_service(monkeypatch, conn, install_lib):
    monkeypatch.setattr(parser, '_modular', lambda: True)
    monkeypatch.setattr(parser, '_installed_requirements', lambda name: ['volttron-lib-base-driver>=2.0'])
    assert run(parser.driver_interface_install, opts('modbus', force=True, pre_release=True)) == 0
    assert install_lib == [(parser.CONTROL, 'volttron-lib-modbus-driver', True, True)]
    assert conn.peer == parser.PEER                            # restored for the driver commands that follow


def test_modular_install_failure_is_reported(monkeypatch, conn, install_lib, capsys):
    monkeypatch.setattr(parser, '_modular', lambda: True)
    assert run(parser.driver_interface_install, opts('broken')) == parser.FAILED
    assert 'Failed to install driver interface broken' in capsys.readouterr().err
    assert conn.peer == parser.PEER


# ------------------------------------------------------------------ only driver interfaces are installed (#93)
def _project(tmp_path, name, dependencies):
    d = tmp_path / name; d.mkdir()
    deps = "".join(f'"{dep}" = "*"\n' for dep in dependencies)
    (d / 'pyproject.toml').write_text(f'[tool.poetry]\nname = "{name}"\n\n[tool.poetry.dependencies]\n{deps}')
    return d


def _wheel(tmp_path, name, requires):
    import zipfile
    path = tmp_path / f'{name.replace("-", "_")}-1.0-py3-none-any.whl'
    with zipfile.ZipFile(path, 'w') as z:
        z.writestr(f'{name.replace("-", "_")}-1.0.dist-info/METADATA',
                   f'Metadata-Version: 2.1\nName: {name}\nVersion: 1.0\n' + ''.join(f'Requires-Dist: {r}\n' for r in requires))
    return path


def test_the_declared_requirements_of_a_directory_and_a_wheel(tmp_path):
    pep621 = tmp_path / 'pep621'; pep621.mkdir()
    (pep621 / 'pyproject.toml').write_text('[project]\nname = "volttron-lib-y-driver"\n'
                                           'dependencies = ["volttron-lib-base-driver>=2.0", "pymodbus"]\n')
    assert parser.is_interface(parser.source_requirements(str(pep621)))
    assert parser.is_interface(parser.source_requirements(str(_project(tmp_path, 'p', ['Volttron_Lib_Base_Driver']))))
    assert parser.is_interface(parser.source_requirements(str(_wheel(tmp_path, 'w', ['volttron-lib-base-driver (>=2)']))))
    assert parser.source_requirements('volttron-lib-modbus-driver') is None          # a name: only the index knows


def test_a_directory_or_wheel_that_is_not_an_interface_is_refused_before_installing(monkeypatch, conn, install_lib,
                                                                                    tmp_path, capsys):
    monkeypatch.setattr(parser, '_pip', lambda *args: pytest.fail('pip ran'))
    for modular in (True, False):
        monkeypatch.setattr(parser, '_modular', lambda: modular)
        assert run(parser.driver_interface_install, opts(str(_project(tmp_path, f'speech{modular}', ['numpy'])))) == parser.REFUSED
        assert run(parser.driver_interface_install, opts(str(_wheel(tmp_path, f'other{modular}', ['requests'])))) == parser.REFUSED
    assert install_lib == []
    assert capsys.readouterr().err.count('does not depend on volttron-lib-base-driver') == 4


def test_a_name_that_is_not_an_interface_is_removed_again_on_modular(monkeypatch, conn, install_lib, capsys):
    monkeypatch.setattr(parser, '_modular', lambda: True)
    monkeypatch.setattr(parser, '_installed_requirements', lambda name: ['numpy'])
    assert run(parser.driver_interface_install, opts('volttron-lib-speech-driver')) == parser.REFUSED
    assert conn.calls == [(parser.CONTROL, 'remove_library', ('volttron-lib-speech-driver',), {})]
    assert 'is not a driver interface' in capsys.readouterr().err and conn.peer == parser.PEER


def test_a_name_that_is_not_an_interface_is_uninstalled_before_its_dependencies_on_monolithic(monkeypatch, capsys):
    monkeypatch.setattr(parser, '_modular', lambda: False)
    monkeypatch.setattr(parser, '_installed_requirements', lambda name: ['numpy', 'scipy'])
    runs = []
    monkeypatch.setattr(parser, '_pip', lambda *args: runs.append(args))
    assert run(parser.driver_interface_install, opts('volttron-lib-speech-driver')) == parser.REFUSED
    assert runs == [('install', '--no-deps', 'volttron-lib-speech-driver'), ('uninstall', '-y', 'volttron-lib-speech-driver')]


def test_modular_remove_goes_through_the_control_service(monkeypatch, conn):
    monkeypatch.setattr(parser, '_modular', lambda: True)
    assert run(parser.driver_interface_remove, opts('modbus')) == 0
    assert conn.calls == [(parser.CONTROL, 'remove_library', ('volttron-lib-modbus-driver',), {})]
    assert conn.peer == parser.PEER


def test_monolithic_install_uses_pip_here_and_skips_what_the_platform_provides(monkeypatch):
    monkeypatch.setattr(parser, '_modular', lambda: False)
    runs = []
    monkeypatch.setattr(parser, '_pip', lambda *args: runs.append(args))
    import importlib.metadata
    monkeypatch.setattr(importlib.metadata, 'requires', lambda name: [
        'volttron-lib-base-driver>=2.0', 'volttron (>=9.0)', 'pymodbus>=3.6', 'umodbus ; extra == "testing"', 'Python_Dateutil'])
    assert run(parser.driver_interface_install, opts('modbus', pre_release=True)) == 0
    assert runs == [('install', '--no-deps', '--pre', 'volttron-lib-modbus-driver'),
                    ('install', 'pymodbus>=3.6', 'Python_Dateutil')]


def test_monolithic_remove_uses_pip(monkeypatch):
    monkeypatch.setattr(parser, '_modular', lambda: False)
    runs = []
    monkeypatch.setattr(parser, '_pip', lambda *args: runs.append(args))
    assert run(parser.driver_interface_remove, opts('volttron-lib-modbus-driver')) == 0
    assert runs == [('uninstall', '-y', 'volttron-lib-modbus-driver')]


def test_monolithic_pip_is_refused_outside_the_platforms_environment(monkeypatch, capsys):
    """A vdrv installed in an environment without VOLTTRON must not install there and report success."""
    monkeypatch.setattr(parser, '_modular', lambda: False)
    monkeypatch.setattr(parser, '_monolithic_environment', lambda: False)
    monkeypatch.setattr(parser.subprocess, 'run', lambda *a, **k: pytest.fail('pip ran outside the platform'))
    assert run(parser.driver_interface_install, opts('modbus')) == parser.REFUSED
    assert run(parser.driver_interface_remove, opts('modbus')) == parser.REFUSED
    assert "no VOLTTRON platform installed" in capsys.readouterr().err


def test_monolithic_pip_runs_on_this_interpreter_in_the_platforms_environment(monkeypatch):
    monkeypatch.setattr(parser, '_monolithic_environment', lambda: True)
    runs = []
    monkeypatch.setattr(parser.subprocess, 'run', lambda cmd, **k: runs.append(cmd))
    parser._pip('uninstall', '-y', 'volttron-lib-modbus-driver')
    assert runs == [[sys.executable, '-m', 'pip', 'uninstall', '-y', 'volttron-lib-modbus-driver']]


def test_the_agent_no_longer_installs_interfaces():
    from platform_driver.agent import PlatformDriverAgent
    assert not hasattr(PlatformDriverAgent, 'add_interface') and not hasattr(PlatformDriverAgent, 'remove_interface')
    assert hasattr(PlatformDriverAgent, 'list_interfaces')


def test_list_interfaces_finds_interfaces_installed_since_start_up(monkeypatch):
    """The agent refreshes before listing, so an interface installed while it runs is listed (base-driver #39)."""
    from platform_driver import agent
    calls = []
    monkeypatch.setattr(agent, 'refresh_interfaces', lambda: calls.append(True) or [])
    assert isinstance(agent.PlatformDriverAgent.list_interfaces(None), list)
    assert calls == [True]
