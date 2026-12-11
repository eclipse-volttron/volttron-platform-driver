#!/usr/bin/env python
# PYTHON_ARGCOMPLETE_OK
"""Platform Driver commands: ``vctl driver <command>`` (this module is a vctl plugin) and the standalone ``vdrv``
script (``vdrv driver <command>``), both over the driver's RPC interface.

Importing this module has no side effects: vctl imports every module under ``volttron.plugins.vctl`` on every
invocation, so the connection to the platform is made only when a driver command runs. Under vctl the command reuses
vctl's own control connection with its peer switched to the driver; standalone, one is built on first use.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time
import zipfile

from contextlib import contextmanager
from pathlib import Path
from pprint import pprint

PEER = 'platform.driver'
CONTROL = 'platform.control'
# Requirements of an interface library that the platform already provides: not installed again on Monolithic.
PROVIDED = ('python', 'volttron', 'volttron-core', 'volttron-lib-base-driver')
# Every driver interface depends on the base driver: the check that something is an interface (#93).
BASE_DRIVER = 'volttron-lib-base-driver'
_log = logging.getLogger(os.path.basename(sys.argv[0]) if __name__ == "__main__" else __name__)
_standalone_connection = None


def _modular() -> bool:
    from importlib.metadata import PackageNotFoundError, distribution
    try:
        distribution('volttron-core')
        return True
    except PackageNotFoundError:
        return False


def connection(opts=None):
    """The control connection to the driver: vctl's own (``opts.connection``) when the command runs under vctl, else one
    built on first use. Raises ValueError when the platform's control credentials are absent (platform not running)."""
    global _standalone_connection
    existing = getattr(opts, 'connection', None)
    if existing is not None:
        existing.peer = PEER
        return existing
    if _standalone_connection is None:
        if _modular():
            from volttron.client.commands.connection import ControlConnection
            from volttron.utils import ClientContext as cc
            _standalone_connection = ControlConnection(cc.get_address(), peer=PEER)
        else:                                                   # classic platform
            from volttron.platform import get_address
            from volttron.platform.control.control_connection import ControlConnection
            _standalone_connection = ControlConnection(get_address(), peer=PEER)
    return _standalone_connection


def _parse_json_config(stream):
    if _modular():
        from volttron.utils import parse_json_config
    else:
        from volttron.platform.agent.utils import parse_json_config
    return parse_json_config(stream)


def _require_driver(opts):
    conn = connection(opts)
    if PEER not in conn.server.vip.peerlist().get(timeout=10):
        sys.exit('Platform Driver Agent must be running to use driver subcommands.')    # message to stderr, exit status 1
    return conn


# ---------------------------------------------------------------- the commands (each returns the RPC result)
def driver_get(opts):
    return _require_driver(opts).call('get', topic=opts.topic, regex=opts.regex)


def _typed(text: str):
    """The value a command-line argument denotes: JSON when it parses (``1``, ``2.5``, ``true``, ``null``, ``[1, 2]``,
    ``{"a": 1}``, ``"quoted"``), otherwise the text itself. ``--map-points`` needs the object form."""
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return text


def driver_set(opts):
    return _require_driver(opts).call('set', value=_typed(opts.value), topic=opts.topic, regex=opts.regex,
                                      confirm_values=opts.confirm_values, map_points=opts.map_points)


def driver_last(opts):
    return _require_driver(opts).call('last', topic=opts.topic, regex=opts.regex, value=opts.value, updated=opts.updated)


def driver_revert(opts):
    return _require_driver(opts).call('revert', topic=opts.topic, regex=opts.regex)


def driver_start(opts):
    return _require_driver(opts).call('start', topic=opts.topic, regex=opts.regex)


def driver_stop(opts):
    return _require_driver(opts).call('stop', topic=opts.topic, regex=opts.regex)


def driver_enable(opts):
    return _require_driver(opts).call('enable', topic=opts.topic, regex=opts.regex)


def driver_disable(opts):
    return _require_driver(opts).call('disable', topic=opts.topic, regex=opts.regex)


def driver_status(opts):
    return _require_driver(opts).call('status', topic=opts.topic, regex=opts.regex)


def driver_health(opts):
    report = _require_driver(opts).call('health', topic=opts.topic, regex=opts.regex)
    if getattr(opts, 'json', False) or not isinstance(report, dict):
        return report
    return _HealthText(report)


class _HealthText:
    """A health report rendered for reading; pprint and print both show the text."""
    SHOWN_ERRORS = 3

    def __init__(self, report: dict):
        self.report = report

    def __repr__(self):
        return '\n'.join(line for topic, record in self.report.items() for line in self._remote(topic, record))

    __str__ = __repr__

    @classmethod
    def _remote(cls, topic: str, record: dict):
        if not isinstance(record, dict):
            yield f'{topic}: {record}'
            return
        yield f"{topic}  remote {record.get('remote', '?')}"
        yield (f"  status {record.get('status')}   polls {record.get('polls', 0)} (failures {record.get('poll_failures', 0)},"
               f" consecutive {record.get('consecutive_failures', 0)})   writes {record.get('writes', 0)}"
               f" (failures {record.get('write_failures', 0)})")
        duration = record.get('last_poll_duration')
        yield (f"  last success {record.get('last_success') or '-'}   last failure {record.get('last_failure') or '-'}"
               + (f"   last poll {duration:.3f} s" if isinstance(duration, (int, float)) else ''))
        if record.get('last_error'):
            yield f"  last error: {cls._short(record['last_error'], 160)}"
        if record.get('last_write_error'):
            yield f"  last write error: {cls._short(record['last_write_error'], 160)}"
        errors = record.get('point_errors') or {}
        if errors:
            shown = [f"{t.rsplit('/', 1)[-1]}: {cls._short(m, 70)}" for t, m in list(errors.items())[:cls.SHOWN_ERRORS]]
            more = f', +{len(errors) - cls.SHOWN_ERRORS} more' if len(errors) > cls.SHOWN_ERRORS else ''
            yield f"  point errors ({len(errors)}): {'; '.join(shown)}{more}"
        for event in record.get('events') or []:
            yield f"  event {event.get('time')}  {event.get('event')}"
        protocol = record.get('protocol')
        if isinstance(protocol, dict):
            yield from cls._protocol(protocol)
        elif protocol is not None:
            yield f'  protocol: {protocol}'
        devices = record.get('devices') or []
        if len(devices) > 1 or devices != [topic]:
            yield f"  devices: {', '.join(devices)}"

    @classmethod
    def _protocol(cls, protocol: dict):
        scalars = cls._scalars(protocol)
        if scalars:
            yield '  protocol: ' + ', '.join(f'{k} {v}' for k, v in scalars.items())
        for key, value in protocol.items():
            if isinstance(value, dict) and (scalars := cls._scalars(value)):
                yield f'  {key}: ' + ', '.join(f'{k} {cls._short(v, 60)}' for k, v in scalars.items())
            elif isinstance(value, list) and value:
                yield f'  {key}: {value}'

    @classmethod
    def _scalars(cls, record: dict) -> dict:
        """The record's scalar entries worth a line: no empty values; epoch times rendered as UTC timestamps."""
        shown = {}
        for key, value in record.items():
            if isinstance(value, (dict, list)) or value in (None, '', {}, []):
                continue
            if isinstance(value, float) and key.startswith('last_') and value > 1e9:
                value = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(value))
            shown[key] = value
        return shown

    @staticmethod
    def _short(text, width: int) -> str:
        text = ' '.join(str(text).split())
        return text if len(text) <= width else text[:width - 3] + '...'


def driver_call(opts):
    kwargs = _parse_json_config(opts.kwargs) if opts.kwargs else {}
    return _require_driver(opts).call('call', opts.method, topic=opts.topic, regex=opts.regex, **kwargs)


def driver_node_add(opts):
    if not opts.config and opts.config_path:
        with open(opts.config_path) as f:
            config = _parse_json_config(f)
    else:
        config = opts.config
    return _require_driver(opts).call('add_node', node_topic=opts.node_topic, config=config, update_schedule=opts.update_schedule)


def driver_node_remove(opts):
    return _require_driver(opts).call('remove_node', topic=opts.topic)


def interface_package(name: str) -> str:
    """The distribution of a driver interface given by short name (``modbus`` is ``volttron-lib-modbus-driver``) or by
    its full distribution name."""
    return name if name.startswith('volttron-lib-') and name.endswith('-driver') else f'volttron-lib-{name}-driver'


def interface_source(name: str) -> tuple[str, str]:
    """``(distribution, what to install)`` for a project directory, a wheel, or a short or full distribution name."""
    path = Path(name)
    if path.is_dir():
        try:
            import tomllib
        except ImportError:                                     # Python 3.10
            import tomli as tomllib
        project = tomllib.loads((path / 'pyproject.toml').read_text())
        distribution = project.get('project', {}).get('name') or project['tool']['poetry']['name']
        return distribution, str(path.resolve())
    if path.is_file() and path.suffix == '.whl':
        return path.name.split('-')[0].replace('_', '-'), str(path.resolve())
    distribution = interface_package(name)
    return distribution, distribution


@contextmanager
def _control(opts):
    """The control connection, addressed to the control service for the duration (it is otherwise the driver's)."""
    conn = connection(opts)
    previous, conn.peer = conn.peer, CONTROL
    try:
        yield conn
    finally:
        conn.peer = previous


def _canonical(name: str) -> str:
    return re.sub(r'[-_.]+', '-', name).lower()


def _requirement_names(requirements) -> set[str]:
    """The distribution names in requirement strings (``pymodbus>=3.6``, ``volttron (>=9.0)``) or poetry keys."""
    names = set()
    for requirement in requirements or ():
        if match := re.match(r'\s*([A-Za-z0-9][A-Za-z0-9._-]*)', str(requirement)):
            names.add(_canonical(match[1]))
    return names


def source_requirements(source: str) -> list[str] | None:
    """The requirements a project directory or a wheel declares, read without installing it; None for a name, which
    only the package index knows."""
    path = Path(source)
    if path.is_dir():
        try:
            import tomllib
        except ImportError:                                     # Python 3.10
            import tomli as tomllib
        project = tomllib.loads((path / 'pyproject.toml').read_text())
        return [*project.get('project', {}).get('dependencies', []),
                *project.get('tool', {}).get('poetry', {}).get('dependencies', {})]
    if path.is_file() and path.suffix == '.whl':
        with zipfile.ZipFile(path) as wheel:
            metadata_file = next((n for n in wheel.namelist() if n.endswith('.dist-info/METADATA')), None)
            if metadata_file is None:
                return []
            lines = wheel.read(metadata_file).decode('utf-8', 'replace').splitlines()
        return [line.split(':', 1)[1].strip() for line in lines if line.startswith('Requires-Dist:')]
    return None


def is_interface(requirements) -> bool:
    return BASE_DRIVER in _requirement_names(requirements)


def _not_an_interface(name: str) -> ValueError:
    return ValueError(f'{name} does not depend on {BASE_DRIVER}, so it is not a driver interface; nothing was installed')


def _installed_requirements(distribution: str) -> list[str] | None:
    """The requirements of a distribution just installed into this environment, or None if it is not here."""
    import importlib
    from importlib.metadata import PackageNotFoundError, requires
    importlib.invalidate_caches()
    try:
        return requires(distribution) or []
    except PackageNotFoundError:
        return None


def _monolithic_environment() -> bool:
    """Whether this interpreter's environment holds Monolithic VOLTTRON (the ``volttron`` distribution)."""
    from importlib.metadata import PackageNotFoundError, distribution
    try:
        distribution('volttron')
        return True
    except PackageNotFoundError:
        return False


def _pip(*args: str) -> subprocess.CompletedProcess:
    """pip on Monolithic, in this environment. Refused unless this environment is the platform's: a vdrv installed
    anywhere else would change an environment the platform does not run in, and report success."""
    if not _monolithic_environment():
        raise ValueError(f'this vdrv runs in {sys.prefix}, which has no VOLTTRON platform installed; run the vdrv '
                         'installed in the platform\'s environment')
    return subprocess.run([sys.executable, '-m', 'pip', *args], check=True, capture_output=True, text=True)


def driver_interface_install(opts):
    """Install an interface library into the platform's environment. On modular, through the control service, as
    ``vctl install-lib`` does: a directory is built into a wheel here, where the command runs. On Monolithic, with pip
    in this environment, which is the platform's (vdrv is installed into it)."""
    distribution, source = interface_source(opts.name)
    try:
        declared = source_requirements(source)
        if declared is not None and not is_interface(declared):
            raise _not_an_interface(opts.name)                  # a directory or wheel: refused before installing
        if _modular():
            from volttron.client.commands.install_parser import install_lib_vctl
            with _control(opts) as conn:
                install_lib_vctl(argparse.Namespace(connection=conn, install_path=source, force=opts.force,
                                                    pre_release=opts.pre_release))
                if declared is None and not is_interface(_installed_requirements(distribution)):
                    conn.call('remove_library', distribution)   # a name: only the index knew what it was
                    raise _not_an_interface(opts.name)
        else:
            _pip('install', '--no-deps', *(['--force-reinstall'] if opts.force else []),
                 *(['--pre'] if opts.pre_release else []), source)
            requirements = _installed_requirements(distribution) or []
            if not is_interface(requirements):
                _pip('uninstall', '-y', distribution)           # before any of its dependencies are installed
                raise _not_an_interface(opts.name)
            deps = [r for r in requirements if 'extra ==' not in r and not _requirement_names([r]) & set(PROVIDED)]
            if deps:
                _pip('install', *deps)
    except (ValueError, subprocess.CalledProcessError) as e:
        sys.stderr.write(f'Failed to install driver interface {opts.name}: {getattr(e, "stderr", None) or e}\n')
        return False
    return True


def driver_interface_list(opts):
    return _require_driver(opts).call('list_interfaces')


def driver_interface_remove(opts):
    """Remove an interface library from the platform's environment: through the control service on modular (``vctl
    remove-lib``), with pip on Monolithic."""
    distribution = interface_package(opts.name)
    try:
        if _modular():
            with _control(opts) as conn:
                conn.call('remove_library', distribution)
        else:
            _pip('uninstall', '-y', distribution)
    except (ValueError, subprocess.CalledProcessError) as e:
        sys.stderr.write(f'Failed to remove driver interface {opts.name}: {getattr(e, "stderr", None) or e}\n')
        return False
    return True


def driver_list_topics(opts):
    return _require_driver(opts).call('list_topics', topic=opts.topic, regex=opts.regex, active=opts.active, enabled=opts.enabled)


def topic_completer(prefix, parsed_args=None, **kwargs):
    try:
        return connection(parsed_args).call('list_topics', topic=prefix or None)
    except Exception:                 # no platform: no completions
        return []


# ---------------------------------------------------------------- the parser, shared by vctl and vdrv
def _printing(func):
    def run(opts):
        pprint(func(opts))
    run.__name__ = func.__name__
    return run


def _selection(parser, topic_help='Topic or pattern to select equipment.'):
    parser.add_argument('topic', help=topic_help).completer = topic_completer
    parser.add_argument('-r', '--regex', help='Regex pattern to modify equipment selection.')
    parser.add_argument('--tag', help='Tagging expression to select equipment.')    # no -t: vctl uses it for --timeout


def build_driver_commands(subparsers, add_parser, print_results: bool):
    """Add the driver subcommands to ``subparsers`` through ``add_parser(name, help=...)`` (vctl's registering
    function, or ``subparsers.add_parser`` for vdrv). With ``print_results`` each command prints its result, as vctl
    expects of a command function; vdrv prints the returned value itself."""
    wrap = _printing if print_results else (lambda f: f)
    bool_opt = argparse.BooleanOptionalAction

    p = add_parser('get', help='Query data from equipment.'); _selection(p); p.set_defaults(func=wrap(driver_get))
    p = add_parser('set', help='Set data on equipment.'); _selection(p)
    p.add_argument('value', help='Value to which to set the selected points.')
    p.add_argument('--confirm-values', action='store_true', help='Query points after setting to confirm the value was set.')
    p.add_argument('--map-points', action='store_true', help='Take value to be a dictionary of {point: value} mappings.')
    p.set_defaults(func=wrap(driver_set))
    p = add_parser('last', help='Query last known values and/or the corresponding datetime of points on equipment.'); _selection(p)
    p.add_argument('-v', '--value', action=bool_opt, default=True, help='Return the value.')
    p.add_argument('-u', '--updated', action=bool_opt, default=True, help='Return the datetime of the last known value.')
    p.set_defaults(func=wrap(driver_last))
    p = add_parser('health', help='Health of the remotes behind equipment: polls, failures, last error, protocol counters.')
    p.add_argument('topic', nargs='?', default=None, help='Topic or pattern to select equipment (default: every remote).').completer = topic_completer
    p.add_argument('-r', '--regex', default=None, help='Regular expression to select equipment.')
    # No default, so "vctl --json driver health" keeps vctl's top-level --json (volttron-core#374).
    p.add_argument('--json', action='store_true', default=argparse.SUPPRESS,
                   help='Print the full health record instead of the summary.')
    p.set_defaults(func=wrap(driver_health))
    p = add_parser('call', help="Call an interface method on equipment's remote (e.g. a Modbus device's read_device_information).")
    _selection(p)
    p.add_argument('method', help='The interface method name.')
    p.add_argument('-k', '--kwargs', default=None, help='Keyword arguments for the method, as a JSON object.')
    p.set_defaults(func=wrap(driver_call))
    p = add_parser('revert', help='Reset any commands set on equipment.'); _selection(p)
    p.add_argument('-c', '--confirm-values', action='store_true', help='Query points after reversion to confirm values were reset.')
    p.set_defaults(func=wrap(driver_revert))
    for name, func, text in (('start', driver_start, 'Start polling for a given topic.'), ('stop', driver_stop, 'Stop polling for a given topic.'),
                             ('enable', driver_enable, 'Set polling to start automatically for topic.'),
                             ('disable', driver_disable, 'Set polling not to start automatically for topic.'),
                             ('status', driver_status, 'Provide status of running drivers.')):
        p = add_parser(name, help=text); _selection(p); p.set_defaults(func=wrap(func))

    node = add_parser('node', help='Add and remove equipment from the Equipment Tree.')
    node_subs = node.add_subparsers(title='subcommands', metavar='', dest='node_command')
    p = node_subs.add_parser('add', help='Add a node to the Equipment Tree.')
    p.add_argument('node_topic', help='Topic for the new equipment node.')
    p.add_argument('-c', '--config', help='Configuration (JSON) for the new equipment node.')
    p.add_argument('-p', '--config-path', help='Path of a configuration file for the new equipment node.')
    p.add_argument('-u', '--update-schedule', action=bool_opt, default=True, help='Run the Poll Scheduler after adding the node.')
    p.set_defaults(func=wrap(driver_node_add))
    p = node_subs.add_parser('remove', help='Remove a node from the Equipment Tree.')
    p.add_argument('topic', help='Topic of the equipment node to remove.')           # was added to the "add" parser by mistake
    p.set_defaults(func=wrap(driver_node_remove))

    interface = add_parser('interface', help='Add and remove interfaces.')
    iface_subs = interface.add_subparsers(title='subcommands', metavar='', dest='interface_command')
    p = iface_subs.add_parser('install', help='Install a new driver interface.')
    p.add_argument('name', help='The interface: a short name (modbus), a distribution name, a project directory or a wheel.')
    p.add_argument('--force', action='store_true', help='Reinstall the interface if it is already installed.')
    p.add_argument('--pre-release', action='store_true', help='Allow pre-release versions.')
    p.set_defaults(func=wrap(driver_interface_install))
    p = iface_subs.add_parser('list', help='List installed driver interfaces.'); p.set_defaults(func=wrap(driver_interface_list))
    p = iface_subs.add_parser('remove', help='Remove an interface from the driver.')
    p.add_argument('name', help='The interface: a short name (modbus) or a distribution name.')
    p.set_defaults(func=wrap(driver_interface_remove))

    p = add_parser('list', help='List configured equipment topics.')
    p.add_argument('topic', nargs='?', default='devices', help='Topic or pattern to select equipment (default devices).').completer = topic_completer
    p.add_argument('-r', '--regex', help='Regex pattern to modify equipment selection.')
    p.add_argument('--tag', help='Tagging expression to select equipment.')
    p.add_argument('-a', '--active', action='store_true', help='Only topics which are actively polled.')
    p.add_argument('-e', '--enabled', action='store_true', help='Only topics enabled for polling.')
    p.set_defaults(func=wrap(driver_list_topics))


# ---------------------------------------------------------------- vctl plugin (modular platform)
try:
    from volttron.client.decorators import vctl_subparser
    from volttron.types.factories import ControlParser
except ImportError:                          # classic platform: no plugin API; vdrv still works
    vctl_subparser = None

if vctl_subparser is not None:
    @vctl_subparser
    class DriverVCtlParser(ControlParser):
        """``vctl driver …``: the Platform Driver's commands."""

        class Meta:
            name = 'driver'

        def configure(self, ctx):
            driver = ctx.register_command('driver', help='Platform Driver commands')
            # required: a bare "vctl driver" errors with the usage instead of needing a parent default, which argparse
            # would apply over the subcommand's func (set_defaults of a parent wins over the subparser's).
            subs = driver.add_subparsers(title='subcommands', metavar='', dest='driver_command', required=True)
            build_driver_commands(subs, lambda name, **kw: ctx.register_subcommand(subs, name, **kw), print_results=True)


# ---------------------------------------------------------------- vdrv
def main(argv=None):
    parser = argparse.ArgumentParser(prog='vdrv', description='Platform Driver commands (the same as vctl driver).')
    subparsers = parser.add_subparsers(dest='command')
    driver = subparsers.add_parser('driver', help='Driver commands')
    driver_subs = driver.add_subparsers(title='subcommands', metavar='', dest='driver_command', required=True)
    build_driver_commands(driver_subs, driver_subs.add_parser, print_results=False)
    try:
        import argcomplete
        argcomplete.autocomplete(parser)
    except ImportError:
        pass
    opts = parser.parse_args(argv)
    if not hasattr(opts, 'func'):
        parser.print_help()
        return 0
    try:
        pprint(opts.func(opts))
    except ValueError as e:                 # no control credentials: the platform is not running in this VOLTTRON_HOME
        sys.stderr.write(f'{e}\nIs the platform running, and is VOLTTRON_HOME ({os.environ.get("VOLTTRON_HOME", "unset")}) the right home?\n')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
