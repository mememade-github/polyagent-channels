"""Read-only plan, shared-key client installation, a root's address change and conservative uninstall."""
import argparse
from contextlib import contextmanager, ExitStack
import fcntl
from functools import partial
import stat
import json
import math
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import hashlib
import re
import zipfile
from pathlib import Path

from polyagent_channels import agy_config
from polyagent_channels.client_config import (SESSION_RESTART, SESSION_VARIABLES, ConfigError, default_root,
                                              json_bytes, read_config, service_url)
from polyagent_channels.exchange import OWNER_LOCK_FILE, RECEPTION_TIMEOUT, STATE_MAX_BYTES
from polyagent_channels.identity import MAX_MEMBER_LABEL_BYTES, is_identifier, is_session_id
from polyagent_channels.native_settings import settings_document

from polyagent_channels.codex_config import (CODEX_SETTING, SetupError, codex_block, codex_config,
                                             codex_config_removed, filtered_config, has_registration, is_immediate_unload,
                                             missing_root_hint, parsed_toml)
from polyagent_channels.codex_git import CodexGit, clone, filter_program

NATIVE_TRUST = "Accept the client's own folder trust prompt. Never write native trust records yourself."
TOOLS_READY = 'That session finds the channels tools by name and needs no further setup. A running client does not load new tools. '
NEXT_STEP = {'claude': (SESSION_RESTART + ', or resume this one. After a client update, start a new session to load '
                        'updated tool definitions; a resumed Claude conversation can keep previously loaded tool '
                        'definitions even after /compact. '
                        + TOOLS_READY + NATIVE_TRUST),
             'codex': (SESSION_RESTART + '. Codex applies project settings when it loads a session, so a session '
                       'still loaded on its shared server can keep its old settings: close it and wait about a minute before '
                       'resuming it. ' + TOOLS_READY + NATIVE_TRUST
                       + ' To start listening when every session opens, run codex features disable mcp_lazy_stdio_startup. '
                       'This starts every stdio MCP server of that Codex home when a session opens. '
                       'To restore lazy startup, run codex features enable mcp_lazy_stdio_startup.'),
             'agy': (SESSION_RESTART + ' with agy. Ask for mcp_channels_status on the first turn. Allow the native '
                     'background receiver and MCP tools when prompted. If tools are still loading, ask again on '
                     'the next turn. Check that reception is waiting. '
                     'Keep the local channels entries in .agents/hooks.json and .agents/mcp_config.json out of commits. '
                     + NATIVE_TRUST)}
UNINSTALL_NOTICE = ('Open sessions stop listening after their current receive or notice attempt ends; '
                    'their channels tools then report the removal. Unconfirmed messages stay recorded under '
                    'unconfirmed: reinstalling and resuming that session continues them.')
NATIVE_BINDING_PATHS = {'claude': '.claude/settings.local.json', 'codex': '.codex/config.toml',
                        'agy': agy_config.MCP_PATH}
ROOT_FILE_MODES = {'config.json': 0o600, 'harness.pyz': 0o600, 'bin/channels': 0o700}
LEGACY_CODEX_HOOKS = '.codex/hooks.json'
CLAUDE_EVENTS = ('SessionStart', 'Stop', 'SessionEnd')
SESSION_CONTEXT_COMMAND = 'session-context'
HOOK_COMMANDS = ('hook', SESSION_CONTEXT_COMMAND)
# Claude Code ends a SessionEnd hook about 1.5 s after it starts, whatever this allows.
PLAIN_CALLBACK_SECONDS = 5
MCP_NAME = 'channels'
CLAUDE_TOOL_RULE = 'mcp__channels'
LEGACY_LOCK_FILES = {'root': ('.install.lock', '.lifecycle.lock'),
                     'project': ('.claude/settings.local.json.channels.lock', '.codex/hooks.json.channels.lock')}


def atomic_write(path, content, mode=None, *, prefix='.channels-', temporary_dir=None):
    """Replace a file whole; an existing file keeps its mode, a new one is private unless MODE says otherwise."""
    if path.is_symlink():
        raise SetupError('Refusing symlink destination')
    if mode is None:
        mode = stat.S_IMODE(path.stat().st_mode) if path.exists() else 0o600
    descriptor, temporary = tempfile.mkstemp(dir=temporary_dir or path.parent, prefix=prefix)
    try:
        with os.fdopen(descriptor, 'wb') as output:
            output.write(content)
            output.flush()
            os.fsync(output.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def canonical_path(path):
    path = Path(path).expanduser().absolute()
    if path.is_symlink() or any(parent.is_symlink() for parent in path.parents):
        raise SetupError('Refusing symlink path')
    return Path(os.path.abspath(path))


def wrapper_content(interpreter, root):
    return ('#!/bin/sh\n# polyagent-channels managed wrapper\nexec ' +
            shlex.join([str(interpreter), str(root / 'harness.pyz'), '--config',
                        str(root / 'config.json')]) + ' "$@"\n').encode()


def managed_binding(command):
    """Return a verified binding, unrelated None, or fail on uncertain receivers."""
    try:
        words = shlex.split(command)
    except ValueError:
        if 'channels' in command and 'hook' in command:
            raise SetupError('Ambiguous hook; inspect indicated native hook position') from None
        return None
    if not words or not set(words) & set(HOOK_COMMANDS):
        return None
    executable = Path(words[0])
    if executable.name != 'channels':
        if any(Path(word).name == 'channels' for word in words[1:]):
            raise SetupError('Ambiguous indirect receiver; inspect indicated native hook position')
        return None
    return verified_hook(executable, words)


def verified_hook(executable, words):
    if not executable.is_absolute():
        raise SetupError('Ambiguous hook; inspect indicated native hook position')
    try:
        executable = canonical_path(executable)
        content = executable.read_bytes()
    except (OSError, ValueError):
        raise SetupError('Ambiguous hook; inspect indicated native hook position') from None
    header = b'#!/bin/sh\n# polyagent-channels managed wrapper\n'
    if not content.startswith(header):
        return None
    try:
        execution = shlex.split(content.decode().splitlines()[2])
        root = executable.parent.parent
        if not Path(execution[1]).is_absolute():
            raise ValueError()
        expected = wrapper_content(Path(execution[1]), root)
        if executable != root / 'bin/channels' or content != expected:
            raise ValueError()
        if len(words) != 4 or words[1] not in ('--profile', '--client') or words[3] not in HOOK_COMMANDS:
            raise ValueError()
        if not is_identifier(words[2]):
            raise ValueError()
        if words[1] == '--client' and words[2] not in ('claude', 'codex'):
            raise ValueError()
    except (IndexError, UnicodeError, ValueError):
        raise SetupError('Ambiguous managed hook; inspect indicated native hook position') from None
    return (str(root), words[1], words[2])


def managed_wrapper_root(wrapper):
    binding = managed_binding(shlex.join([str(wrapper), '--profile', 'ownership-check', 'hook']))
    return binding[0] if binding else None


def receiver_callback(command):
    return {'type': 'command', 'command': command, 'asyncRewake': True, 'timeout': RECEPTION_TIMEOUT}


def plain_callback(command):
    """A callback the client waits for before it goes on."""
    return {'type': 'command', 'command': command, 'timeout': PLAIN_CALLBACK_SECONDS}


def claude_callbacks(command):
    """The callbacks installation adds to each Claude Code event, one entry each; COMMAND is this root's hook command."""
    words = shlex.split(command)
    context = shlex.join([*words[:-1], SESSION_CONTEXT_COMMAND])
    return {'SessionStart': [receiver_callback(command), plain_callback(context)], 'Stop': [receiver_callback(command)],
            'SessionEnd': [plain_callback(command)]}


LEGACY_CALLBACK_KIND = '--profile'
# install --replace may replace callbacks of these kinds; without it they conflict.
REPLACEABLE_WITH_FLAG = (LEGACY_CALLBACK_KIND,)


def hook_owner(hook, position, commands=()):
    """The managed binding a hook's command names, or None for an unrelated hook. One of COMMANDS, which installation
    is about to write, is this root's even while its wrapper does not exist yet."""
    command = hook.get('command')
    if command in commands and not Path(shlex.split(command)[0]).exists():
        return callback_binding(command)
    try:
        return managed_binding(hook.get('command', ''))
    except ValueError:
        raise SetupError(f'Ambiguous receiver at {position}; inspect manually' + hook_recovery_hint(hook)) from None


def hook_recovery_hint(hook):
    try:
        words = shlex.split(hook.get('command', ''))
    except ValueError:
        return ''
    return missing_root_hint(words[0]) if words else ''


def owned_hooks(data, event, commands=()):
    """Each entry of EVENT with its hooks paired with their owners; every hook is checked before anything changes."""
    return [(entry, [(hook, hook_owner(hook, f'{event}[{entry_index}].hooks[{hook_index}]', commands))
                     for hook_index, hook in enumerate(entry.get('hooks', []))])
            for entry_index, entry in enumerate(data.get('hooks', {}).get(event) or [])]


def callback_binding(command):
    words = shlex.split(command)
    return (str(Path(words[0]).parent.parent), '--client', words[2])


def is_callback(hook, command):
    return hook.get('type') == 'command' and hook.get('command') == command


def owned_by_client(owner, client):
    """A legacy callback, or one bound to this client; another client's callback is left alone."""
    return owner is not None and not (owner[1] == '--client' and owner[2] != client)


def remaining_entries(filtered):
    """Entries with their remaining hooks; an entry left without hooks goes unless it held none to begin with."""
    return [{**entry, 'hooks': hooks} for entry, hooks in filtered if hooks or not entry.get('hooks')]


def remove_hook_event(data, event, command):
    """Remove this root's callback for one event, keeping every unrelated hook."""
    if data.get('hooks', {}).get(event) is None:
        return
    binding = callback_binding(command)
    filtered = [(entry, [hook for hook, owner in hooks if not (is_callback(hook, command) and owner == binding)])
                for entry, hooks in owned_hooks(data, event)]
    data['hooks'][event] = remaining_entries(filtered)


def replacement_problem(hook, owner, commands, replaceable):
    """Why an existing callback of this client may not be replaced, as a message template, or None."""
    if owner != callback_binding(commands[0]) and owner[1] not in replaceable:
        return 'Native scope conflict at {event}; --replace only replaces verified legacy callbacks'
    if not any(is_callback(hook, command) for command in commands) and owner[1] != LEGACY_CALLBACK_KIND:
        return 'Ambiguous managed callback at {event}; inspect manually'
    return None


def add_hook_event(data, event, callbacks, replaceable):
    """Put this root's CALLBACKS on one event, one entry each, and return the earlier callbacks they replace.

    REPLACEABLE names the legacy callback kinds that may be replaced; any other managed callback of this client
    stops installation."""
    commands = [callback['command'] for callback in callbacks]
    client = shlex.split(commands[0])[2]
    classified = owned_hooks(data, event, commands)
    ours = [(hook, owner) for _, hooks in classified for hook, owner in hooks if owned_by_client(owner, client)]
    problems = [problem for hook, owner in ours if (problem := replacement_problem(hook, owner, commands, replaceable))]
    if problems:
        raise SetupError(problems[0].format(event=event))
    filtered = [(entry, [hook for hook, owner in hooks if not owned_by_client(owner, client)]) for entry, hooks in classified]
    data.setdefault('hooks', {})[event] = remaining_entries(filtered) + [{'hooks': [callback]} for callback in callbacks]
    return [list(owner) for _, owner in ours]


def claude_created_entries(path, data):
    """Name what this install adds so that uninstall removes only that."""
    hooks = data.get('hooks', {})
    permissions = data.get('permissions', {})
    candidates = {'directory': not path.parent.exists(), 'file': not path.exists(), 'hooks': 'hooks' not in data,
                  **{'hooks.' + event: event not in hooks for event in CLAUDE_EVENTS},
                  'permissions': 'permissions' not in data, 'permissions.allow': 'allow' not in permissions,
                  'rule': CLAUDE_TOOL_RULE not in permissions.get('allow', [])}
    return [name for name, created in candidates.items() if created]


def claude_settings(path, command, replaceable):
    """Return the settings bytes with this root's callbacks and the tool rule, and what they add."""
    data = settings_document(path)
    created = claude_created_entries(path, data)
    previous = []
    for event, callbacks in claude_callbacks(command).items():
        previous.extend(add_hook_event(data, event, callbacks, replaceable))
    allowed = data.setdefault('permissions', {}).setdefault('allow', [])
    if CLAUDE_TOOL_RULE not in allowed:
        allowed.append(CLAUDE_TOOL_RULE)
    return json_bytes(data), previous, created


def claude_settings_removed(path, command, created):
    """Return the settings with this binding removed; only keys this install created disappear."""
    data = settings_document(path)
    for event, callbacks in claude_callbacks(command).items():
        remove_callbacks(data, event, callbacks)
    if 'rule' in created and CLAUDE_TOOL_RULE in data.get('permissions', {}).get('allow', []):
        data['permissions']['allow'].remove(CLAUDE_TOOL_RULE)
    for name in (*('hooks.' + event for event in CLAUDE_EVENTS), 'hooks', 'permissions.allow', 'permissions'):
        drop_if_empty(data, name.split('.'), name in created)
    return data


def remove_callbacks(data, event, callbacks):
    for callback in callbacks:
        remove_hook_event(data, event, callback['command'])


def drop_if_empty(data, keys, created):
    parent = data
    for key in keys[:-1]:
        parent = parent.get(key, {})
    if created and keys[-1] in parent and not parent[keys[-1]]:
        del parent[keys[-1]]


def claude_command(project, *arguments):
    """Let the client change its own registry; this product never edits ~/.claude.json."""
    executable = shutil.which('claude')
    if executable is None:
        raise SetupError('claude command not found; run this from the Claude Code environment')
    return subprocess.run([executable, *arguments], cwd=project, stdin=subprocess.DEVNULL,
                          capture_output=True, text=True, timeout=60)


def claude_tool_registration(project, wrapper):
    """Return 'absent', 'owned' or 'foreign' for the channels server visible in this project."""
    done = claude_command(project, 'mcp', 'get', MCP_NAME)
    if done.returncode:
        return 'absent'
    parts = (line.partition(':') for line in done.stdout.splitlines())
    fields = {name.strip(): value.strip() for name, ignored, value in parts}
    owned = (fields.get('Scope', '').startswith('Local') and fields.get('Command') == str(wrapper)
             and fields.get('Args') == '--client claude mcp')
    return 'owned' if owned else 'foreign'


def register_claude_tools(project, wrapper):
    state = claude_tool_registration(project, wrapper)
    if state == 'foreign':
        raise SetupError('Another MCP server named channels is configured for this project; inspect it with claude mcp get channels')
    if state == 'absent':
        done = claude_command(project, 'mcp', 'add', '-s', 'local', MCP_NAME, '--', str(wrapper), '--client', 'claude', 'mcp')
        if done.returncode:
            raise SetupError('claude mcp add failed; run it again from the Claude Code environment')


def unregister_claude_tools(project, wrapper):
    """Remove only this root's local registration and report what stayed."""
    if claude_tool_registration(project, wrapper) != 'owned':
        return False
    done = claude_command(project, 'mcp', 'remove', '-s', 'local', MCP_NAME)
    if done.returncode:
        raise SetupError('claude mcp remove failed; inspect it with claude mcp get channels')
    return True


def is_same_directory(path, descriptor):
    try:
        return os.path.samestat(os.stat(path), os.fstat(descriptor))
    except FileNotFoundError:
        return False


@contextmanager
def directory_lock(path, operation):
    """Lock a directory itself: no lock file exists, so removal has none to delete while it is held."""
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(descriptor, operation)
        # A removal may have deleted the directory while this process waited for it.
        if not is_same_directory(path, descriptor):
            raise SetupError('Installation in use; try again')
        yield
    finally:
        os.close(descriptor)


@contextmanager
def lifecycle_lock(root, exclusive=False):
    """Short CLI commands share the root; installation changes hold it alone and never wait."""
    operation = fcntl.LOCK_EX | fcntl.LOCK_NB if exclusive else fcntl.LOCK_SH
    try:
        with directory_lock(canonical_path(root), operation):
            yield
    except BlockingIOError:
        raise SetupError('Installation in use; finish running channel commands before changing the installation') from None


def installation_name(value):
    if not value.strip() or len(value.encode('utf-8')) > MAX_MEMBER_LABEL_BYTES:
        raise argparse.ArgumentTypeError(f'name must be nonblank and <={MAX_MEMBER_LABEL_BYTES} UTF-8 bytes')
    return value


def main(arguments=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('plan', 'install', 'uninstall', 'address'))
    parser.add_argument('--url', help="Service address; for address, the root's new address")
    parser.add_argument('--target', type=Path, default=default_root())
    parser.add_argument('--client', choices=tuple(SESSION_VARIABLES))
    parser.add_argument('--project', type=Path, default=Path.cwd())
    parser.add_argument('--key-file', type=Path)
    parser.add_argument('--name', type=installation_name, help='Display name for this project and client')
    parser.add_argument('--purge-key', action='store_true')
    parser.add_argument('--replace', action='store_true')
    options = parser.parse_args(arguments)
    if options.action in ('plan', 'install') and (not options.url or not options.client):
        parser.error('plan/install require --url and --client')
    if options.action == 'address' and not options.url:
        parser.error('address requires --url')
    try:
        ACTIONS.get(options.action, execute)(options)
    except ConfigError as error:
        print('channel setup failed: ' + error.code, file=sys.stderr)
        return 1
    except SetupError as error:
        print('channel setup failed: ' + str(error), file=sys.stderr)
        return 1
    except Exception as error:
        print('channel setup failed: ' + type(error).__name__ + ' (check paths and settings)', file=sys.stderr)
        return 1
    return 0


def change_address(options):
    """Point every project and client of a root at another service. Tool calls read config.json each time and
    receivers at each cycle, so running sessions follow without reinstall or restart. Receivers hold no installer
    lock; a running channel command does, and the change then fails with Installation in use."""
    root = canonical_path(options.target)
    url = service_url(options.url)
    config = root / 'config.json'
    # A root without a configuration is refused before anything is locked or written.
    read_config(config)
    with lifecycle_lock(root, exclusive=True):
        previous = read_config(config)
        content = config_content(url)
        manifest = manifest_data(root)
        atomic_write(config, content)
        record_address(root, manifest, content)
    print(json.dumps({'action': 'address', 'root': str(root), 'previous': previous, 'url': url}))


def record_address(root, manifest, content):
    """The manifest keeps config.json's digest so that the last uninstall removes it as the product's own file."""
    files = manifest['files']
    if 'config.json' not in files:
        return
    files['config.json'] = digest(content)
    write_manifest(root, manifest)


def config_content(url):
    """The bytes of a root's config.json for the service address URL."""
    return (json.dumps({'url': url}) + '\n').encode()


def write_manifest(root, manifest, mode=None):
    atomic_write(root / 'install-manifest.json', (json.dumps(manifest, indent=2) + '\n').encode(), mode)


ACTIONS = {'address': change_address}


def address_command(root):
    """The address command for ROOT, runnable from any directory once NEW_URL is replaced."""
    return shlex.join(['python3', str(root / 'harness.pyz'), 'address', '--target', str(root), '--url', 'NEW_URL'])


def native_binding(project, client):
    return canonical_path(project / NATIVE_BINDING_PATHS[client])


def binding_command(root, client):
    """The Claude hook or the MCP command registered in the project."""
    return shlex.join([str(root / 'bin/channels'), '--client', client, 'hook' if client == 'claude' else 'mcp'])


def native_resume_command(client, project, session_id=None):
    from polyagent_channels.exchange import validate_session_id
    name = SESSION_VARIABLES.get(client)
    current = os.getenv(name) if name else None
    if not current or (session_id is not None and session_id != current):
        return None
    try:
        validate_session_id(current)
    except ValueError:
        return None
    arguments = [client, {'claude': '--resume', 'codex': 'resume', 'agy': '--conversation'}[client], current]
    return shlex.join(['cd', '--', str(project)]) + ' && ' + shlex.join(arguments)


def binding_record(root, project, client):
    return {'project': str(project), 'client': client, 'path': str(project / NATIVE_BINDING_PATHS[client]),
            'command': binding_command(root, client)}


def recorded_bindings(manifest, project, client):
    return [item for item in manifest['hooks'] if (item['project'], item['client']) == (str(project), client)]


def installed_project(root, project, client):
    """Return the deepest installed project containing PROJECT, or None when none applies."""
    try:
        projects = [Path(item['project']) for item in manifest_data(root)['hooks'] if item['client'] == client]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    containing = [path for path in projects if path == project or path in project.parents]
    return max(containing, key=lambda path: len(path.parts), default=None)


def claude_binding_mismatch(path, root):
    hooks = settings_document(path).get('hooks', {})
    wanted = claude_callbacks(binding_command(root, 'claude'))
    mismatches = [(event, mismatch) for event in CLAUDE_EVENTS if (mismatch := event_mismatch(hooks, event, wanted[event]))]
    return next(iter(mismatches), None)


def event_mismatch(hooks, event, callbacks):
    """Why EVENT in HOOKS does not hold each of CALLBACKS exactly once, in an entry without a matcher, or None."""
    entries = hooks.get(event, [])
    mismatches = [mismatch for callback in callbacks if (mismatch := callback_mismatch(entries, callback))]
    return next(iter(mismatches), None)


def callback_mismatch(entries, callback):
    command = callback['command']
    holding = [entry for entry in entries if held_hooks(entry, command)]
    if [hook for entry in holding for hook in held_hooks(entry, command)] != [callback]:
        return 'callback_mismatch'
    if any(entry.get('matcher') for entry in holding):
        return 'scope_mismatch'
    return None


def held_hooks(entry, command):
    hooks = entry.get('hooks', [])
    return [hook for hook in hooks if hook.get('command') == command]


def codex_binding_mismatch(path, root):
    content = path.read_bytes().decode('utf-8')
    if not has_registration(content, root / 'bin/channels'):
        return 'mcp', 'block_mismatch'
    return None if is_immediate_unload(parsed_toml(content, path).get('thread_unload_delay_secs')) else ('mcp', 'unload_setting_mismatch')


BINDING_MISMATCH = {'claude': claude_binding_mismatch, 'codex': codex_binding_mismatch, 'agy': agy_config.mismatch}


def invalid_binding(record, mismatch):
    event, reason = mismatch
    result = {**record, 'status': 'hook_invalid', 'event': event, 'reason': reason}
    if record['client'] == 'agy' and event == 'SessionStart':
        path = Path(record['path'])
        result['path'] = str(path.with_name(agy_config.HOOKS_FILE))
    return result


def hook_binding_status(root, project, client):
    """Inspect this project/client's installation record and native binding without changing either."""
    record = binding_record(root, project, client)
    try:
        manifest = manifest_data(root)
        bindings = recorded_bindings(manifest, project, client)
        return inspect_binding(root, record, bindings)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return {**record, 'status': 'hook_invalid', 'reason': 'binding_unreadable_or_invalid'}


def inspect_binding(root, record, bindings):
    path = canonical_path(record['path'])
    result = {**record, 'status': 'hook_missing', 'reason': 'project_client_not_installed'}
    if not bindings:
        return result
    if len(bindings) != 1 or not binding_record_matches(bindings[0], record):
        return {**result, 'status': 'hook_invalid', 'reason': 'manifest_binding_mismatch'}
    if not path.is_file():
        return {**result, 'reason': 'binding_file_missing'}
    check = BINDING_MISMATCH[record['client']]
    mismatch = check(path, root)
    if mismatch:
        return invalid_binding(record, mismatch)
    if managed_wrapper_root(root / 'bin/channels') != str(root):
        return {**result, 'status': 'hook_invalid', 'reason': 'wrapper_mismatch'}
    return {**result, 'status': 'installed', 'reason': None}


def binding_record_matches(recorded, expected):
    return {key: recorded.get(key) for key in expected} == expected


def execute(options):
    root = canonical_path(options.target)
    project = canonical_path(options.project)
    clients = list(SESSION_VARIABLES)
    if options.client:
        clients = [options.client]
    # A mistyped --project must not become a new directory tree. Uninstall creates nothing, so it skips this check.
    if options.action != 'uninstall' and not project.is_dir():
        raise SetupError(f'Project directory {project} does not exist or is not a directory; pass an existing --project')
    if options.action == 'plan':
        return install(options, root, project)
    with ExitStack() as stack:
        repository = clone(project) if 'codex' in clients else None
        git_binding = CodexGit(*repository, project, root / 'bin/channels') if repository else None
        if git_binding:
            stack.enter_context(directory_lock(git_binding.common, fcntl.LOCK_EX))
            git_binding.refuse_stale_driver()
        enabled, filter_notice = (False, '')
        if git_binding and options.action == 'install':
            enabled, filter_notice = git_binding.preflight()
        if options.action == 'install':
            if git_binding:
                git_binding.cleanup_metadata_temps()
            common = git_binding.common if git_binding else None
            return install_locked(options, root, project, stack, git_binding if enabled else None, filter_notice, common)
        lock_setup_directories(stack, root, project, git_binding.common if git_binding else None)
        if not root.is_dir() or not any(root.iterdir()):
            if git_binding and git_binding.has_filter_metadata():
                raise SetupError(f'The client root {root} is missing and its local Git filter remains. '
                                 f'Reinstall for this project with the same --target {shlex.quote(str(root))}, then uninstall.')
            remove_empty_root(root)
            return report_nothing_installed(root, project)
        if git_binding:
            git_binding.cleanup_metadata_temps()
        stack.enter_context(lifecycle_lock(root, exclusive=True))
        uninstall(options, root, project, clients, git_binding)


def lock_setup_directories(stack, root, project, common):
    # Installers wait on these directories; a directory shared by both paths is locked only once.
    for directory in sorted({root.parent, project} - {common}):
        if directory.is_dir():
            stack.enter_context(directory_lock(directory, fcntl.LOCK_EX))


def remove_empty_root(root):
    if root.is_dir() and not any(root.iterdir()):
        root.rmdir()


def install_locked(options, root, project, stack, git_binding, filter_notice, common):
    source = canonical_path(sys.argv[0])
    program = filter_program(source) if git_binding and source.suffix == '.pyz' and archive_owned(source) else None
    root.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    lock_setup_directories(stack, root, project, common)
    already_installed = installation_matches(options, root, project) and filter_matches(git_binding, root, project, program)
    if already_installed and git_binding:
        git_binding.cleanup_binding_temps()
        git_binding.refresh()
        git_binding.check_driver_config()
    if already_installed:
        print(json.dumps({'action': 'install', 'status': 'already_installed', 'root': str(root),
                          'binding': str(native_binding(project, options.client)),
                          'resume_command': native_resume_command(options.client, project),
                          'next_step': next_step(options.client, filter_notice)}))
        return
    created_root = not root.exists()
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if created_root:
        stack.callback(remove_empty_root, root)
    stack.enter_context(lifecycle_lock(root, exclusive=True))
    install(options, root, project, git_binding, program, filter_notice)


def filter_matches(git_binding, root, project, program):
    if not git_binding:
        return True
    wrapper = root / 'bin/channels'
    if not git_binding.ready(program):
        return False
    binding = native_binding(project, 'codex')
    return filtered_config(binding, wrapper, ()) == binding.read_bytes()


def next_step(client, filter_notice):
    return ' '.join(part for part in (NEXT_STEP[client], filter_notice) if part)


def manifest_data(root):
    path = canonical_path(root / 'install-manifest.json')
    if not path.exists():
        return {'version': 1, 'files': {}, 'hooks': []}
    data = json.loads(path.read_text())
    if data.get('version') != 1 or not isinstance(data.get('files'), dict) or not isinstance(data.get('hooks'), list):
        raise SetupError('Invalid ownership manifest; preserving installation')
    return data


def digest(content):
    return hashlib.sha256(content).hexdigest()


def archive_owned(path):
    try:
        with zipfile.ZipFile(path) as archive:
            return archive.read('POLYAGENT-HARNESS') == b'1\n'
    except (OSError, KeyError, zipfile.BadZipFile):
        return False


def protected_key(path):
    path = canonical_path(path)
    details = path.stat()
    if not stat.S_ISREG(details.st_mode) or details.st_mode & 0o077 or path.parent.stat().st_mode & 0o077:
        raise SetupError('Key file and parent must be private (0600/0700)')
    content = path.read_bytes()
    if not content.strip():
        raise SetupError('Key file is empty')
    return content


def installation_matches(options, root, project):
    """Reuse an unchanged installation without interrupting shared CLI users."""
    try:
        return installation_state_matches(options, root, project)
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return False


def installation_state_matches(options, root, project):
    manifest = manifest_data(root)
    if not root_installation_matches(root, options.url, manifest):
        return False
    client = options.client
    record = binding_record(root, project, client)
    bindings = recorded_bindings(manifest, project, client)
    inspection = inspect_binding(root, record, bindings)
    if inspection['status'] != 'installed':
        return False
    binding = bindings[0]
    if options.name is not None and binding.get('name') != options.name:
        return False
    matches = CLIENT_INSTALLATION_MATCHERS[client]
    return matches(binding, root / 'bin/channels') and key_matches(root, options.key_file)


def claude_installation_matches(binding, wrapper):
    project = Path(binding['project'])
    return claude_tool_registration(project, wrapper) == 'owned'


def codex_installation_matches(binding, wrapper):
    path = Path(binding['path'])
    updated, _ = codex_config(path, wrapper)
    if updated != path.read_bytes():
        return False
    project = Path(binding['project'])
    return legacy_hooks_update(project, wrapper) is None


CLIENT_INSTALLATION_MATCHERS = {
    'claude': claude_installation_matches,
    'codex': codex_installation_matches,
    'agy': agy_config.record_matches,
}


def key_matches(root, key_file):
    key = canonical_path(root / '.env/channel.key')
    directory = key.parent
    details = directory.stat()
    if stat.S_IMODE(details.st_mode) != 0o700:
        return False
    if key_file:
        return key.is_file() and protected_key(key) == protected_key(key_file)
    if key.exists():
        protected_key(key)
    return True


def root_installation_matches(root, url, manifest):
    source = canonical_path(sys.argv[0])
    if source.suffix != '.pyz' or not archive_owned(source):
        return False
    files = expected_root_files(source, root, url)
    if manifest['files'] != {name: digest(body) for name, body in files.items()}:
        return False
    return all(root_file_matches(root / name, body, ROOT_FILE_MODES[name]) for name, body in files.items())


def expected_root_files(source, root, url):
    executable = sys.executable
    interpreter = Path(os.path.abspath(executable))
    return {
        'config.json': config_content(service_url(url)),
        'bin/channels': wrapper_content(interpreter, root),
        'harness.pyz': source.read_bytes(),
    }


def root_file_matches(path, body, mode):
    canonical = canonical_path(path)
    details = canonical.stat()
    file_mode = details.st_mode
    if not stat.S_ISREG(file_mode):
        return False
    if stat.S_IMODE(file_mode) != mode:
        return False
    if details.st_size != len(body):
        return False
    return canonical.read_bytes() == body


def install(options, root, project, git_binding=None, program=None, filter_notice=''):
    url = installation_url(root, options.url)
    binding = native_binding(project, options.client)
    wrapper = canonical_path(root / 'bin/channels')
    manifest = manifest_data(root)
    record, existing = planned_record(options, root, project, manifest)
    documents, previous, created = prepare_binding(options, root, record, existing)
    wrapper_body, key, key_bytes = validated_root_artifacts(root, wrapper, options.key_file)
    resume = native_resume_command(options.client, project)
    guidance = next_step(options.client, filter_notice)
    result = {'action': options.action, 'root': str(root), 'binding': str(binding), 'command': record['command'],
              'previous_bindings': previous, 'key': str(key), 'resume_command': resume, 'next_step': guidance}
    if options.action == 'plan':
        print(json.dumps(result))
        return
    install_files(root, manifest, {'config.json': config_content(url), 'bin/channels': wrapper_body}, key_bytes)
    record_ownership(root, manifest, record)
    prepare_project(root, record, created)
    write_project_bindings(root, manifest, record, documents, created)
    if git_binding:
        write_filtered_binding(git_binding, program, wrapper, record)
    if not git_binding:
        atomic_write(binding, documents[binding])
    commit_created_ownership(root, manifest, record, created)
    if git_binding:
        git_binding.check_driver_config()
    print(json.dumps(result))


def planned_record(options, root, project, manifest):
    earlier = recorded_bindings(manifest, project, options.client)
    existing = next(iter(earlier), {})
    record = binding_record(root, project, options.client)
    name = options.name
    if name is None:
        name = existing.get('name')
    if name is not None:
        record['name'] = name
    record['created'] = existing.get('created', [])
    return record, existing


def installation_url(root, requested):
    config = canonical_path(root / 'config.json')
    url = service_url(requested)
    if not config.exists():
        return url
    saved_url = read_config(config)
    if saved_url is not None and saved_url != url:
        raise SetupError(f'This root uses {saved_url}. Install with --url {shlex.quote(saved_url)} '
                         'to add a project or client to the same service. Shared URL change for every project and '
                         f'client of this root: {address_command(root)}')
    return url


def prepare_binding(options, root, record, existing):
    binding = Path(record['path'])
    project = Path(record['project'])
    wrapper = root / 'bin/channels'
    if options.client == 'agy':
        return prepare_agy_binding(binding, wrapper, record, existing)
    if options.client == 'codex':
        body, created = codex_config(binding, wrapper)
        legacy_hooks_update(project, wrapper)
        return {binding: body}, [], created
    replaceable = ()
    if options.replace:
        replaceable = REPLACEABLE_WITH_FLAG
    body, previous, created = claude_settings(binding, record['command'], replaceable)
    if claude_tool_registration(project, wrapper) == 'foreign':
        raise SetupError('Another MCP server named channels is configured for this project; inspect it with claude mcp get channels')
    return {binding: body}, previous, created


def validated_root_artifacts(root, wrapper, key_file):
    wrapper_body = checked_wrapper(root, wrapper)
    key = canonical_path(root / '.env/channel.key')
    key_bytes = installation_key(key, key_file)
    return wrapper_body, key, key_bytes


def prepare_agy_binding(binding, wrapper, record, existing):
    documents, created = agy_config.prepare_installation(binding, wrapper, record, existing)
    return documents, [], created


def checked_wrapper(root, wrapper):
    interpreter = Path(os.path.abspath(sys.executable))
    content = wrapper_content(interpreter, root)
    if wrapper.exists() and wrapper.read_bytes() != content and managed_wrapper_root(wrapper) is None:
        raise SetupError('Unrelated wrapper; preserving it')
    archive = canonical_path(root / 'harness.pyz')
    if archive.exists() and not archive_owned(archive):
        raise SetupError('Unrelated archive; preserving it')
    return content


def installation_key(key, source):
    if not source:
        return None
    supplied = protected_key(source)
    if key.exists() and protected_key(key).strip() != supplied.strip():
        raise SetupError('Existing shared key differs; preserving it')
    return supplied


def install_files(root, manifest, files, key_bytes):
    source = canonical_path(sys.argv[0])
    if source.suffix != '.pyz' or not archive_owned(source):
        raise SetupError('Install requires the downloaded zipapp')
    files = {'harness.pyz': source.read_bytes(), **files}
    key = root / '.env/channel.key'
    for directory in (root, root / 'bin', key.parent):
        canonical_path(directory).mkdir(parents=True, exist_ok=True, mode=0o700)
    key.parent.chmod(0o700)
    if key_bytes is not None and not key.exists():
        atomic_write(key, key_bytes, 0o600)
    for name, body in files.items():
        atomic_write(root / name, body, ROOT_FILE_MODES[name])
        manifest['files'][name] = digest(body)


def prepare_project(root, record, created):
    project = Path(record['project'])
    if record['client'] == 'claude':
        register_claude_tools(project, root / 'bin/channels')
    if record['client'] != 'codex':
        return
    remove_legacy_codex_hook(project, root)
    binding = Path(record['path'])
    if not binding.parent.exists():
        created.append('directory')


def write_project_bindings(root, manifest, record, documents, created):
    binding = Path(record['path'])
    parent = binding.parent
    parent.mkdir(parents=True, exist_ok=True)
    if record['client'] == 'agy':
        install_agy_hooks(root, manifest, record, documents, created)


def install_agy_hooks(root, manifest, record, documents, created):
    """Checkpoint the first file before publishing the MCP binding so interrupted installs remain removable."""
    binding = Path(record['path'])
    hook_path = agy_config.hooks_path(binding)
    atomic_write(hook_path, documents[hook_path])
    checkpoint = agy_config.hook_checkpoint(record, created)
    record_ownership(root, manifest, checkpoint)
    agy_config.finalize_record(record)


def write_filtered_binding(git_binding, program, wrapper, record):
    binding = Path(record['path'])
    legacy_ownership = record['created']
    if git_binding.has_assignment():
        legacy_ownership = ()
    body = filtered_config(binding, wrapper, legacy_ownership)
    git_binding.enable(program, atomic_write)
    git_binding.cleanup_binding_temps()
    atomic_write(binding, body, prefix=git_binding.binding_prefix)
    git_binding.refresh()


def commit_created_ownership(root, manifest, record, created):
    existing = set(record['created'])
    record['created'] = sorted(existing.union(created))
    record_ownership(root, manifest, record)


def record_ownership(root, manifest, record):
    """Write the manifest with RECORD as the only binding record for its project and client."""
    others = [item for item in manifest['hooks'] if (item['project'], item['client']) != (record['project'], record['client'])]
    manifest['hooks'] = others + [record]
    write_manifest(root, manifest, 0o600)


def legacy_hooks_update(project, wrapper):
    """Return the legacy hooks document without this root's old callback, or None when it holds none.

    Installation and removal validate the document before any binding changes."""
    path = project / LEGACY_CODEX_HOOKS
    if not path.is_file():
        return None
    try:
        return legacy_hooks_without_callback(path, wrapper)
    except SetupError:
        raise
    except (ValueError, OSError, AttributeError, TypeError, KeyError):
        raise SetupError(f'{path} is not a hooks file this installer can read; fix or remove it') from None


def legacy_hooks_without_callback(path, wrapper):
    data = settings_document(path)
    before = json.dumps(data)
    remove_hook_event(data, 'Stop', shlex.join([str(wrapper), '--client', 'codex', 'hook']))
    if json.dumps(data) == before:
        return None
    if not data['hooks']['Stop']:
        del data['hooks']['Stop']
    if not data['hooks']:
        del data['hooks']
    return data


def remove_legacy_codex_hook(project, root):
    """Earlier releases waited in a Codex Stop hook; it would hold the turn open if it stayed."""
    data = legacy_hooks_update(project, root / 'bin/channels')
    if data is None:
        return False
    path = project / LEGACY_CODEX_HOOKS
    if data:
        atomic_write(path, json_bytes(data))
        return True
    # Nothing but that entry was in the file, so the file and what the old release left beside it go too.
    path.unlink()
    remove_legacy_lock_files(project, 'project')
    if not any(path.parent.iterdir()):
        path.parent.rmdir()
    return True


def claude_removal_plan(root, project, record, legacy):
    """Check everything before writing: return the new settings document and the external step."""
    path = project / NATIVE_BINDING_PATHS['claude']
    command = binding_command(root, 'claude')
    created = (record or {}).get('created', [])
    data = claude_settings_removed(path, command, created)
    if legacy and archive_owned(root / 'harness.pyz'):
        for entry in data.get('hooks', {}).get('Stop', []):
            entry['hooks'] = [item for item in entry['hooks'] if not legacy_callback(item, root)]
    def unregister():
        return unregister_claude_tools(project, root / 'bin/channels') if record else False
    changed = path.exists() and data != settings_document(path)
    body = json_bytes(data) if data or 'file' not in created else None
    return path, changed, body, created, unregister


def codex_removal_plan(root, project, record, legacy, git_binding=None):
    path = project / NATIVE_BINDING_PATHS['codex']
    created = (record or {}).get('created', [])
    if git_binding and git_binding.has_assignment():
        created = []
    elif git_binding and git_binding.tracked(git_binding.name):
        created = [item for item in created if item not in ('file', 'directory')]
    wrapper = root / 'bin/channels'
    legacy_hooks_update(project, wrapper)
    content = codex_config_removed(path, wrapper, created) if path.exists() else ''
    changed = path.exists() and content.encode() != path.read_bytes()
    body = content.encode() if content or 'file' not in created else None
    def remove_legacy():
        return remove_legacy_codex_hook(project, root)
    return path, changed, body, created, remove_legacy


def agy_removal_plan(root, project, record, legacy):
    path = native_binding(project, 'agy')
    external = no_change
    plan = None
    for target, changed, body, created in agy_config.removal_decisions(path, record):
        plan = (target, changed, body, created, external)
        external = partial(apply_removal, plan, atomic_write)
    return plan


def no_change():
    return False


REMOVAL_PLANS = {'claude': claude_removal_plan, 'codex': codex_removal_plan, 'agy': agy_removal_plan}


def apply_removal(plan, write):
    """Write one planned removal and delete only the file and directory this install created."""
    path, changed, body, created, external = plan
    external_changed = external()
    if not changed:
        return external_changed
    if body is None:
        path.unlink()
    if body is not None:
        write(path, body)
    if 'directory' in created and not any(path.parent.iterdir()):
        path.parent.rmdir()
    return True


def uninstall(options, root, project, clients, git_binding=None):
    manifest = manifest_data(root)
    removed = []
    legacy = not (root / 'install-manifest.json').exists()
    remaining = [item for item in manifest['hooks']
                 if (item['project'], item['client']) not in {(str(project), client) for client in clients}]
    if options.purge_key and remaining:
        raise SetupError('Cannot purge shared key: another registered project or adapter still depends on this root')
    refuse_busy_session_locks(root)
    plans = removal_plans(root, project, clients, manifest, git_binding, legacy)
    bindings_removed = remove_bindings(plans, git_binding)
    manifest['hooks'] = remaining
    kept = []
    if remaining:
        write_manifest(root, manifest)
    if not remaining and not legacy:
        remove_installation_files(root, manifest['files'], removed)
    remove_legacy_lock_files(project, 'project')
    follow_up = remove_installation_key(options, root, project, removed)
    # Pruning comes last: this process holds the root until it finishes and changes nothing afterwards.
    prune_empty_directories(root)
    if legacy and root.exists():
        kept.append(str(root) + ' (legacy ownership across projects unknown; shared files preserved)')
    unconfirmed = unconfirmed_work(root)
    print(json.dumps({'action': 'uninstall', 'bindings_removed': bindings_removed,
                      'removed': removed, 'kept': kept + remaining_paths(root), 'purge_key_command': follow_up,
                      'unconfirmed': unconfirmed,
                      'discard_unconfirmed_command': discard_command(root, unconfirmed) if not manifest['hooks'] else None,
                      'note': UNINSTALL_NOTICE}))


def removal_plans(root, project, clients, manifest, git_binding, legacy):
    """Validate every client before changing any of its files."""
    plans = []
    for client in clients:
        records = recorded_bindings(manifest, project, client)
        record = next(iter(records), None)
        if client == 'agy' and not record:
            continue
        if client == 'codex' and git_binding:
            plan = codex_removal_plan(root, project, record, legacy, git_binding)
            plans.append((client, plan))
            continue
        plan = REMOVAL_PLANS[client](root, project, record, legacy)
        plans.append((client, plan))
    return plans


def remove_bindings(plans, git_binding):
    removed = []
    for client, plan in plans:
        if remove_binding(client, plan, git_binding):
            removed.append({'client': client, 'path': str(plan[0])})
    return removed


def remove_binding(client, plan, binding):
    if client != 'codex' or not binding:
        return apply_removal(plan, atomic_write)
    write = atomic_write
    if binding.has_assignment():
        write = binding.metadata_writer(atomic_write)
    changed = apply_removal(plan, write)
    return binding.disable(atomic_write) or changed


def remove_installation_files(root, files, removed):
    for name, expected in files.items():
        if name not in ('harness.pyz', 'config.json', 'bin/channels'):
            raise SetupError('Unknown manifest file; preserving it')
        path = canonical_path(root / name)
        if path.exists() and digest(path.read_bytes()) == expected:
            path.unlink()
            removed.append(str(path))
    (root / 'install-manifest.json').unlink(missing_ok=True)
    remove_generated_state(root, removed)
    remove_legacy_lock_files(root, 'root')


def remove_installation_key(options, root, project, removed):
    key = canonical_path(root / '.env/channel.key')
    if options.purge_key and key.exists():
        key.unlink()
        removed.append(str(key))
    if options.purge_key:
        purge_joined_topics(root, removed)
    follow_up = None
    if key.exists() or (root / 'joined-topics.json').exists():
        installer = Path(sys.argv[0]).absolute()
        follow_up = purge_fallback_command(root, key)
        if installer.is_file():
            follow_up = shlex.join(['python3', str(installer), 'uninstall',
                                   '--target', str(root), '--project', str(project), '--purge-key'])
    return follow_up


def remove_if_empty_command(path):
    quoted = shlex.quote(str(path))
    return f"if [ -d {quoted} ]; then case $(ls -A -- {quoted}) in '') rmdir -- {quoted};; esac; fi"


def purge_fallback_command(root, key):
    remove_files = shlex.join(['rm', '-f', '--', str(key), str(root / 'joined-topics.json'),
                               str(root / 'joined-topics.lock')])
    return f'{remove_files} && {remove_if_empty_command(key.parent)} && {remove_if_empty_command(root)}'


def purge_joined_topics(root, removed):
    paths = [root / name for name in ('joined-topics.json', 'joined-topics.lock')]
    for path in [path for path in paths if path.exists()]:
        path.unlink()
        removed.append(str(path))


def report_nothing_installed(root, project):
    print(json.dumps({'action': 'uninstall', 'bindings_removed': [], 'removed': [], 'kept': [], 'purge_key_command': None,
                      'note': 'Nothing is installed at ' + str(root) + ' for ' + str(project)}))


def remaining_paths(root):
    """List what stays without traversing unknown directories such as a manual virtual environment."""
    if not root.is_dir():
        return []
    paths = [*root.iterdir()]
    env = root / '.env'
    if env.is_dir() and not env.is_symlink():
        paths.extend(env.iterdir())
    return sorted({str(path) for path in paths})


def clean_removed_root(root):
    if (root / 'config.json').exists() or (root / 'install-manifest.json').exists():
        return
    remove_generated_state(root, [])
    prune_empty_directories(root)


def finish_removal_waiting(root):
    """Wait for an active uninstall or command to release the root lock, then clear any removed root residue."""
    try:
        with directory_lock(canonical_path(root), fcntl.LOCK_EX):
            clean_removed_root(root)
    except (SetupError, OSError):
        return


def remove_legacy_lock_files(base, kind):
    """Earlier releases left empty lock files; they coordinate nothing with directory locks."""
    for name in LEGACY_LOCK_FILES[kind]:
        path = base / name
        if not path.is_symlink() and path.is_file() and not path.stat().st_size:
            path.unlink()


def prune_empty_directories(root):
    for directory in (root / 'state/clients', root / 'state', root / 'bin', root / '.env', root):
        if directory.is_dir() and not directory.is_symlink() and not any(directory.iterdir()):
            directory.rmdir()


def legacy_callback(hook, root):
    binding = managed_binding(hook.get('command', ''))
    return hook.get('type') == 'command' and binding is not None and binding[:2] == (str(root), '--profile')


def session_directories(root):
    directory = root / 'state'
    if directory.is_symlink() or not directory.is_dir():
        return []
    return [session for session in directory.iterdir()
            if not session.is_symlink() and session.is_dir() and re.fullmatch(r'[a-f0-9]{64}', session.name)]


def generated_topic_paths(session):
    return [session / 'exchange.json', *sorted(session.glob('topic-*.json'))]


def refuse_busy_session_locks(root):
    """A held receiver lock only means an open session is listening, and that receiver stops by itself."""
    for session in session_directories(root):
        for lock in [session / 'exchange.lock', session / 'connection-probe.lock', *session.glob('topic-*.lock')]:
            if lock.is_symlink() or not lock.is_file():
                continue
            descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise SetupError('Session lock in use; stop hooks before uninstall') from None
            finally:
                os.close(descriptor)


def unconfirmed_work(root):
    """List delivered messages no session has confirmed; removal keeps this record and never confirms it."""
    from polyagent_channels.exchange import read_state

    work = []
    for session in session_directories(root):
        for path in generated_topic_paths(session):
            try:
                state = read_state(path)
            except (OSError, ValueError, TypeError, KeyError):
                continue
            if state['pending']:
                work.append({'session_id': state['session_id'], 'channel': state['channel'], 'conversation_id': state['conversation_id'],
                             'message_ids': state['pending'], 'state_path': str(path)})
    return work


def is_empty_regular_stats(details):
    return stat.S_ISREG(details.st_mode) and not details.st_size and details.st_nlink == 1


def is_empty_regular_file(path):
    if path.is_symlink() or not path.is_file():
        return False
    return is_empty_regular_stats(path.stat())


def is_generated_lock(path):
    """The product's locks are empty files with these exact names; any other file is left alone."""
    return is_empty_regular_file(path) and is_generated_lock_name(path.name)


def unlink_idle_lock(lock):
    """Unlink LOCK only if nobody holds it; every holder re-checks its inode, so exclusion stays intact."""
    if not is_empty_regular_file(lock):
        return False
    descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.unlink()
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(descriptor)


def is_generated_lock_name(name):
    if name in ('exchange.lock', 'receiver.lock', OWNER_LOCK_FILE, 'connection-probe.lock'):
        return True
    return bool(re.fullmatch(r'topic-[a-f0-9]{64}\.lock', name))


def is_generated_session_file(path):
    """Recognize session files by their expected names, paths and contents."""
    from polyagent_channels.exchange import read_state

    if path.is_symlink() or not path.is_file():
        return False
    if path.name == 'last-hook.json':
        return valid_diagnostic(path)
    if path.name == 'connection-probe.json':
        return valid_connection_probe(path)
    if path.suffix == '.lock':
        return is_generated_lock(path)
    try:
        return path in generated_topic_paths(path.parent) and bool(read_state(path))
    except (OSError, ValueError, TypeError, KeyError):
        return False


def discard_command(root, unconfirmed):
    """Name exact verified files, and only directories they empty, so dropping the record stays an explicit, narrow choice."""
    if not unconfirmed:
        return None
    sessions = sorted({Path(item['state_path']).parent for item in unconfirmed})
    files = [path for session in sessions for path in sorted(session.iterdir()) if is_generated_session_file(path)]
    emptied = [session for session in sessions if all(path in files for path in session.iterdir())]
    state = root / 'state'
    if all(path in emptied for path in state.iterdir()):
        emptied.append(state)
    return shlex.join(['rm', '--', *map(str, files)]) + discard_cleanup(root, state, emptied)


def discard_cleanup(root, state, emptied):
    if not emptied:
        return ''
    cleanup = ' && ' + shlex.join(['rmdir', '--', *map(str, emptied)])
    if state not in emptied:
        return cleanup
    return f'{cleanup} && {remove_if_empty_command(root)}'


DIAGNOSTIC_REQUIRED_FIELDS = frozenset({'timestamp', 'state', 'session_id'})
DIAGNOSTIC_OPTIONAL_FIELDS = frozenset({'callback_id', 'owner_pid', 'outage'})
DIAGNOSTIC_STATES = frozenset({'absent', 'expired', 'starting', 'wait', 'waiting', 'callback_observed', 'peer',
                               'error', 'config_error', 'notify_failed', 'notified'})
OUTAGE_FIELDS = frozenset({'since', 'told', 'cause'})


def valid_diagnostic(path):
    if not is_local_diagnostic_file(path):
        return False
    data = read_diagnostic_document(path)
    if data is None:
        return False
    return valid_diagnostic_record(data, path.parent)


def is_local_diagnostic_file(path):
    if path.is_symlink():
        return False
    parent = path.parent
    if parent.is_symlink():
        return False
    return is_bounded_regular_file(path)


def is_bounded_regular_file(path):
    try:
        details = path.lstat()
    except OSError:
        return False
    mode = details.st_mode
    if not stat.S_ISREG(mode):
        return False
    return details.st_size <= STATE_MAX_BYTES


def read_diagnostic_document(path):
    try:
        data = settings_document(path)
    except (OSError, ValueError, RecursionError):
        return None
    if not data:
        return None
    return data


def valid_diagnostic_record(data, directory):
    if set(data) - DIAGNOSTIC_OPTIONAL_FIELDS != DIAGNOSTIC_REQUIRED_FIELDS:
        return False
    if not valid_diagnostic_session(data['session_id'], directory.name):
        return False
    if not is_finite_time(data['timestamp']):
        return False
    if not valid_diagnostic_state(data['state']):
        return False
    if not valid_callback_id(data):
        return False
    if not valid_owner_pid(data):
        return False
    return valid_outage(data)


def valid_diagnostic_session(session_id, directory_name):
    if not is_session_id(session_id):
        return False
    encoded = session_id.encode('ascii')
    return digest(encoded) == directory_name


def valid_diagnostic_state(state):
    if type(state) is not str:
        return False
    return state in DIAGNOSTIC_STATES


def valid_callback_id(data):
    if 'callback_id' not in data:
        return True
    callback = data['callback_id']
    if callback is None:
        return True
    return is_session_id(callback)


def valid_owner_pid(data):
    if 'owner_pid' not in data:
        return True
    owner = data['owner_pid']
    return type(owner) is int and owner > 0


def valid_outage(data):
    if 'outage' not in data:
        return True
    outage = data['outage']
    if type(outage) is not dict:
        return False
    if set(outage) != OUTAGE_FIELDS:
        return False
    return valid_outage_fields(outage)


def valid_outage_fields(outage):
    if not is_finite_time(outage['since']):
        return False
    if type(outage['told']) is not bool:
        return False
    return valid_outage_cause(outage['cause'])


def is_finite_time(value):
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def valid_outage_cause(cause):
    if type(cause) is not str:
        return False
    return bool(cause.strip())


def remove_generated_state(root, removed):
    pointers = root / 'state/clients'
    if pointers.is_dir() and not pointers.is_symlink():
        for pointer in pointers.iterdir():
            if pointer.name.isdecimal() and pointer.is_file():
                pointer.unlink()
    for session in session_directories(root):
        safe = True
        for state in generated_topic_paths(session):
            safe = remove_generated_topic(state, removed) and safe
        diagnostic = session / 'last-hook.json'
        if safe and valid_diagnostic(diagnostic):
            diagnostic.unlink()
            removed.append(str(diagnostic))
        probe = session / 'connection-probe.json'
        if safe and valid_connection_probe(probe):
            probe.unlink()
            removed.append(str(probe))
        remove_idle_locks(session)
        if not any(session.iterdir()):
            session.rmdir()
    remove_orphan_membership_lock(root, removed)


def remove_orphan_membership_lock(root, removed):
    if (root / 'joined-topics.json').exists() or (root / 'joined-topics.json').is_symlink():
        return
    lock = root / 'joined-topics.lock'
    if unlink_idle_lock(lock):
        removed.append(str(lock))


def remove_idle_locks(session):
    """Unlink only locks nobody holds; every holder re-checks its inode, so exclusion stays intact."""
    for lock in session.glob('*.lock'):
        if is_generated_lock_name(lock.name):
            unlink_idle_lock(lock)


def valid_connection_probe(path):
    from polyagent_channels.exchange import validate_session_id

    if path.is_symlink() or not path.is_file():
        return False
    try:
        data = json.loads(path.read_text())
        return (set(data) == {'session_id'}
                and digest(validate_session_id(data['session_id']).encode('ascii')) == path.parent.name)
    except (OSError, ValueError, TypeError, KeyError):
        return False


def readable_topic_record(state):
    from polyagent_channels.exchange import read_state

    try:
        return read_state(state)
    except (OSError, ValueError, TypeError, KeyError):
        return None


def try_lock_empty_regular(descriptor):
    if not is_empty_regular_stats(os.fstat(descriptor)):
        return False
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


@contextmanager
def idle_topic_lock(lock):
    if not lock.exists() and not lock.is_symlink():
        yield True
        return
    if lock.is_symlink():
        yield False
        return
    descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        yield try_lock_empty_regular(descriptor)
    finally:
        os.close(descriptor)


def unlink_unchanged_topic(state, record, removed):
    from polyagent_channels.exchange import read_state

    if record is not None and read_state(state) == record:
        state.unlink()
        removed.append(str(state))


def remove_generated_topic(state, removed):
    record = readable_topic_record(state)
    # Unknown state also protects the session's diagnostics.
    if state.is_symlink() or (state.exists() and (record is None or record['pending'])):
        return False
    with idle_topic_lock(state.with_suffix('.lock')) as unlocked:
        if unlocked:
            unlink_unchanged_topic(state, record, removed)
        return unlocked
