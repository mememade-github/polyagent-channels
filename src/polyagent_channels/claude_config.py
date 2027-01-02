"""Claude Code project settings, hook ownership and local MCP tool registration."""
from pathlib import Path
import shlex
import shutil
import subprocess

from polyagent_channels.client_config import json_bytes
from polyagent_channels.codex_config import SetupError, missing_root_hint
from polyagent_channels.exchange import RECEPTION_TIMEOUT
from polyagent_channels.identity import is_identifier
from polyagent_channels.native_settings import canonical_path, settings_document, wrapper_content

REGISTRY_COMMAND_SECONDS = 60
CLAUDE_EVENTS = ('SessionStart', 'Stop', 'SessionEnd')
SESSION_CONTEXT_COMMAND = 'session-context'
HOOK_COMMANDS = ('hook', SESSION_CONTEXT_COMMAND)
# Claude Code ends a SessionEnd hook about 1.5 s after it starts, whatever this allows.
PLAIN_CALLBACK_SECONDS = 5
MCP_NAME = 'channels'
CLAUDE_TOOL_RULE = 'mcp__channels'
LEGACY_CALLBACK_KIND = '--profile'
# install --replace may replace callbacks of these kinds; without it they conflict.
REPLACEABLE_WITH_FLAG = (LEGACY_CALLBACK_KIND,)


class RegistryError(SetupError):
    """An inconclusive registry lookup cannot be retried as a new installation."""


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
        raise RegistryError('claude command not found; run this from the Claude Code environment')
    return subprocess.run([executable, *arguments], cwd=project, stdin=subprocess.DEVNULL,
                          capture_output=True, timeout=REGISTRY_COMMAND_SECONDS)


def lookup_failure(reason, stderr):
    # Native diagnostics can contain private project settings.
    detail = 'unavailable' if stderr is None else f'{len(stderr)} bytes'
    return RegistryError(f'Claude registry lookup failed ({reason}, stderr {detail}). '
                         f'Check the project with claude mcp get {MCP_NAME} before retrying.')


def claude_tool_registration(project, wrapper):
    """Return 'absent', 'owned' or 'foreign' for the channels server visible in this project."""
    try:
        done = claude_command(project, 'mcp', 'get', MCP_NAME)
    except subprocess.TimeoutExpired as error:
        raise lookup_failure(f'timeout after {error.timeout}s', error.stderr) from None
    except OSError as error:
        raise lookup_failure(f'{type(error).__name__} (errno {error.errno})', None) from None
    if done.returncode == 1 and done.stdout == b'' and missing_server_diagnostic(done.stderr):
        return 'absent'
    if done.returncode < 0:
        raise lookup_failure(f'signal {-done.returncode}', done.stderr)
    if done.returncode:
        raise lookup_failure(f'exit {done.returncode}', done.stderr)
    if not done.stdout.strip():
        raise lookup_failure('exit 0 with empty output', done.stderr)
    try:
        lines = done.stdout.decode().splitlines()
    except UnicodeDecodeError:
        raise lookup_failure('exit 0 with invalid UTF-8', done.stderr) from None
    parts = (line.partition(':') for line in lines)
    fields = {name.strip(): value.strip() for name, ignored, value in parts}
    owned = (fields.get('Scope', '').startswith('Local') and fields.get('Command') == str(wrapper)
             and fields.get('Args') == '--client claude mcp')
    return 'owned' if owned else 'foreign'


def missing_server_diagnostic(stderr):
    """Claude varies the advice with the other servers visible in the project."""
    try:
        message = stderr.decode()
    except UnicodeDecodeError:
        return False
    prefix = f'No MCP server named "{MCP_NAME}". '
    if not message.startswith(prefix):
        return False
    trailing = message.removeprefix(prefix)
    advice, newline, extra = trailing.partition('\n')
    return newline == '\n' and not extra and '\r' not in advice and bool(advice.strip())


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


def binding_mismatch(path, command):
    hooks = settings_document(path).get('hooks', {})
    wanted = claude_callbacks(command)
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
