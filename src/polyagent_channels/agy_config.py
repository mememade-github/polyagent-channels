"""Workspace-only Antigravity bindings. Each document owns one named entry."""
import hashlib
import json
import shlex

from polyagent_channels.codex_config import SetupError
from polyagent_channels.stdio_tools import TOOLS

MCP_PATH = '.agents/mcp_config.json'
HOOKS_FILE = 'hooks.json'
HOOK_GROUP = 'polyagent-channels'
SERVER = 'channels'
ENTRY_FILES = {SERVER: MCP_PATH, HOOK_GROUP: f'.agents/{HOOKS_FILE}'}
HOOK_TIMEOUT = 5
START = ('In an interactive Antigravity CLI conversation start the channels receiver once with run_command '
         '(IsDaemon true, WaitMsBeforeAsync 1000). Run this exact command in the project: ')


def receiver_command(wrapper):
    return shlex.join([str(wrapper), '--client', 'agy', 'watch', '--redeliver'])


def startup(wrapper):
    command = shlex.join([str(wrapper), '--client', 'agy', 'session-context'])
    return {'SessionStart': [{'type': 'command', 'command': command, 'timeout': HOOK_TIMEOUT}]}


def registration(wrapper):
    eager = {tool['name']: {'eager': True} for tool in TOOLS}
    return {'command': str(wrapper), 'args': ['--client', 'agy', 'mcp'], 'tools': eager}


def unique_mapping(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise SetupError('Duplicate Antigravity settings key. Preserving the file.')
    return result


def reject_constant(value):
    raise SetupError('Invalid Antigravity JSON number. Preserving the file.')


def document(path):
    if path.is_symlink():
        raise SetupError('Refusing symlink destination')
    if not path.exists():
        return {}
    content = path.read_text(encoding='utf-8')
    value = json.loads(content, object_pairs_hook=unique_mapping, parse_constant=reject_constant)
    if not isinstance(value, dict):
        raise SetupError('Expected an Antigravity JSON object. Preserving the file.')
    return value


def servers(settings):
    entries = settings.get('mcpServers', {})
    if not isinstance(entries, dict):
        raise SetupError('Invalid Antigravity mcpServers. Preserving the file.')
    return entries


def mismatch(path, root):
    wrapper = root / 'bin/channels'
    entries = servers(document(path))
    expected = signatures(wrapper)
    if fingerprint(entries.get(SERVER)) != expected[SERVER]:
        return 'mcp', 'registration_mismatch'
    try:
        hooks = document(path.with_name(HOOKS_FILE))
    except (OSError, ValueError):
        return 'SessionStart', 'binding_unreadable_or_invalid'
    if fingerprint(hooks.get(HOOK_GROUP)) != expected[HOOK_GROUP]:
        return 'SessionStart', 'receiver_mismatch'
    return None


def fingerprint(entry):
    serialized = json.dumps(entry, sort_keys=True, allow_nan=False)
    digest = hashlib.sha256(serialized.encode())
    return digest.hexdigest()


def signatures(wrapper):
    return {SERVER: fingerprint(registration(wrapper)), HOOK_GROUP: fingerprint(startup(wrapper))}


def verify_entry(entries, key, record):
    if key not in entries:
        return
    known = [record[name] for name in ('agy_entries', 'agy_pending') if name in record]
    if fingerprint(entries[key]) not in [values.get(key) for values in known]:
        raise SetupError(f'Antigravity entry {key} in {ENTRY_FILES[key]} is unowned or changed. '
                         'Preserving it. Check the original client root and install manifest. '
                         'If the root was lost, follow REFERENCE.md#uninstall before reinstalling.')


def owned_documents(path, record):
    settings = document(path)
    hooks = document(path.with_name(HOOKS_FILE))
    verify_entry(servers(settings), SERVER, record)
    verify_entry(hooks, HOOK_GROUP, record)
    return settings, hooks


def installation(path, wrapper, record):
    settings, hooks = owned_documents(path, record)
    hooks_path = path.with_name(HOOKS_FILE)
    directory = path.parent
    created = {'directory': not directory.exists(), 'file': not path.exists(),
               'hooks_file': not hooks_path.exists(), 'mcpServers': 'mcpServers' not in settings}
    settings.setdefault('mcpServers', {})[SERVER] = registration(wrapper)
    hooks[HOOK_GROUP] = startup(wrapper)
    return settings, hooks, [item for item, needed in created.items() if needed]


def removal(path, record):
    settings, hooks = owned_documents(path, record)
    entries = servers(settings)
    changed = entries.pop(SERVER, None) is not None
    if changed and not entries and 'mcpServers' in record.get('created', []):
        del settings['mcpServers']
    hooks_changed = hooks.pop(HOOK_GROUP, None) is not None
    return settings, changed, hooks, hooks_changed
