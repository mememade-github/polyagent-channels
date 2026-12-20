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
CREATED_ITEMS = frozenset({'directory', 'file', 'hooks_file', 'mcpServers'})
HOOK_CREATED = frozenset({'directory', 'hooks_file'})
MCP_CREATED = frozenset({'directory', 'file', 'mcpServers'})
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


def hooks_path(path):
    return path.with_name(HOOKS_FILE)


def encoded_document(data):
    text = json.dumps(data, indent=2, ensure_ascii=False) + '\n'
    return text.encode()


def remaining_json(data, item, created):
    if data or item not in created:
        return encoded_document(data)
    return None


def record_matches(record, wrapper):
    if 'agy_pending' in record or 'agy_pending_created' in record:
        return False
    return record.get('agy_entries') == signatures(wrapper)


def hook_checkpoint(record, created):
    written = HOOK_CREATED.intersection(created)
    committed = sorted(written.union(record['created']))
    checkpoint = {**record, 'created': committed}
    set_pending_created(checkpoint, sorted(set(created) - written))
    return checkpoint


def finalize_record(record):
    record['agy_entries'] = record.pop('agy_pending')
    record.pop('agy_pending_created', None)


def set_pending_created(record, pending):
    if pending:
        record['agy_pending_created'] = pending
        return
    record.pop('agy_pending_created', None)


def signature_for(record, field, key):
    values = record.get(field)
    if not isinstance(values, dict):
        return None
    value = values.get(key)
    if not isinstance(value, str):
        return None
    return value


def verify_entry(entries, key, record):
    if key not in entries:
        return
    known = {signature_for(record, field, key) for field in ('agy_entries', 'agy_pending')}
    if fingerprint(entries[key]) not in known:
        raise SetupError(f'Antigravity entry {key} in {ENTRY_FILES[key]} is unowned or changed. '
                         'Preserving it. Check the original client root and install manifest. '
                         'If the root was lost, follow REFERENCE.md#uninstall before reinstalling.')


def pending_matches(entries, key, record):
    expected = signature_for(record, 'agy_pending', key)
    if expected is None or key not in entries:
        return False
    return fingerprint(entries[key]) == expected


def created_items(value):
    if not isinstance(value, list):
        return set()
    return {item for item in value if isinstance(item, str) and item in CREATED_ITEMS}


def update_removed_servers(settings, entries, changed, created):
    if not changed:
        return
    if not entries and 'mcpServers' in created:
        del settings['mcpServers']
        return
    settings['mcpServers'] = entries


class SettingsDocument:
    """Workspace MCP configuration document and its owned channels server entry."""

    def __init__(self, content):
        self._content = content

    def verify(self, record):
        verify_entry(servers(self._content), SERVER, record)

    def pending_created(self, record):
        if pending_matches(servers(self._content), SERVER, record):
            return MCP_CREATED
        return frozenset()

    def record_entry(self, entries):
        configured = servers(self._content)
        if SERVER in configured:
            entries[SERVER] = fingerprint(configured[SERVER])

    def missing_created(self, path, committed):
        candidates = {
            'file': not path.exists(),
            'mcpServers': 'mcpServers' not in self._content,
        }
        return {item for item, needed in candidates.items() if needed and item not in committed}

    def install(self, path, wrapper):
        configured = {**servers(self._content), SERVER: registration(wrapper)}
        updated = {**self._content, 'mcpServers': configured}
        return path, encoded_document(updated)

    def removal_decision(self, path, created):
        updated = dict(self._content)
        entries = dict(servers(updated))
        changed = entries.pop(SERVER, None) is not None
        update_removed_servers(updated, entries, changed, created)
        body = remaining_json(updated, 'file', created)
        return path, changed, body, created


class HooksDocument:
    """Workspace hooks document and its owned polyagent-channels hook group."""

    def __init__(self, content):
        self._content = content

    def verify(self, record):
        verify_entry(self._content, HOOK_GROUP, record)

    def pending_created(self, record):
        if pending_matches(self._content, HOOK_GROUP, record):
            return HOOK_CREATED
        return frozenset()

    def record_entry(self, entries):
        if HOOK_GROUP in self._content:
            entries[HOOK_GROUP] = fingerprint(self._content[HOOK_GROUP])

    def missing_created(self, path, committed):
        target = hooks_path(path)
        if not target.exists() and 'hooks_file' not in committed:
            return {'hooks_file'}
        return set()

    def install(self, path, wrapper):
        updated = {**self._content, HOOK_GROUP: startup(wrapper)}
        return hooks_path(path), encoded_document(updated)

    def removal_decision(self, path, created):
        updated = dict(self._content)
        changed = updated.pop(HOOK_GROUP, None) is not None
        body = remaining_json(updated, 'hooks_file', created)
        return hooks_path(path), changed, body, created


class OwnedDocuments:
    """Verified Antigravity workspace documents sharing one ownership record."""

    def __init__(self, documents):
        self._documents = tuple(documents)

    def verify(self, record):
        for item in self._documents:
            item.verify(record)

    def prepare_installation(self, path, wrapper, record, existing):
        committed = self.effective_created(existing)
        created = self.missing_created(path, committed)
        record['created'] = committed
        record['agy_entries'] = self.verified_entries()
        record['agy_pending'] = signatures(wrapper)
        set_pending_created(record, created)
        return self.serialized_documents(path, wrapper), created

    def removal_decisions(self, path, record):
        created = self.effective_created(record)
        documents = self._documents
        return [item.removal_decision(path, created) for item in documents]

    def effective_created(self, record):
        committed = created_items(record.get('created'))
        recovered = self.verified_pending_created(record)
        return sorted(committed.union(recovered))

    def verified_pending_created(self, record):
        pending = created_items(record.get('agy_pending_created'))
        if not pending:
            return set()
        allowed = set()
        for item in self._documents:
            items = item.pending_created(record)
            allowed.update(items)
        return pending.intersection(allowed)

    def verified_entries(self):
        entries = {}
        for item in self._documents:
            item.record_entry(entries)
        return entries

    def missing_created(self, path, committed):
        directory = path.parent
        missing = set()
        if not directory.exists() and 'directory' not in committed:
            missing.add('directory')
        for item in self._documents:
            items = item.missing_created(path, committed)
            missing.update(items)
        return sorted(missing)

    def serialized_documents(self, path, wrapper):
        documents = self._documents
        return dict(item.install(path, wrapper) for item in documents)


def prepare_installation(path, wrapper, record, existing):
    workspace = owned_documents(path, existing)
    return workspace.prepare_installation(path, wrapper, record, existing)


def removal_decisions(path, record):
    workspace = owned_documents(path, record)
    return workspace.removal_decisions(path, record)


def owned_documents(path, record):
    settings = SettingsDocument(document(path))
    hooks = HooksDocument(document(hooks_path(path)))
    workspace = OwnedDocuments((hooks, settings))
    workspace.verify(record)
    return workspace
