"""Synthetic bundled installer lifecycle and preservation checks."""
import argparse
import concurrent.futures
import contextlib
import fcntl
from functools import partial
import hashlib
import http.server
import json
import os
from pathlib import Path
import re
import runpy
import shlex
import shutil
import socket
import subprocess
import sys
import time
import threading
import tomllib
from types import SimpleNamespace
import zipfile
import zipimport

import httpx
import pytest

from helpers import open_exchange, record_delivery, remember_topic
from polyagent_channels import agy_config, claude_config, cli, exchange, membership, setup
from polyagent_channels.claude_config import RegistryError
from polyagent_channels.native_settings import canonical_path, wrapper_content
from polyagent_channels.stdio_tools import session_context
from polyagent_channels.setup import main as setup_main
from polyagent_channels.setup import (CLAUDE_TOOL_RULE, CODEX_SETTING, NEXT_STEP, PLAIN_CALLBACK_SECONDS, SetupError, codex_block,
                                      finish_removal_waiting, hook_binding_status, installed_project, command_lock, installation_lock)

ROOT = Path(__file__).resolve().parents[1]
CLAUDE_ABSENT = b'No MCP server named "channels". Run `claude mcp add` to add one.\n'
FAKE_CLAUDE = """#!/usr/bin/env python3
import json, os, pathlib, sys
store = pathlib.Path(os.environ['FAKE_CLAUDE_STORE']) / (str(pathlib.Path.cwd()).replace('/', '_') + '.json')
arguments = sys.argv[1:]
if arguments[:2] == ['mcp', 'get']:
    if not store.exists():
        sys.stderr.buffer.write(os.environ['FAKE_CLAUDE_ABSENT'].encode())
        sys.exit(1)
    entry = json.loads(store.read_text())
    print('channels:\\n  Scope: ' + entry['scope'] + '\\n  Command: ' + entry['command'] + '\\n  Args: ' + ' '.join(entry['args']))
elif arguments[:2] == ['mcp', 'add']:
    separator = arguments.index('--')
    store.parent.mkdir(parents=True, exist_ok=True)
    store.write_text(json.dumps({'scope': 'Local config', 'command': arguments[separator + 1], 'args': arguments[separator + 2:]}))
elif arguments[:2] == ['mcp', 'remove']:
    store.unlink()
else:
    sys.exit(2)
"""


@pytest.fixture(scope='module')
def artifact(tmp_path_factory):
    path = tmp_path_factory.mktemp('bundle') / 'harness.pyz'
    runpy.run_path(str(ROOT / 'scripts/build_harness.py'))['build'](path, ROOT)
    return path


@pytest.fixture(autouse=True)
def synthetic_claude(tmp_path_factory, monkeypatch):
    """Tests never reach the real client registry: the first claude on PATH records to a temp directory."""
    directory = tmp_path_factory.mktemp('fake-claude')
    executable = directory / 'claude'
    executable.write_text(FAKE_CLAUDE)
    executable.chmod(0o700)
    monkeypatch.setenv('PATH', str(directory) + os.pathsep + os.environ['PATH'])
    monkeypatch.setenv('FAKE_CLAUDE_STORE', str(directory / 'store'))
    monkeypatch.setenv('FAKE_CLAUDE_ABSENT', CLAUDE_ABSENT.decode())
    return directory / 'store'


@pytest.fixture(params=[
    CLAUDE_ABSENT.decode(),
    'No MCP server named "channels". Configured servers: synthetic server (2), 두번째, 이름\n',
    'No MCP server named "channels". Did you mean "channels-2"? Run `claude mcp list` to see all.\n',
    'No MCP server named "channels". .mcp.json servers are awaiting approval — run `claude` in this directory to review them.\n',
], ids=['empty', 'configured', 'similar', 'pending'])
def claude_absence(request):
    """Replay Claude Code 2.1.358 diagnostics from isolated registries with synthetic names."""
    return request.param


def test_claude_reinstall_and_remove_owned_registration(artifact, tmp_path, synthetic_claude, claude_absence, monkeypatch):
    monkeypatch.setenv('FAKE_CLAUDE_ABSENT', claude_absence)
    invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).check_returncode()
    entry, = registered(synthetic_claude)
    repeated = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    repeated.check_returncode()
    assert json.loads(repeated.stdout)['status'] == 'already_installed'
    uninstall_project(artifact, tmp_path, tmp_path).check_returncode()
    assert not entry.exists()


def test_claude_uninstall_after_registration_disappears(artifact, tmp_path, synthetic_claude, claude_absence, monkeypatch):
    invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).check_returncode()
    entry, = registered(synthetic_claude)
    entry.unlink()
    monkeypatch.setenv('FAKE_CLAUDE_ABSENT', claude_absence)
    uninstall_project(artifact, tmp_path, tmp_path).check_returncode()
    assert not (tmp_path / '.claude/settings.local.json').exists()
    assert not (tmp_path / 'root').exists()


def changed_archive(artifact, destination):
    destination.write_bytes(artifact.read_bytes())
    with zipfile.ZipFile(destination, 'a') as archive:
        archive.writestr('synthetic-release', 'different')
    return destination


def claude_target(state, artifact, tmp_path, store, monkeypatch):
    project = project_directory(tmp_path / 'project')
    arguments = list(map(str, args(tmp_path, project=project)))
    if state != 'fresh':
        invoke(artifact, 'install', *arguments, cwd=project).check_returncode()
        entry, = registered(store)
        entry.unlink()
    if state == 'upgrade':
        artifact = changed_archive(artifact, tmp_path / 'updated.pyz')
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    return arguments


def observe_claude_command(command, events, project, *arguments):
    events.append(arguments[1])
    return command(project, *arguments)


def record_completed_write(write, events, path, *arguments, **settings):
    result = write(path, *arguments, **settings)
    events.append(path)
    return result


@pytest.mark.parametrize('state', ['fresh', 'upgrade', 'repair'])
def test_claude_lookup_before_writes_and_add_after_ownership(state, artifact, tmp_path, synthetic_claude, monkeypatch):
    arguments = claude_target(state, artifact, tmp_path, synthetic_claude, monkeypatch)
    events = []
    observe = partial(observe_claude_command, claude_config.claude_command, events)
    record = partial(record_completed_write, setup.atomic_write, events)
    manifest = tmp_path / 'root/install-manifest.json'
    monkeypatch.setattr(claude_config, 'claude_command', observe)
    monkeypatch.setattr(setup, 'atomic_write', record)
    assert setup_main(['install', *arguments]) == 0
    first_write = next(index for index, event in enumerate(events) if isinstance(event, Path))
    expected = ['get']
    if state == 'repair':
        expected.append('get')
    assert events[:first_write] == expected
    assert 'get' not in events[first_write:]
    manifest_written = events.index(manifest)
    assert manifest_written < events.index('add')
    assert registered(synthetic_claude)


def refuse_claude_lookup(calls, lookup, reply, project, *arguments):
    calls.append(arguments)
    if len(calls) < lookup:
        return subprocess.CompletedProcess(arguments, 1, b'', CLAUDE_ABSENT)
    return subprocess.CompletedProcess(arguments, *reply)


@pytest.mark.parametrize('state, lookup', [('fresh', 1), ('upgrade', 1), ('repair', 1), ('repair', 2)])
@pytest.mark.parametrize('reply, diagnostic', [
    ((1, b'', b'inconclusive'), 'Claude registry lookup failed'),
    ((0, b'channels:\n  Scope: User config\n  Command: /bin/true\n', b''), 'Another MCP server'),
])
def test_claude_refusal_before_writes(state, lookup, reply, diagnostic, artifact, tmp_path,
                                      synthetic_claude, monkeypatch, capsys):
    arguments = claude_target(state, artifact, tmp_path, synthetic_claude, monkeypatch)
    before = tree_snapshot(*tmp_path.iterdir(), synthetic_claude.parent)
    calls = []

    refuse = partial(refuse_claude_lookup, calls, lookup, reply)
    monkeypatch.setattr(claude_config, 'claude_command', refuse)
    assert setup_main(['install', *arguments]) == 1
    assert diagnostic in capsys.readouterr().err
    expected = lookup
    if state == 'repair' and reply[0] == 0:
        expected = 2  # A visible foreign entry fails reuse, then the final lookup refuses installation.
    assert calls == [('mcp', 'get', 'channels')] * expected
    assert tree_snapshot(*tmp_path.iterdir(), synthetic_claude.parent) == before


def test_claude_repair_refuses_conflicting_owner(artifact, tmp_path, synthetic_claude, monkeypatch, capsys):
    arguments = claude_target('repair', artifact, tmp_path, synthetic_claude, monkeypatch)
    other = project_directory(tmp_path / 'other')
    invoke(artifact, 'install', *args(other), cwd=other).check_returncode()
    settings = tmp_path / 'project/.claude/settings.local.json'
    data = json.loads(settings.read_bytes())
    competing = json.loads((other / '.claude/settings.local.json').read_bytes())
    data['hooks']['Stop'].extend(competing['hooks']['Stop'])
    settings.write_text(json.dumps(data))
    before = tree_snapshot(tmp_path, synthetic_claude)
    for action in ('plan', 'install'):
        assert setup_main([action, *arguments]) == 1
        assert 'Native scope conflict at Stop' in capsys.readouterr().err
        assert tree_snapshot(tmp_path, synthetic_claude) == before


def test_claude_repair_restores_tool_permission(artifact, tmp_path, synthetic_claude, monkeypatch):
    arguments = claude_target('repair', artifact, tmp_path, synthetic_claude, monkeypatch)
    settings = tmp_path / 'project/.claude/settings.local.json'
    data = json.loads(settings.read_bytes())
    data['permissions']['allow'] = ['Read']
    settings.write_text(json.dumps(data))
    before = tree_snapshot(tmp_path, synthetic_claude)
    assert setup_main(['plan', *arguments]) == 0
    assert tree_snapshot(tmp_path, synthetic_claude) == before
    assert setup_main(['install', *arguments]) == 0
    assert json.loads(settings.read_bytes())['permissions']['allow'] == ['Read', CLAUDE_TOOL_RULE]
    assert registered(synthetic_claude)


def fail_claude_add(command, project, *arguments):
    if arguments[1] == 'add':
        return subprocess.CompletedProcess(arguments, 1, b'', b'')
    return command(project, *arguments)


@pytest.mark.parametrize('recovery', ['reinstall', 'uninstall'])
def test_failed_claude_add_remains_removable(recovery, artifact, tmp_path, synthetic_claude, monkeypatch):
    fail_add = partial(fail_claude_add, claude_config.claude_command)
    with monkeypatch.context() as patch:
        patch.setattr(sys, 'argv', [str(artifact)])
        patch.setattr(claude_config, 'claude_command', fail_add)
        assert setup_main(['install', *map(str, args(tmp_path))]) == 1
    assert (tmp_path / 'root/install-manifest.json').is_file()
    assert not registered(synthetic_claude)
    if recovery == 'reinstall':
        invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).check_returncode()
        assert registered(synthetic_claude)
    uninstall_project(artifact, tmp_path, tmp_path).check_returncode()
    assert not registered(synthetic_claude)
    assert not (tmp_path / 'root').exists()
    assert not (tmp_path / '.claude/settings.local.json').exists()


@pytest.mark.parametrize('action', ['plan', 'install', 'uninstall'])
def test_failed_claude_lookup_stops_before_retry_or_change(artifact, tmp_path, synthetic_claude, monkeypatch, capsys, action):
    arguments = list(map(str, args(tmp_path)))
    invoke(artifact, 'install', *arguments, cwd=tmp_path).check_returncode()
    before = tree_snapshot(tmp_path, synthetic_claude)
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    calls = []

    def interrupted(project, *command):
        calls.append(command)
        return subprocess.CompletedProcess(command, -15, b'', b'')

    monkeypatch.setattr(claude_config, 'claude_command', interrupted)
    assert setup_main([action, *arguments]) == 1
    assert calls == [('mcp', 'get', 'channels')]
    diagnostic = capsys.readouterr().err
    assert 'signal 15' in diagnostic
    assert 'claude mcp get channels' in diagnostic
    assert tree_snapshot(tmp_path, synthetic_claude) == before


@pytest.mark.parametrize(('code', 'output', 'error'), [
    (1, b'', b''),
    (1, b'', b'private diagnostic'),
    (1, b'', b'\nClaude configuration file at /tmp/test/.claude.json is corrupted: JSON Parse error: Unexpected EOF\n'
             b'The corrupted file has already been backed up.\n\n'
             b'Configuration error in /tmp/test/.claude.json: JSON Parse error: Unexpected EOF\n'
             b'No backup of this file was found.\n'
             b'Fix the JSON in /tmp/test/.claude.json, or move the file aside to start with default settings.\n'),
    (1, b'', CLAUDE_ABSENT.replace(b'"channels"', b'"channels-2"')),
    (1, b'', b'No MCP server named "channels".\n'),
    (1, b'', b'No MCP server named "channels". \t \n'),
    (1, b'', b'No MCP server named "channels".Advice\n'),
    (1, b'', b'No MCP server named "channels". \xff\n'),
    (1, b'', b'private diagnostic ' + CLAUDE_ABSENT),
    (1, b'', b'private diagnostic\n' + CLAUDE_ABSENT),
    (1, b'', CLAUDE_ABSENT + b'private diagnostic\n'),
    (1, b'', CLAUDE_ABSENT + b'\n'),
    (1, b'', CLAUDE_ABSENT.rstrip(b'\n')),
    (1, b'', CLAUDE_ABSENT.replace(b'\n', b'\r\n')),
    (1, b'unexpected', CLAUDE_ABSENT),
    (2, b'', CLAUDE_ABSENT),
    (0, b'', b''),
    (0, b'\xff', b''),
])
def test_unrecognized_registry_result_cannot_authorize_changes(tmp_path, monkeypatch, code, output, error):
    def lookup(*command, **kwargs):
        return subprocess.CompletedProcess(command, code, output, error)

    monkeypatch.setattr(subprocess, 'run', lookup)
    with pytest.raises(RegistryError, match='claude mcp get channels') as failure:
        setup.claude_tool_registration(tmp_path, tmp_path / 'bin/channels')
    assert f'exit {code}' in str(failure.value)
    assert f'stderr {len(error)} bytes' in str(failure.value)
    assert 'private diagnostic' not in str(failure.value)


@pytest.mark.parametrize('error', [OSError('private path'), subprocess.TimeoutExpired('claude', 60, stderr=b'private')])
def test_registry_unavailable_explains_how_to_retry(tmp_path, monkeypatch, error):
    def unavailable(*command, **kwargs):
        raise error

    monkeypatch.setattr(subprocess, 'run', unavailable)
    with pytest.raises(RegistryError, match='claude mcp get channels') as failure:
        setup.claude_tool_registration(tmp_path, tmp_path / 'bin/channels')
    assert 'private' not in str(failure.value)


def test_bundled_delivery_imports_without_checkout_or_site_packages(artifact):
    load = ('import sys; sys.path.insert(0, sys.argv[1]); '
            'from polyagent_channels import notification, supervision')
    subprocess.run([sys.executable, '-I', '-S', '-c', load, str(artifact)], check=True)


def registered(store):
    return sorted(store.iterdir()) if store.exists() else []


def invoke(artifact, *arguments, cwd, input_text=None):
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON'))}
    return subprocess.run([sys.executable, str(artifact), *map(str, arguments)], cwd=cwd,
                          env=environment, input=input_text, text=True, capture_output=True, timeout=30)


def project_directory(path):
    """Installation requires the project directory to exist already."""
    path.mkdir(parents=True, exist_ok=True)
    return path


def args(tmp_path, client='claude', project=None):
    return ['--target', tmp_path / 'root', '--client', client, '--project', project or tmp_path,
            '--url', 'http://localhost:18765']


def commands(path, event='Stop'):
    return [hook for row in json.loads(path.read_text())['hooks'][event] for hook in row['hooks']]


def window_end_callback(root):
    return {'type': 'command', 'command': shlex.join([str(root / 'bin/channels'), '--client', 'claude', 'hook']),
            'timeout': PLAIN_CALLBACK_SECONDS}


def session_context_callback(root):
    return {'type': 'command', 'command': shlex.join([str(root / 'bin/channels'), '--client', 'claude', 'session-context']),
            'timeout': PLAIN_CALLBACK_SECONDS}


def test_read_only_idempotent_secure_key_and_uninstall(artifact, tmp_path):
    source = tmp_path / 'private/key'
    source.parent.mkdir(mode=0o700)
    source.write_text('synthetic-key\n')
    source.chmod(0o600)
    arguments = args(tmp_path) + ['--key-file', source]
    plan = invoke(artifact, 'plan', *arguments, cwd=tmp_path)
    assert (plan.returncode, (tmp_path / 'root').exists()) == (0, False)
    hook = tmp_path / '.claude/settings.local.json'
    hook.parent.mkdir()
    hook.write_text(json.dumps({'keep': True, 'hooks': {'Stop': [{'hooks': [{'command': 'other'}]}]}}))
    first = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    before = hook.read_bytes()
    second = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (first.returncode, second.returncode, hook.read_bytes(), json.loads(second.stdout)['status']) == (0, 0, before, 'already_installed')
    root = tmp_path / 'root'
    (root / 'unknown').write_text('preserve')
    (root / 'config.json').write_text('{"url":"http://changed.test"}')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, (root / 'bin/channels').exists(), (root / '.env/channel.key').read_bytes(),
            source.read_bytes(), (root / 'unknown').read_text(), commands(hook), json.loads(hook.read_text())['keep']) == (
        0, False, source.read_bytes(), b'synthetic-key\n', 'preserve', [{'command': 'other'}], True)
    purge = subprocess.run(shlex.split(json.loads(removed.stdout)['purge_key_command']),
                           cwd=tmp_path, text=True, capture_output=True, timeout=15)
    assert (purge.returncode, (root / '.env/channel.key').exists(), source.exists()) == (0, False, True)


@pytest.mark.parametrize('client', ['claude', 'codex'])
def test_install_binds_the_client_with_named_tools_and_no_turn_hold(artifact, tmp_path, synthetic_claude, client):
    installed = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
    assert installed.returncode == 0, installed.stderr
    wrapper = tmp_path / 'root/bin/channels'
    if client == 'claude':
        document = json.loads((tmp_path / '.claude/settings.local.json').read_text())
        expected = {'type': 'command', 'command': shlex.join([str(wrapper), '--client', 'claude', 'hook']),
                    'asyncRewake': True, 'timeout': exchange.RECEPTION_TIMEOUT}
        assert (commands(tmp_path / '.claude/settings.local.json') == [expected]
                and document['permissions']['allow'] == [CLAUDE_TOOL_RULE] and len(registered(synthetic_claude)) == 1
                and not (tmp_path / '.codex').exists())
        assert (document['hooks']['SessionStart'], document['hooks']['SessionEnd']) == (
            [{'hooks': [expected]}, {'hooks': [session_context_callback(tmp_path / 'root')]}],
            [{'hooks': [window_end_callback(tmp_path / 'root')]}])
    if client == 'codex':
        assert ((tmp_path / '.codex/config.toml').read_text() == CODEX_SETTING + codex_block(wrapper)
                and not (tmp_path / '.codex/hooks.json').exists() and not (tmp_path / '.claude').exists())
    assert hook_binding_status(tmp_path / 'root', tmp_path, client)['status'] == 'installed'
    assert not list(tmp_path.glob('.channels*')) and not list(tmp_path.rglob('*.channels.lock'))


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
def test_uninstall_removes_exactly_what_install_added_to_an_empty_project(artifact, tmp_path, synthetic_claude, client):
    project = tmp_path / 'project'
    project.mkdir()
    assert invoke(artifact, 'install', *args(tmp_path, client, project), cwd=tmp_path).returncode == 0
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path)
    output = json.loads(removed.stdout)
    assert (removed.returncode, list(project.iterdir()), registered(synthetic_claude), (tmp_path / 'root').exists(),
            output['kept'], len(output['bindings_removed'])) == (0, [], [], False, [], 1)


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
@pytest.mark.parametrize('name', ['검사 agent', 'é' * 128])
def test_install_records_a_display_name_for_the_project_and_client(artifact, tmp_path, client, name):
    installed = invoke(artifact, 'install', *args(tmp_path, client), '--name', name, cwd=tmp_path)
    record = json.loads((tmp_path / 'root/install-manifest.json').read_text())['hooks'][0]
    assert (installed.returncode, record['project'], record['client'], record['name']) == (0, str(tmp_path), client, name)


@pytest.mark.parametrize('name', ['', ' \t', 'é' * 129])
def test_install_refuses_a_blank_or_oversized_display_name(artifact, tmp_path, name):
    installed = invoke(artifact, 'install', *args(tmp_path, 'codex'), '--name', name, cwd=tmp_path)
    assert (installed.returncode, 'name must be nonblank and <=256 UTF-8 bytes' in installed.stderr,
            (tmp_path / 'root').exists()) == (2, True, False)


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
def test_reinstall_without_name_preserves_the_name_and_writes_nothing(artifact, tmp_path, client):
    installed = invoke(artifact, 'install', *args(tmp_path, client), '--name', 'saved name', cwd=tmp_path)
    paths = [path for path in tmp_path.rglob('*') if path.is_file()]
    before = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in paths}
    repeated = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
    after = {path: (path.read_bytes(), path.stat().st_mtime_ns) for path in paths}
    assert json.loads(repeated.stdout)['name'] == 'saved name'
    assert (installed.returncode, repeated.returncode, json.loads(repeated.stdout)['status'], after) == (
        0, 0, 'already_installed', before)


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
def test_reinstall_without_name_restores_the_wrapper_and_preserves_the_name(artifact, tmp_path, client):
    installed = invoke(artifact, 'install', *args(tmp_path, client), '--name', 'saved name', cwd=tmp_path)
    wrapper = tmp_path / 'root/bin/channels'
    wrapper.unlink()
    repeated = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
    record = json.loads((tmp_path / 'root/install-manifest.json').read_text())['hooks'][0]
    assert (installed.returncode, repeated.returncode, json.loads(repeated.stdout)['action'],
            wrapper.is_file(), record.get('name')) == (0, 0, 'install', True, 'saved name')


def test_agy_plan_leaves_the_project_and_root_untouched(artifact, tmp_path, monkeypatch):
    monkeypatch.setenv('ANTIGRAVITY_CONVERSATION_ID', 'current')
    planned = invoke(artifact, 'plan', *args(tmp_path, 'agy'), cwd=tmp_path)
    resume = json.loads(planned.stdout)['resume_command']
    assert (planned.returncode, (tmp_path / 'root').exists(), (tmp_path / '.agents').exists(),
            shlex.split(resume)[-3:]) == (0, False, False, ['agy', '--conversation', 'current'])


@pytest.fixture
def agy_directory(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    return tmp_path / '.agents'


def test_agy_registers_named_tools(agy_directory, tmp_path):
    configuration = agy_directory / 'mcp_config.json'
    servers = json.loads(configuration.read_text())['mcpServers']
    registration = servers['channels']
    assert (registration['command'], registration['args'], set(registration['tools'])) == (
        str(tmp_path / 'root/bin/channels'), ['--client', 'agy', 'mcp'],
        {'publish', 'receive', 'ack', 'peers', 'connect', 'close', 'status'})


def agy_start_steps(directory, conversation):
    hooks = json.loads((directory / 'hooks.json').read_text())
    command = shlex.split(hooks['polyagent-channels']['SessionStart'][0]['command'])
    event = {'hookEventName': 'SessionStart', 'rootConversationId': 'parent', 'conversationId': conversation}
    result = subprocess.run(command, cwd=directory, input=json.dumps(event), capture_output=True, text=True, check=True)
    return json.loads(result.stdout)['injectSteps']


def test_agy_parent_gets_receiver_instruction(agy_directory):
    steps = agy_start_steps(agy_directory, 'parent')
    message = steps[0]['systemMessage']['systemMessage']
    assert ('--client agy watch --redeliver' in message, 'other_process' in message, 'owner_unknown' in message) == (
        True, True, True)


def test_agy_subagent_gets_no_receiver_instruction(agy_directory):
    assert agy_start_steps(agy_directory, 'child') == []


def test_agy_removal_preserves_other_tools_hooks_and_shared_clients(artifact, tmp_path):
    directory = tmp_path / '.agents'
    directory.mkdir()
    tools = directory / 'mcp_config.json'
    hooks = directory / 'hooks.json'
    original = {'mcpServers': {'other': {'command': 'other'}}}
    tools.write_text(json.dumps(original))
    hooks.write_text('{"existing": {}}')
    invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    remember_topic(tmp_path / 'root', tmp_path, 'agy', 'review/main')
    removed = invoke(artifact, 'uninstall', *args(tmp_path, 'agy'), cwd=tmp_path)
    codex = hook_binding_status(tmp_path / 'root', tmp_path, 'codex')
    assert (removed.returncode, json.loads(tools.read_text()), json.loads(hooks.read_text()), codex['status'],
            membership.topics(tmp_path / 'root', tmp_path, 'codex')) == (0, original, {'existing': {}}, 'installed', ['general/main'])


@pytest.mark.parametrize('file, contents', [
    ('mcp_config.json', '{"mcpServers":{"channels":{"command":"someone-else"}}}'),
    ('mcp_config.json', '{"mcpServers":[]}'),
    ('hooks.json', '{"polyagent-channels":{}}'),
    ('hooks.json', '{"a":1,"a":2}'),
    ('hooks.json', '{"other":NaN}'),
    ('hooks.json', '[]'),
    ('hooks.json', '{'),
])
def test_agy_rejects_conflicts_before_writing_either_file(artifact, tmp_path, file, contents):
    directory = tmp_path / '.agents'
    directory.mkdir()
    path = directory / file
    path.write_text(contents)
    failed = invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    assert (failed.returncode, path.read_text(), list(directory.iterdir()), (tmp_path / 'root').exists()) == (
        1, contents, [path], False)


@pytest.mark.parametrize('file, event', [('hooks.json', 'SessionStart'), ('mcp_config.json', 'mcp')])
def test_changed_agy_entry_blocks_removal_of_both_files(artifact, tmp_path, file, event):
    invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    directory = tmp_path / '.agents'
    path = directory / file
    content = path.read_text()
    path.write_text(content.replace('bin/channels', 'bin/changed'))
    before = {entry: entry.read_bytes() for entry in directory.iterdir()}
    binding = hook_binding_status(tmp_path / 'root', tmp_path, 'agy')
    removed = invoke(artifact, 'uninstall', *args(tmp_path, 'agy'), cwd=tmp_path)
    after = {entry: entry.read_bytes() for entry in directory.iterdir()}
    assert (binding['status'], binding['event'], binding['path'], removed.returncode,
            f'.agents/{file}' in removed.stderr, 'REFERENCE.md#uninstall' in removed.stderr, after) == (
        'hook_invalid', event, str(path), 1, True, True, before)


def test_agy_partial_install_can_be_removed_after_second_write_fails(artifact, tmp_path, monkeypatch):
    write = setup.atomic_write
    directory = tmp_path / '.agents'

    def fail_registration(path, *arguments, **settings):
        if path.name == 'mcp_config.json':
            raise OSError('synthetic write failure')
        return write(path, *arguments, **settings)

    monkeypatch.setattr(setup, 'atomic_write', fail_registration)
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    arguments = list(map(str, args(tmp_path, 'agy')))
    failed = setup_main(['install', *arguments])
    started = (directory / 'hooks.json').is_file()
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, started, removed.returncode, directory.exists()) == (1, True, 0, False)


@pytest.mark.parametrize('action', ['install', 'uninstall'])
def test_agy_ownership_survives_changed_tool_list_and_hook_timeout(artifact, tmp_path, monkeypatch, action):
    arguments = list(map(str, args(tmp_path, 'agy')))
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', 9)
    monkeypatch.setattr(agy_config, 'TOOLS', [{'name': 'status'}])
    installed = setup_main(['install', *arguments])
    updated = invoke(artifact, action, *arguments, cwd=tmp_path)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed, updated.returncode, removed.returncode, (tmp_path / '.agents').exists()) == (0, 0, 0, False)


def read_json_file(path):
    content = path.read_text()
    return json.loads(content)


def read_file_bytes(path):
    return path.read_bytes()


def read_directory_bytes(directory):
    entries = sorted(directory.iterdir())
    return {entry.name: read_file_bytes(entry) for entry in entries}


def output_status(result):
    text = result.stdout
    payload = json.loads(text)
    return payload.get('status')


def path_exists(path):
    return path.exists()


def agy_manifest_record(tmp_path):
    manifest = read_json_file(tmp_path / 'root/install-manifest.json')
    return [item for item in manifest['hooks'] if item['client'] == 'agy'][0]


def write_agy_manifest_record(tmp_path, record):
    path = tmp_path / 'root/install-manifest.json'
    manifest = read_json_file(path)
    others = [item for item in manifest['hooks'] if item['client'] != 'agy']
    manifest['hooks'] = others + [record]
    serialized = json.dumps(manifest, indent=2) + '\n'
    path.write_text(serialized)


def seed_agy_directory(tmp_path, files):
    directory = tmp_path / '.agents'
    directory.mkdir(exist_ok=True)
    for name, content in files.items():
        (directory / name).write_text(content)
    return directory


def read_agy_directory(tmp_path):
    directory = tmp_path / '.agents'
    if not directory.exists():
        return None
    entries = sorted(directory.iterdir())
    return {entry.name: read_json_file(entry) for entry in entries}


def checkpoint_write(write, after_file, seen, path, *arguments, **settings):
    if path.name == 'install-manifest.json' and seen['written']:
        raise OSError('synthetic checkpoint failure')
    result = write(path, *arguments, **settings)
    if path.name == after_file:
        seen['written'] = True
    return result


def interrupt_agy_after_write(artifact, tmp_path, monkeypatch, after_file):
    write = setup.atomic_write
    seen = {'written': False}
    monkeypatch.setattr(setup, 'atomic_write', partial(checkpoint_write, write, after_file, seen))
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    arguments = list(map(str, args(tmp_path, 'agy')))
    code = setup_main(['install', *arguments])
    monkeypatch.setattr(setup, 'atomic_write', write)
    return code, arguments


def failing_write(write, target_file, path, *arguments, **settings):
    if path.name == target_file:
        raise OSError('synthetic write failure')
    return write(path, *arguments, **settings)


def fail_agy_file_write(artifact, tmp_path, monkeypatch, target_file):
    write = setup.atomic_write
    monkeypatch.setattr(setup, 'atomic_write', partial(failing_write, write, target_file))
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    arguments = list(map(str, args(tmp_path, 'agy')))
    code = setup_main(['install', *arguments])
    monkeypatch.setattr(setup, 'atomic_write', write)
    return code, arguments


def install_agy_variant(artifact, tmp_path, monkeypatch, timeout, tools):
    arguments = list(map(str, args(tmp_path, 'agy')))
    monkeypatch.setattr(sys, 'argv', [str(artifact)])
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', timeout)
    monkeypatch.setattr(agy_config, 'TOOLS', tools)
    return setup_main(['install', *arguments]), arguments


@pytest.mark.parametrize('before_uninstall', ['direct', 'reinstall'])
def test_agy_retry_after_mcp_write_interruption_completes_and_uninstalls_cleanly(
        artifact, tmp_path, monkeypatch, before_uninstall):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    record = agy_manifest_record(tmp_path)
    repeated = 0
    if before_uninstall == 'reinstall':
        repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried.returncode, output_status(retried),
            'agy_pending' in record, 'agy_pending_created' in record, record['created'],
            repeated, removed.returncode,
            path_exists(tmp_path / '.agents'), path_exists(tmp_path / 'root')) == (
        1, 0, None, False, False, ['directory', 'file', 'hooks_file', 'mcpServers'],
        0, 0, False, False)


def test_agy_repeat_install_after_mcp_write_interruption_retry_is_idempotent(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    retried_code = retried.returncode
    repeated_code = repeated.returncode
    assert (failed, retried_code, output_status(retried), repeated_code, output_status(repeated)) == (
        1, 0, None, 0, 'already_installed')


def test_agy_direct_uninstall_after_mcp_write_interruption_removes_created_files(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, removed.returncode, path_exists(tmp_path / '.agents'), path_exists(tmp_path / 'root')) == (
        1, 0, False, False)


@pytest.mark.parametrize('initial, expected', [
    ({}, {}),
    ({'mcp_config.json': '{}'}, {'mcp_config.json': {}}),
    ({'mcp_config.json': '{"mcpServers": {}}'}, {'mcp_config.json': {'mcpServers': {}}}),
    ({'mcp_config.json': '{"keep": 1}'}, {'mcp_config.json': {'keep': 1}}),
    ({'mcp_config.json': '{"mcpServers": {"other": {"command": "other"}}}', 'hooks.json': '{"existing": {}}'},
     {'mcp_config.json': {'mcpServers': {'other': {'command': 'other'}}}, 'hooks.json': {'existing': {}}}),
    ({'hooks.json': '{}'}, {'hooks.json': {}}),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_interruption_after_mcp_write_preserves_preexisting_state(
        artifact, tmp_path, monkeypatch, initial, expected, action):
    seed_agy_directory(tmp_path, initial)
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    retried = 0
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried, removed.returncode, read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        1, 0, 0, expected, False)


def test_agy_retry_after_hooks_write_interruption_completes_and_uninstalls_cleanly(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'hooks.json')
    retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    record = agy_manifest_record(tmp_path)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried.returncode, 'agy_pending' in record, 'agy_pending_created' in record,
            record['created'], removed.returncode, path_exists(tmp_path / '.agents'), path_exists(tmp_path / 'root')) == (
        1, 0, False, False, ['directory', 'file', 'hooks_file', 'mcpServers'], 0, False, False)


def test_agy_direct_uninstall_after_hooks_write_interruption_removes_created_files(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'hooks.json')
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, removed.returncode, path_exists(tmp_path / '.agents'), path_exists(tmp_path / 'root')) == (
        1, 0, False, False)


@pytest.mark.parametrize('initial, expected', [
    ({}, {}),
    ({'hooks.json': '{}'}, {'hooks.json': {}}),
    ({'hooks.json': '{"existing": {}}'}, {'hooks.json': {'existing': {}}}),
    ({'mcp_config.json': '{}'}, {'mcp_config.json': {}}),
    ({'mcp_config.json': '{"mcpServers": {}}'}, {'mcp_config.json': {'mcpServers': {}}}),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_interruption_after_hooks_write_preserves_preexisting_state(
        artifact, tmp_path, monkeypatch, initial, expected, action):
    seed_agy_directory(tmp_path, initial)
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'hooks.json')
    retried = 0
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried, removed.returncode, read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        1, 0, 0, expected, False)


@pytest.mark.parametrize('after_file, modified_file', [
    ('mcp_config.json', 'mcp_config.json'),
    ('mcp_config.json', 'hooks.json'),
    ('hooks.json', 'hooks.json'),
])
@pytest.mark.parametrize('action', ['install', 'uninstall'])
def test_agy_changed_entry_after_interruption_blocks_retry_and_removal(
        artifact, tmp_path, monkeypatch, after_file, modified_file, action):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, after_file)
    directory = tmp_path / '.agents'
    target = directory / modified_file
    original = target.read_text()
    modified = original.replace('bin/channels', 'bin/changed')
    target.write_text(modified)
    before = read_directory_bytes(directory)
    result = invoke(artifact, action, *arguments, cwd=tmp_path)
    after = read_directory_bytes(directory)
    reported = f'.agents/{modified_file}' in result.stderr
    assert (failed, result.returncode, reported, after) == (1, 1, True, before)


@pytest.mark.parametrize('content, expected', [
    ('{}', {'mcp_config.json': {}}),
    ('{"mcpServers": {}}', {'mcp_config.json': {'mcpServers': {}}}),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_pending_creation_intent_requires_verified_matching_entry(
        artifact, tmp_path, monkeypatch, content, expected, action):
    failed, arguments = fail_agy_file_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    (tmp_path / '.agents/mcp_config.json').write_text(content)
    retried = 0
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried, removed.returncode, read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        1, 0, 0, expected, False)


@pytest.mark.parametrize('before_uninstall', ['direct', 'reinstall'])
def test_agy_fresh_upgrade_preserves_preexisting_empty_mcp_file(artifact, tmp_path, monkeypatch, before_uninstall):
    seed_agy_directory(tmp_path, {'mcp_config.json': '{}'})
    installed, arguments = install_agy_variant(artifact, tmp_path, monkeypatch, 9, [{'name': 'status'}])
    upgraded = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    record = agy_manifest_record(tmp_path)
    repeated = 0
    if before_uninstall == 'reinstall':
        repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed, upgraded.returncode, output_status(upgraded),
            'agy_pending' in record, 'agy_pending_created' in record, record['created'],
            repeated, removed.returncode, read_agy_directory(tmp_path)) == (
        0, 0, None, False, False, ['hooks_file', 'mcpServers'], 0, 0, {'mcp_config.json': {}})


def test_agy_repeat_install_after_fresh_upgrade_is_idempotent(artifact, tmp_path, monkeypatch):
    seed_agy_directory(tmp_path, {'mcp_config.json': '{}'})
    installed, arguments = install_agy_variant(artifact, tmp_path, monkeypatch, 9, [{'name': 'status'}])
    upgraded = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    upgraded_code = upgraded.returncode
    repeated_code = repeated.returncode
    assert (installed, upgraded_code, output_status(upgraded), repeated_code, output_status(repeated)) == (
        0, 0, None, 0, 'already_installed')


@pytest.mark.parametrize('after_file', ['mcp_config.json', 'hooks.json'])
@pytest.mark.parametrize('initial, expected', [
    (None, None),
    ({'mcp_config.json': '{}'}, {'mcp_config.json': {}}),
    ({'mcp_config.json': '{"mcpServers": {}}'}, {'mcp_config.json': {'mcpServers': {}}}),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_interrupted_upgrade_recovers(
        artifact, tmp_path, monkeypatch, after_file, initial, expected, action):
    if initial is not None:
        seed_agy_directory(tmp_path, initial)
    original_timeout = agy_config.HOOK_TIMEOUT
    original_tools = agy_config.TOOLS
    installed, _ = install_agy_variant(artifact, tmp_path, monkeypatch, 9, [{'name': 'status'}])
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', original_timeout)
    monkeypatch.setattr(agy_config, 'TOOLS', original_tools)
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, after_file)
    retry_outcome = (0, None, False)
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
        record = agy_manifest_record(tmp_path)
        retry_outcome = (retried.returncode, output_status(retried), 'agy_pending' in record)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed, failed, retry_outcome, removed.returncode,
            read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        0, 1, (0, None, False), 0, expected, False)


@pytest.mark.parametrize('content, expected', [
    ('{}', {'mcp_config.json': {}}),
    ('{"mcpServers": {}}', {'mcp_config.json': {'mcpServers': {}}}),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_removed_mcp_entry_after_interruption_disables_pending_file_claim(
        artifact, tmp_path, monkeypatch, content, expected, action):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    (tmp_path / '.agents/mcp_config.json').write_text(content)
    retried = 0
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retried, removed.returncode, read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        1, 0, 0, expected, False)


@pytest.mark.parametrize('first_after', ['hooks.json', 'mcp_config.json'])
def test_agy_chained_interrupted_upgrades_keep_written_entries_owned(artifact, tmp_path, monkeypatch, first_after):
    original_timeout = agy_config.HOOK_TIMEOUT
    original_tools = agy_config.TOOLS
    installed, _ = install_agy_variant(artifact, tmp_path, monkeypatch, 9, [{'name': 'status'}])
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', 11)
    first_fail, _ = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, first_after)
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', original_timeout)
    monkeypatch.setattr(agy_config, 'TOOLS', original_tools)
    second_fail, arguments = fail_agy_file_write(artifact, tmp_path, monkeypatch, 'hooks.json')
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed, first_fail, second_fail, removed.returncode,
            path_exists(tmp_path / '.agents'), path_exists(tmp_path / 'root')) == (0, 1, 1, 0, False, False)


def test_agy_interrupted_upgrade_after_deleted_mcp_file_recovers_created_file(artifact, tmp_path, monkeypatch):
    seed_agy_directory(tmp_path, {'mcp_config.json': '{"mcpServers": {}}'})
    original_timeout = agy_config.HOOK_TIMEOUT
    original_tools = agy_config.TOOLS
    installed, _ = install_agy_variant(artifact, tmp_path, monkeypatch, 9, [{'name': 'status'}])
    (tmp_path / '.agents/mcp_config.json').unlink()
    monkeypatch.setattr(agy_config, 'HOOK_TIMEOUT', original_timeout)
    monkeypatch.setattr(agy_config, 'TOOLS', original_tools)
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed, failed, removed.returncode, read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        0, 1, 0, {}, False)


@pytest.mark.parametrize('after_file, expected_remaining, expected_retry_created', [
    ('mcp_config.json', {'mcp_config.json': {'mcpServers': {}}}, ['directory', 'hooks_file']),
    ('hooks.json', {'hooks.json': {}}, ['file', 'mcpServers']),
])
@pytest.mark.parametrize('action', ['retry', 'uninstall'])
def test_agy_legacy_interrupted_manifest_without_creation_evidence_is_conservative(
        artifact, tmp_path, monkeypatch, after_file, expected_remaining, expected_retry_created, action):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, after_file)
    record = agy_manifest_record(tmp_path)
    record.pop('agy_pending_created', None)
    write_agy_manifest_record(tmp_path, record)
    retry_outcome = (0, None, False, expected_retry_created)
    if action == 'retry':
        retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
        updated = agy_manifest_record(tmp_path)
        retry_outcome = (retried.returncode, output_status(retried),
                         'agy_pending' in updated, updated['created'])
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, retry_outcome, removed.returncode,
            read_agy_directory(tmp_path), path_exists(tmp_path / 'root')) == (
        1, (0, None, False, expected_retry_created), 0, expected_remaining, False)


def test_agy_pending_created_without_agy_pending_is_not_trusted(artifact, tmp_path):
    seed_agy_directory(tmp_path, {'mcp_config.json': '{}'})
    arguments = list(map(str, args(tmp_path, 'agy')))
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    record = agy_manifest_record(tmp_path)
    record['agy_pending_created'] = ['directory', 'file']
    write_agy_manifest_record(tmp_path, record)
    retried = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    updated = agy_manifest_record(tmp_path)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (installed.returncode,
            retried.returncode, output_status(retried),
            'agy_pending_created' in updated, updated['created'],
            removed.returncode, read_agy_directory(tmp_path)) == (
        0, 0, None, False, ['hooks_file', 'mcpServers'], 0, {'mcp_config.json': {}})


def test_agy_malformed_pending_created_type_is_ignored_conservatively(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    record = agy_manifest_record(tmp_path)
    record['agy_pending_created'] = 'file'
    write_agy_manifest_record(tmp_path, record)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    assert (failed, removed.returncode, read_agy_directory(tmp_path)) == (
        1, 0, {'mcp_config.json': {'mcpServers': {}}})


def test_agy_malformed_pending_mapping_refuses_changes(artifact, tmp_path, monkeypatch):
    failed, arguments = interrupt_agy_after_write(artifact, tmp_path, monkeypatch, 'mcp_config.json')
    record = agy_manifest_record(tmp_path)
    record['agy_pending'] = 'invalid'
    write_agy_manifest_record(tmp_path, record)
    before = read_agy_directory(tmp_path)
    removed = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    reported = 'unowned or changed' in removed.stderr
    assert (failed, removed.returncode, reported, read_agy_directory(tmp_path)) == (
        1, 1, True, before)


def test_agy_completed_manifest_keeps_existing_schema(artifact, tmp_path):
    arguments = list(map(str, args(tmp_path, 'agy')))
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    record = agy_manifest_record(tmp_path)
    repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (installed.returncode, set(record), output_status(repeated)) == (
        0, {'project', 'client', 'path', 'command', 'created', 'agy_entries'}, 'already_installed')


def test_updating_a_shared_archive_keeps_the_manifest_in_install_order(artifact, tmp_path):
    for client in ('claude', 'codex', 'agy'):
        invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path).check_returncode()
    manifest = tmp_path / 'root/install-manifest.json'
    fresh = manifest.read_bytes()
    (tmp_path / 'root/harness.pyz').unlink()
    invoke(artifact, 'install', *args(tmp_path, 'claude'), cwd=tmp_path).check_returncode()
    assert manifest.read_bytes() == fresh


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
def test_supplied_name_updates_the_record_without_changing_the_binding(artifact, tmp_path, client):
    invoke(artifact, 'install', *args(tmp_path, client), '--name', 'first name', cwd=tmp_path).check_returncode()
    binding = setup.native_binding(tmp_path, client)
    before = binding.read_bytes()
    updated = invoke(artifact, 'install', *args(tmp_path, client), '--name', 'second name', cwd=tmp_path)
    updated.check_returncode()
    assert json.loads(updated.stdout)['name'] == 'second name'
    assert setup.installed_binding(tmp_path / 'root', tmp_path, client)['name'] == 'second name'
    assert binding.read_bytes() == before


def test_url_change_explains_how_to_replace_a_shared_address(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    changed = invoke(artifact, 'install', *args(tmp_path, 'codex'), '--url', 'http://new.invalid:18765', cwd=tmp_path)
    assert (changed.returncode, changed.stderr.strip()) == (
        1, 'channel setup failed: This root uses http://localhost:18765. Install with --url http://localhost:18765 '
           'to add a project or client to the same service. Shared URL change for every project and client of this root: '
           'python3 ' + str(tmp_path / 'root/harness.pyz') + ' address --target ' + str(tmp_path / 'root') + ' --url NEW_URL')


def test_printed_address_command_runs_from_another_directory(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    refused = invoke(artifact, 'install', *args(tmp_path, 'codex', tmp_path / 'codex'), '--url', 'http://new.invalid:18765',
                     cwd=tmp_path)
    printed = refused.stderr.strip().split('of this root: ', 1)[1].replace('NEW_URL', 'http://moved.invalid')
    elsewhere = project_directory(tmp_path / 'elsewhere')
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON'))}
    changed = subprocess.run(shlex.split(printed), cwd=elsewhere, env=environment, text=True, capture_output=True, timeout=30)
    assert (changed.returncode, changed.stderr, json.loads((root / 'config.json').read_text())) == (
        0, '', {'url': 'http://moved.invalid'})


def test_address_that_cannot_read_the_installation_record_changes_nothing(artifact, tmp_path, synthetic_claude):
    root = two_installations(artifact, tmp_path)
    (root / 'install-manifest.json').write_text('{"version": 1}\n')
    before = tree_snapshot(tmp_path / 'root', tmp_path / 'claude', tmp_path / 'codex', synthetic_claude)
    refused = invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    assert (refused.returncode, tree_snapshot(tmp_path / 'root', tmp_path / 'claude', tmp_path / 'codex', synthetic_claude) == before) == (
        1, True)


def two_installations(artifact, tmp_path):
    """A root that a Claude project and a Codex project share."""
    for client in ('claude', 'codex'):
        project = project_directory(tmp_path / client)
        installed = invoke(artifact, 'install', *args(tmp_path, client, project), cwd=tmp_path)
        assert installed.returncode == 0, installed.stderr
    return tmp_path / 'root'


def unchanged_by_address(tmp_path, synthetic_claude):
    """Every file of the projects, the client registry and the root except the address and its digest."""
    # The root directory itself changes as its files are replaced.
    excluded = {tmp_path / 'root', tmp_path / 'root/config.json', tmp_path / 'root/install-manifest.json'}
    return {path: snapshot for path, snapshot in tree_snapshot(tmp_path / 'root', tmp_path / 'claude', tmp_path / 'codex',
                                                               synthetic_claude).items() if path not in excluded}


def test_address_replaces_only_the_shared_address(artifact, tmp_path, synthetic_claude):
    root = two_installations(artifact, tmp_path)
    (root / 'config.json').chmod(0o640)
    before = unchanged_by_address(tmp_path, synthetic_claude)
    manifest = json.loads((root / 'install-manifest.json').read_text())
    changed = invoke(artifact, 'address', '--target', root, '--url', 'https://moved.invalid:8443/', cwd=tmp_path)
    content = b'{"url": "https://moved.invalid:8443"}\n'
    recorded = json.loads((root / 'install-manifest.json').read_text())
    assert (changed.returncode, changed.stdout.splitlines(), (root / 'config.json').read_bytes(),
            oct((root / 'config.json').stat().st_mode & 0o777), unchanged_by_address(tmp_path, synthetic_claude) == before,
            recorded == {**manifest, 'files': {**manifest['files'], 'config.json': hashlib.sha256(content).hexdigest()}}) == (
        0, [json.dumps({'action': 'address', 'root': str(root), 'previous': 'http://localhost:18765',
                        'url': 'https://moved.invalid:8443'})], content, '0o640', True, True)


def test_address_to_the_saved_address_succeeds(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    repeated = invoke(artifact, 'address', '--target', root, '--url', 'http://localhost:18765', cwd=tmp_path)
    assert (repeated.returncode, json.loads(repeated.stdout)['previous'], json.loads(repeated.stdout)['url']) == (
        0, 'http://localhost:18765', 'http://localhost:18765')


@pytest.mark.parametrize('url, code', [('ftp://moved.invalid', 'config_url_invalid'),
                                       ('http://user@moved.invalid', 'config_url_invalid'),
                                       ('http://moved.invalid/a//b', 'config_url_invalid')])
def test_address_refuses_an_invalid_url_and_changes_nothing(artifact, tmp_path, synthetic_claude, url, code):
    root = two_installations(artifact, tmp_path)
    before = tree_snapshot(tmp_path / 'root', tmp_path / 'claude', tmp_path / 'codex', synthetic_claude)
    refused = invoke(artifact, 'address', '--target', root, '--url', url, cwd=tmp_path)
    assert (refused.returncode, refused.stderr.strip(),
            tree_snapshot(tmp_path / 'root', tmp_path / 'claude', tmp_path / 'codex', synthetic_claude) == before) == (
        1, 'channel setup failed: ' + code, True)


def test_address_records_a_path_without_its_trailing_slash(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    changed = invoke(artifact, 'address', '--target', root, '--url', 'https://moved.invalid:8443/svc/a/', cwd=tmp_path)
    assert (changed.returncode, json.loads(changed.stdout)['url'], (root / 'config.json').read_bytes()) == (
        0, 'https://moved.invalid:8443/svc/a', b'{"url": "https://moved.invalid:8443/svc/a"}\n')


@pytest.mark.parametrize('url, accepted', [
    ('http://host/channels', 'http://host/channels'), ('https://host:8443/svc/a/', 'https://host:8443/svc/a'),
    ('http://host/A-z0.9_~', 'http://host/A-z0.9_~'), ('http://host/.well', 'http://host/.well'),
    ('http://host/..x', 'http://host/..x'), ('http://host/', 'http://host'), ('http://host$(id)', 'http://host$(id)'),
    ('HTTP://host:8080/channels', 'HTTP://host:8080/channels')])
def test_service_url_accepts_a_path_of_unreserved_segments(url, accepted):
    from polyagent_channels.client_config import service_url

    assert service_url(url) == accepted


@pytest.mark.parametrize('url', [
    'http://host/a//b', 'http://host//', 'http://host/a//', 'http://host/./a', 'http://host/a/..', 'http://host/..',
    'http://host/a%2Fb', 'http://host/a\\b', 'http://host/a\tb', 'http://host/a\nb', 'http://host/a b',
    'http://host/a?x=1', 'http://host/a?', 'http://host/a#b', 'http://user@host/a', 'http://host/a@b', 'http://host/a;b',
    'http://host:8080?', 'http://host:8080#', 'http://host:8080/?', 'http://host/?', 'http://host/#', 'http://ho\tst',
    'http://ho\tst/channels', '\thttps://host', '\thttps://host/channels', ' http://host', 'http://host ', 'http://host\t',
    'http://host:80\t80', 'http://host\n', 'http://host\x7f', 'http://host/a\x7f'])
def test_service_url_refuses_any_other_address(url):
    from polyagent_channels.client_config import ConfigURLError, service_url

    with pytest.raises(ConfigURLError):
        service_url(url)


@pytest.mark.parametrize('existing', [False, True], ids=['no-root', 'root-without-configuration'])
def test_address_refuses_a_root_without_configuration(artifact, tmp_path, existing):
    root = tmp_path / 'root'
    if existing:
        root.mkdir(mode=0o700)
    refused = invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    assert (refused.returncode, refused.stderr.strip(), sorted(tmp_path.iterdir())) == (
        1, 'channel setup failed: config_missing', [root] if existing else [])


def test_address_changes_while_a_session_listens(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    directory = exchange.session_directory(root / 'state', 'listening')
    directory.mkdir(parents=True)
    with exchange.receiver_slot(directory) as held:
        changed = invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    assert (held, changed.returncode, json.loads((root / 'config.json').read_text())) == (
        True, 0, {'url': 'http://moved.invalid'})


def test_address_refuses_while_a_channel_command_runs(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    with command_lock(root):
        refused = invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    assert (refused.returncode, 'Installation in use' in refused.stderr, json.loads((root / 'config.json').read_text())) == (
        1, True, {'url': 'http://localhost:18765'})


def test_address_opens_no_connection(tmp_path, monkeypatch, capsys):
    root = project_directory(tmp_path / 'root')
    (root / 'config.json').write_text('{"url": "http://localhost:18765"}\n')
    def refuse(*arguments):
        pytest.fail('address must not use the network')
    monkeypatch.setattr('socket.socket.connect', refuse)
    monkeypatch.setattr('socket.getaddrinfo', refuse)
    assert (setup_main(['address', '--target', str(root), '--url', 'http://moved.invalid']),
            json.loads(capsys.readouterr().out)['url']) == (0, 'http://moved.invalid')


def test_last_uninstall_after_an_address_change_removes_the_root(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    for client in ('claude', 'codex'):
        removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path / client, cwd=tmp_path)
        assert removed.returncode == 0, removed.stderr
    assert root.exists() is False


def test_address_is_accepted_by_a_later_install_with_that_address(artifact, tmp_path):
    root = two_installations(artifact, tmp_path)
    invoke(artifact, 'address', '--target', root, '--url', 'http://moved.invalid', cwd=tmp_path)
    added = invoke(artifact, 'install', *args(tmp_path, 'claude', tmp_path / 'claude'), '--url', 'http://moved.invalid', cwd=tmp_path)
    assert (added.returncode, json.loads(added.stdout).get('status')) == (0, 'already_installed')


def test_saved_address_adds_another_project_after_url_refusal(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    project = project_directory(tmp_path / 'another-project')
    changed = invoke(artifact, 'install', *args(tmp_path, 'codex', project), '--url', 'http://new.invalid:18765', cwd=tmp_path)
    added = invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path)
    records = json.loads((tmp_path / 'root/install-manifest.json').read_text())['hooks']
    assert (changed.returncode, '--url http://localhost:18765' in changed.stderr, added.returncode,
            {record['project'] for record in records}) == (1, True, 0, {str(tmp_path), str(project)})


def reinstall_after_lost_root(artifact, tmp_path, synthetic_claude):
    invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    shutil.rmtree(tmp_path / 'root')
    shutil.rmtree(synthetic_claude)
    return invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)


def test_install_adopts_identical_callbacks_after_lost_root(artifact, tmp_path, synthetic_claude):
    installed = reinstall_after_lost_root(artifact, tmp_path, synthetic_claude)
    settings = tmp_path / '.claude/settings.local.json'
    expected = {'type': 'command', 'command': shlex.join([str(tmp_path / 'root/bin/channels'), '--client', 'claude', 'hook']),
                'asyncRewake': True, 'timeout': exchange.RECEPTION_TIMEOUT}
    assert (installed.returncode, commands(settings, 'SessionStart'), commands(settings), commands(settings, 'SessionEnd'),
            len(registered(synthetic_claude))) == (
        0, [expected, session_context_callback(tmp_path / 'root')], [expected], [window_end_callback(tmp_path / 'root')], 1)


def test_uninstall_after_adoption_keeps_settings_with_lost_ownership(artifact, tmp_path, synthetic_claude):
    reinstall_after_lost_root(artifact, tmp_path, synthetic_claude)
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, cwd=tmp_path)
    settings = json.loads((tmp_path / '.claude/settings.local.json').read_text())
    assert (removed.returncode, settings, registered(synthetic_claude), (tmp_path / 'root').exists()) == (
        0, {'permissions': {'allow': [CLAUDE_TOOL_RULE]}, 'hooks': {'SessionStart': [], 'Stop': [], 'SessionEnd': []}}, [], False)


def test_install_refuses_missing_wrapper_from_another_root(artifact, tmp_path):
    settings = tmp_path / '.claude/settings.local.json'
    settings.parent.mkdir()
    command = shlex.join([str(tmp_path / 'other-root/bin/channels'), '--client', 'claude', 'hook'])
    original = json.dumps({'hooks': {'SessionStart': [{'hooks': [{'type': 'command', 'command': command}]}]}})
    settings.write_text(original)
    installed = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert (installed.returncode, installed.stderr.startswith(
        'channel setup failed: Ambiguous receiver at SessionStart[0].hooks[0]; inspect manually'), settings.read_text()) == (
        1, True, original)


def test_claude_lost_root_refusal_explains_restore_then_move(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    old = tmp_path / 'old home/client-alt'
    previous = [*args(tmp_path, project=project), '--target', old]
    assert invoke(artifact, 'install', *previous, cwd=project).returncode == 0
    settings = project / '.claude/settings.local.json'
    before = settings.read_bytes()
    old.parent.rename(tmp_path / 'saved home')
    refused = invoke(artifact, 'install', *args(tmp_path, project=project), cwd=project)
    assert (refused.returncode, f'; inspect manually. Found command {shlex.quote(str(old / "bin/channels"))}.' in refused.stderr,
            f'install with --target {shlex.quote(str(old))} to restore it, then uninstall there before moving' in refused.stderr,
            'If this is a Polyagent Channels binding from a missing client root' in refused.stderr,
            settings.read_bytes()) == (1, True, True, True, before)
    removed = uninstall_project(artifact, tmp_path, project)
    assert (removed.returncode, json.loads(removed.stdout)['kept'], settings.read_bytes()) == (0, [], before)
    for action in ('install', 'uninstall'):
        result = invoke(artifact, action, *previous, cwd=project)
        assert result.returncode == 0, result.stderr
    assert invoke(artifact, 'install', *args(tmp_path, project=project), cwd=project).returncode == 0


def test_uninstall_empty_root_reports_nothing_installed(artifact, tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    result = uninstall_project(artifact, tmp_path, tmp_path)
    report = json.loads(result.stdout)
    assert (result.returncode, report['kept'], report['note'], root.exists()) == (
        0, [], f'Nothing is installed at {root} for {tmp_path}', False)


def test_uninstall_pruned_legacy_root_is_not_kept(artifact, tmp_path):
    root = tmp_path / 'root'
    (root / 'bin').mkdir(parents=True)
    (root / '.env').mkdir()
    result = uninstall_project(artifact, tmp_path, tmp_path)
    assert (result.returncode, json.loads(result.stdout)['kept'], root.exists()) == (0, [], False)


@pytest.mark.parametrize('refusal', ['missing-claude', 'foreign-codex', 'nonprivate-key', 'invalid-url'])
@pytest.mark.parametrize('existing', ['absent', 'empty', 'populated'])
def test_refused_install_removes_only_its_new_empty_root(artifact, tmp_path, monkeypatch, refusal, existing):
    project = project_directory(tmp_path / 'project')
    subprocess.run(['git', 'init', '-q', str(project)], check=True, capture_output=True, timeout=15)
    root = tmp_path / 'new-parent/client/root'
    if existing != 'absent':
        root.mkdir(parents=True, mode=0o750)
    if existing == 'populated':
        (root / 'keep').mkdir()
        (root / 'keep/user.txt').write_bytes(b'preserve this content\n')
    original_inode = root.stat().st_ino if root.exists() else None
    original_mode = root.stat().st_mode if root.exists() else None
    original_entries = sorted(path.relative_to(root) for path in root.rglob('*'))
    client = 'codex' if refusal == 'foreign-codex' else 'claude'
    arguments = [*args(tmp_path, client, project), '--target', root]
    config = project / '.codex/config.toml'
    if refusal == 'missing-claude':
        monkeypatch.setenv('PATH', str(tmp_path / 'empty-path'))
    if refusal == 'foreign-codex':
        config.parent.mkdir()
        config.write_text('[mcp_servers.channels]\ncommand = "other"\n')
    if refusal == 'nonprivate-key':
        key = tmp_path / 'private/key'
        key.parent.mkdir(mode=0o700)
        key.write_text('synthetic-key\n')
        key.chmod(0o644)
        arguments.extend(['--key-file', key])
    if refusal == 'invalid-url':
        arguments.extend(['--url', 'ftp://x'])
    diagnostic = {
        'missing-claude': 'claude command not found; run this from the Claude Code environment',
        'foreign-codex': f'Another Codex channels server is configured in {config}; inspect it',
        'nonprivate-key': 'Key file and parent must be private (0600/0700)',
        'invalid-url': 'config_url_invalid',
    }[refusal]
    result = invoke(artifact, 'install', *arguments, cwd=project)
    inode = root.stat().st_ino if root.exists() else None
    mode = root.stat().st_mode if root.exists() else None
    contents = (root / 'keep/user.txt').read_bytes() if existing == 'populated' else None
    assert (result.returncode, result.stderr, root.exists(), inode, mode,
            sorted(path.relative_to(root) for path in root.rglob('*')), contents,
            root.parent.is_dir(), root.parent.parent.is_dir()) == (
        1, f'channel setup failed: {diagnostic}\n', existing != 'absent', original_inode, original_mode,
        original_entries, b'preserve this content\n' if existing == 'populated' else None, True, True)


def failed_claude_install(artifact, tmp_path):
    """Install for Claude into a project whose .claude directory cannot be written, then make it writable again."""
    if os.geteuid() == 0:
        pytest.skip('root writes regardless of directory modes')
    project = project_directory(tmp_path / 'project')
    (project / '.claude').mkdir(mode=0o500)
    failed = invoke(artifact, 'install', *args(tmp_path, 'claude', project), cwd=tmp_path)
    (project / '.claude').chmod(0o700)
    return project, failed


def uninstall_project(artifact, tmp_path, project):
    return invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path)


def test_failed_install_reports_failure(artifact, tmp_path):
    assert failed_claude_install(artifact, tmp_path)[1].returncode == 1


def test_uninstall_after_failed_install_removes_the_tool_registration(artifact, tmp_path, synthetic_claude):
    project, _ = failed_claude_install(artifact, tmp_path)
    uninstall_project(artifact, tmp_path, project)
    assert registered(synthetic_claude) == []


def test_uninstall_after_failed_install_removes_the_installation(artifact, tmp_path):
    project, _ = failed_claude_install(artifact, tmp_path)
    uninstall_project(artifact, tmp_path, project)
    assert not (tmp_path / 'root').exists()


def test_uninstall_after_failed_install_keeps_settings_the_user_wrote_later(artifact, tmp_path):
    project, _ = failed_claude_install(artifact, tmp_path)
    settings = project / '.claude/settings.local.json'
    settings.write_text(json.dumps({'permissions': {'allow': [CLAUDE_TOOL_RULE]}}))
    uninstall_project(artifact, tmp_path, project)
    assert json.loads(settings.read_text())['permissions']['allow'] == [CLAUDE_TOOL_RULE]


def test_reinstall_restores_missing_claude_registration_without_changing_hooks(artifact, tmp_path, synthetic_claude):
    arguments = args(tmp_path)
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    installed.check_returncode()
    settings = tmp_path / '.claude/settings.local.json'
    before = read_file_bytes(settings)
    entry, = registered(synthetic_claude)
    registration = read_file_bytes(entry)
    entry.unlink()
    repaired = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (repaired.returncode, read_file_bytes(entry), read_file_bytes(settings)) == (0, registration, before)


def test_install_after_a_failed_install_succeeds(artifact, tmp_path):
    project, _ = failed_claude_install(artifact, tmp_path)
    assert invoke(artifact, 'install', *args(tmp_path, 'claude', project), cwd=tmp_path).returncode == 0


@pytest.mark.parametrize('content', ['{not json', '[]', '{"hooks": []}', '{"hooks": {"Stop": "x"}}', '{"hooks": {"Stop": [1]}}'])
def test_codex_install_with_broken_legacy_hooks_writes_nothing(artifact, tmp_path, content):
    project = project_directory(tmp_path / 'project')
    (project / '.codex').mkdir()
    (project / '.codex/hooks.json').write_text(content)
    invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path)
    assert list((tmp_path / 'root').rglob('*')) == []


NATIVE_DOCUMENTS = [
    ('claude', '.claude/settings.local.json'),
    ('codex', '.codex/hooks.json'),
    ('agy', '.agents/hooks.json'),
    ('agy', '.agents/mcp_config.json'),
]


@pytest.mark.parametrize('client,relative', NATIVE_DOCUMENTS)
@pytest.mark.parametrize('ambiguous', [
    b'{"untouched":{"keep":1,"keep":2}}',
    b'{"untouched":NaN}',
    b'{"untouched":1e999}',
])
def test_install_preserves_ambiguous_native_settings(artifact, tmp_path, client, relative, ambiguous):
    settings = tmp_path / relative
    project_directory(settings.parent)
    settings.write_bytes(ambiguous)
    result = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
    manifest = tmp_path / 'root/install-manifest.json'
    assert (result.returncode, read_file_bytes(settings), manifest.exists()) == (1, ambiguous, False)


def test_uninstall_preserves_duplicate_claude_settings(artifact, tmp_path, synthetic_claude):
    arguments = args(tmp_path)
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    installed.check_returncode()
    settings = tmp_path / '.claude/settings.local.json'
    ambiguous = b'{"extra":1,"extra":2,' + read_file_bytes(settings)[1:]
    settings.write_bytes(ambiguous)
    removal = invoke(artifact, 'uninstall', *arguments, cwd=tmp_path)
    registry = registered(synthetic_claude)
    assert (removal.returncode, read_file_bytes(settings), len(registry)) == (1, ambiguous, 1)


def test_codex_reinstall_refuses_ambiguous_legacy_hooks_with_healthy_toml(artifact, tmp_path):
    arguments = args(tmp_path, 'codex')
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    installed.check_returncode()
    hooks = tmp_path / '.codex/hooks.json'
    ambiguous = b'{"hooks":{"Stop":[],"Stop":[]}}'
    hooks.write_bytes(ambiguous)
    repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (repeated.returncode, read_file_bytes(hooks)) == (1, ambiguous)


def test_codex_reinstall_removes_only_legacy_callback_with_healthy_toml(artifact, tmp_path):
    project, hooks = legacy_hook_project(tmp_path, {'keep': True})
    archived = read_file_bytes(hooks)
    hooks.unlink()
    arguments = args(tmp_path, 'codex', project)
    installed = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    installed.check_returncode()
    hooks.write_bytes(archived)
    repeated = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (repeated.returncode, read_json_file(hooks)) == (0, {'keep': True})


def test_uninstall_restores_existing_settings_content_and_keeps_user_rule(artifact, tmp_path):
    settings = tmp_path / '.claude/settings.local.json'
    settings.parent.mkdir()
    original = {'permissions': {'allow': ['Read', CLAUDE_TOOL_RULE]},
                'hooks': {'SessionStart': [{'matcher': 'startup', 'hooks': [{'type': 'command', 'command': 'echo unrelated', 'timeout': 3}]}],
                          'OtherEvent': []}}
    settings.write_text(json.dumps(original))
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, cwd=tmp_path).returncode == 0
    assert json.loads(settings.read_text()) == original


def test_window_end_callback_joins_the_users_own_and_removal_keeps_theirs(artifact, tmp_path):
    settings = tmp_path / '.claude/settings.local.json'
    settings.parent.mkdir()
    users = {'hooks': [{'type': 'command', 'command': 'echo user-end', 'timeout': 3}]}
    settings.write_text(json.dumps({'hooks': {'SessionEnd': [users]}}))
    installed = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    added = json.loads(settings.read_text())['hooks']['SessionEnd']
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, cwd=tmp_path)
    assert (installed.returncode, added, removed.returncode, json.loads(settings.read_text())['hooks']['SessionEnd']) == (
        0, [users, {'hooks': [window_end_callback(tmp_path / 'root')]}], 0, [users])


def install_without_the_window_end_callback(artifact, tmp_path):
    """A Claude install as an earlier client left it: no SessionEnd callback."""
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    settings = tmp_path / '.claude/settings.local.json'
    document = json.loads(settings.read_text())
    del document['hooks']['SessionEnd']
    settings.write_text(json.dumps(document))
    return settings


def test_install_without_the_window_end_callback_is_reported(artifact, tmp_path):
    install_without_the_window_end_callback(artifact, tmp_path)
    status = hook_binding_status(tmp_path / 'root', tmp_path, 'claude')
    assert (status['status'], status['event'], status['reason']) == ('hook_invalid', 'SessionEnd', 'callback_mismatch')


def test_older_install_without_the_window_end_callback_is_upgraded(artifact, tmp_path):
    settings = install_without_the_window_end_callback(artifact, tmp_path)
    upgraded = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert (upgraded.returncode, commands(settings, 'SessionEnd'),
            hook_binding_status(tmp_path / 'root', tmp_path, 'claude')['status']) == (
        0, [window_end_callback(tmp_path / 'root')], 'installed')


def install_without_the_session_context_callback(artifact, tmp_path):
    """A Claude install as an earlier client left it: only the background callback on SessionStart."""
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    settings = tmp_path / '.claude/settings.local.json'
    document = json.loads(settings.read_text())
    document['hooks']['SessionStart'] = document['hooks']['SessionStart'][:1]
    settings.write_text(json.dumps(document))
    return settings


def test_install_without_the_session_context_callback_is_reported(artifact, tmp_path):
    install_without_the_session_context_callback(artifact, tmp_path)
    status = hook_binding_status(tmp_path / 'root', tmp_path, 'claude')
    assert (status['status'], status['event'], status['reason']) == ('hook_invalid', 'SessionStart', 'callback_mismatch')


def test_older_install_without_the_session_context_callback_is_upgraded(artifact, tmp_path):
    settings = install_without_the_session_context_callback(artifact, tmp_path)
    upgraded = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert (upgraded.returncode, commands(settings, 'SessionStart')[1],
            hook_binding_status(tmp_path / 'root', tmp_path, 'claude')['status']) == (
        0, session_context_callback(tmp_path / 'root'), 'installed')


def tree_snapshot(*directories):
    return {path: (path.read_bytes() if path.is_file() else None, path.stat().st_mtime_ns)
            for directory in directories for path in [directory, *directory.rglob('*')]}


def start_session(tmp_path, project, stdin='{"session_id": "starting-session", "hook_event_name": "SessionStart", "source": "startup"}'):
    """Run the session-context callback as Claude Code starts it: through the wrapper, with the event on stdin."""
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON'))}
    return subprocess.run([str(tmp_path / 'root/bin/channels'), '--client', 'claude', 'session-context'], cwd=project,
                          env={**environment, 'CLAUDE_PROJECT_DIR': str(project)}, input=stdin,
                          text=True, capture_output=True, timeout=30)


@pytest.mark.parametrize('name, naming', [(None, ''), ('검사 agent', ' This session\'s name on the channel is "검사 agent".')])
def test_session_context_tells_a_starting_session_the_channel_is_installed(artifact, tmp_path, name, naming):
    project = project_directory(tmp_path / 'project')
    invoke(artifact, 'install', *args(tmp_path, project=project), *(['--name', name] if name else []), cwd=tmp_path)
    started = start_session(tmp_path, project)
    assert (started.returncode, started.stdout, started.stderr) == (0, session_context(None) + naming + '\n', '')


def test_session_context_changes_no_state(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    invoke(artifact, 'install', *args(tmp_path, project=project), '--name', 'saved name', cwd=tmp_path)
    before = tree_snapshot(tmp_path / 'root', project)
    result = start_session(tmp_path, project)
    assert (result.returncode, 'saved name' in result.stdout, tree_snapshot(tmp_path / 'root', project) == before) == (0, True, True)


def test_session_context_that_fails_prints_nothing(artifact, tmp_path):
    """The installer refuses symlink paths, and so does the lookup of the project's display name."""
    project = project_directory(tmp_path / 'project')
    invoke(artifact, 'install', *args(tmp_path, project=project), '--name', 'saved name', cwd=tmp_path)
    alias = tmp_path / 'alias'
    alias.symlink_to(project)
    started = start_session(tmp_path, alias)
    assert (started.returncode, started.stdout, started.stderr) == (0, '', '')


def test_unreadable_installation_record_gives_the_context_without_a_name(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    invoke(artifact, 'install', *args(tmp_path, project=project), '--name', 'saved name', cwd=tmp_path)
    (tmp_path / 'root/install-manifest.json').write_text('{not json')
    started = start_session(tmp_path, project)
    assert (started.returncode, started.stdout, started.stderr) == (0, session_context(None) + '\n', '')


def test_client_run_from_the_archive_creates_no_file_in_the_temporary_directory(artifact, tmp_path):
    """The client holds its TLS context while it waits on a service that never answers, as a receiver does, and is then
    killed outright, as a closing window's receiver can be."""
    temporary = project_directory(tmp_path / 'temporary')
    key = tmp_path / 'private/channel.key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-key\n')
    key.chmod(0o600)
    environment = {name: value for name, value in os.environ.items()
                   if not name.startswith(('CHANNEL_', 'PYTHON'))}
    with socket.create_server(('127.0.0.1', 0)) as silent:
        silent.settimeout(15)
        client = subprocess.Popen([sys.executable, str(artifact), '--url', 'https://127.0.0.1:' + str(silent.getsockname()[1]),
                                   '--key-file', key, '--state-dir', tmp_path / 'state', 'status'],
                                  env={**environment, 'TMPDIR': str(temporary)}, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        with silent.accept()[0]:
            created = list(temporary.iterdir())
            client.kill()
            client.wait()
    assert created == []


def test_uninstall_keeps_a_user_setting_added_after_install(artifact, tmp_path):
    settings = tmp_path / '.claude/settings.local.json'
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    document = json.loads(settings.read_text())
    document['custom'] = True
    document['permissions']['allow'].append('Bash(ls:*)')
    settings.write_text(json.dumps(document))
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, cwd=tmp_path).returncode == 0
    assert json.loads(settings.read_text()) == {'permissions': {'allow': ['Bash(ls:*)']}, 'custom': True}


@pytest.mark.parametrize('original', ['model = "custom"\n', 'model = "no newline"'])
def test_codex_block_is_appended_and_removed_byte_exactly(artifact, tmp_path, original):
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    config.write_text(original)
    config.chmod(0o644)
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    installed = config.read_text()
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, '--client', 'codex', cwd=tmp_path).returncode == 0
    assert (installed.startswith(CODEX_SETTING) and installed.endswith(codex_block(tmp_path / 'root/bin/channels'))
            and config.read_text() == original and config.stat().st_mode & 0o777 == 0o644)


FOREIGN_CODEX_SERVERS = ['[mcp_servers.channels]\ncommand = "other"\n', '[mcp_servers."channels".tools.publish]\nx = 1\n',
                         "[mcp_servers.'channels']\ncommand = 'other'\n", '[ mcp_servers . channels ]\ncommand = "other"\n',
                         'mcp_servers.channels.command = "other"\n', 'mcp_servers = { channels = { command = "other" } }\n']


def refused_foreign_codex_install(artifact, tmp_path, foreign):
    """Install for Codex into a project whose configuration already names another channels server."""
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    config.write_text(foreign)
    return config, invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)


@pytest.mark.parametrize('foreign', FOREIGN_CODEX_SERVERS)
def test_foreign_codex_server_is_refused_and_preserved(artifact, tmp_path, foreign):
    config, refused = refused_foreign_codex_install(artifact, tmp_path, foreign)
    assert (refused.returncode, 'Another Codex channels server' in refused.stderr, config.read_text()) == (1, True, foreign)


@pytest.mark.parametrize('foreign', FOREIGN_CODEX_SERVERS)
def test_uninstall_after_a_refused_install_keeps_the_foreign_server(artifact, tmp_path, foreign):
    config, _ = refused_foreign_codex_install(artifact, tmp_path, foreign)
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, '--client', 'codex', cwd=tmp_path)
    assert (removed.returncode, config.read_text()) == (0, foreign)


def test_other_servers_in_an_inline_table_stop_the_install_before_it_breaks_them(artifact, tmp_path):
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    original = 'mcp_servers = { other = { command = "x" } }\n'
    config.write_text(original)
    refused = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert refused.returncode == 1 and config.read_text() == original


def test_invalid_codex_config_is_reported_and_left_alone(artifact, tmp_path):
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    config.write_text('[broken\n')
    refused = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert refused.returncode == 1 and 'not valid TOML' in refused.stderr and config.read_text() == '[broken\n'


def test_valid_config_with_top_level_keys_and_tables_stays_valid(artifact, tmp_path):
    import tomllib
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    config.write_text('model = "custom"\n[mcp_servers.other]\ncommand = "x"\n[other]\nvalue = 1\n')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    parsed = tomllib.loads(config.read_text())
    assert (parsed['thread_unload_delay_secs'] == 0 and parsed['model'] == 'custom' and parsed['other'] == {'value': 1}
            and set(parsed['mcp_servers']) == {'other', 'channels'} and 'thread_unload_delay_secs' not in parsed['other'])


@pytest.mark.parametrize('value,accepted', [(0, True), (60, False)])
def test_existing_unload_setting_is_kept_at_zero_and_refused_otherwise(artifact, tmp_path, value, accepted):
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    original = f'thread_unload_delay_secs = {value}\n'
    config.write_text(original)
    installed = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    if not accepted:
        assert installed.returncode == 1 and 'thread_unload_delay_secs' in installed.stderr and config.read_text() == original
        return
    assert installed.returncode == 0 and config.read_text().count('thread_unload_delay_secs') == 1
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', tmp_path, cwd=tmp_path).returncode == 0
    assert config.read_text() == original


def install_without_the_unload_setting(artifact, tmp_path):
    """An earlier Codex install whose project configuration lacks the unload setting."""
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    config = tmp_path / '.codex/config.toml'
    config.write_text(codex_block(tmp_path / 'root/bin/channels'))
    return config


def test_install_without_the_unload_setting_is_reported(artifact, tmp_path):
    install_without_the_unload_setting(artifact, tmp_path)
    assert hook_binding_status(tmp_path / 'root', tmp_path, 'codex')['reason'] == 'unload_setting_mismatch'


def test_older_install_without_the_unload_setting_is_upgraded(artifact, tmp_path):
    config = install_without_the_unload_setting(artifact, tmp_path)
    upgraded = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert (upgraded.returncode, config.read_text().startswith(CODEX_SETTING),
            hook_binding_status(tmp_path / 'root', tmp_path, 'codex')['status']) == (0, True, 'installed')


def test_python310_client_refuses_the_same_foreign_table(artifact, tmp_path):
    python = Path('/usr/bin/python3.10')
    if not python.exists():
        pytest.skip('system Python 3.10 unavailable')
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    foreign = "[mcp_servers.'channels']\ncommand = 'other'\n"
    config.write_text(foreign)
    refused = subprocess.run([str(python), '-I', str(artifact), 'install', *map(str, args(tmp_path, 'codex'))],
                             cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert refused.returncode == 1 and 'Another Codex channels server' in refused.stderr and config.read_text() == foreign


def test_foreign_claude_server_is_refused_and_preserved(artifact, tmp_path, synthetic_claude):
    synthetic_claude.mkdir(parents=True)
    entry = synthetic_claude / (str(tmp_path).replace('/', '_') + '.json')
    entry.write_text(json.dumps({'scope': 'User config', 'command': '/usr/bin/other', 'args': []}))
    refused = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert (refused.returncode, 'Another MCP server named channels' in refused.stderr, (tmp_path / '.claude').exists(),
            json.loads(entry.read_text())['command']) == (1, True, False, '/usr/bin/other')


def test_claude_install_without_the_client_fails_visibly(artifact, tmp_path, monkeypatch):
    monkeypatch.setenv('PATH', str(tmp_path / 'empty'))
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON'))}
    result = subprocess.run([sys.executable, str(artifact), 'install', *map(str, args(tmp_path))], cwd=tmp_path, env=environment,
                            text=True, capture_output=True, timeout=30)
    assert result.returncode == 1 and 'claude command not found' in result.stderr


def test_codex_upgrade_removes_only_its_legacy_stop_wait(artifact, tmp_path):
    wrapper = tmp_path / 'root/bin/channels'
    hooks = tmp_path / '.codex/hooks.json'
    hooks.parent.mkdir()
    unrelated = {'type': 'command', 'command': 'echo unrelated'}
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    hooks.write_text(json.dumps({'hooks': {'Stop': [{'hooks': [unrelated]}, {'hooks': [
        {'type': 'command', 'command': shlex.join([str(wrapper), '--client', 'codex', 'hook']), 'timeout': 660}]}]}}))
    (tmp_path / '.codex/config.toml').unlink()
    upgraded = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert upgraded.returncode == 0 and commands(hooks) == [unrelated]


def install_with_a_blocking_stop_callback(artifact, tmp_path):
    """An earlier Claude install whose settings hold the old blocking Stop callback."""
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    settings = tmp_path / '.claude/settings.local.json'
    command = json.loads(settings.read_text())['hooks']['Stop'][0]['hooks'][0]['command']
    settings.write_text(json.dumps({'hooks': {'Stop': [{'hooks': [{'type': 'command', 'command': command, 'timeout': 660}]}]}}))
    return settings


def test_blocking_stop_callback_is_reported_invalid(artifact, tmp_path):
    install_with_a_blocking_stop_callback(artifact, tmp_path)
    assert hook_binding_status(tmp_path / 'root', tmp_path, 'claude')['status'] == 'hook_invalid'


def test_claude_upgrade_replaces_the_blocking_stop_callback(artifact, tmp_path):
    settings = install_with_a_blocking_stop_callback(artifact, tmp_path)
    upgraded = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert (upgraded.returncode, commands(settings)[0]['asyncRewake'],
            hook_binding_status(tmp_path / 'root', tmp_path, 'claude')['status']) == (0, True, 'installed')


@pytest.mark.parametrize('settings', ['permissions', 'empty_hooks', 'other_root'])
def test_uninstall_unregistered_project_preserves_settings_bytes(artifact, tmp_path, settings):
    installed = invoke(artifact, 'install', *args(tmp_path, project=project_directory(tmp_path / 'registered')), cwd=tmp_path)
    assert installed.returncode == 0, installed.stderr
    registered_hook = tmp_path / 'registered/.claude/settings.local.json'
    registered_before = registered_hook.read_bytes()
    body = b'{"permissions":{"allow":["Read"]}}\n'
    if settings == 'empty_hooks':
        body = b'{ "hooks": { "Stop": [] }, "permissions": {} }\n'
    if settings == 'other_root':
        other = tmp_path / 'other'
        other.mkdir()
        installed = invoke(artifact, 'install', *args(other), cwd=tmp_path)
        assert installed.returncode == 0, installed.stderr
        body = (other / '.claude/settings.local.json').read_bytes()
    hook = tmp_path / 'unregistered/.claude/settings.local.json'
    hook.parent.mkdir(parents=True)
    hook.write_bytes(body)
    result = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--client', 'claude',
                    '--project', hook.parent.parent, cwd=tmp_path)
    assert (result.returncode, hook.read_bytes(), registered_hook.read_bytes(),
            json.loads(result.stdout)['bindings_removed']) == (0, body, registered_before, [])


def test_multiple_projects_and_adapters(artifact, tmp_path):
    projects = [project_directory(tmp_path / 'one'), project_directory(tmp_path / 'two')]
    for project in projects:
        for client in ['claude', 'codex']:
            result = invoke(artifact, 'install', *args(tmp_path, client, project), cwd=tmp_path)
            assert result.returncode == 0, result.stderr
    root = tmp_path / 'root'
    first = invoke(artifact, 'uninstall', '--target', root, '--project', projects[0], cwd=tmp_path)
    assert (first.returncode, (root / 'bin/channels').exists(), (projects[1] / '.codex/config.toml').exists()) == (0, True, True)
    second = invoke(artifact, 'uninstall', '--target', root, '--project', projects[1], cwd=tmp_path)
    assert (second.returncode, root.exists(), list(projects[0].iterdir()), list(projects[1].iterdir())) == (0, False, [], [])


def test_uninstall_of_one_client_creates_nothing_for_the_other(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'claude', project), cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path).returncode == 0
    assert list(project.iterdir()) == []


def test_shared_wrapper_does_not_imply_another_project_or_client_is_installed(artifact, tmp_path):
    root = tmp_path / 'root'
    claude = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    assert claude.returncode == 0, claude.stderr
    key = root / '.env/channel.key'
    key.write_text('synthetic-retained-key')
    key.chmod(0o600)
    before = key.read_bytes(), (tmp_path / '.claude/settings.local.json').read_bytes()
    missing_client = hook_binding_status(root, tmp_path, 'codex')
    missing_project = hook_binding_status(root, tmp_path / 'another-project', 'claude')
    codex = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert (missing_client['status'] == missing_project['status'] == 'hook_missing'
            and codex.returncode == 0
            and hook_binding_status(root, tmp_path, 'claude')['status'] == 'installed'
            and hook_binding_status(root, tmp_path, 'codex')['status'] == 'installed'
            and (key.read_bytes(), (tmp_path / '.claude/settings.local.json').read_bytes()) == before)


def test_installed_project_finds_the_deepest_containing_installation(artifact, tmp_path):
    outer, inner = project_directory(tmp_path / 'outer'), project_directory(tmp_path / 'outer/inner')
    for project in (outer, inner):
        assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    assert (installed_project(root, inner / 'deep/work', 'codex'), installed_project(root, outer / 'other', 'codex'),
            installed_project(root, tmp_path, 'codex'), installed_project(root, inner, 'claude')) == (inner, outer, None, None)


SOUND_RECORD = {'client': 'codex', 'project': '/project'}


@pytest.mark.parametrize('content', [
    '', '{', '[]', 'null', pytest.param('[' * 200000, id='nested too deep'), '{"version": 1, "files": {}}', '{"version": 2, "files": {}, "hooks": []}',
    *(json.dumps({'version': 1, 'files': {}, 'hooks': [SOUND_RECORD, record]}) for record in (
        None, 'codex', {}, {'client': 'codex'}, {'project': '/project'}, {**SOUND_RECORD, 'client': 'unknown'},
        {**SOUND_RECORD, 'client': []}, {**SOUND_RECORD, 'project': 1}, {**SOUND_RECORD, 'project': 'project'},
        {**SOUND_RECORD, 'name': 1}, {**SOUND_RECORD, 'name': None}, {**SOUND_RECORD, 'name': ' '},
        {**SOUND_RECORD, 'name': 'é' * 128 + 'n'}))])
def test_installed_project_fails_on_a_manifest_that_cannot_be_used(tmp_path, content):
    (tmp_path / 'install-manifest.json').write_text(content)
    with pytest.raises(ValueError, match='^session_manifest_invalid$'):
        installed_project(tmp_path, Path('/project'), 'codex')


@pytest.mark.parametrize('naming', [{}, {'name': 'é' * 128}], ids=['without a name', 'longest name'])
def test_installed_project_accepts_a_record_without_a_name_and_the_longest_name(tmp_path, naming):
    manifest = {'version': 1, 'files': {}, 'hooks': [{**SOUND_RECORD, **naming}]}
    (tmp_path / 'install-manifest.json').write_text(json.dumps(manifest))
    assert installed_project(tmp_path, Path('/project'), 'codex') == Path('/project')


def test_binding_status_reports_a_manifest_that_cannot_be_used(tmp_path):
    manifest = tmp_path / 'install-manifest.json'
    manifest.write_text('{')
    status = hook_binding_status(tmp_path, tmp_path / 'project', 'codex')
    assert (status['status'], status['reason'], status['project'], status['path']) == (
        'hook_invalid', 'binding_unreadable_or_invalid', str(tmp_path / 'project'), str(manifest))


INVALID_NAMES = pytest.mark.parametrize('name', [' ', 'é' * 128 + 'n', None], ids=['blank', '257 bytes', 'null'])


def record_name(root, name):
    """Put NAME into the first installation record, as no installer of the product does."""
    path = root / 'install-manifest.json'
    manifest = json.loads(path.read_text())
    manifest['hooks'][0]['name'] = name
    path.write_text(json.dumps(manifest))


def recorded_names(root):
    return [record.get('name') for record in json.loads((root / 'install-manifest.json').read_text())['hooks']]


@pytest.mark.parametrize('action', ['install', 'plan'])
@pytest.mark.parametrize('wrapper', ['kept', 'missing'])
@INVALID_NAMES
def test_install_without_a_name_refuses_to_keep_an_invalid_recorded_name(artifact, tmp_path, name, wrapper, action):
    """With the wrapper kept, only the name tells this installation from an unchanged one."""
    root = tmp_path / 'root'
    invoke(artifact, 'install', *args(tmp_path, 'codex'), '--name', 'saved name', cwd=tmp_path)
    record_name(root, name)
    if wrapper == 'missing':
        (root / 'bin/channels').unlink()
    before = tree_snapshot(root, tmp_path / '.codex')
    refused = invoke(artifact, action, *args(tmp_path, 'codex'), cwd=tmp_path)
    assert (refused.returncode, refused.stdout, refused.stderr, tree_snapshot(root, tmp_path / '.codex')) == (
        1, '', f'channel setup failed: The name recorded for this project and client in {root}/install-manifest.json is not '
        'valid. Install again with a valid --name, uninstall this project and client, or restore that file from a backup\n',
        before)


@pytest.fixture
def announced_names(monkeypatch):
    """The names a synthetic service receives with announcements; it answers what connect and close ask."""
    names = []
    def answer(request):
        if request.method == 'POST':
            names.append(json.loads(request.content)['name'])
        return httpx.Response(200, json={'status': 'ready', 'cursor': '1-0', 'time_ms': 1000, 'sessions': []})
    transport, synchronous, asynchronous = httpx.MockTransport(answer), httpx.Client, httpx.AsyncClient
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: synchronous(transport=transport, **settings))
    monkeypatch.setattr(cli.httpx, 'AsyncClient', lambda **settings: asynchronous(transport=transport, **settings))
    return names


def topics_after(root, project, command, channel):
    """Run a channel command of the project's Codex session; return the topics the project then remembers."""
    from polyagent_channels.client_config import apply_config
    arguments = ['--config', str(root / 'config.json'), '--client', 'codex', '--session-id', 's1', '--project', str(project),
                 command, channel]
    selected = cli.command_parser().parse_args(arguments)
    apply_config(selected)
    cli.run(selected)
    return membership.topics(root, project, 'codex')


@INVALID_NAMES
def test_install_with_a_name_repairs_an_invalid_recorded_name(artifact, tmp_path, announced_names, name):
    root, key = tmp_path / 'root', tmp_path / 'private/key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-key\n')
    key.chmod(0o600)
    invoke(artifact, 'install', *args(tmp_path, 'codex'), '--name', 'saved name', '--key-file', key, cwd=tmp_path)
    record_name(root, name)
    repaired = invoke(artifact, 'install', *args(tmp_path, 'codex'), '--name', 'new name', cwd=tmp_path)
    joined = topics_after(root, tmp_path, 'connect', 'review')
    left = topics_after(root, tmp_path, 'close', 'review')
    assert (repaired.returncode, recorded_names(root), joined, left, announced_names) == (
        0, ['new name'], ['general/main', 'review/main'], ['general/main'], ['new name', 'new name'])


@INVALID_NAMES
def test_uninstall_removes_an_installation_with_an_invalid_recorded_name(artifact, tmp_path, name):
    root, project = tmp_path / 'root', project_directory(tmp_path / 'project')
    invoke(artifact, 'install', *args(tmp_path, 'codex', project), '--name', 'saved name', cwd=tmp_path)
    record_name(root, name)
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, '--client', 'codex', cwd=tmp_path)
    assert (removed.returncode, list(project.iterdir()), root.exists()) == (0, [], False)


def test_a_manifest_removed_while_it_is_read_names_no_installation(tmp_path, monkeypatch):
    manifest = tmp_path / 'install-manifest.json'
    manifest.write_text(json.dumps({'version': 1, 'files': {}, 'hooks': [SOUND_RECORD]}))
    read_text = Path.read_text
    def read_after_removal(path, *arguments, **settings):
        path.unlink()
        return read_text(path, *arguments, **settings)
    monkeypatch.setattr(Path, 'read_text', read_after_removal)
    assert installed_project(tmp_path, Path('/project'), 'codex') is None


@pytest.mark.parametrize('client', ['claude', 'codex'])
def test_install_and_reinstall_emit_current_native_resume_command(artifact, tmp_path, monkeypatch, client):
    project = project_directory(tmp_path / "project 'quoted' $(false)")
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'native-claude')
    monkeypatch.setenv('CODEX_THREAD_ID', 'native-codex')
    first = invoke(artifact, 'install', *args(tmp_path, client, project), cwd=tmp_path)
    second = invoke(artifact, 'install', *args(tmp_path, client, project), cwd=tmp_path)
    assert first.returncode == second.returncode == 0, first.stderr + second.stderr
    for output in (first.stdout, second.stdout):
        directory, command = json.loads(output)['resume_command'].split(' && ')
        assert (shlex.split(directory) == ['cd', '--', str(project)]
                and shlex.split(command) == [client, '--resume' if client == 'claude' else 'resume', 'native-' + client])


@pytest.mark.parametrize('candidate', ['channels hook', '/missing/bin/channels hook', 'env /missing/bin/channels hook'])
def test_unknown_receivers_fail_without_product_writes(artifact, tmp_path, candidate):
    hook = tmp_path / '.claude/settings.local.json'
    hook.parent.mkdir()
    hook.write_text(json.dumps({'hooks': {'Stop': [{'hooks': [{'command': candidate}]}]}}))
    before = hook.read_bytes()
    result = invoke(artifact, 'install', *args(tmp_path), '--replace', cwd=tmp_path)
    assert (result.returncode, hook.read_bytes(), (tmp_path / 'root/bin/channels').exists()) == (1, before, False)


def test_conflicting_key_never_overwrites_or_prints(artifact, tmp_path):
    source = tmp_path / 'private/key'
    source.parent.mkdir(mode=0o700)
    source.write_text('synthetic-one')
    source.chmod(0o600)
    first = invoke(artifact, 'install', *args(tmp_path), '--key-file', source, cwd=tmp_path)
    source.write_text('synthetic-two')
    result = invoke(artifact, 'install', *args(tmp_path), '--key-file', source, cwd=tmp_path)
    assert (first.returncode, result.returncode, 'synthetic-' in result.stdout + result.stderr,
            (tmp_path / 'root/.env/channel.key').read_text()) == (0, 1, False, 'synthetic-one')


def test_files_named_like_old_locks_are_preserved_unless_empty(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    (root / '.install.lock').write_text('preserve')
    (root / '.lifecycle.lock').touch()
    (tmp_path / '.codex/hooks.json.channels.lock').touch()
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, (root / '.install.lock').read_text(), (root / '.lifecycle.lock').exists(),
            (tmp_path / '.codex/hooks.json.channels.lock').exists()) == (0, 'preserve', False, False)


def test_install_leaves_no_lock_file_anywhere(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    assert not [path for path in tmp_path.rglob('*.lock')] and not list(project.glob('.channels*'))


def test_failing_command_shares_the_root_then_releases_its_lock(tmp_path):
    with pytest.raises(RuntimeError, match='command failed'), command_lock(tmp_path):
        check_command_lock(tmp_path)
        raise RuntimeError('command failed')

    with setup.directory_lock(tmp_path, fcntl.LOCK_EX | fcntl.LOCK_NB):
        pass


def check_command_lock(root):
    with pytest.raises(BlockingIOError), setup.directory_lock(root, fcntl.LOCK_EX | fcntl.LOCK_NB):
        pass
    with setup.directory_lock(root, fcntl.LOCK_SH | fcntl.LOCK_NB):
        pass


@pytest.mark.parametrize('lock', [command_lock, installation_lock])
def test_blocking_error_after_acquisition_belongs_to_the_operation(tmp_path, lock):
    failure = BlockingIOError('command body')
    with pytest.raises(BlockingIOError) as error, lock(tmp_path):
        raise failure
    assert error.value is failure


def test_second_exclusive_lock_is_refused_while_the_first_is_held(tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    probe = ('import sys\nfrom pathlib import Path\nfrom polyagent_channels.setup import installation_lock\n'
             'with installation_lock(Path(sys.argv[1])):\n    print("acquired")')
    environment = {**os.environ, 'PYTHONPATH': str(ROOT / 'src')}
    with installation_lock(root):
        during = subprocess.run([sys.executable, '-c', probe, str(root)], env=environment, capture_output=True, text=True, timeout=15)
    after = subprocess.run([sys.executable, '-c', probe, str(root)], env=environment, capture_output=True, text=True, timeout=15)
    assert (during.returncode, 'Installation in use' in during.stderr, after.stdout.strip(), root.exists()) == (1, True, 'acquired', True)


def test_waiter_on_a_removed_root_fails_visibly_instead_of_working_on_a_ghost(tmp_path):
    root = tmp_path / 'root'
    root.mkdir()
    errors = []
    def wait_for_shared():
        try:
            with command_lock(root):
                pass
        except SetupError as error:
            errors.append(str(error))
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        with installation_lock(root):
            waiter = pool.submit(wait_for_shared)
            time.sleep(.2)
            root.rmdir()
        waiter.result(5)
    assert errors == ['Installation in use; try again']


def test_late_receiver_cleanup_leaves_a_reinstall_alone(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    state = exchange.new_state('new-session', {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 60)
    open_exchange(root / 'state', 'new-session', state)
    path = exchange.owned_state(root / 'state', 'new-session', state)
    finish_removal_waiting(root)
    assert path.exists() and (root / 'harness.pyz').exists()


def test_concurrent_same_dispatcher(artifact, tmp_path):
    with concurrent.futures.ThreadPoolExecutor() as pool:
        results = list(pool.map(lambda _: invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path), range(2)))
    assert ([item.returncode for item in results], len(commands(tmp_path / '.claude/settings.local.json'))) == ([0, 0], 1)


def wait_for_installer_flock(process):
    """Observe the child waiting on the held directory lock before starting or releasing its peer."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and process.poll() is None:
        if Path(f'/proc/{process.pid}/wchan').read_text().strip() == 'locks_lock_inode_wait':
            return
        time.sleep(.01)
    pytest.fail('installer did not wait on the held directory flock')


@pytest.mark.parametrize('first', ['refused', 'valid'])
def test_concurrent_refused_and_valid_installers_keep_the_installed_root(artifact, tmp_path, first):
    root = tmp_path / 'root'
    held = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    processes = {}
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        for name in (first, 'valid' if first == 'refused' else 'refused'):
            arguments = args(tmp_path)
            if name == 'refused':
                arguments.extend(['--url', 'ftp://x'])
            processes[name] = subprocess.Popen([sys.executable, str(artifact), 'install', *map(str, arguments)],
                                                cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            wait_for_installer_flock(processes[name])
        blocked = ([process.poll() for process in processes.values()], root.exists())
        fcntl.flock(held, fcntl.LOCK_UN)
        outputs = {name: process.communicate(timeout=30) for name, process in processes.items()}
    finally:
        os.close(held)
        for process in processes.values():
            if process.poll() is None:
                process.kill()
                process.communicate()
    manifest = json.loads((root / 'install-manifest.json').read_text())
    wrapper = root / 'bin/channels'
    assert (blocked, processes['refused'].returncode, outputs['refused'][1], processes['valid'].returncode,
            outputs['valid'][1], root.is_dir(), root.parent.is_dir(), (root / 'harness.pyz').read_bytes(),
            json.loads((root / 'config.json').read_text()), wrapper.read_bytes(),
            set(manifest['files']), len(manifest['hooks']), hook_binding_status(root, tmp_path, 'claude')['status']) == (
        ([None, None], False), 1, 'channel setup failed: config_url_invalid\n', 0, '', True, True,
        artifact.read_bytes(), {'url': 'http://localhost:18765'}, wrapper_content(Path(sys.executable), root),
        {'harness.pyz', 'config.json', 'bin/channels'}, 1, 'installed')


def test_legacy_replace_and_conservative_uninstall(artifact, tmp_path):
    root = tmp_path / 'root'
    wrapper = root / 'bin/channels'
    wrapper.parent.mkdir(parents=True)
    wrapper.write_bytes(wrapper_content(Path(sys.executable), root))
    (root / 'harness.pyz').write_bytes(artifact.read_bytes())
    hook = tmp_path / '.claude/settings.local.json'
    hook.parent.mkdir()
    old = {'type': 'command', 'command': shlex.join([str(wrapper), '--profile', 'old', 'hook'])}
    hook.write_text(json.dumps({'hooks': {'Stop': [{'hooks': [old]}]}}))
    refused = invoke(artifact, 'plan', *args(tmp_path), cwd=tmp_path)
    replaced = invoke(artifact, 'install', *args(tmp_path), '--replace', cwd=tmp_path)
    assert (refused.returncode, replaced.returncode, commands(hook)[0]['command']) == (
        1, 0, shlex.join([str(wrapper), '--client', 'claude', 'hook']))
    (root / 'install-manifest.json').unlink()
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, commands(hook), wrapper.exists()) == (0, [], True)


def test_bundle_is_client_only_and_carries_the_tool_adapter(artifact):
    with zipfile.ZipFile(artifact) as archive:
        names = archive.namelist()
        entry = archive.read('__main__.py').decode()
    assert ('uninstall' in entry, any(name.startswith(('redis/', 'starlette/', 'mcp/')) for name in names),
            any(name.endswith(('.pyc', '.so')) for name in names), 'polyagent_channels/stdio_tools.py' in names,
            'polyagent_channels/membership.py' in names) == (True, False, False, True, True)


def project_version(root):
    return tomllib.loads((root / 'pyproject.toml').read_text(encoding='utf-8'))['project']['version']


def version_root(tmp_path, version):
    """A build root whose pyproject.toml differs from the checkout's only in its version."""
    root = tmp_path / 'build-root'
    root.mkdir()
    for name in ('LICENSE', 'requirements.lock', 'src'):
        (root / name).symlink_to(ROOT / name)
    manifest = (ROOT / 'pyproject.toml').read_text(encoding='utf-8')
    (root / 'pyproject.toml').write_text(manifest.replace(
        'version = "' + project_version(ROOT) + '"', 'version = ' + version, 1), encoding='utf-8')
    return root


def member_root(tmp_path, assignment):
    """A build root whose cli.py assigns VERSION_MEMBER as ASSIGNMENT, or not at all when it is empty."""
    root = tmp_path / 'member-root'
    root.mkdir()
    for name in ('LICENSE', 'requirements.lock', 'pyproject.toml'):
        (root / name).symlink_to(ROOT / name)
    shutil.copytree(ROOT / 'src', root / 'src')
    source = root / 'src/polyagent_channels/cli.py'
    text = source.read_text(encoding='utf-8')
    source.write_text(text.replace("VERSION_MEMBER = '" + cli.VERSION_MEMBER + "'\n", assignment, 1), encoding='utf-8')
    return root


def test_build_takes_the_version_member_from_the_tree_it_archives(tmp_path):
    root = member_root(tmp_path, "VERSION_MEMBER = 'polyagent_channels/VERSION-other'\n")
    output = tmp_path / 'harness.pyz'
    runpy.run_path(str(ROOT / 'scripts/build_harness.py'))['build'](output, root)
    with zipfile.ZipFile(output) as archive:
        names = archive.namelist()
    assert ('polyagent_channels/VERSION-other' in names, cli.VERSION_MEMBER in names) == (True, False)


@pytest.mark.parametrize('assignment', ['', 'VERSION_MEMBER = 1\n', "VERSION_MEMBER = ' '\n"],
                         ids=['missing', 'non-string', 'blank'])
def test_build_refuses_a_missing_or_non_string_version_member(tmp_path, assignment):
    root = member_root(tmp_path, assignment)
    with pytest.raises(ValueError, match='VERSION_MEMBER'):
        runpy.run_path(str(ROOT / 'scripts/build_harness.py'))['build'](tmp_path / 'harness.pyz', root)


def test_archive_carries_the_version_pyproject_names(artifact):
    loader = zipimport.zipimporter(str(artifact / 'polyagent_channels'))
    assert cli.archive_version(loader) == project_version(ROOT)


def test_rebuilt_archive_follows_a_changed_version(tmp_path):
    root = version_root(tmp_path, '"9.8.7-synthetic"')
    output = tmp_path / 'harness.pyz'
    runpy.run_path(str(ROOT / 'scripts/build_harness.py'))['build'](output, root)
    assert cli.archive_version(zipimport.zipimporter(str(output / 'polyagent_channels'))) == '9.8.7-synthetic'


@pytest.mark.parametrize('version', ['""', '"  "', '1'])
def test_build_refuses_a_blank_or_non_string_version(tmp_path, version):
    root = version_root(tmp_path, version)
    with pytest.raises(ValueError, match='project.version'):
        runpy.run_path(str(ROOT / 'scripts/build_harness.py'))['build'](tmp_path / 'harness.pyz', root)


def test_client_loaded_from_the_archive_reads_its_version(artifact, tmp_path):
    probe = ('import sys; sys.path.insert(0, sys.argv[1]); from polyagent_channels import cli; '
             'print(cli.archive_version(cli.__spec__.loader))')
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON'))}
    completed = subprocess.run([sys.executable, '-c', probe, str(artifact)], cwd=tmp_path, env=environment,
                               text=True, capture_output=True, timeout=30)
    assert (completed.returncode, completed.stdout) == (0, project_version(ROOT) + '\n')


class TricklingService(http.server.BaseHTTPRequestHandler):
    """Answers /status at once and sends a valid /sessions body in pieces, each gap shorter than the name-check
    deadline and the whole longer; on /sessions it records the peers child processes of server.root."""
    GAP_SECONDS = 3

    def do_GET(self):
        body = json.dumps({'status': 'ready'}).encode()
        pieces = [body]
        if self.path == '/sessions':
            self.server.listed.append(peers_children(self.server.root))
            body = json.dumps({'sessions': []}).encode()
            pieces = [body[:4], body[4:8], body[8:]]
        self.send_response(200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        with contextlib.suppress(OSError):  # the stopped child leaves before the last piece
            self.send_pieces(pieces, self.GAP_SECONDS * (len(pieces) > 1))

    def send_pieces(self, pieces, gap):
        for piece in pieces:
            time.sleep(gap)
            self.wfile.write(piece)
            self.wfile.flush()

    def log_message(self, *arguments):
        pass


def peers_children(root):
    """PIDs of live processes running peers for the installation at ROOT."""
    marker = str(root).encode()
    return [path.parent.name for path in Path('/proc').glob('[0-9]*/cmdline')
            if b'peers' in read_cmdline(path) and marker in read_cmdline(path)]


def read_cmdline(path):
    with contextlib.suppress(OSError):
        return path.read_bytes()
    return b''


def test_status_from_the_archive_stops_a_stalled_session_list_read(artifact, tmp_path):
    """The child is stopped while the service is still sending the list it asked for, and it is reaped."""
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), TricklingService)
    root = tmp_path / 'root'
    server.root, server.listed = root, []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = 'http://127.0.0.1:' + str(server.server_address[1])
    try:
        invoke(artifact, 'install', '--target', root, '--client', 'agy', '--project', tmp_path, '--url', url,
               '--name', 'trickle-name', cwd=tmp_path)
        (root / '.env').mkdir(mode=0o700, exist_ok=True)
        (root / '.env/channel.key').write_text('synthetic-trickle-key')
        (root / '.env/channel.key').chmod(0o600)
        completed = invoke(root / 'harness.pyz', '--config', root / 'config.json', '--client', 'agy',
                           '--project', tmp_path, 'status', cwd=tmp_path)
    finally:
        server.shutdown()
        server.server_close()
    children = [pid for listed in server.listed for pid in listed]
    remaining = [pid for pid in children if Path('/proc', pid).exists()]
    assert (completed.returncode, json.loads(completed.stdout)['name_check'], len(server.listed), len(children),
            remaining) == (0, 'failed', 1, 1, [])


def test_uninstall_keeps_joined_topics(artifact, tmp_path):
    installed = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    root = tmp_path / 'root'
    remember_topic(root, tmp_path, 'codex', 'review/main')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    output = json.loads(removed.stdout)
    assert (installed.returncode, removed.returncode, str(root / 'joined-topics.json') in output['kept'],
            membership.topics(root, tmp_path, 'codex')) == (0, 0, True, ['general/main', 'review/main'])


@pytest.mark.parametrize('purge', ['option', 'follow-up'])
def test_purge_removes_joined_topics_and_lock(artifact, tmp_path, purge):
    installed = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    root = tmp_path / 'root'
    remember_topic(root, tmp_path, 'codex', 'review/main')
    arguments = ['--purge-key'] if purge == 'option' else []
    removed = invoke(root / 'harness.pyz', 'uninstall', '--target', root, '--project', tmp_path, *arguments, cwd=tmp_path)
    result = removed
    if purge == 'follow-up':
        result = subprocess.run(['/bin/sh', '-c', json.loads(removed.stdout)['purge_key_command']], cwd=tmp_path,
                                capture_output=True, text=True, timeout=15)
    assert (installed.returncode, removed.returncode, result.returncode,
            (root / 'joined-topics.json').exists(), (root / 'joined-topics.lock').exists()) == (0, 0, 0, False, False)


def test_uninstall_only_valid_generated_session_state(artifact, tmp_path):
    result = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    root = tmp_path / 'root'
    state = exchange.new_state('synthetic-session',
                               {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 60)
    open_exchange(root / 'state', 'synthetic-session', state)
    state_path = exchange.owned_state(root / 'state', 'synthetic-session', state)
    unknown = root / 'state/manual'
    unknown.mkdir()
    (unknown / 'exchange.json').write_text('preserve')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (result.returncode, removed.returncode, state_path.exists(), state_path.parent.exists(),
            (unknown / 'exchange.json').read_text()) == (0, 0, False, False, 'preserve')


def test_flock_serializes_installer(artifact, tmp_path):
    root = tmp_path / 'root'
    held = os.open(tmp_path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(held, fcntl.LOCK_EX)
        process = subprocess.Popen([sys.executable, str(artifact), 'install', *map(str, args(tmp_path))],
                                   cwd=tmp_path, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            time.sleep(.3)
            blocked = process.poll() is None and not (root / 'config.json').exists()
            fcntl.flock(held, fcntl.LOCK_UN)
            process.communicate(timeout=15)
        finally:
            if process.poll() is None:
                process.kill()
                process.communicate()
    finally:
        os.close(held)
    assert (blocked, process.returncode) == (True, 0)


def test_alias_normalization_and_same_basename_preservation(artifact, tmp_path):
    root = tmp_path / 'root'
    foreign = tmp_path / 'foreign/bin/channels'
    foreign.parent.mkdir(parents=True)
    foreign.write_text('#!/bin/sh\necho unrelated\n')
    hook = tmp_path / '.claude/settings.local.json'
    hook.parent.mkdir()
    unrelated = {'type': 'command', 'command': shlex.join([str(foreign), 'hook'])}
    hook.write_text(json.dumps({'hooks': {'Stop': [{'hooks': [unrelated]}]}}))
    first = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    (root / 'extra').mkdir()
    arguments = args(tmp_path)
    arguments[1] = root / 'extra/..'
    alias = invoke(artifact, 'install', *arguments, cwd=tmp_path)
    assert (first.returncode, alias.returncode, commands(hook)[0], len(commands(hook))) == (0, 0, unrelated, 2)


def test_python310_bundle_installed_wrapper_and_uninstall(artifact, tmp_path):
    python = Path('/usr/bin/python3.10')
    if not python.exists():
        pytest.skip('system Python 3.10 unavailable')
    installed = subprocess.run([str(python), '-I', str(artifact), 'install', *map(str, args(tmp_path))],
                               cwd=tmp_path, capture_output=True, text=True, timeout=15)
    wrapper = tmp_path / 'root/bin/channels'
    hook = subprocess.run([str(wrapper), '--client', 'claude', 'hook'], cwd='/',
                          input='{"session_id":"synthetic-session"}', capture_output=True, text=True, timeout=15)
    removed = subprocess.run([str(python), '-I', str(artifact), 'uninstall', '--target', str(tmp_path / 'root'),
                             '--project', str(tmp_path)], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert (installed.returncode, hook.returncode, removed.returncode, wrapper.exists()) == (0, 0, 0, False)


def test_final_uninstall_leaves_only_the_key_and_unknown_files(artifact, tmp_path):
    installed = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    root = tmp_path / 'root'
    session_id = 'closed-synthetic'
    state = exchange.new_state(session_id, {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 60)
    open_exchange(root / 'state', session_id, state)
    exchange.close_state(exchange.owned_state(root / 'state', session_id, state), state)
    directory = exchange.session_directory(root / 'state', session_id)
    exchange.write_state(directory / 'last-hook.json', {'timestamp': time.time(), 'state': 'waiting', 'session_id': session_id})
    exchange.write_state(directory / 'connection-probe.json', {'session_id': session_id})
    manual = root / 'manual-venv/lib'
    manual.mkdir(parents=True)
    for number in range(1400):
        (manual / str(number)).touch()
    (root / '.env').mkdir(exist_ok=True)
    key = root / '.env/channel.key'
    key.write_text('synthetic-protected-key')
    result = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    output = json.loads(result.stdout)
    assert (installed.returncode, result.returncode, directory.exists(), (root / 'harness.pyz').exists(),
            sorted(path.name for path in root.iterdir()), str(key) in output['kept'], '--purge-key' in output['purge_key_command'],
            'synthetic-protected-key' in result.stdout) == (0, 0, False, False, ['.env', 'manual-venv'], True, True, False)


def test_uninstall_removes_a_notification_handoff_diagnostic(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    root = tmp_path / 'root'
    directory = exchange.session_directory(root / 'state', 'notified-session')
    directory.mkdir(parents=True)
    exchange.write_state(directory / 'last-hook.json',
                         {'timestamp': time.time(), 'state': 'notified', 'session_id': 'notified-session'})
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, root.exists()) == (0, False)


def test_uninstall_removes_valid_agy_owner_state_and_preserves_invalid_or_unrelated_files(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    root = tmp_path / 'root'
    valid_dir = exchange.session_directory(root / 'state', 'valid-agy')
    valid_dir.mkdir(parents=True)
    exchange.write_state(valid_dir / 'last-hook.json',
                         {'timestamp': time.time(), 'state': 'starting', 'session_id': 'valid-agy', 'owner_pid': 9226})
    (valid_dir / exchange.OWNER_LOCK_FILE).touch()
    invalid_dir = exchange.session_directory(root / 'state', 'invalid-agy')
    invalid_dir.mkdir(parents=True)
    exchange.write_state(invalid_dir / 'last-hook.json',
                         {'timestamp': time.time(), 'state': 'waiting', 'session_id': 'invalid-agy', 'owner_pid': True})
    sentinel = invalid_dir / 'receiver-owner.json'
    sentinel.write_text('keep-unrelated')
    non_empty_lock = invalid_dir / exchange.OWNER_LOCK_FILE
    non_empty_lock.write_text('keep-non-empty-lock')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, valid_dir.exists(), (invalid_dir / 'last-hook.json').exists(),
            sentinel.read_text(), non_empty_lock.read_text()) == (0, False, True, 'keep-unrelated', 'keep-non-empty-lock')


def prepare_agy_uninstall_session(artifact, tmp_path, session_id):
    invoke(artifact, 'install', *args(tmp_path, 'agy'), cwd=tmp_path)
    root = tmp_path / 'root'
    session_dir = exchange.session_directory(root / 'state', session_id)
    session_dir.mkdir(parents=True)
    target = tmp_path / 'owner-lock-target'
    target.write_bytes(b'')
    return root, session_dir, target


def test_uninstall_preserves_symlink_at_owner_lock_name(artifact, tmp_path):
    root, session_dir, target = prepare_agy_uninstall_session(artifact, tmp_path, 'symlink-agy')
    lock = session_dir / exchange.OWNER_LOCK_FILE
    lock.symlink_to(target)
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, lock.is_symlink(), target.exists()) == (0, True, True)


def test_uninstall_preserves_hardlink_at_owner_lock_name(artifact, tmp_path):
    root, session_dir, target = prepare_agy_uninstall_session(artifact, tmp_path, 'hardlink-agy')
    lock = session_dir / exchange.OWNER_LOCK_FILE
    os.link(target, lock)
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode, lock.exists(), lock.stat().st_nlink, target.exists()) == (0, True, 2, True)


DUPLICATE_TOP_LEVEL_PAYLOAD = (
    '{"timestamp": 1700000000.0, "state": {"nested": 1}, "state": "error", "session_id": "__SESSION__", '
    '"outage": {"since": 1700000000.5, "told": false, "cause": "down"}}'
)
DUPLICATE_OUTAGE_CAUSE_PAYLOAD = (
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "__SESSION__", '
    '"outage": {"since": 1700000000.5, "told": false, "cause": {"detail": "keep"}, "cause": "down"}}'
)


def write_diagnostic_record(state_directory, session_id, record):
    text = json.dumps(record)
    return write_diagnostic_text(state_directory, session_id, text)


def write_diagnostic_text(state_directory, session_id, text):
    path = diagnostic_file(state_directory, session_id)
    directory = path.parent
    directory.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')
    return path


def read_diagnostic_record(state_directory, session_id):
    path = diagnostic_file(state_directory, session_id)
    text = path.read_text(encoding='utf-8')
    return path, json.loads(text)


def record_agy_starting_outage(state_directory, session_id, owner_pid=4242):
    options = diagnostic_options(state_directory, session_id)
    record_synthetic_outage(options)
    cli.record_agy_owner(options, owner_pid)
    return diagnostic_file(state_directory, session_id)


def record_synthetic_outage(options):
    failure = httpx.ConnectError('synthetic outage')
    return cli.note_outage(options, failure)


def diagnostic_options(state_directory, session_id):
    return argparse.Namespace(state_dir=str(state_directory), session_id=session_id, url='http://127.0.0.1:18765')


def create_diagnostic_symlink(state_directory, session_id, target):
    link = diagnostic_file(state_directory, session_id)
    directory = link.parent
    directory.mkdir(parents=True, exist_ok=True)
    link.symlink_to(target)
    return link


def diagnostic_file(state_directory, session_id):
    return exchange.session_directory(state_directory, session_id) / 'last-hook.json'


def write_external_outage_target(target, session_id):
    record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': session_id,
              'outage': valid_outage_payload()}
    text = json.dumps(record)
    target.write_text(text, encoding='utf-8')
    return target


def valid_outage_payload():
    return {'since': 1700000000.5, 'told': False, 'cause': 'no answer from the channel service at http://127.0.0.1:18765'}


def install_root(artifact, tmp_path, client='agy'):
    installed = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
    return installed, tmp_path / 'root'


def uninstall_and_discard(artifact, root, project):
    removed = uninstall_root(artifact, root, project)
    discarded = run_discard_command(removed, project)
    return removed, discarded


def uninstall_root(artifact, root, project):
    return invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=project)


def run_discard_command(removed, working_directory):
    command = discard_unconfirmed_command(removed)
    return subprocess.run(['sh', '-c', command], cwd=working_directory, capture_output=True, text=True, timeout=15)


def discard_unconfirmed_command(removed):
    output = removed.stdout
    return json.loads(output)['discard_unconfirmed_command']


def test_valid_diagnostic_accepts_note_outage_record(tmp_path):
    options = diagnostic_options(tmp_path, 'outage-session')
    record_synthetic_outage(options)
    path, record = read_diagnostic_record(tmp_path, 'outage-session')
    assert (record['state'], set(record['outage']), setup.valid_diagnostic(path)) == (
        'error', {'since', 'told', 'cause'}, True)


def test_valid_diagnostic_accepts_record_told_outage(tmp_path):
    options = diagnostic_options(tmp_path, 'told-session')
    outage = record_synthetic_outage(options)
    cli.record_told(options, outage)
    path, record = read_diagnostic_record(tmp_path, 'told-session')
    assert (record['state'], record['outage']['told'], setup.valid_diagnostic(path)) == ('error', True, True)


def test_valid_diagnostic_accepts_record_agy_owner_without_outage(tmp_path):
    options = diagnostic_options(tmp_path, 'agy-starting-clean')
    cli.record_agy_owner(options, 4242)
    path, record = read_diagnostic_record(tmp_path, 'agy-starting-clean')
    assert (record['state'], record['owner_pid'], 'outage' in record, setup.valid_diagnostic(path)) == (
        'starting', 4242, False, True)


def test_valid_diagnostic_accepts_record_agy_owner_preserving_outage(tmp_path):
    record_agy_starting_outage(tmp_path, 'agy-starting-outage')
    path, record = read_diagnostic_record(tmp_path, 'agy-starting-outage')
    assert (record['state'], record['owner_pid'], set(record['outage']), setup.valid_diagnostic(path)) == (
        'starting', 4242, {'since', 'told', 'cause'}, True)


def test_valid_diagnostic_accepts_agy_error_outage_with_owner_pid(tmp_path):
    options = diagnostic_options(tmp_path, 'agy-error-outage')
    cli.record_agy_owner(options, 4242)
    record_synthetic_outage(options)
    path, record = read_diagnostic_record(tmp_path, 'agy-error-outage')
    assert (record['state'], record['owner_pid'], set(record['outage']), setup.valid_diagnostic(path)) == (
        'error', 4242, {'since', 'told', 'cause'}, True)


def test_valid_diagnostic_accepts_record_hook_preserving_outage(tmp_path):
    options = diagnostic_options(tmp_path, 'waiting-outage')
    record_synthetic_outage(options)
    cli.record_hook(options, 'waiting')
    path, record = read_diagnostic_record(tmp_path, 'waiting-outage')
    assert (record['state'], set(record['outage']), setup.valid_diagnostic(path)) == (
        'waiting', {'since', 'told', 'cause'}, True)


def test_valid_diagnostic_accepts_integer_outage_since(tmp_path):
    record = {'timestamp': 1700000000, 'state': 'error', 'session_id': 'integer-since',
              'outage': {'since': 1700000000, 'told': False, 'cause': 'prior outage'}}
    path = write_diagnostic_record(tmp_path, 'integer-since', record)
    assert setup.valid_diagnostic(path) is True


@pytest.mark.parametrize('callback_id', [None, 'legacy-callback-1'])
@pytest.mark.parametrize('state', ['wait', 'callback_observed', 'peer'])
def test_valid_diagnostic_preserves_legacy_callback_id_and_states(tmp_path, callback_id, state):
    record = {'timestamp': 1700000000, 'state': state, 'session_id': 'legacy-session', 'callback_id': callback_id}
    path = write_diagnostic_record(tmp_path, 'legacy-session', record)
    assert setup.valid_diagnostic(path) is True


@pytest.mark.parametrize('outage', [
    None,
    [],
    'down',
    True,
    123,
    {},
    {'since': 100.0, 'told': False},
    {'since': 100.0, 'cause': 'down'},
    {'told': False, 'cause': 'down'},
    {'since': 100.0, 'told': False, 'cause': 'down', 'extra': 1},
    {'since': True, 'told': False, 'cause': 'down'},
    {'since': '100.0', 'told': False, 'cause': 'down'},
    {'since': None, 'told': False, 'cause': 'down'},
    {'since': 10**400, 'told': False, 'cause': 'down'},
    {'since': 100.0, 'told': 1, 'cause': 'down'},
    {'since': 100.0, 'told': 0, 'cause': 'down'},
    {'since': 100.0, 'told': 'false', 'cause': 'down'},
    {'since': 100.0, 'told': None, 'cause': 'down'},
    {'since': 100.0, 'told': False, 'cause': 123},
    {'since': 100.0, 'told': False, 'cause': None},
    {'since': 100.0, 'told': False, 'cause': ''},
    {'since': 100.0, 'told': False, 'cause': '   '},
])
def test_valid_diagnostic_rejects_malformed_outage_payloads(tmp_path, outage):
    record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': 'bad-outage', 'outage': outage}
    path = write_diagnostic_record(tmp_path, 'bad-outage', record)
    assert setup.valid_diagnostic(path) is False


@pytest.mark.parametrize('payload', [
    '{"timestamp": NaN, "state": "waiting", "session_id": "non-finite"}',
    '{"timestamp": Infinity, "state": "waiting", "session_id": "non-finite"}',
    '{"timestamp": -Infinity, "state": "waiting", "session_id": "non-finite"}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "non-finite", '
    '"outage": {"since": NaN, "told": false, "cause": "down"}}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "non-finite", '
    '"outage": {"since": Infinity, "told": false, "cause": "down"}}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "non-finite", '
    '"outage": {"since": -Infinity, "told": false, "cause": "down"}}',
])
def test_valid_diagnostic_rejects_non_finite_times(tmp_path, payload):
    path = write_diagnostic_text(tmp_path, 'non-finite', payload)
    assert setup.valid_diagnostic(path) is False


@pytest.mark.parametrize('payload', [
    DUPLICATE_TOP_LEVEL_PAYLOAD.replace('__SESSION__', 'duplicate-keys'),
    '{"timestamp": 1700000000.0, "timestamp": 1700000000.0, "state": "waiting", "session_id": "duplicate-keys"}',
    '{"timestamp": 1700000000.0, "state": "waiting", "session_id": "other-session", "session_id": "duplicate-keys"}',
    '{"timestamp": 1700000000.0, "state": "starting", "session_id": "duplicate-keys", "owner_pid": "bad", "owner_pid": 4242}',
    '{"timestamp": 1700000000.0, "state": "waiting", "\\u0073tate": "waiting", "session_id": "duplicate-keys"}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "duplicate-keys", '
    '"outage": {"custom": true}, "outage": {"since": 1700000000.5, "told": false, "cause": "down"}}',
    DUPLICATE_OUTAGE_CAUSE_PAYLOAD.replace('__SESSION__', 'duplicate-keys'),
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "duplicate-keys", '
    '"outage": {"since": 1700000000.5, "told": false, "cause": "first", "cause": "second"}}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "duplicate-keys", '
    '"outage": {"since": "bad", "since": 1700000000.5, "told": false, "cause": "down"}}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "duplicate-keys", '
    '"outage": {"since": 1700000000.5, "told": 1, "told": false, "cause": "down"}}',
    '{"timestamp": 1700000000.0, "state": "error", "session_id": "duplicate-keys", '
    '"outage": {"since": 1700000000.5, "told": false, "cause": {"detail": 1, "detail": 2}, "cause": "down"}}',
])
def test_valid_diagnostic_rejects_duplicate_member_names(tmp_path, payload):
    path = write_diagnostic_text(tmp_path, 'duplicate-keys', payload)
    assert setup.valid_diagnostic(path) is False


@pytest.mark.parametrize('overrides', [
    {'extra': 'foreign'},
    {'owner_pid': True},
    {'owner_pid': 0},
    {'owner_pid': -5},
    {'owner_pid': '4242'},
    {'callback_id': 123},
    {'callback_id': 'bad/callback'},
    {'state': 'unknown'},
    {'state': ['error']},
    {'timestamp': True},
    {'timestamp': '1700000000'},
    {'timestamp': 10**400},
    {'session_id': 'other-session'},
])
def test_valid_diagnostic_rejects_invalid_top_level_fields(tmp_path, overrides):
    record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': 'bad-top-level',
              'outage': valid_outage_payload(), **overrides}
    path = write_diagnostic_record(tmp_path, 'bad-top-level', record)
    assert setup.valid_diagnostic(path) is False


@pytest.mark.parametrize('text', ['[]', '"text"', '123', '{"timestamp":'])
def test_valid_diagnostic_rejects_non_object_and_malformed_json(tmp_path, text):
    path = write_diagnostic_text(tmp_path, 'bad-json', text)
    assert setup.valid_diagnostic(path) is False


def test_valid_diagnostic_rejects_oversized_outage_record(tmp_path):
    record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': 'oversized-outage',
              'outage': {'since': 1700000000.0, 'told': False, 'cause': 'x' * exchange.STATE_MAX_BYTES}}
    path = write_diagnostic_record(tmp_path, 'oversized-outage', record)
    assert setup.valid_diagnostic(path) is False


def test_valid_diagnostic_rejects_symlink_diagnostic_file(tmp_path):
    target = write_external_outage_target(tmp_path / 'external-diagnostic.json', 'symlink-diag')
    link = create_diagnostic_symlink(tmp_path, 'symlink-diag', target)
    assert setup.valid_diagnostic(link) is False


def test_valid_diagnostic_rejects_symlinked_session_directory(tmp_path):
    real_directory = tmp_path / 'real-session'
    real_directory.mkdir()
    write_external_outage_target(real_directory / 'last-hook.json', 'symlink-dir')
    state_directory = tmp_path / 'state'
    state_directory.mkdir()
    session_link = exchange.session_directory(state_directory, 'symlink-dir')
    session_link.symlink_to(real_directory)
    assert setup.valid_diagnostic(session_link / 'last-hook.json') is False


def test_uninstall_removes_generated_note_outage_diagnostic(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path, 'codex')
    options = diagnostic_options(root / 'state', 'uninstall-outage')
    record_synthetic_outage(options)
    removed = uninstall_root(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, root.exists()) == (0, 0, False)


def test_uninstall_removes_generated_agy_starting_outage_diagnostic(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    record_agy_starting_outage(root / 'state', 'uninstall-agy-starting')
    removed = uninstall_root(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, root.exists()) == (0, 0, False)


def test_uninstall_removes_generated_agy_error_outage_diagnostic_with_owner_pid(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    options = diagnostic_options(root / 'state', 'uninstall-agy-error')
    cli.record_agy_owner(options, 4242)
    record_synthetic_outage(options)
    removed = uninstall_root(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, root.exists()) == (0, 0, False)


def test_uninstall_preserves_malformed_outage_and_foreign_file_while_removing_valid_outage(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    valid_diagnostic_path = record_agy_starting_outage(root / 'state', 'valid-with-foreign')
    foreign = valid_diagnostic_path.parent / 'user-notes.txt'
    foreign.write_text('keep-foreign', encoding='utf-8')
    bad_record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': 'malformed-outage',
                  'outage': {**valid_outage_payload(), 'extra': 'keep'}}
    malformed_path = write_diagnostic_record(root / 'state', 'malformed-outage', bad_record)
    removed = uninstall_root(artifact, root, tmp_path)
    foreign_text = foreign.read_text(encoding='utf-8')
    assert (installed.returncode, removed.returncode, valid_diagnostic_path.exists(),
            foreign_text, malformed_path.exists()) == (0, 0, False, 'keep-foreign', True)


@pytest.mark.parametrize('session_id, template', [
    ('duplicate-top-level-uninstall', DUPLICATE_TOP_LEVEL_PAYLOAD),
    ('duplicate-outage-uninstall', DUPLICATE_OUTAGE_CAUSE_PAYLOAD),
])
def test_uninstall_preserves_duplicate_key_diagnostic(artifact, tmp_path, session_id, template):
    installed, root = install_root(artifact, tmp_path)
    payload = template.replace('__SESSION__', session_id)
    diagnostic = write_diagnostic_text(root / 'state', session_id, payload)
    removed = uninstall_root(artifact, root, tmp_path)
    preserved = diagnostic.read_text(encoding='utf-8')
    assert (installed.returncode, removed.returncode, diagnostic.exists(), preserved) == (0, 0, True, payload)


def test_uninstall_preserves_symlink_diagnostic_pointing_to_valid_outage(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    target = write_external_outage_target(tmp_path / 'external-outage.json', 'symlink-uninstall')
    link = create_diagnostic_symlink(root / 'state', 'symlink-uninstall', target)
    removed = uninstall_root(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, link.is_symlink(), target.exists()) == (0, 0, True, True)


def test_finish_removal_cleans_up_valid_outage_diagnostic_after_receiver_stops(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    directory = exchange.session_directory(root / 'state', 'outlived-outage')
    directory.mkdir(parents=True)
    options = diagnostic_options(root / 'state', 'outlived-outage')
    with exchange.receiver_slot(directory):
        cli.record_agy_owner(options, 4242)
        removed = uninstall_root(artifact, root, tmp_path)
        record_synthetic_outage(options)
    finish_removal_waiting(root)
    assert (installed.returncode, removed.returncode, root.exists()) == (0, 0, False)


def test_uninstall_preserves_valid_outage_diagnostic_when_work_is_unconfirmed(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    topic = pending_session(root, 'pending-outage')
    diagnostic = record_agy_starting_outage(root / 'state', 'pending-outage')
    removed = uninstall_root(artifact, root, tmp_path)
    command = discard_unconfirmed_command(removed)
    assert (installed.returncode, removed.returncode, topic.exists(), diagnostic.exists(),
            str(diagnostic) in command) == (0, 0, True, True, True)


def test_discard_command_removes_valid_outage_diagnostic_and_empties_state(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    pending_session(root, 'discard-outage')
    record_agy_starting_outage(root / 'state', 'discard-outage')
    removed, discarded = uninstall_and_discard(artifact, root, tmp_path)
    state = root / 'state'
    assert (installed.returncode, removed.returncode, discarded.returncode, state.exists()) == (0, 0, 0, False)


def test_discard_command_preserves_malformed_outage_diagnostic(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    topic = pending_session(root, 'discard-bad-outage')
    bad_record = {'timestamp': 1700000000.0, 'state': 'error', 'session_id': 'discard-bad-outage',
                  'outage': {**valid_outage_payload(), 'extra': 1}}
    diagnostic = write_diagnostic_record(root / 'state', 'discard-bad-outage', bad_record)
    removed, discarded = uninstall_and_discard(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, discarded.returncode, topic.exists(), diagnostic.exists()) == (
        0, 0, 0, False, True)


@pytest.mark.parametrize('session_id, template', [
    ('duplicate-top-level-discard', DUPLICATE_TOP_LEVEL_PAYLOAD),
    ('duplicate-outage-discard', DUPLICATE_OUTAGE_CAUSE_PAYLOAD),
])
def test_discard_command_preserves_duplicate_key_diagnostic(artifact, tmp_path, session_id, template):
    installed, root = install_root(artifact, tmp_path)
    topic = pending_session(root, session_id)
    payload = template.replace('__SESSION__', session_id)
    diagnostic = write_diagnostic_text(root / 'state', session_id, payload)
    removed, discarded = uninstall_and_discard(artifact, root, tmp_path)
    command = discard_unconfirmed_command(removed)
    preserved = diagnostic.read_text(encoding='utf-8')
    assert (installed.returncode, removed.returncode, discarded.returncode, topic.exists(),
            str(diagnostic) in command, diagnostic.exists(), preserved) == (0, 0, 0, False, False, True, payload)


def test_discard_command_preserves_symlink_outage_diagnostic(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    topic = pending_session(root, 'discard-link-outage')
    target = write_external_outage_target(tmp_path / 'external-discard-outage.json', 'discard-link-outage')
    link = create_diagnostic_symlink(root / 'state', 'discard-link-outage', target)
    removed, discarded = uninstall_and_discard(artifact, root, tmp_path)
    assert (installed.returncode, removed.returncode, discarded.returncode, topic.exists(),
            link.is_symlink(), target.exists()) == (0, 0, 0, False, True, True)


def test_discard_command_removes_valid_outage_diagnostic_and_keeps_foreign_file(artifact, tmp_path):
    installed, root = install_root(artifact, tmp_path)
    topic = pending_session(root, 'discard-foreign')
    options = diagnostic_options(root / 'state', 'discard-foreign')
    record_synthetic_outage(options)
    diagnostic = diagnostic_file(root / 'state', 'discard-foreign')
    foreign = diagnostic.parent / 'keep.txt'
    foreign.write_text('preserve-foreign', encoding='utf-8')
    removed, discarded = uninstall_and_discard(artifact, root, tmp_path)
    foreign_text = foreign.read_text(encoding='utf-8')
    assert (installed.returncode, removed.returncode, discarded.returncode, topic.exists(),
            diagnostic.exists(), foreign_text) == (0, 0, 0, False, False, 'preserve-foreign')


def test_purge_shared_key_refused_before_callback_changes(artifact, tmp_path):
    projects = [project_directory(tmp_path / 'one'), project_directory(tmp_path / 'two')]
    for project in projects:
        result = invoke(artifact, 'install', *args(tmp_path, project=project), cwd=tmp_path)
        assert result.returncode == 0
    root = tmp_path / 'root'
    hook = projects[0] / '.claude/settings.local.json'
    before = hook.read_bytes(), (root / 'install-manifest.json').read_bytes()
    result = invoke(artifact, 'uninstall', '--target', root, '--project', projects[0], '--purge-key', cwd=tmp_path)
    assert (result.returncode, hook.read_bytes(), (root / 'install-manifest.json').read_bytes()) == (1, *before)


def pending_session(root, session, topic='work', message='3-0'):
    state = exchange.new_state(session, {'channel': 'general', 'conversation_id': topic, 'cursor': '0-0'}, 60)
    open_exchange(root / 'state', session, {**state, 'pending': [message], 'delivered': message})
    return exchange.owned_state(root / 'state', session, state)


def test_uninstall_preserves_unconfirmed_work_and_says_where_it_is(artifact, tmp_path, synthetic_claude):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, project=project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    (root / '.env').mkdir(exist_ok=True)
    path = pending_session(root, 'stopped-session')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path)
    output = json.loads(removed.stdout)
    assert (removed.returncode, list(project.iterdir()), registered(synthetic_claude), (root / 'harness.pyz').exists(), path.exists()) == (0, [], [], False, True)
    assert output['unconfirmed'] == [{'session_id': 'stopped-session', 'channel': 'general', 'conversation_id': 'work',
                                      'message_ids': ['3-0'], 'state_path': str(path)}]
    assert 'ack' not in output['note'] and str(path) in output['discard_unconfirmed_command']


def test_discard_command_removes_the_preserved_state(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    pending_session(root, 'stopped-session')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path)
    done = subprocess.run(['sh', '-c', json.loads(removed.stdout)['discard_unconfirmed_command']], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert done.returncode == 0, done.stderr
    assert not (root / 'state').exists()


def test_discard_command_removes_only_files_the_product_wrote(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    path = pending_session(root, 'stopped-session')
    notes = path.parent / 'unknown-user-notes.txt'
    notes.write_text('preserve')
    lookalike = path.parent / 'topic-manual.json'
    lookalike.write_text('preserve')
    other = root / 'state/manual'
    other.mkdir()
    (other / 'kept.txt').write_text('preserve')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path)
    done = subprocess.run(['sh', '-c', json.loads(removed.stdout)['discard_unconfirmed_command']], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert done.returncode == 0, done.stderr
    assert (not path.exists() and notes.read_text() == lookalike.read_text() == 'preserve'
            and (other / 'kept.txt').read_text() == 'preserve')


def test_uninstall_removes_only_lock_files_the_product_could_have_made(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    directory = exchange.session_directory(root / 'state', 'closed-session')
    directory.mkdir(parents=True)
    (directory / 'exchange.lock').touch()
    (directory / 'notes.lock').touch()
    (directory / 'receiver.lock').write_text('a user file with a product name')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path)
    assert (removed.returncode, sorted(path.name for path in directory.iterdir()),
            (directory / 'receiver.lock').read_text()) == (0, ['notes.lock', 'receiver.lock'], 'a user file with a product name')


def legacy_hook_project(tmp_path, document=None):
    """A project as d71c677 left it: only its Stop hook in hooks.json, plus its empty lock file."""
    project = project_directory(tmp_path / 'project')
    wrapper = tmp_path / 'root/bin/channels'
    hooks = project / '.codex/hooks.json'
    hooks.parent.mkdir(parents=True)
    product = {'hooks': [{'type': 'command', 'command': shlex.join([str(wrapper), '--client', 'codex', 'hook']), 'timeout': 660}]}
    base = document or {}
    hooks.write_text(json.dumps({**base, 'hooks': {**base.get('hooks', {}), 'Stop': [*base.get('hooks', {}).get('Stop', []), product]}}))
    (project / '.codex/hooks.json.channels.lock').touch()
    return project, hooks


def old_wrapper(artifact, tmp_path):
    root = tmp_path / 'root'
    (root / 'bin').mkdir(parents=True)
    (root / 'bin/channels').write_bytes(wrapper_content(Path(sys.executable), root))
    (root / 'harness.pyz').write_bytes(artifact.read_bytes())


def upgrade_over_a_legacy_hook(artifact, tmp_path):
    """Install over an old release whose Codex hook file holds only the product entry."""
    project, hooks = legacy_hook_project(tmp_path)
    old_wrapper(artifact, tmp_path)
    upgraded = invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path)
    return project, hooks, upgraded


def test_upgrade_deletes_a_hook_file_holding_only_the_product_entry(artifact, tmp_path):
    _, hooks, upgraded = upgrade_over_a_legacy_hook(artifact, tmp_path)
    assert (upgraded.returncode, hooks.exists()) == (0, False)


def test_uninstall_after_upgrading_a_legacy_hook_leaves_an_empty_project(artifact, tmp_path):
    project, _, _ = upgrade_over_a_legacy_hook(artifact, tmp_path)
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path)
    assert (removed.returncode, list(project.iterdir())) == (0, [])


def test_uninstall_of_an_old_install_deletes_a_hook_file_holding_only_the_product_entry(artifact, tmp_path):
    project, hooks = legacy_hook_project(tmp_path)
    old_wrapper(artifact, tmp_path)
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path)
    assert (removed.returncode, hooks.exists(), list(project.iterdir())) == (0, False, [])


@pytest.mark.parametrize('document', [{'keep': True}, {'hooks': {'PreToolUse': [{'hooks': [{'type': 'command', 'command': 'echo user'}]}]}},
                                      {'hooks': {'Stop': [{'hooks': [{'type': 'command', 'command': 'echo user'}]}]}}])
def test_upgrade_keeps_a_hook_file_that_has_user_content(artifact, tmp_path, document):
    project, hooks = legacy_hook_project(tmp_path, document)
    old_wrapper(artifact, tmp_path)
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    assert json.loads(hooks.read_text()) == document


def test_hook_file_the_product_never_touched_stays_even_if_empty(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    hooks = project / '.codex/hooks.json'
    hooks.parent.mkdir(parents=True)
    hooks.write_text('{"hooks": {}}')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path).returncode == 0
    assert hooks.read_text() == '{"hooks": {}}'


def test_discard_command_keeps_the_state_directory_for_another_session(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    path = pending_session(root, 'stopped-session')
    (root / 'state/manual').mkdir()
    (root / 'state/manual/kept.txt').write_text('preserve')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path)
    done = subprocess.run(['sh', '-c', json.loads(removed.stdout)['discard_unconfirmed_command']], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert done.returncode == 0, done.stderr
    assert not path.parent.exists() and (root / 'state/manual/kept.txt').exists()


def test_unconfirmed_work_of_another_project_does_not_block_removal(artifact, tmp_path):
    one, two = project_directory(tmp_path / 'one'), project_directory(tmp_path / 'two')
    for project in (one, two):
        assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    path = pending_session(root, 'session-of-project-one')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', two, '--client', 'codex', cwd=tmp_path)
    assert removed.returncode == 0 and list(two.iterdir()) == [] and path.exists() and (one / '.codex/config.toml').exists() and (root / 'harness.pyz').exists()


def test_reinstall_keeps_preserved_work_for_the_session_that_comes_back(artifact, tmp_path):
    project = project_directory(tmp_path / 'project')
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    path = pending_session(root, 'stopped-session')
    assert invoke(artifact, 'uninstall', '--target', root, '--project', project, cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'install', *args(tmp_path, 'codex', project), cwd=tmp_path).returncode == 0
    assert exchange.read_state(path)['pending'] == ['3-0']


@pytest.mark.parametrize('value', ['false', '0.0', '"0"'])
def test_unload_setting_of_the_wrong_type_is_refused(artifact, tmp_path, value):
    config = tmp_path / '.codex/config.toml'
    config.parent.mkdir()
    original = f'thread_unload_delay_secs = {value}\n'
    config.write_text(original)
    refused = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert refused.returncode == 1 and 'thread_unload_delay_secs' in refused.stderr and config.read_text() == original


@pytest.mark.parametrize('client', ['claude', 'codex'])
def test_install_returns_the_selected_clients_next_step(artifact, tmp_path, client):
    installed = json.loads(invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path).stdout)
    assert installed['next_step'] == NEXT_STEP[client]


def test_claude_update_explains_resumed_tool_definitions(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'uninstall', *args(tmp_path), '--client', 'claude', cwd=tmp_path).returncode == 0
    updated = invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    guidance = json.loads(updated.stdout)['next_step']
    assert (updated.returncode, 'start a new session to load updated tool definitions' in guidance,
            'can keep previously loaded tool definitions even after /compact' in guidance) == (0, True, True)


def status_report(root, project, client, session_id='s1'):
    from polyagent_channels.client_config import apply_config
    arguments = ['--config', str(root / 'config.json'), '--client', client, '--session-id', session_id,
                 '--project', str(project), 'status']
    parsed = cli.command_parser().parse_args(arguments)
    apply_config(parsed)
    return cli.reception_status(parsed)


@pytest.mark.parametrize('action, names', [('install', ['one', 'repaired']), ('uninstall', ['one'])])
@pytest.mark.parametrize('location', ['one', 'one/nested'])
@pytest.mark.parametrize('name', [' ', 'é' * 128 + 'n'], ids=['blank', '257 bytes'])
def test_status_leads_from_a_sound_project_to_the_invalid_record_of_another_one(artifact, tmp_path, name, location, action, names):
    """The commands status prints are run as printed, with only their placeholders filled in."""
    root, one, two = tmp_path / 'client root', project_directory(tmp_path / 'one'), project_directory(tmp_path / 'two')
    selected = project_directory(tmp_path / location)
    for project in (two, one):
        invoke(artifact, 'install', *args(tmp_path, 'codex', project), '--target', root, '--name', project.name, cwd=tmp_path)
    record_name(root, name)
    damaged = status_report(root, selected, 'codex')
    guidance = damaged['next_action']
    printed = re.findall('python3 .*?--client <client>(?: --name <valid>)?', guidance)
    chosen = dict(zip(('install', 'uninstall'), printed, strict=True))[action]
    command = chosen.replace('<project>', shlex.quote(str(two))).replace('<client>', 'codex').replace('<valid>', 'repaired')
    done = subprocess.run(['sh', '-c', command], cwd=selected, capture_output=True, text=True, timeout=30)
    repaired = status_report(root, selected, 'codex')
    assert (damaged['hook_binding']['path'], 'Inspect the reported file.' in guidance, 'explicit installer' in guidance,
            str(one) in guidance, done.returncode, sorted(recorded_names(root)), repaired['hook_binding']['status'],
            commanded_projects(damaged), commanded_projects(repaired)) == (
        str(root / 'install-manifest.json'), True, False, False, 0, names, 'installed', [None, None], [str(one)] * 2)


def commanded_projects(status):
    """The --project of status's install and uninstall commands, or None for a command that is null."""
    return [status[key] and argument_after(shlex.split(status[key]), '--project')
            for key in ('install_command', 'uninstall_command')]


def argument_after(command, option):
    return command[command.index(option) + 1]


@pytest.mark.parametrize('location', ['one', 'one/nested'])
def test_status_beside_an_invalid_record_without_the_installer_says_how_to_get_it(artifact, tmp_path, location):
    root, one = tmp_path / 'root', project_directory(tmp_path / 'one')
    selected = project_directory(tmp_path / location)
    invoke(artifact, 'install', *args(tmp_path, 'codex', one), cwd=tmp_path)
    record_name(root, ' ')
    (root / 'harness.pyz').unlink()
    status = status_report(root, selected, 'codex')
    guidance = status['next_action']
    assert (commanded_projects(status), status['hook_binding']['path'], str(root / 'harness.pyz') in guidance,
            f'python3 harness.pyz install --target {root} ' in guidance, guidance.endswith('/help.')) == (
        [None, None], str(root / 'install-manifest.json'), False, True, True)


def test_status_judges_a_manifest_repaired_while_it_answers_by_one_reading(artifact, tmp_path, monkeypatch):
    """The first reading finds the manifest unusable; a second one would find it sound and the subdirectory uninstalled."""
    root, one = tmp_path / 'root', project_directory(tmp_path / 'one')
    nested = project_directory(tmp_path / 'one/nested')
    invoke(artifact, 'install', *args(tmp_path, 'codex', one), cwd=tmp_path)
    manifest = root / 'install-manifest.json'
    sound = manifest.read_bytes()
    record_name(root, ' ')
    read = setup.manifest_data
    def read_before_the_repair(path):
        content = read(path)
        manifest.write_bytes(sound)
        return content
    monkeypatch.setattr(setup, 'manifest_data', read_before_the_repair)
    during, after = (status_report(root, nested, 'codex') for _ in range(2))
    assert (during['reception'], during['hook_binding']['path'], commanded_projects(during),
            after['hook_binding']['status'], commanded_projects(after)) == (
        'hook_invalid', str(manifest), [None, None], 'installed', [str(one)] * 2)


def test_reading_a_channel_command_line_does_not_load_the_installer():
    """Importing cli loads setup through membership, so the module is forgotten before the parser is built."""
    program = ('import sys\nfrom polyagent_channels import cli\n'
               "del sys.modules['polyagent_channels.setup']\n"
               "cli.command_parser().parse_args(['connect', 'build', '--name', 'reader'])\n"
               "print('polyagent_channels.setup' in sys.modules)")
    done = subprocess.run([sys.executable, '-c', program], capture_output=True, text=True, timeout=30)
    assert (done.returncode, done.stdout) == (0, 'False\n')


@pytest.mark.parametrize('client', ['claude', 'codex', 'agy'])
def test_status_scopes_uninstall_command_to_selected_client(artifact, tmp_path, client):
    assert invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    status = status_report(root, tmp_path, client)
    assert shlex.split(status['uninstall_command'])[2:] == [
        'uninstall', '--target', str(root), '--project', str(tmp_path), '--client', client]


@pytest.mark.parametrize('kept_client, removed_client', [('claude', 'codex'), ('claude', 'agy'), ('codex', 'agy')])
def test_running_status_uninstall_command_removes_only_that_client(artifact, tmp_path, kept_client, removed_client):
    assert invoke(artifact, 'install', *args(tmp_path, kept_client), cwd=tmp_path).returncode == 0
    assert invoke(artifact, 'install', *args(tmp_path, removed_client), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    target_status = status_report(root, tmp_path, removed_client, 's1')
    removed = subprocess.run(shlex.split(target_status['uninstall_command']), cwd=tmp_path, capture_output=True, text=True)
    after_removed = status_report(root, tmp_path, removed_client, 's1')
    after_kept = status_report(root, tmp_path, kept_client, 's2')
    assert (removed.returncode, after_removed['hook_binding']['status'], after_kept['hook_binding']['status']) == (
        0, 'hook_missing', 'installed')


def test_open_session_receiver_does_not_block_install_of_the_other_client(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    directory = exchange.session_directory(tmp_path / 'root/state', 'listening')
    directory.mkdir(parents=True)
    with exchange.receiver_slot(directory) as held:
        second = invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path)
    assert held is True and second.returncode == 0, second.stderr


def test_uninstall_proceeds_while_a_session_listens_and_the_receiver_cleans_up(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    state = exchange.new_state('listening', {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 600)
    open_exchange(root / 'state', 'listening', state)
    directory = exchange.session_directory(root / 'state', 'listening')
    with exchange.receiver_slot(directory) as held:
        removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
        during = sorted(path.name for path in directory.iterdir())
    finish_removal_waiting(root)
    assert (held, removed.returncode, during, root.exists(), list(tmp_path.glob('.claude/*'))) == (True, 0, ['receiver.lock'], False, [])


def test_help_uses_request_origin_and_quotes_host_data(monkeypatch, server_module):
    from polyagent_channels import harness
    from starlette.requests import Request
    import asyncio

    request = Request({'type': 'http', 'scheme': 'https', 'path': '/help', 'root_path': '',
                       'headers': [(b'host', b'channels.example:2345')], 'server': ('localhost', 80)})
    response = asyncio.run(server_module.help_page(request))
    malicious = 'http://host$(id)'
    assert ('SERVICE=https://channels.example:2345' in response.body.decode(),
            'SERVICE=' + shlex.quote(malicious) in harness.setup_help(malicious),
            harness.setup_help('http://host\nwhoami')) == (True, True, None)


@pytest.mark.parametrize('prefixes, printed', [
    ([b'/channels/'], 'SERVICE=https://channels.example/channels'), ([b'/svc/a'], 'SERVICE=https://channels.example/svc/a'),
    ([b'.example.org'], 'SERVICE=https://channels.example/.example.org')])
def test_help_prints_the_forwarded_prefix_as_the_path(server_module, prefixes, printed):
    status, services, body = forwarded_help(server_module, prefixes)
    assert (status, services) == (200, [printed])


@pytest.mark.parametrize('prefixes', [
    [b':81'], [b'/a', b'/b'], [b'/a,/b'], [b'/a//b'], [b'/a%2F'], [b'/@evil.example'], [b'//evil.example'],
    [b'?\t#'], [b'/\t?'], [b'?'], [b'#'], [b'/a?q'], [b'/a b'], [b'/a\x7f']])
def test_help_refuses_a_prefix_that_makes_no_service_address(server_module, prefixes):
    status, services, body = forwarded_help(server_module, prefixes)
    assert (status, services, 'X-Forwarded-Prefix' in body) == (400, [], True)


def forwarded_help(server_module, prefixes):
    from starlette.requests import Request
    import asyncio

    headers = [(b'host', b'channels.example')] + [(b'x-forwarded-prefix', prefix) for prefix in prefixes]
    request = Request({'type': 'http', 'scheme': 'https', 'path': '/help', 'root_path': '', 'query_string': b'',
                       'headers': headers, 'server': ('localhost', 80)})
    response = asyncio.run(server_module.help_page(request))
    body = response.body.decode()
    return response.status_code, [line for line in body.splitlines() if line.startswith('SERVICE=')], body


@pytest.mark.parametrize('name', ['myrepo-claude', '-reviewer'])
def test_help_commands_install_and_save_a_key_in_a_custom_root(artifact, tmp_path, monkeypatch, name):
    from polyagent_channels import harness

    monkeypatch.setenv('CHANNEL_HARNESS_FILE', str(artifact))
    text = harness.setup_help('http://localhost:18765')
    lines = text.splitlines()
    block = '\n'.join(lines[lines.index(next(line for line in lines if line.startswith('SERVICE='))):lines.index(') || exit 1') + 1])
    served = tmp_path / 'served'
    served.mkdir()
    (served / 'harness').write_bytes(artifact.read_bytes())
    block = block.replace('curl --fail "$SERVICE/harness" -o harness.pyz', f'cp {served}/harness harness.pyz')
    project = tmp_path / 'project'
    project.mkdir()
    environment = {**{key: value for key, value in os.environ.items() if not key.startswith(('CHANNEL_', 'PYTHON', 'CODEX'))},
                   'CLAUDE_CODE_SESSION_ID': 'synthetic', 'CHANNEL_ROOT': str(tmp_path / 'custom'), 'NAME': name}
    done = subprocess.run(['bash', '-c', block + '\n"$CHANNELS" key --stdin'], input='synthetic-help-key', cwd=project, env=environment,
                          text=True, capture_output=True, timeout=30)
    assert (done.returncode, (tmp_path / 'custom/.env/channel.key').read_text().strip(), (project / '.claude/settings.local.json').exists(),
            'synthetic-help-key' in done.stdout + done.stderr,
            json.loads((tmp_path / 'custom/install-manifest.json').read_text())['hooks'][0]['name']) == (
        0, 'synthetic-help-key', True, False, name)


def test_help_stops_before_installation_when_name_is_unset(monkeypatch, tmp_path):
    from polyagent_channels import harness

    (tmp_path / 'harness.pyz').write_bytes(b'synthetic-artifact')
    monkeypatch.setenv('CHANNEL_HARNESS_FILE', str(tmp_path / 'harness.pyz'))
    text = harness.setup_help('http://localhost:18765')
    lines = text.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith('SERVICE='))
    block = '\n'.join(lines[start:lines.index(') || exit 1') + 1])
    environment = {key: value for key, value in os.environ.items() if key != 'NAME'}
    result = subprocess.run(['bash', '-c', block], cwd=tmp_path, env=environment,
                            capture_output=True, text=True, timeout=10)
    assert (result.returncode != 0, 'Set NAME first' in result.stderr, '--name="$NAME"' in block) == (True, True, True)


@pytest.mark.parametrize('client_name', ['claude', 'codex', 'agy'])
def test_help_update_preserves_or_changes_the_label(automatic_update, client_name):
    assert automatic_update(client_name, 'first label')['name'] == 'first label'
    assert automatic_update(client_name, '')['name'] == 'first label'
    assert automatic_update(client_name, '-new label')['name'] == '-new label'


@pytest.fixture
def automatic_update(served_install_block, tmp_path):
    def install(client_name, name):
        result = run_install_block(served_install_block, tmp_path, {'CLIENT': client_name, 'NAME': name})
        result.check_returncode()
        return json.loads(result.stdout.splitlines()[-1])
    return install


@pytest.mark.parametrize('root', ['$PWD/chosen root', 'chosen root'])
def test_help_uses_the_selected_root_even_if_the_shell_did_not_export_it(served_install_block, tmp_path, root):
    block = f'unset CHANNEL_ROOT\nCHANNEL_ROOT="{root}"\n' + served_install_block
    result = run_install_block(block, tmp_path, {'CLIENT': 'codex', 'HOME': str(tmp_path)})
    result.check_returncode()
    assert (tmp_path / 'chosen root/install-manifest.json').is_file()


@pytest.mark.parametrize('client_name, new_project', [('agy', '.'), ('codex', 'another')])
def test_help_omission_requires_the_exact_project_and_client(served_install_block, tmp_path, client_name, new_project):
    run_install_block(served_install_block, tmp_path, {'CLIENT': 'codex', 'NAME': 'saved'}).check_returncode()
    root = tmp_path / 'selected'
    manifest = root / 'install-manifest.json'
    before = manifest.read_bytes()
    project = project_directory(tmp_path / new_project)
    result = run_install_block(served_install_block, project,
                               {'CHANNEL_ROOT': str(root), 'CLIENT': client_name, 'NAME': ''})
    assert result.returncode != 0
    assert 'Set NAME first' in result.stderr
    assert manifest.read_bytes() == before
    assert not setup.native_binding(project, client_name).exists()


def test_help_can_update_an_intentionally_unnamed_binding(artifact, served_install_block, tmp_path, client):
    invoke(artifact, 'install', '--target', tmp_path / 'root', '--client', 'codex',
           '--url', str(client.base_url), cwd=tmp_path).check_returncode()
    result = run_install_block(served_install_block, tmp_path, {
        'CLIENT': 'codex', 'NAME': '', 'CHANNEL_ROOT': str(tmp_path / 'root')})
    result.check_returncode()
    assert json.loads(result.stdout.splitlines()[-1])['name'] is None


def test_help_requires_a_name_for_an_empty_root(served_install_block, tmp_path):
    result = run_install_block(served_install_block, tmp_path, {'CLIENT': 'codex', 'NAME': ''})
    assert result.returncode != 0
    assert 'Set NAME first' in result.stderr
    assert not (tmp_path / 'selected').exists()


def test_busy_closed_session_lock_refuses_uninstall(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    root = tmp_path / 'root'
    directory = exchange.session_directory(root / 'state', 'closed-busy')
    directory.mkdir(parents=True)
    with (directory / 'exchange.lock').open('w') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        inode = os.fstat(lock.fileno()).st_ino
        result = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
        assert (result.returncode, (directory / 'exchange.lock').stat().st_ino,
                (root / 'harness.pyz').exists()) == (1, inode, True)


@pytest.mark.parametrize('action', ['plan', 'install'])
def test_install_refuses_a_missing_project(artifact, tmp_path, action):
    result = invoke(artifact, action, *args(tmp_path, project=tmp_path / 'does/not/exist'), cwd=tmp_path)
    assert 'does not exist or is not a directory' in result.stderr


def test_install_refuses_a_file_as_project(artifact, tmp_path):
    (tmp_path / 'notes.txt').write_text('synthetic')
    result = invoke(artifact, 'install', *args(tmp_path, project=tmp_path / 'notes.txt'), cwd=tmp_path)
    assert 'is not a directory' in result.stderr


def test_refused_install_creates_no_project_directory(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path, project=tmp_path / 'does/not/exist'), cwd=tmp_path)
    assert not (tmp_path / 'does').exists()


def test_running_command_reuses_installation_and_refuses_changes(artifact, tmp_path):
    key = tmp_path / 'private/key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-installed-key')
    key.chmod(0o600)
    arguments = args(tmp_path) + ['--key-file', key]
    assert invoke(artifact, 'install', *arguments, cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    hook = tmp_path / '.claude/settings.local.json'
    before = hook.read_bytes()
    with command_lock(root):
        reused = invoke(artifact, 'install', *arguments, cwd=tmp_path)
        assert reused.returncode == 0 and json.loads(reused.stdout)['status'] == 'already_installed'
        other_archive = changed_archive(artifact, tmp_path / 'other.pyz')
        other_key = key.with_name('other-key')
        other_key.write_text('synthetic-other-key')
        other_key.chmod(0o600)
        changes = [(other_archive, 'install', arguments),
                   (artifact, 'install', arguments + ['--url', 'http://localhost:18766']),
                   (artifact, 'install', arguments + ['--key-file', other_key]),
                   (artifact, 'install', arguments + ['--project', project_directory(tmp_path / 'new-project')]),
                   (artifact, 'uninstall', ['--target', root, '--project', tmp_path])]
        for candidate, action, changed in changes:
            result = invoke(candidate, action, *changed, cwd=tmp_path)
            assert (result.returncode, hook.read_bytes(), 'Installation in use' in result.stderr) == (1, before, True)


def test_hook_after_removal_writes_nothing(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert removed.returncode == 0
    result = invoke(artifact, '--config', root / 'config.json', 'hook', cwd=tmp_path,
                    input_text='{"session_id":"synthetic-after-removal"}')
    assert result.returncode == 0 and not root.exists()


def test_old_release_pending_topic_is_preserved_with_unknown_files(artifact, tmp_path):
    invoke(artifact, 'install', *args(tmp_path), cwd=tmp_path)
    root = tmp_path / 'root'
    topic = exchange.new_state('pending-synthetic',
                               {'channel': 'general', 'conversation_id': 'work', 'cursor': '0-0'}, 60)
    open_exchange(root / 'state', 'pending-synthetic', topic)
    path = exchange.owned_state(root / 'state', 'pending-synthetic', topic)
    document = json.loads(path.read_text())
    path.write_text(json.dumps({key: value for key, value in {**document, 'pending': '3-0', 'deadline': 1}.items() if key != 'delivered'}))
    unknown = path.parent / 'topic-manual.json'
    unknown.write_text('operator data')
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (removed.returncode == 0 and path.exists() and unknown.read_text() == 'operator data'
            and json.loads(removed.stdout)['unconfirmed'][0]['message_ids'] == ['3-0'])


def test_installed_uninstall_emits_executable_key_only_removal(artifact, tmp_path):
    root = tmp_path / "root with 'quotes'"
    installed = invoke(artifact, 'install', '--target', root, '--client', 'claude',
                       '--project', tmp_path, '--url', 'http://localhost:18765', cwd=tmp_path)
    assert installed.returncode == 0
    key = root / '.env/channel.key'
    key.write_text('synthetic-key-never-print')
    unrelated = root / 'manual/retained'
    unrelated.parent.mkdir()
    unrelated.write_text('retain')
    result = invoke(root / 'harness.pyz', 'uninstall', '--target', root,
                    '--project', tmp_path, cwd=tmp_path)
    output = json.loads(result.stdout)
    assert result.returncode == 0 and not (root / 'harness.pyz').exists()
    purge = subprocess.run(['/bin/sh', '-c', output['purge_key_command']], cwd=tmp_path,
                           capture_output=True, text=True, timeout=15)
    assert (purge.returncode == 0 and not purge.stdout and not purge.stderr
            and not key.exists() and not key.parent.exists() and unrelated.read_text() == 'retain'
            and 'synthetic-key-never-print' not in result.stdout + result.stderr + purge.stdout + purge.stderr)


def install_codex_with_saved_key(artifact, project, root):
    source = project / 'source.key'
    source.write_text('synthetic-key\n')
    source.chmod(0o600)
    installed = invoke(artifact, 'install', '--target', root, '--client', 'codex',
                       '--project', project, '--url', 'http://localhost:18765', '--key-file', source, cwd=project)
    assert installed.returncode == 0, installed.stderr
    return source


def test_self_archive_purge_runs_as_printed(artifact, tmp_path):
    root = tmp_path / 'root'
    install_codex_with_saved_key(artifact, tmp_path, root)
    remember_topic(root, tmp_path, 'codex', 'review/main')
    removed = invoke(root / 'harness.pyz', 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    command = re.search(r'"purge_key_command": "((?:\\.|[^"\\])*)"', removed.stdout)[1]
    purge = subprocess.run(['/bin/sh', '-c', command], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert (removed.returncode, purge.returncode, purge.stdout, purge.stderr, root.exists(),
            '\\' in command, '"' in command) == (0, 0, '', '', False, False, False)


@pytest.mark.parametrize('topic', [None, 'review/main'], ids=['key-only', 'joined-topic'])
def test_self_archive_purge_removes_root(artifact, tmp_path, topic):
    root = tmp_path / "root with 'quotes' and $(touch injected)"
    source = install_codex_with_saved_key(artifact, tmp_path, root)
    if topic:
        remember_topic(root, tmp_path, 'codex', topic)
    removed = invoke(root / 'harness.pyz', 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    purge = subprocess.run(['/bin/sh', '-c', json.loads(removed.stdout)['purge_key_command']],
                           cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert (removed.returncode, purge.returncode, purge.stdout, purge.stderr, root.exists(),
            (tmp_path / 'injected').exists(), source.read_text()) == (0, 0, '', '', False, False, 'synthetic-key\n')


def test_external_archive_purge_does_not_report_pruned_root_as_kept(artifact, tmp_path):
    root = tmp_path / 'root'
    install_codex_with_saved_key(artifact, tmp_path, root)
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    purge = subprocess.run(shlex.split(json.loads(removed.stdout)['purge_key_command']),
                           cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert (removed.returncode, purge.returncode, json.loads(purge.stdout)['kept'], root.exists()) == (0, 0, [], False)


@pytest.mark.parametrize('ambiguous', [b'{"hooks":{"Stop":[],"Stop":[]}}', b'{"keep":1e999}'])
def test_uninstall_preflights_legacy_hooks_before_removing_claude(artifact, tmp_path, synthetic_claude, ambiguous):
    for client in ('claude', 'codex'):
        installed, root = install_root(artifact, tmp_path, client)
        installed.check_returncode()
    hooks = tmp_path / '.codex/hooks.json'
    hooks.write_bytes(ambiguous)
    settings = tmp_path / '.claude/settings.local.json'
    configuration = tmp_path / '.codex/config.toml'
    paths = [settings, configuration, hooks, root / 'install-manifest.json']
    before = [read_file_bytes(path) for path in paths]
    result = uninstall_root(artifact, root, tmp_path)
    after = [read_file_bytes(path) for path in paths if path.exists()]
    assert (result.returncode, after, len(registered(synthetic_claude))) == (1, before, 1)


def test_uninstall_preflights_both_clients_before_any_write(artifact, tmp_path, synthetic_claude):
    for client in ['claude', 'codex']:
        result = invoke(artifact, 'install', *args(tmp_path, client), cwd=tmp_path)
        assert result.returncode == 0, result.stderr
    claude = tmp_path / '.claude/settings.local.json'
    codex = tmp_path / '.codex/config.toml'
    document = json.loads(claude.read_text())
    document['hooks']['SessionStart'].append({'hooks': [{'command': 'channels hook'}]})
    claude.write_text(json.dumps(document))
    root = tmp_path / 'root'
    paths = [claude, codex, root / 'install-manifest.json', root / 'harness.pyz']
    before = [path.read_bytes() for path in paths]
    result = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path)
    assert (result.returncode, [path.read_bytes() for path in paths], 'SessionStart' in result.stderr, len(registered(synthetic_claude))) == (1, before, True, 1)


@pytest.mark.parametrize('event', ['Stop', 'SessionStart', 'SessionEnd'])
def test_other_root_conflict_and_uninstall_preservation(artifact, tmp_path, event):
    other = tmp_path / 'other'
    project = project_directory(tmp_path / 'project')
    installed = invoke(artifact, 'install', '--target', other, '--client', 'claude',
                       '--project', project, '--url', 'http://localhost:18765', cwd=tmp_path)
    assert installed.returncode == 0, installed.stderr
    path = project / '.claude/settings.local.json'
    document = json.loads(path.read_text())
    document['hooks'] = {event: document['hooks'][event]}
    path.write_text(json.dumps(document))
    before = path.read_bytes()
    result = invoke(artifact, 'install', *args(tmp_path, project=project), '--replace', cwd=tmp_path)
    assert (result.returncode, path.read_bytes(), (tmp_path / 'root/bin/channels').exists(),
            event in result.stderr) == (1, before, False, True)
    removed = invoke(artifact, 'uninstall', '--target', tmp_path / 'root', '--project', project, cwd=tmp_path)
    assert (removed.returncode, path.read_bytes(), json.loads(removed.stdout)['bindings_removed']) == (0, before, [])


@pytest.mark.parametrize('environment, expected', [
    ({'CLIENT': 'codex'}, ['codex']),
    ({'CLIENT': 'claude'}, ['claude']),
    ({'CLIENT': 'agy', 'CODEX_THREAD_ID': 'one'}, ['agy']),
    ({'ANTIGRAVITY_CONVERSATION_ID': 'three'}, ['agy']),
    ({'CLIENT': 'codex', 'CODEX_THREAD_ID': 'one', 'CLAUDE_CODE_SESSION_ID': 'two'}, ['codex']),
    ({'CLIENT': 'claude', 'CODEX_THREAD_ID': 'one', 'CLAUDE_CODE_SESSION_ID': 'two'}, ['claude']),
    ({'CODEX_THREAD_ID': 'one'}, ['codex']),
    ({'CLAUDE_CODE_SESSION_ID': 'two'}, ['claude']),
    ({'CLIENT': 'invalid', 'CODEX_THREAD_ID': 'one'}, ['codex']),
    ({'CLIENT': 'claude:invalid', 'CODEX_THREAD_ID': 'one'}, ['codex']),
])
def test_served_help_installs_selected_client(served_install_block, tmp_path, environment, expected):
    result = run_install_block(served_install_block, tmp_path, environment)
    manifests = (tmp_path / 'selected').glob('install-manifest.json')
    selected = [hook['client'] for path in manifests for hook in json.loads(path.read_text())['hooks']]
    assert (result.returncode, selected) == (0, expected), result.stderr


@pytest.fixture
def served_install_block(artifact, monkeypatch, client):
    monkeypatch.setenv('CHANNEL_HARNESS_FILE', str(artifact))
    content = client.get('/help').text
    block = 'SERVICE=' + content.split('\nSERVICE=', 1)[1].split('\nStop on failure.', 1)[0]
    block = block.replace('curl --fail "$SERVICE/harness" -o harness.pyz',
                          'cp ' + shlex.quote(str(artifact)) + ' harness.pyz')
    return block


def run_install_block(block, tmp_path, environment):
    environment = {**os.environ, 'CLIENT': '', 'CODEX_THREAD_ID': '', 'CLAUDE_CODE_SESSION_ID': '',
                   'CHANNEL_ROOT': str(tmp_path / 'selected'), 'NAME': 'synthetic', **environment}
    return subprocess.run(['bash', '-c', block], cwd=tmp_path, env=environment,
                          capture_output=True, text=True, timeout=30)


@pytest.mark.parametrize('environment', [{}, {'CODEX_THREAD_ID': 'one', 'CLAUDE_CODE_SESSION_ID': 'two'},
                                         {'CODEX_THREAD_ID': 'one', 'ANTIGRAVITY_CONVERSATION_ID': 'three'},
                                         {'CLIENT': 'invalid'}, {'CLIENT': 'codex:invalid'}])
def test_served_help_keeps_native_detection_failures(served_install_block, tmp_path, environment):
    result = run_install_block(served_install_block, tmp_path, environment)
    assert (result.returncode, result.stderr.strip(), (tmp_path / 'selected').exists()) == (
        1, 'Host client missing/ambiguous. Set CLIENT=codex, CLIENT=claude or CLIENT=agy.', False)


def test_install_plan_skips_config_serialization(tmp_path, monkeypatch, capsys):
    root = tmp_path / 'root'
    project = project_directory(tmp_path / 'project')
    monkeypatch.setattr(setup, 'config_content', refuse_config_serialization)
    setup.install(install_options('plan'), root, project)
    captured = capsys.readouterr()
    stdout = captured.out
    output = json.loads(stdout)
    binding = str(project / '.codex/config.toml')
    expected_key = str(root / '.env/channel.key')
    assert (output['action'], output['root'], output['binding'], output['key'], root.exists()) == (
        'plan', str(root), binding, expected_key, False)


def test_install_validation_failure_stops_before_config_serialization_or_writes(tmp_path, monkeypatch):
    root = tmp_path / 'root'
    project = project_directory(tmp_path / 'project')
    existing_key = private_key_file(root / '.env', 'channel.key', b'existing-secret\n')
    supplied_key = private_key_file(tmp_path / 'supplied', 'new.key', b'different-secret\n')
    monkeypatch.setattr(setup, 'config_content', refuse_config_serialization)
    with pytest.raises(SetupError) as raised:
        setup.install(install_options('install', supplied_key), root, project)
    message = str(raised.value)
    saved = existing_key.read_bytes()
    untouched = existing_paths([project / '.codex/config.toml', root / 'config.json',
                                root / 'install-manifest.json', root / 'bin/channels', root / 'harness.pyz'])
    assert (message, saved, untouched) == ('Existing shared key differs; preserving it', b'existing-secret\n', [])


def install_options(action, key_file=None):
    return SimpleNamespace(action=action, url='http://localhost:18765', client='codex',
                           name='synthetic', key_file=key_file, replace=False)


def refuse_config_serialization(url):
    raise AssertionError('config_content called before apply: ' + url)


def private_key_file(directory, filename, content):
    directory.mkdir(parents=True, exist_ok=True)
    directory.chmod(0o700)
    path = directory / filename
    path.write_bytes(content)
    path.chmod(0o600)
    return path


def existing_paths(paths):
    return [path for path in paths if path.exists()]


def test_orphan_joined_topics_lock_removed_on_uninstall_after_default_connect(artifact, tmp_path, monkeypatch):
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    project = canonical_path(tmp_path)
    target = {'channel': 'general', 'conversation_id': 'main', 'cursor': '1-0'}
    exchange.remember_position(root / 'state', 's1', target, '1-0')
    monkeypatch.setattr(cli, 'service_cursor', lambda opts, key: '1-0')
    parsed = cli.command_parser().parse_args([
        '--config', str(root / 'config.json'), '--client', 'codex', '--session-id', 's1',
        '--project', str(project), 'connect'])
    from polyagent_channels.client_config import apply_config
    apply_config(parsed)
    cli.connect_topics(parsed, 'synthetic-key')
    lock_before = (root / 'joined-topics.lock').exists() and not (root / 'joined-topics.json').exists()
    removed = json.loads(invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path).stdout)
    assert (lock_before, removed['kept'], root.exists()) == (True, [], False)


def install_with_unconfirmed_and_key(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path, 'claude'), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    key_dir = root / '.env'
    key_dir.mkdir(mode=0o700, exist_ok=True)
    key = key_dir / 'channel.key'
    key.write_text('synthetic-key')
    key.chmod(0o600)
    state = exchange.new_state('s1', {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 600)
    open_exchange(root / 'state', 's1', state)
    path = exchange.owned_state(root / 'state', 's1')
    record_delivery(path, '1-0', ['1-0'])
    return root, key


def run_shell(command, cwd):
    return subprocess.run(['/bin/sh', '-c', command], cwd=cwd, capture_output=True, text=True, timeout=15).returncode


@pytest.mark.parametrize('order', ['purge_flag_then_discard', 'uninstall_purge_then_discard', 'uninstall_discard_then_purge'])
def test_discard_unconfirmed_command_removes_empty_root_across_orders(artifact, tmp_path, order):
    root, key = install_with_unconfirmed_and_key(artifact, tmp_path)
    extra = ['--purge-key'] if order == 'purge_flag_then_discard' else []
    removed = json.loads(invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, *extra, cwd=tmp_path).stdout)
    if order == 'purge_flag_then_discard':
        code = run_shell(removed['discard_unconfirmed_command'], tmp_path)
        assert (code, root.exists()) == (0, False)
        return
    if order == 'uninstall_purge_then_discard':
        purge_code = run_shell(removed['purge_key_command'], tmp_path)
        discard_code = run_shell(removed['discard_unconfirmed_command'], tmp_path)
        assert (purge_code, discard_code, root.exists()) == (0, 0, False)
        return
    discard_code = run_shell(removed['discard_unconfirmed_command'], tmp_path)
    kept_key = key.exists()
    purge_code = run_shell(removed['purge_key_command'], tmp_path)
    assert (discard_code, kept_key, purge_code, root.exists()) == (0, True, 0, False)


def test_discard_unconfirmed_command_keeps_unrelated_root_file(artifact, tmp_path):
    root, _ = install_with_unconfirmed_and_key(artifact, tmp_path)
    note = root / 'notes.txt'
    note.write_text('keep')
    removed = json.loads(invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, '--purge-key', cwd=tmp_path).stdout)
    code = run_shell(removed['discard_unconfirmed_command'], tmp_path)
    assert (code, root.exists(), note.read_text()) == (0, True, 'keep')


def test_discard_unconfirmed_command_fails_explicitly_on_readonly_parent(artifact, tmp_path):
    parent = tmp_path / 'locked'
    parent.mkdir()
    target_args = ['--target', parent / 'root', '--client', 'claude', '--project', tmp_path, '--url', 'http://localhost:18765']
    assert invoke(artifact, 'install', *target_args, cwd=tmp_path).returncode == 0
    root = parent / 'root'
    state = exchange.new_state('s1', {'channel': 'general', 'conversation_id': 'main', 'cursor': '0-0'}, 600)
    open_exchange(root / 'state', 's1', state)
    record_delivery(exchange.owned_state(root / 'state', 's1'), '1-0', ['1-0'])
    removed = json.loads(invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, '--purge-key', cwd=tmp_path).stdout)
    parent.chmod(0o500)
    try:
        result = subprocess.run(['/bin/sh', '-c', removed['discard_unconfirmed_command']], cwd=tmp_path,
                                capture_output=True, text=True, timeout=15)
    finally:
        parent.chmod(0o700)
    assert (result.returncode != 0, 'Permission denied' in result.stderr, root.exists()) == (True, True, True)


def test_purge_fallback_command_fails_explicitly_on_readonly_parent(artifact, tmp_path):
    parent = tmp_path / 'locked'
    parent.mkdir()
    target_args = ['--target', parent / 'root', '--client', 'codex', '--project', tmp_path, '--url', 'http://localhost:18765']
    assert invoke(artifact, 'install', *target_args, cwd=tmp_path).returncode == 0
    root = parent / 'root'
    private_key_file(root / '.env', 'channel.key', b'secret')
    removed = json.loads(invoke(root / 'harness.pyz', 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path).stdout)
    parent.chmod(0o500)
    try:
        result = subprocess.run(['/bin/sh', '-c', removed['purge_key_command']], cwd=tmp_path,
                                capture_output=True, text=True, timeout=15)
    finally:
        parent.chmod(0o700)
    assert (result.returncode != 0, 'Permission denied' in result.stderr, root.exists()) == (True, True, True)


def test_purge_fallback_command_keeps_large_non_empty_root_under_pipefail(artifact, tmp_path):
    assert invoke(artifact, 'install', *args(tmp_path, 'codex'), cwd=tmp_path).returncode == 0
    root = tmp_path / 'root'
    private_key_file(root / '.env', 'channel.key', b'secret')
    for index in range(3000):
        (root / f'keep-{index:04d}').touch()
    removed = json.loads(invoke(root / 'harness.pyz', 'uninstall', '--target', root, '--project', tmp_path, cwd=tmp_path).stdout)
    result = subprocess.run(['bash', '-euo', 'pipefail', '-c', removed['purge_key_command']], cwd=tmp_path,
                            capture_output=True, text=True, timeout=15)
    assert (result.returncode, result.stderr, root.exists(), (root / 'keep-2999').exists()) == (0, '', True, True)


def test_discard_unconfirmed_command_runs_as_printed(artifact, tmp_path):
    root, _ = install_with_unconfirmed_and_key(artifact, tmp_path)
    removed = invoke(artifact, 'uninstall', '--target', root, '--project', tmp_path, '--purge-key', cwd=tmp_path)
    command = re.search(r'"discard_unconfirmed_command": "([^"]+)"', removed.stdout).group(1)
    discard = subprocess.run(['/bin/sh', '-c', command], cwd=tmp_path, capture_output=True, text=True, timeout=15)
    assert (removed.returncode, discard.returncode, discard.stdout, discard.stderr, root.exists(),
            '\\' in command, '"' in command) == (0, 0, '', '', False, False, False)


def git_run(repo, *arguments):
    return subprocess.run(['git', *arguments], cwd=repo, check=True, capture_output=True, text=True)


def test_full_e2e_harness_update_and_uninstall_zero_residue(artifact, tmp_path):
    project = project_directory(tmp_path / 'repo')
    git_run(project, 'init', '-q')
    git_run(project, 'config', 'user.email', 'test@example.com')
    git_run(project, 'config', 'user.name', 'Test')
    codex_file = project / '.codex/config.toml'
    codex_file.parent.mkdir()
    codex_file.write_text('model = "o3"\n')
    git_run(project, 'add', '.codex/config.toml')
    git_run(project, 'commit', '-qm', 'track codex config')
    root = tmp_path / 'root'
    codes = [invoke(artifact, 'install', *args(tmp_path, client, project), cwd=project).returncode
             for client in ('claude', 'codex', 'agy')]
    private_key_file(root / '.env', 'channel.key', b'secret')
    remember_topic(canonical_path(root), canonical_path(project), 'codex', 'work/main')
    state = exchange.new_state('s1', {'channel': 'work', 'conversation_id': 'main', 'cursor': '0-0'}, 600)
    open_exchange(root / 'state', 's1', state)
    (exchange.session_directory(root / 'state', 's1') / 'last-hook.json').write_text(json.dumps({
        'timestamp': 1.0, 'session_id': 's1', 'state': 'waiting',
    }))
    for client in ('claude', 'codex', 'agy'):
        codes.append(invoke(artifact, 'uninstall', '--target', root, '--project', project, '--client', client, cwd=project).returncode)
        codes.append(invoke(artifact, 'install', *args(tmp_path, client, project), cwd=project).returncode)
    codes.extend(invoke(artifact, 'uninstall', '--target', root, '--project', project, '--client', client, cwd=project).returncode
                 for client in ('claude', 'codex'))
    codes.append(invoke(artifact, 'uninstall', '--target', root, '--project', project, '--client', 'agy',
                        '--purge-key', cwd=project).returncode)
    assert (set(codes), root.exists(), (project / '.claude').exists(), codex_file.read_text(),
            (project / '.codex/.gitattributes').exists(), (project / '.codex/.gitignore').exists(),
            (project / '.agents').exists(), git_run(project, 'status', '--short').stdout) == (
        {0}, False, False, 'model = "o3"\n', False, False, False, '')
