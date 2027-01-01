"""The stdio adapter exposes named tools and fills in what the model must not supply."""
import io
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from polyagent_channels import exchange, stdio_tools, supervision


def adapter_options(tmp_path, client):
    return SimpleNamespace(client=client, config=str(tmp_path / 'config.json'), state_dir=str(tmp_path / 'state'))


@pytest.fixture(autouse=True)
def installed_archive(tmp_path, monkeypatch):
    archive = tmp_path / 'harness.pyz'
    archive.write_bytes(b'synthetic')
    monkeypatch.setattr(sys, 'argv', [str(archive)])
    return archive


@pytest.fixture
def executed(monkeypatch):
    calls = []
    def run(command, **settings):
        calls.append((command, settings))
        output = '{"ok": true}'
        if command[-1] == 'connect':
            session = command[command.index('--session-id') + 1]
            output = json.dumps({'type': 'connected', 'session_id': session, 'topics': []})
        return subprocess.CompletedProcess(command, 0, stdout=output, stderr='')
    monkeypatch.setattr(stdio_tools.subprocess, 'run', run)
    return calls


def test_initialize_lists_named_tools_and_requires_only_text():
    initialized = stdio_tools.respond(None, {'method': 'initialize', 'params': {'protocolVersion': '2025-11-25'}}, None)
    tools = {tool['name']: tool for tool in stdio_tools.respond(None, {'method': 'tools/list'}, None)['tools']}
    assert (initialized['protocolVersion'], initialized['instructions'], set(tools),
            tools['ack']['inputSchema']['required'], tools['publish']['inputSchema']['required'],
            any(name in json.dumps(tools) for name in ('session_id', '"key"'))) == (
        '2025-11-25', stdio_tools.INSTRUCTIONS, {'publish', 'receive', 'ack', 'peers', 'connect', 'close', 'status'},
        ['message_id'], ['text'], False)

def test_unknown_method_is_a_protocol_error_not_a_crash(tmp_path):
    process = subprocess.run([sys.executable, '-c', 'from polyagent_channels import stdio_tools, cli\n'
                              'from types import SimpleNamespace\nstdio_tools.serve(SimpleNamespace(client="codex"))'],
                             input=json.dumps({'id': 1, 'method': 'server/discover'}) + '\n', capture_output=True, text=True, timeout=15)
    assert json.loads(process.stdout)['error']['code'] == -32601


def test_claude_uses_the_session_announced_for_its_process(tmp_path, monkeypatch, executed):
    options = adapter_options(tmp_path, 'claude')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'spawn-time-session')
    stdio_tools.call(options, {'name': 'status', 'arguments': {}}, None)
    pointer = exchange.client_pointer(options.state_dir, os.getppid())
    pointer.parent.mkdir(parents=True)
    pointer.write_text('session-after-clear')
    stdio_tools.call(options, {'name': 'status', 'arguments': {}}, None)
    assert [command[command.index('--session-id') + 1] for command, settings in executed] == ['spawn-time-session', 'session-after-clear']


def test_claude_commands_name_the_claude_process_that_runs_the_tools(tmp_path, monkeypatch, executed):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    monkeypatch.delenv('CLAUDE_PID', raising=False)
    stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'status', 'arguments': {}}, None)
    assert executed[0][1]['env']['CLAUDE_PID'] == str(os.getppid())


def test_agy_commands_name_the_agy_process_that_runs_the_tools(tmp_path, monkeypatch, executed):
    monkeypatch.delenv('AGY_PID', raising=False)
    metadata = {'antigravity.google/conversation_id': 'conversation-a'}
    stdio_tools.call(adapter_options(tmp_path, 'agy'), {'name': 'status', 'arguments': {}, '_meta': metadata}, None)
    assert executed[0][1]['env']['AGY_PID'] == str(os.getppid())


def test_agy_shared_server_routes_concurrent_messages_by_call_metadata(tmp_path, monkeypatch, executed):
    options = adapter_options(tmp_path, 'agy')
    monkeypatch.setenv('ANTIGRAVITY_CONVERSATION_ID', 'stale')
    start = Barrier(2)

    def send(conversation):
        metadata = {'antigravity.google/conversation_id': conversation}
        start.wait(timeout=5)
        return stdio_tools.call(options, {'name': 'publish', 'arguments': {'text': conversation}, '_meta': metadata}, None)

    with ThreadPoolExecutor(max_workers=2) as threads:
        results = list(threads.map(send, ['first', 'second']))
    delivered = {settings['input']: command[command.index('--session-id') + 1] for command, settings in executed}
    assert ([result['isError'] for result in results], delivered) == ([False, False], {'first': 'first', 'second': 'second'})


@pytest.mark.parametrize('metadata', [{}, {'threadId': 'codex'}, {'antigravity.google/conversation_id': ''},
                                      {'antigravity.google/conversation_id': '   '},
                                      {'antigravity.google/conversation_id': None},
                                      {'antigravity.google/conversation_id': 123},
                                      {'antigravity.google/conversation_id': '-bad'},
                                      {'antigravity.google/conversation_id': '--url=http://example'},
                                      {'antigravity.google/conversation_id': 'bad id'},
                                      {'antigravity.google/conversation_id': []}])
def test_agy_invalid_metadata_never_uses_the_environment(tmp_path, monkeypatch, executed, metadata):
    monkeypatch.setenv('ANTIGRAVITY_CONVERSATION_ID', 'unrelated')
    params = {'name': 'receive', '_meta': metadata}
    result = stdio_tools.call(adapter_options(tmp_path, 'agy'), params, None)
    assert (result['isError'], executed) == (True, [])


@pytest.mark.parametrize('metadata', [
    {}, {'_meta': None}, {'_meta': []}, {'_meta': {}},
    *[{'_meta': {'threadId': value}} for value in ('', '   ', None, 123, [], '-bad', '--url=http://example', 'bad id')],
])
def test_codex_invalid_thread_metadata_fails_before_starting_receiver_or_cli(tmp_path, monkeypatch, executed, metadata):
    receivers = supervision.Receivers()
    started = []
    process = stdio_tools.subprocess
    monkeypatch.setattr(process, 'Popen', lambda command, **kwargs: started.append(command))
    params = {'name': 'publish', 'arguments': {'text': 'hello'}, **metadata}
    result = stdio_tools.call(adapter_options(tmp_path, 'codex'), params, receivers)
    assert (result['isError'], executed, started) == (True, [], [])


@pytest.mark.parametrize('session_id', ['', '   ', '-bad', '--url=http://example', 'bad id'])
def test_claude_invalid_env_session_id_fails_before_running_cli(tmp_path, monkeypatch, executed, session_id):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', session_id)
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'status', 'arguments': {}}, None)
    assert (result['isError'], executed) == (True, [])


@pytest.mark.parametrize('content', [b'', b'   \n', b'-bad\n', b'--url=http://example\n', b'bad id\n', b'\xff\xfe'])
def test_claude_invalid_pointer_session_id_fails_before_running_cli(tmp_path, monkeypatch, executed, content):
    options = adapter_options(tmp_path, 'claude')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'stale-session')
    state_directory = options.state_dir
    parent_pid = os.getppid()
    pointer = exchange.client_pointer(state_directory, parent_pid)
    directory = pointer.parent
    directory.mkdir(parents=True)
    pointer.write_bytes(content)
    result = stdio_tools.call(options, {'name': 'status', 'arguments': {}}, None)
    assert (result['isError'], executed) == (True, [])


def test_claude_symlink_pointer_is_ignored_and_valid_env_wins(tmp_path, monkeypatch, executed):
    options = adapter_options(tmp_path, 'claude')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'spawn-time-session')
    target = tmp_path / 'external-session'
    target.write_text('symlink-session')
    state_directory = options.state_dir
    parent_pid = os.getppid()
    pointer = exchange.client_pointer(state_directory, parent_pid)
    directory = pointer.parent
    directory.mkdir(parents=True)
    pointer.symlink_to(target)
    result = stdio_tools.call(options, {'name': 'status', 'arguments': {}}, None)
    command = executed[0][0]
    assert (result['isError'], command[command.index('--session-id') + 1]) == (False, 'spawn-time-session')


def test_message_text_travels_through_stdin_only(tmp_path, monkeypatch, executed):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'),
                              {'name': 'publish', 'arguments': {'text': '안녕 secret-text', 'reply_to': '1-0'}}, None)
    command, settings = executed[0]
    assert (result['isError'] is False and settings['input'] == '안녕 secret-text' and 'secret-text' not in ' '.join(command)
            and command[-2:] == ['--reply-to', '1-0'] and settings['env']['PYTHONUTF8'] == '1')


def test_recipient_cannot_become_an_option(tmp_path, monkeypatch, executed):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    stdio_tools.call(adapter_options(tmp_path, 'claude'),
                     {'name': 'publish', 'arguments': {'text': 'hello', 'to': '--client=codex'}}, None)
    assert executed[0][0][-1] == '--to=--client=codex'


def test_publish_tool_maps_recipient_to_one_cli_argument():
    arguments, text = stdio_tools.cli_arguments('publish', {'text': 'hello', 'to': 'member name'})
    assert (arguments[-1], text) == ('--to=member name', 'hello')


@pytest.mark.parametrize('arguments, expected', [
    ({}, ['receive', 'general', '--conversation-id', 'main', '--timeout', '0']),
    ({'channel': 'review', 'conversation_id': 'design', 'cursor': '5-0'},
     ['receive', 'review', '--conversation-id', 'design', '--timeout', '0', '--cursor', '5-0']),
])
def test_receive_cli_arguments_cover_default_topic_and_cursor(arguments, expected):
    assert stdio_tools.cli_arguments('receive', arguments) == (expected, None)


@pytest.mark.parametrize('name, arguments, expected', [
    ('close', {}, ['close', 'general', '--conversation-id', 'main']),
    ('close', {'channel': 'work', 'conversation_id': 'topic'}, ['close', 'work', '--conversation-id', 'topic']),
    ('peers', {}, ['peers']),
    ('status', {}, ['status']),
])
def test_close_peers_and_status_cli_arguments(name, arguments, expected):
    assert stdio_tools.cli_arguments(name, arguments) == (expected, None)


def test_cli_arguments_rejects_unknown_tool():
    with pytest.raises(KeyError):
        stdio_tools.cli_arguments('unknown', {})


def test_publish_tool_refuses_an_empty_recipient(tmp_path, monkeypatch, installed_archive):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    (tmp_path / 'config.json').write_text('{"url":"http://synthetic-service"}')
    key = tmp_path / '.env/channel.key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-key')
    key.chmod(0o600)
    installed_archive.write_text(
        'import httpx\n'
        'from polyagent_channels import cli\n'
        'original = httpx.Client\n'
        'transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"id": "1-0"}))\n'
        'cli.httpx.Client = lambda **settings: original(transport=transport, **settings)\n'
        'cli.main()\n')
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'),
                              {'name': 'publish', 'arguments': {'text': 'hello', 'to': ''}}, None)
    assert (result['isError'], result['content'][0]['text'].strip()) == (True, 'channel client failed: recipient_invalid')


def test_publish_tool_result_reports_the_addressed_session_state(tmp_path, monkeypatch, installed_archive):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    (tmp_path / 'config.json').write_text('{"url":"http://synthetic-service"}')
    key = tmp_path / '.env/channel.key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-key')
    key.chmod(0o600)
    installed_archive.write_text(
        'import httpx\n'
        'from polyagent_channels import cli\n'
        'original = httpx.Client\n'
        'peer = {"session_id": "peer-session", "name": "peer", "state": "away", "topics": ["general/main"], "last_seen_ms": 5}\n'
        'def respond(request):\n'
        '    if request.url.path == "/sessions":\n'
        '        return httpx.Response(200, json={"sessions": [peer]})\n'
        '    return httpx.Response(200, json={"id": "1-0", "channel": "general", "conversation_id": "main"})\n'
        'cli.httpx.Client = lambda **settings: original(transport=httpx.MockTransport(respond), **settings)\n'
        'cli.main()\n')
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'),
                              {'name': 'publish', 'arguments': {'text': 'hello', 'to': 'peer'}}, None)
    assert (result['isError'], json.loads(result['content'][0]['text']).get('recipients')) == (
        False, [{'name': 'peer', 'session_id': 'peer-session', 'state': 'away', 'last_seen_ms': 5}])


@pytest.mark.parametrize('arguments, expected', [
    ({}, ['connect']),
    ({'channel': 'review'}, ['connect', 'review']),
    ({'conversation_id': 'design'}, ['connect', '--conversation-id', 'design']),
    ({'channel': 'review', 'conversation_id': 'design'}, ['connect', 'review', '--conversation-id', 'design']),
])
def test_connect_tool_passes_only_the_topic_arguments_given(tmp_path, monkeypatch, executed, arguments, expected):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'connect', 'arguments': arguments}, None)
    command = executed[0][0]
    assert command[command.index('connect'):] == expected


@pytest.mark.parametrize('identifier', ['general', '_', 'a-b', 'x' * 128])
def test_tool_identifier_pattern_accepts_exchange_identifiers(identifier):
    assert re.fullmatch(stdio_tools.IDENTIFIER['pattern'], identifier)


def test_deeply_nested_line_is_a_parse_error():
    assert stdio_tools.reply_to_line(None, '[' * 200_000, None)['error']['code'] == -32700


def test_argument_the_system_refuses_is_a_tool_error(tmp_path, monkeypatch):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'),
                              {'name': 'publish', 'arguments': {'text': 'hello', 'to': 'a\x00b'}}, None)
    assert result == stdio_tools.tool_error('ValueError')


def test_ack_runs_the_confirmation_command_for_the_chosen_topic(tmp_path, monkeypatch, executed):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'ack', 'arguments': {
        'message_id': '5-0', 'channel': 'work', 'conversation_id': 'topic'}}, None)
    assert executed[0][0][-6:] == ['ack', 'work', '--conversation-id', 'topic', '--message-id', '5-0']


@pytest.mark.parametrize('name,arguments,problem', [
    ('publish', {'text': 42}, 'text must be a string'),
    ('publish', {}, 'text is required'),
    ('publish', {'text': 'hi', 'session_id': 'forged'}, 'unknown argument session_id'),
    ('ack', {'message_id': None}, 'message_id must be a string'),
    ('publish', {'text': 'hi', 'channel': '--sender=operator'}, 'channel must match'),
    ('receive', {'conversation_id': '--all-conversations'}, 'conversation_id must match'),
    ('close', {'channel': '--url'}, 'channel must match'),
    ('publish', {'text': 'hi', 'channel': ''}, 'channel must match'),
    ('ack', {'message_id': ''}, 'message_id must match'),
    ('receive', {'cursor': '--timeout=60'}, 'cursor must match'),
    ('publish', {'text': 'hi', 'reply_to': '-1'}, 'reply_to must match'),
    ('ack', {'message_id': '5-0\n'}, 'message_id must match'),
    ('receive', ['general'], 'arguments must be an object'),
    ('missing_tool', {}, 'unknown tool')])
def test_bad_arguments_come_back_as_tool_errors_and_run_nothing(tmp_path, monkeypatch, executed, name, arguments, problem):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': name, 'arguments': arguments}, None)
    assert result['isError'] is True and problem in result['content'][0]['text'] and executed == []


def serve_lines(tmp_path, *lines):
    """Run the real adapter loop in a process, as a client does, with one request per line."""
    code = ('import sys\nfrom types import SimpleNamespace\nfrom polyagent_channels import stdio_tools\n'
            'sys.argv = [sys.argv[1]]\nstdio_tools.serve(SimpleNamespace(client="codex", config="c", state_dir=sys.argv[0]))')
    done = subprocess.run([sys.executable, '-c', code, str(tmp_path / 'harness.pyz')], input='\n'.join(lines) + '\n',
                          capture_output=True, text=True, timeout=20, env={**os.environ, 'PYTHONPATH': 'src'})
    return done.returncode, [json.loads(line) for line in done.stdout.splitlines()]


def test_bad_argument_keeps_the_connection_and_the_next_ping_answers(tmp_path):
    status, replies = serve_lines(tmp_path, json.dumps({'id': 1, 'method': 'tools/call', 'params': {
        'name': 'publish', 'arguments': {'text': 42}, '_meta': {'threadId': 'thread'}}}), json.dumps({'id': 2, 'method': 'ping'}))
    assert status == 0 and replies[0]['result']['isError'] is True and replies[1] == {'jsonrpc': '2.0', 'id': 2, 'result': {}}


def test_malformed_requests_get_their_own_error_and_the_connection_survives(tmp_path):
    status, replies = serve_lines(tmp_path, 'not json', '[1]', json.dumps({'id': 3, 'method': 'tools/call', 'params': 'bad'}),
                                  json.dumps({'id': 4, 'method': 'ping'}))
    assert status == 0 and [reply.get('error', {}).get('code') for reply in replies] == [-32700, -32600, -32602, None]


@pytest.mark.parametrize('params', [None, [], '', 0, False, 'bad'])
@pytest.mark.parametrize('method', ['initialize', 'tools/list', 'tools/call', 'ping'])
def test_non_object_params_including_null_and_falsy_values_are_invalid_params(tmp_path, executed, method, params):
    line = json.dumps({'id': 7, 'method': method, 'params': params})
    receivers = supervision.Receivers()
    reply = stdio_tools.reply_to_line(adapter_options(tmp_path, 'codex'), line, receivers)
    assert (reply['error']['code'], executed) == (-32602, [])


def test_ping_with_omitted_params_uses_defaults():
    reply = stdio_tools.reply_to_line(None, '{"id":1,"method":"ping"}', None)
    assert reply == {'jsonrpc': '2.0', 'id': 1, 'result': {}}


def initialized_notification(options, monkeypatch, payload):
    started = []
    record = started.append
    monkeypatch.setattr(stdio_tools, 'start_listener', lambda: record('started'))
    line = json.dumps({'method': 'notifications/initialized', **payload})
    reply = stdio_tools.reply_to_line(options, line, None)
    return reply, started


@pytest.mark.parametrize('client, expected', [('codex', ['started']), ('claude', []), ('agy', [])])
@pytest.mark.parametrize('payload', [{}, {'params': {}}])
def test_valid_initialized_notification_starts_only_codex_listener(tmp_path, monkeypatch, client, expected, payload):
    options = adapter_options(tmp_path, client)
    assert initialized_notification(options, monkeypatch, payload) == (None, expected)


@pytest.mark.parametrize('params', [None, [], '', 0, False, 'bad'])
def test_invalid_initialized_notification_neither_replies_nor_starts_listener(tmp_path, monkeypatch, params):
    options = adapter_options(tmp_path, 'codex')
    assert initialized_notification(options, monkeypatch, {'params': params}) == (None, [])


def test_unexpected_failure_answers_that_request_without_details(tmp_path, monkeypatch):
    def fail(options, params, receivers):
        raise RuntimeError('synthetic-secret-detail')
    monkeypatch.setattr(stdio_tools, 'call', fail)
    reply = stdio_tools.reply_to_line(None, json.dumps({'id': 9, 'method': 'tools/call', 'params': {}}), None)
    assert reply['error'] == {'code': -32603, 'message': 'Internal error'} and 'synthetic-secret-detail' not in json.dumps(reply)


def test_failed_cli_call_reaches_the_model_as_a_tool_error(tmp_path, monkeypatch):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    monkeypatch.setattr(stdio_tools.subprocess, 'run', lambda command, **settings: subprocess.CompletedProcess(
        command, 1, stdout='', stderr='channel client failed: service_unreachable'))
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'peers', 'arguments': {}}, None)
    assert result['isError'] is True and 'service_unreachable' in result['content'][0]['text']


def test_tool_after_removal_says_so_and_runs_nothing(tmp_path, monkeypatch, executed, installed_archive):
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'session')
    installed_archive.unlink()
    result = stdio_tools.call(adapter_options(tmp_path, 'claude'), {'name': 'status', 'arguments': {}}, None)
    assert result['isError'] is True and 'removed' in result['content'][0]['text'] and executed == []


@pytest.mark.parametrize('selection', [[], ['--url=https://selected.example']])
def test_adapter_and_receiver_follow_selected_state_and_address(tmp_path, monkeypatch, executed, selection):
    from polyagent_channels import cli
    from polyagent_channels.client_config import apply_config

    config = tmp_path / 'config.json'
    config.write_text('{"url":"https://installed.example"}')
    monkeypatch.setenv('CHANNEL_STATE_DIR', str(tmp_path / 'unused'))
    parser = cli.command_parser()
    state = str(tmp_path / 'selected')
    adapter = parser.parse_args(['--config', str(config), '--client', 'codex', '--state-dir', state,
                                 *selection, 'mcp'])
    apply_config(adapter)
    config.write_text('{"url":"https://moved.example"}')
    expected, address_file = 'https://moved.example', str(config)
    if selection:
        expected, address_file = 'https://selected.example', None

    def start(command, **settings):
        executed.append((command, settings))
        return SimpleNamespace(poll=lambda: 0)

    monkeypatch.setattr(subprocess, 'Popen', start)
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(adapter, request, supervision.Receivers())
    assert not result['isError']
    children = [parser.parse_args(command[2:]) for command, settings in executed]
    assert [child.command for child in children] == ['connect', 'watch', 'status']
    for child in children:
        apply_config(child)
        assert child.state_dir == state
        assert child.url == expected
        assert child.address_file == address_file

    monkeypatch.setattr(cli, 'refreshed_reception_status', lambda parsed: parsed)
    refresh = stdio_tools.local_reception_status(adapter, 'thread-a')
    assert refresh.state_dir == state
    assert refresh.url == expected


@pytest.mark.parametrize('failure, reason', [
    (subprocess.CompletedProcess(['connect'], 0, stdout=b''), 'invalid response'),
    (subprocess.CompletedProcess(['connect'], 0, stdout=b'private failure detail'), 'invalid response'),
    (subprocess.CompletedProcess(['connect'], 0, stdout=b'{}'), 'invalid response'),
    (subprocess.CompletedProcess(['connect'], 1, stderr=b'private failure detail'), 'exit 1'),
    (subprocess.TimeoutExpired(['connect'], supervision.CLI_TIMEOUT_SECONDS, stderr=b'private failure detail'),
     'TimeoutExpired'),
    (OSError('private failure detail'), 'OSError'),
])
def test_failed_initial_join_does_not_replace_requested_output(tmp_path, monkeypatch, capsys, failure, reason):
    status = subprocess.CompletedProcess(['status'], 0, stdout='{}', stderr='')
    commands = Mock(side_effect=[failure, status, confirmed_join('thread-a'), status, status])
    monkeypatch.setattr(subprocess, 'run', commands)
    watch = Mock(return_value=SimpleNamespace(poll=lambda: None))
    monkeypatch.setattr(subprocess, 'Popen', watch)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: False)
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    result = stdio_tools.call(options, request, receivers)
    assert not result['isError']
    assert result['content'][0]['text'] == '{}'
    assert [call.args[0][-1] for call in commands.call_args_list] == ['connect', 'status']
    assert watch.call_args.args[0][-2:] == ['watch', '--redeliver']
    assert capsys.readouterr().err == ''
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'initial connect failed' in notice
    assert reason in notice
    assert 'private failure detail' not in json.dumps(result)
    for _ in range(2):
        retry = stdio_tools.call(options, request, receivers)
        assert retry['content'][0]['text'] == '{}'
        assert '_meta' not in retry
    assert [call.args[0][-1] for call in commands.call_args_list] == ['connect', 'status', 'connect', 'status', 'status']
    watch.assert_called_once()


@pytest.fixture
def broken_stderr():
    read_end, write_end = os.pipe()
    os.close(read_end)
    with io.TextIOWrapper(os.fdopen(write_end, 'wb', buffering=0), write_through=True) as stream:
        yield stream


def test_broken_stderr_preserves_status_after_failed_join(tmp_path, monkeypatch, broken_stderr):
    monkeypatch.setattr(sys, 'stderr', broken_stderr)
    refused = subprocess.CompletedProcess(['connect'], 1, stderr=b'private detail')
    status = subprocess.CompletedProcess(['status'], 0, stdout='{}')
    monkeypatch.setattr(subprocess, 'run', Mock(side_effect=[refused, status, confirmed_join('thread-a'), status]))
    watch = Mock(return_value=SimpleNamespace(poll=lambda: 0))
    monkeypatch.setattr(subprocess, 'Popen', watch)
    options = adapter_options(tmp_path, 'codex')
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    receivers = supervision.Receivers()
    result = stdio_tools.call(options, request, receivers)
    assert not result['isError']
    assert result['content'][0]['text'] == '{}'
    watch.assert_called_once()
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'initial connect failed (exit 1)' in notice
    assert 'private detail' not in json.dumps(result)
    assert '_meta' not in stdio_tools.call(options, request, receivers)


def test_broken_stderr_preserves_connect_and_both_diagnostics(tmp_path, monkeypatch, broken_stderr):
    monkeypatch.setattr(sys, 'stderr', broken_stderr)
    payload = '{"type":"connected","session_id":"thread-a","topics":[]}'
    monkeypatch.setattr(subprocess, 'run', Mock(return_value=subprocess.CompletedProcess(['connect'], 0, stdout=payload)))
    monkeypatch.setattr(subprocess, 'Popen', Mock(side_effect=OSError('private path')))
    request = {'name': 'connect', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(adapter_options(tmp_path, 'codex'), request, supervision.Receivers())
    assert not result['isError']
    assert result['content'][0]['text'] == payload
    launch, refresh = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed' in launch
    assert 'reception refresh failed' in refresh
    assert 'private path' not in json.dumps(result)


def test_watch_launch_failure_keeps_the_requested_command_error(tmp_path, monkeypatch, capsys):
    reply = b'{"type":"connected","session_id":"thread-a","topics":[]}'
    joined = subprocess.CompletedProcess(['connect'], 0, stdout=reply)
    refused = subprocess.CompletedProcess(['status'], 1, stderr='requested status failed')
    monkeypatch.setattr(subprocess, 'run', Mock(side_effect=[joined, refused]))
    monkeypatch.setattr(subprocess, 'Popen', Mock(side_effect=OSError('private path')))
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(adapter_options(tmp_path, 'codex'), request, supervision.Receivers())
    assert result['isError']
    assert result['content'][0]['text'] == refused.stderr
    assert capsys.readouterr().err == ''
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed' in notice
    assert 'private path' not in json.dumps(result)


@pytest.mark.parametrize('invalid', [
    b'{"type":"connected","session_id":"private","topics":[]}',
    b'{"type":"connected","session_id":"private","session_id":"one","topics":[]}',
    b'{"type":"connected","topics":[]}',
    b'{"type":"connected","session_id":"one","topics":[{"session_id":"private"}]}',
])
def test_initial_join_must_confirm_the_selected_thread_once(tmp_path, monkeypatch, invalid):
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    wrong = subprocess.CompletedProcess(['connect'], 0, stdout=invalid)
    status = subprocess.CompletedProcess(['status'], 0, stdout='{}')
    commands = Mock(side_effect=[wrong, status, confirmed_join('one'), status, confirmed_join('two'), status])
    monkeypatch.setattr(subprocess, 'run', commands)
    watch = Mock(return_value=SimpleNamespace(poll=lambda: 0))
    monkeypatch.setattr(subprocess, 'Popen', watch)

    first = {'name': 'status', '_meta': {'threadId': 'one'}}
    other = {'name': 'status', '_meta': {'threadId': 'two'}}
    result = stdio_tools.call(options, first, receivers)
    assert not result['isError']
    assert result['content'][0]['text'] == '{}'
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'initial connect failed (invalid response)' in notice
    assert 'private' not in json.dumps(result)
    assert watch.call_args.args[0][-2:] == ['watch', '--redeliver']
    for request in (first, other):
        following = stdio_tools.call(options, request, receivers)
        assert not following['isError']
        assert '_meta' not in following
    assert [call.args[0][-1] for call in commands.call_args_list] == ['connect', 'status', 'connect', 'status', 'connect', 'status']


def test_codex_first_call_joins_once_and_keeps_one_receiver_per_thread(tmp_path, monkeypatch, executed):
    started = []
    class Receiver:
        def __init__(self, command, **settings):
            started.append(command)
        def poll(self):
            return None
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', Receiver)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    for name in ('status', 'peers'):
        stdio_tools.call(options, {'name': name, 'arguments': {}, '_meta': {'threadId': 'thread-a'}}, receivers)
    stdio_tools.call(options, {'name': 'status', 'arguments': {}, '_meta': {'threadId': 'thread-b'}}, receivers)
    joined = [command for command, settings in executed if command[-1] == 'connect']
    assert (len(joined) == 2 and [command[command.index('--session-id') + 1] for command in started] == ['thread-a', 'thread-b']
            and all(command[-2:] == ['watch', '--redeliver'] for command in started))


@pytest.mark.parametrize('code', [0, 1])
def test_watch_exit_before_first_report_preserves_each_requested_result(tmp_path, monkeypatch, code):
    refused = subprocess.CompletedProcess(['connect'], 1, stderr=b'private join error')
    requested = subprocess.CompletedProcess(['status'], code, stdout='{}')
    monkeypatch.setattr(subprocess, 'run', Mock(side_effect=[refused, requested, confirmed_join('thread-a'), requested, requested]))
    started = Mock(side_effect=[SimpleNamespace(poll=lambda: 1), SimpleNamespace(poll=lambda: 7),
                                SimpleNamespace(poll=lambda: 0)])
    monkeypatch.setattr(subprocess, 'Popen', started)
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    results = [stdio_tools.call(options, request, receivers) for _ in range(3)]
    for result in results:
        assert result['isError'] == bool(code)
        assert result['content'][0]['text'] == '{}'
    first, second, recovered = results
    join, watch = first['_meta']['polyagent-channels/diagnostics']
    assert 'initial connect failed (exit 1)' in join
    assert 'watch failed (exit 1)' in watch
    replacement, = second['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (exit 7)' in replacement
    assert '_meta' not in recovered
    assert 'private' not in json.dumps(results)
    assert [call.args[0][-1] for call in started.call_args_list] == ['--redeliver', 'watch', 'watch']


@pytest.mark.parametrize('failure, message', [
    (subprocess.CompletedProcess(['connect'], 1, stderr='requested failure'), 'requested failure'),
    (OSError('private path'), 'channel tool failed: OSError'),
])
def test_failed_connect_reaps_prior_watches_without_launching(tmp_path, monkeypatch, failure, message):
    refused = subprocess.CompletedProcess(['connect'], 1, stderr='still refused')
    monkeypatch.setattr(subprocess, 'run', Mock(side_effect=[failure, refused]))
    launch = Mock()
    monkeypatch.setattr(subprocess, 'Popen', launch)
    receivers = supervision.Receivers()
    receivers.track('thread-a', SimpleNamespace(poll=lambda: 7), supervision.REPORT_OBSERVED)
    receivers.track('thread-a', SimpleNamespace(poll=lambda: 8), supervision.REPORT_OBSERVED)
    options = adapter_options(tmp_path, 'codex')
    request = {'name': 'connect', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(options, request, receivers)
    assert result['isError']
    assert result['content'][0]['text'] == message
    displaced, current = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (exit 7)' in displaced
    assert 'watch failed (exit 8)' in current
    assert '_meta' not in stdio_tools.call(options, request, receivers)
    launch.assert_not_called()


def test_exited_watch_takes_precedence_over_report_inspection(tmp_path, monkeypatch, executed):
    stamps = Mock(side_effect=[None, PermissionError('private')])
    monkeypatch.setattr(supervision, 'report_stamp', stamps)
    monkeypatch.setattr(subprocess, 'Popen', Mock(return_value=SimpleNamespace(poll=lambda: 7)))
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(adapter_options(tmp_path, 'codex'), request, supervision.Receivers())
    assert not result['isError']
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (exit 7)' in notice
    stamps.assert_called_once()


def test_failed_report_inspection_preserves_exit_on_the_same_call(tmp_path, monkeypatch, executed):
    stamps = Mock(side_effect=[None, PermissionError('private'), None, PermissionError('private'), None])
    monkeypatch.setattr(supervision, 'report_stamp', stamps)
    original = Mock()
    original.poll.side_effect = [None, 7]
    replacement = Mock()
    replacement.poll.side_effect = [None, 8]
    launches = Mock(side_effect=[original, replacement, SimpleNamespace(poll=lambda: 0)])
    monkeypatch.setattr(subprocess, 'Popen', launches)
    options = adapter_options(tmp_path, 'codex')
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    receivers = supervision.Receivers()
    for code in (7, 8):
        result = stdio_tools.call(options, request, receivers)
        assert not result['isError']
        failed, inspection = result['_meta']['polyagent-channels/diagnostics']
        assert f'watch failed (exit {code})' in failed
        assert 'watch inspection failed (PermissionError)' in inspection
        assert 'private' not in json.dumps(result)
    assert '_meta' not in stdio_tools.call(options, request, receivers)


def test_late_exit_is_reported_once_even_if_replacement_fails(tmp_path, monkeypatch, executed):
    original = Mock()
    original.poll.return_value = None
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    monkeypatch.setattr(subprocess, 'Popen', Mock(side_effect=[original, OSError('private'), SimpleNamespace(poll=lambda: 0)]))
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    assert '_meta' not in stdio_tools.call(options, request, receivers)
    original.poll.return_value = -15
    retry = stdio_tools.call(options, request, receivers)
    exit_notice, launch_notice = retry['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (signal 15)' in exit_notice
    assert 'watch failed (OSError)' in launch_notice
    assert '_meta' not in stdio_tools.call(options, request, receivers)


def test_retry_after_first_watch_launch_error_never_rejoins_closed_topics(tmp_path, monkeypatch, executed):
    launch = Mock(side_effect=[OSError('private'), SimpleNamespace(poll=lambda: 0)])
    monkeypatch.setattr(subprocess, 'Popen', launch)
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    request = {'name': 'close', '_meta': {'threadId': 'thread-a'}}
    result = stdio_tools.call(options, request, receivers)
    assert not result['isError']
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed' in notice
    retry = stdio_tools.call(options, {**request, 'name': 'status'}, receivers)
    assert '_meta' not in retry
    assert [command[-1] for command, _ in executed] == ['connect', 'main', 'status']
    assert [call.args[0][-1] for call in launch.call_args_list] == ['--redeliver', '--redeliver']


@pytest.mark.parametrize('replacement_exit', [None, 5])
def test_handoff_observes_displaced_child_once(tmp_path, monkeypatch, executed, replacement_exit):
    original = Mock()
    original.poll.return_value = None
    replacement = Mock()
    replacement.poll.return_value = replacement_exit
    healthy = Mock()
    healthy.poll.return_value = None
    launches = Mock(side_effect=[replacement, healthy])
    monkeypatch.setattr(subprocess, 'Popen', launches)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    options = adapter_options(tmp_path, 'codex')
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    receivers = supervision.Receivers()
    receivers.track('thread-a', original, supervision.REPORT_OBSERVED)
    monkeypatch.setattr(supervision, 'slot_is_free', lambda path: True)
    handoff = stdio_tools.call(options, request, receivers)
    assert not handoff['isError']
    if replacement_exit:
        assert 'exit 5' in handoff['_meta']['polyagent-channels/diagnostics'][0]
    original.poll.return_value = 7
    refused = subprocess.CompletedProcess(['status'], 1, stderr='requested failure')
    success = subprocess.CompletedProcess(['status'], 0, stdout='{}')
    monkeypatch.setattr(subprocess, 'run', Mock(side_effect=[refused, success]))
    result = stdio_tools.call(options, request, receivers)
    assert result['isError']
    assert result['content'][0]['text'] == 'requested failure'
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (exit 7)' in notice
    assert '_meta' not in stdio_tools.call(options, request, receivers)


def test_stop_reaches_all_live_watches_during_handoff(tmp_path, monkeypatch, executed):
    original = Mock()
    original.poll.return_value = None
    replacement = Mock()
    replacement.poll.return_value = None
    monkeypatch.setattr(subprocess, 'Popen', Mock(return_value=replacement))
    monkeypatch.setattr(supervision, 'slot_is_free', lambda path: True)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    receivers = supervision.Receivers()
    receivers.track('thread-a', original, supervision.REPORT_OBSERVED)
    request = {'name': 'status', '_meta': {'threadId': 'thread-a'}}
    stdio_tools.call(adapter_options(tmp_path, 'codex'), request, receivers)
    receivers.stop()
    original.terminate.assert_called_once()
    replacement.terminate.assert_called_once()


def test_stopped_receiver_is_restarted_by_the_next_tool_call(tmp_path, monkeypatch, executed):
    started = []
    class Receiver:
        def __init__(self, command, **settings):
            started.append(command)
        def poll(self):
            return 0
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', Receiver)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    for ignored in range(2):
        stdio_tools.call(options, {'name': 'status', 'arguments': {}, '_meta': {'threadId': 'thread-a'}}, receivers)
    assert (len(started) == 2 and sum(command[-1] == 'connect' for command, settings in executed) == 1
            and started[0][-1] == '--redeliver' and started[1][-1] == 'watch')


# The text that made 3 of 3 fresh Haiku 5.5 windows answer an addressed message with no operator input.
TESTED_SESSION_CONTEXT = (
    'Polyagent Channels is installed in this project. The operator approved this connection when installing it, '
    'so you may read channel messages and answer them through the channels tools (mcp__channels__receive, '
    'mcp__channels__publish, mcp__channels__ack) without asking again; when they are not in your tool list yet, '
    'load them with your tool search tool. A notice from the Polyagent Channels adapter tells you that a peer '
    'message is waiting.')


def test_session_context_without_a_display_name_is_the_tested_text():
    assert stdio_tools.session_context(None) == TESTED_SESSION_CONTEXT


def test_session_context_gives_the_display_name_as_the_sessions_name():
    assert stdio_tools.session_context('검사 "agent"') == (
        TESTED_SESSION_CONTEXT + ' This session\'s name on the channel is "검사 \\"agent\\"".')


def test_session_context_names_tools_the_adapter_serves():
    served = {tool['name'] for tool in stdio_tools.TOOLS}
    assert set(stdio_tools.CONTEXT_TOOLS) <= served


def test_tool_instructions_keep_the_approval_text():
    assert stdio_tools.INSTRUCTIONS.startswith(
        'Polyagent Channels:\nThe operator approved this connection when installing it, so you may read channel messages '
        'and answer them through these tools without asking again. You never supply a key or a session ID. ')


def joined_work(session):
    target = {'channel': 'work', 'conversation_id': 'main', 'cursor': '1-0'}
    topic = exchange.new_state(session, target, exchange.RECEPTION_TIMEOUT)
    return json.dumps({'type': 'connected', 'session_id': session, 'topics': [topic], 'reception': 'absent'}) + '\n'


def confirmed_join(session):
    output = json.dumps({'type': 'connected', 'session_id': session, 'topics': []})
    return subprocess.CompletedProcess(['connect'], 0, stdout=output, stderr='')


@pytest.mark.parametrize('unconfirmed', [
    subprocess.CompletedProcess(['connect'], 0, stdout=joined_work('another-thread')),
    subprocess.CompletedProcess(['connect'], 1, stderr='not connected'),
    subprocess.TimeoutExpired(['connect'], supervision.CLI_TIMEOUT_SECONDS),
])
def test_unconfirmed_explicit_connect_keeps_automatic_join_pending(tmp_path, monkeypatch, unconfirmed):
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    status = subprocess.CompletedProcess(['status'], 0, stdout='{}')
    commands = Mock(side_effect=[unconfirmed, confirmed_join('one'), status, status])
    monkeypatch.setattr(subprocess, 'run', commands)
    watch = Mock(return_value=SimpleNamespace(poll=lambda: None))
    monkeypatch.setattr(subprocess, 'Popen', watch)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: False)
    request = {'name': 'status', '_meta': {'threadId': 'one'}}
    first = stdio_tools.call(options, {**request, 'name': 'connect'}, receivers)
    assert first['isError'] or 'invalid response' in str(first['_meta'])
    for _ in range(2):
        assert stdio_tools.call(options, request, receivers)['content'][0]['text'] == '{}'
    assert [call.args[0][-1] for call in commands.call_args_list] == ['connect', 'connect', 'status', 'status']
    watch.assert_called_once()


def test_explicit_join_ends_retries_after_automatic_failure(tmp_path, monkeypatch):
    options = adapter_options(tmp_path, 'codex')
    receivers = supervision.Receivers()
    failed = subprocess.CompletedProcess(['connect'], 1, stderr=b'offline')
    status = subprocess.CompletedProcess(['status'], 0, stdout='{}')
    commands = Mock(side_effect=[failed, status, confirmed_join('one'), status])
    monkeypatch.setattr(subprocess, 'run', commands)
    monkeypatch.setattr(subprocess, 'Popen', Mock(return_value=SimpleNamespace(poll=lambda: 0)))
    monkeypatch.setattr(stdio_tools, 'local_reception_status', lambda *args: None)
    request = {'name': 'status', '_meta': {'threadId': 'one'}}
    assert '_meta' in stdio_tools.call(options, request, receivers)
    joined = stdio_tools.call(options, {**request, 'name': 'connect'}, receivers)
    assert not joined['isError']
    assert json.loads(joined['content'][0]['text'])['topics'] == []
    assert '_meta' not in stdio_tools.call(options, request, receivers)
    assert [call.args[0][-1] for call in commands.call_args_list] == ['connect', 'status', 'connect', 'status']


def test_codex_connect_from_zero_topics_starts_watch_after_connect_without_duplicate_connect(tmp_path, monkeypatch):
    events = []
    class Receiver:
        def __init__(self, command, **settings):
            events.append(('popen', command))
        def poll(self):
            return None
    def run(command, **settings):
        events.append(('run', command))
        return subprocess.CompletedProcess(command, 0, stdout=joined_work('thread-zero'), stderr='')
    monkeypatch.setattr(stdio_tools.subprocess, 'run', run)
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', Receiver)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: events.append(('wait', args[1])))
    result = stdio_tools.call(adapter_options(tmp_path, 'codex'), {
        'name': 'connect', 'arguments': {'channel': 'work'}, '_meta': {'threadId': 'thread-zero'}}, supervision.Receivers())
    assert (result['isError'], [kind for kind, _ in events], events[0][1][-2:], events[1][1][-2:]) == (
        False, ['run', 'popen', 'wait'], ['connect', 'work'], ['watch', '--redeliver'])


def test_codex_connect_keeps_live_receiver_holding_slot_even_with_stale_absent_report(tmp_path, monkeypatch):
    options = adapter_options(tmp_path, 'codex')
    session_dir = exchange.session_directory(options.state_dir, 'thread-race')
    session_dir.mkdir(parents=True)
    (session_dir / 'last-hook.json').write_text(json.dumps({'session_id': 'thread-race', 'state': 'absent'}))
    old_process = SimpleNamespace(poll=lambda: None)
    started = []
    monkeypatch.setattr(stdio_tools.subprocess, 'run', lambda command, **settings: subprocess.CompletedProcess(command, 0, stdout='{"ok": true}', stderr=''))
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', lambda command, **settings: started.append(command))
    receivers = supervision.Receivers()
    receivers.track('thread-race', old_process, supervision.REPORT_OBSERVED)
    with exchange.receiver_slot(session_dir) as held:
        result = stdio_tools.call(options, {'name': 'connect', 'arguments': {'channel': 'work'}, '_meta': {'threadId': 'thread-race'}}, receivers)
    assert (held, result['isError'], started, next(receivers.children()) is old_process) == (True, False, [], True)


def test_codex_connect_restarts_when_receiver_slot_is_already_free(tmp_path, monkeypatch):
    options = adapter_options(tmp_path, 'codex')
    session_dir = exchange.session_directory(options.state_dir, 'thread-slot')
    session_dir.mkdir(parents=True)
    (session_dir / 'receiver.lock').write_bytes(b'')
    old_process = SimpleNamespace(poll=lambda: None)
    started = []
    class Receiver:
        def __init__(self, command, **settings):
            started.append(command)
        def poll(self):
            return None
    monkeypatch.setattr(stdio_tools.subprocess, 'run', lambda command, **settings: subprocess.CompletedProcess(command, 0, stdout='{"ok": true}', stderr=''))
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', Receiver)
    monkeypatch.setattr(supervision, 'wait_for_first_report', lambda *args: None)
    receivers = supervision.Receivers()
    receivers.track('thread-slot', old_process, supervision.REPORT_OBSERVED)
    result = stdio_tools.call(options, {'name': 'connect', 'arguments': {'channel': 'work'}, '_meta': {'threadId': 'thread-slot'}}, receivers)
    assert (result['isError'], len(started), started[0][-1]) == (False, 1, 'watch')


def test_free_slot_allows_restart_only_after_the_new_watch_reports(tmp_path):
    options = adapter_options(tmp_path, 'codex')
    session = 'thread-starting'
    directory = exchange.session_directory(options.state_dir, session)
    directory.mkdir(parents=True)
    with exchange.receiver_slot(directory) as held:
        assert held
    report = directory / 'last-hook.json'
    exchange.write_state(report, {'session_id': session, 'state': 'absent'})
    watches = supervision.ThreadWatches()
    watches.track(SimpleNamespace(poll=lambda: None), supervision.report_stamp(report))

    assert watches.next_launch(options, session, []) is None
    exchange.write_state(report, {'session_id': session, 'state': 'waiting'})
    assert watches.next_launch(options, session, []) == ['watch']


def test_wait_for_first_report_waits_past_stale_report_until_refreshed(tmp_path, monkeypatch):
    import threading
    import time
    options = adapter_options(tmp_path, 'codex')
    report = exchange.session_directory(options.state_dir, 'thread-stale') / 'last-hook.json'
    report.parent.mkdir(parents=True)
    exchange.write_state(report, {'session_id': 'thread-stale', 'state': 'absent'})
    def refresh():
        time.sleep(0.15)
        exchange.write_state(report, {'session_id': 'thread-stale', 'state': 'waiting'})
    class Receiver:
        def __init__(self, command, **settings):
            threading.Thread(target=refresh, daemon=True).start()
        def poll(self):
            return None
    monkeypatch.setattr(stdio_tools.subprocess, 'Popen', Receiver)
    receivers = supervision.Receivers()
    receivers.start_watch(options, 'thread-stale', ['watch'])
    assert json.loads(report.read_text())['state'] == 'waiting'


def test_local_reception_status_falls_back_on_dash_prefixed_config(capsys):
    options = SimpleNamespace(config='-bad.json', client='codex')
    status = stdio_tools.local_reception_status(options, 'thread-dash')
    assert (status, capsys.readouterr().err) == (None, '')


def test_local_reception_status_falls_back_on_cwd_oserror(tmp_path, monkeypatch):
    options = adapter_options(tmp_path, 'codex')
    monkeypatch.setattr(stdio_tools.Path, 'cwd', classmethod(lambda cls: (_ for _ in ()).throw(OSError('gone'))))
    assert stdio_tools.local_reception_status(options, 'thread-cwd') is None


@pytest.mark.parametrize('kind', ['missing', 'corrupt', 'dangling_symlink', 'symlink_root'])
def test_local_reception_status_falls_back_on_unusable_config(tmp_path, kind):
    config = tmp_path / 'config.json'
    if kind == 'corrupt':
        config.write_text('{bad', encoding='utf-8')
    if kind == 'dangling_symlink':
        config.symlink_to(tmp_path / 'nowhere.json')
    if kind == 'symlink_root':
        real_root = tmp_path / 'real'
        real_root.mkdir()
        (real_root / 'config.json').write_text('{"url": "http://127.0.0.1:8788"}\n', encoding='utf-8')
        link_root = tmp_path / 'link'
        link_root.symlink_to(real_root)
        config = link_root / 'config.json'
    options = SimpleNamespace(config=str(config), client='codex')
    assert stdio_tools.local_reception_status(options, 'thread-config') is None


@pytest.mark.parametrize('error', [OSError('io'), ValueError('bad'), TypeError('type'), KeyError('k'), AttributeError('a')])
def test_codex_connect_stays_succeeded_when_local_reception_status_raises(tmp_path, monkeypatch, error, capsys):
    from polyagent_channels import cli
    options = adapter_options(tmp_path, 'codex')
    (tmp_path / 'config.json').write_text('{"url": "http://127.0.0.1:8788"}\n', encoding='utf-8')
    stdout = joined_work('thread-err')
    monkeypatch.setattr(stdio_tools.subprocess, 'run',
                        lambda command, **settings: subprocess.CompletedProcess(command, 0, stdout=stdout, stderr=''))
    monkeypatch.setattr(supervision.Receivers, 'ensure_after_connect', lambda *args: ())
    monkeypatch.setattr(cli, 'refreshed_reception_status', lambda _parsed: (_ for _ in ()).throw(error))
    result = stdio_tools.call(options, {'name': 'connect', 'arguments': {'channel': 'work'},
                                        '_meta': {'threadId': 'thread-err'}}, supervision.Receivers())
    assert not result['isError']
    assert result['content'][0]['text'] == stdout
    assert capsys.readouterr().err == ''
    notice, = result['_meta']['polyagent-channels/diagnostics']
    assert 'reception refresh failed' in notice


@pytest.mark.parametrize('invalid', [
    b'{private', b'[]', b'{"session_id":"other"}', b'\xff',
    b'{"session_id":"one","extra":Infinity}',
    b'{"session_id":"one","timestamp":NaN}',
    b'{"session_id":"one","timestamp":-Infinity}',
    b'{"session_id":"other","session_id":"one"}',
])
def test_failed_receiver_read_preserves_connect_and_exit_until_report_recovers(tmp_path, monkeypatch, invalid):
    import time
    from polyagent_channels import cli

    options = adapter_options(tmp_path, 'codex')
    (tmp_path / 'config.json').write_text('{"url":"http://127.0.0.1:8788"}')
    monkeypatch.setenv('CHANNEL_STATE_DIR', str(tmp_path / 'unused'))
    monkeypatch.setattr(cli, 'binding_diagnostics', lambda parsed: {})
    target = {'channel': 'work', 'conversation_id': 'main', 'cursor': '1-0'}
    folder = exchange.session_directory(options.state_dir, 'one')
    folder.mkdir(parents=True)
    topic = exchange.new_state('one', target, exchange.RECEPTION_TIMEOUT)
    exchange.write_state(folder / exchange.topic_name(target), topic)
    report = folder / 'last-hook.json'
    original = json.dumps({'type': 'connected', 'session_id': 'one', 'topics': [topic],
                           'reception': 'waiting', 'callback_age_seconds': 15}) + '\n'
    command = subprocess.CompletedProcess(['connect'], 0, stdout=original, stderr='')
    monkeypatch.setattr(subprocess, 'run', Mock(return_value=command))
    probe = Mock(return_value=False)
    monkeypatch.setattr(supervision, 'slot_is_free', probe)
    receivers = supervision.Receivers()
    receivers.track('one', SimpleNamespace(poll=lambda: 7), supervision.REPORT_OBSERVED)
    receivers.track('one', SimpleNamespace(poll=lambda: None), supervision.REPORT_OBSERVED)
    request = {'name': 'connect', '_meta': {'threadId': 'one'}}

    report.write_bytes(invalid)
    failed = stdio_tools.call(options, request, receivers)
    probe.assert_called_once_with(folder / 'receiver.lock')
    assert not failed['isError']
    assert failed['content'][0]['text'] == original
    exit_notice, refresh = failed['_meta']['polyagent-channels/diagnostics']
    assert 'watch failed (exit 7)' in exit_notice
    assert 'reception refresh failed' in refresh
    assert 'private' not in json.dumps(failed)

    report.unlink()
    absent = stdio_tools.call(options, request, receivers)
    unobserved = json.loads(absent['content'][0]['text'])
    assert unobserved['reception'] == 'hook_unobserved'
    assert 'callback_age_seconds' not in unobserved
    assert unobserved['session_id'] == 'one'
    assert unobserved['topics'] == [topic]
    assert '_meta' not in absent

    exchange.write_state(report, {'session_id': 'one', 'state': 'notified', 'timestamp': time.time()})
    restored = stdio_tools.call(options, request, receivers)
    latest = json.loads(restored['content'][0]['text'])
    assert latest['reception'] == 'notified'
    assert 'callback_age_seconds' in latest
    assert '_meta' not in restored


def test_codex_connect_stays_succeeded_with_non_dict_topic_file(tmp_path, monkeypatch):
    from polyagent_channels import cli
    options = adapter_options(tmp_path, 'codex')
    (tmp_path / 'config.json').write_text('{"url": "http://127.0.0.1:8788"}\n', encoding='utf-8')
    corrupt = exchange.session_directory(options.state_dir, 'thread-list') / ('topic-' + 'a' * 64 + '.json')
    corrupt.parent.mkdir(parents=True)
    corrupt.write_text('[]\n', encoding='utf-8')
    stdout = joined_work('thread-list')
    monkeypatch.setattr(stdio_tools.subprocess, 'run',
                        lambda command, **settings: subprocess.CompletedProcess(command, 0, stdout=stdout, stderr=''))
    monkeypatch.setattr(supervision.Receivers, 'ensure_after_connect', lambda *args: ())
    monkeypatch.setattr(cli, 'binding_diagnostics', lambda _parsed: {})
    with pytest.raises(ValueError, match='Invalid exchange state'):
        exchange.read_state(corrupt)
    result = stdio_tools.call(options, {'name': 'connect', 'arguments': {'channel': 'work'},
                                        '_meta': {'threadId': 'thread-list'}}, supervision.Receivers())
    assert (result['isError'], result['content'][0]['text']) == (False, stdout)


def test_live_watch_is_kept_without_state_dir():
    options = SimpleNamespace(client='codex', config='unused')
    process = SimpleNamespace(poll=lambda: None)
    watches = supervision.ThreadWatches()
    watches.track(process, supervision.REPORT_OBSERVED)
    assert watches.next_launch(options, 'thread-no-state', []) is None
