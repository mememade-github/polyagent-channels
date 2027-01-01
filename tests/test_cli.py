import asyncio
import contextlib
import datetime
import fcntl
import io
import ipaddress
import itertools
import json
import math
import os
import shlex
import socket
import ssl
import time
import unicodedata
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import certifi
import httpx
import pytest
from httpx import AsyncClient, MockTransport
from pytest import mark, raises
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec

from websockets.datastructures import Headers
from websockets.exceptions import InvalidStatus
from websockets.http11 import Response

from helpers import open_exchange, record_delivery, remember_topic
from polyagent_channels import agy_config, claude_config, cli, exchange, identity, membership, notification, setup, stdio_tools
from polyagent_channels.cli import KNOWN_CLIENTS
from polyagent_channels.client_config import apply_config
from polyagent_channels.native_settings import wrapper_content


def options(*arguments):
    result = cli.command_parser().parse_args(list(arguments))
    apply_config(result)
    return result


def test_session_selection_uses_raw_native_id(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'raw.codex:123')
    assert cli.select_session(options('publish', '--text', 'hello')) == 'raw.codex:123'


def test_session_ambiguity_requires_choice(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    with pytest.raises(ValueError, match='session_ambiguous'):
        cli.select_session(options('status'))


def test_adapter_selects_its_native_id(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    assert cli.select_session(options('--client', 'claude', 'status')) == 'claude-id'


def test_adapter_without_client_or_session_is_the_plain_cli(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    selected = options('receive', '--cursor', '0-0')
    selected.session_id = cli.optional_session(selected)
    assert cli.selected_adapter(selected) == 'cli'


def test_adapter_matches_a_session_id_to_its_native_variable(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    assert cli.selected_adapter(options('--session-id', 'codex-id', 'status')) == 'codex'


def test_default_read_with_two_native_sessions_still_requires_a_choice(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    with pytest.raises(ValueError, match='session_ambiguous'):
        cli.run(options('receive', '--timeout', '0'))


def test_explicit_neutral_override(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'native')
    assert cli.select_session(options('--session-id', 'neutral', 'status')) == 'neutral'


@pytest.mark.parametrize('select', [cli.select_session, cli.optional_session])
@pytest.mark.parametrize('native, explicit', [('not a session', []), ('native', ['--session-id', 'not a session'])],
                         ids=['native', 'explicit'])
def test_a_required_and_an_optional_session_id_are_both_validated(monkeypatch, select, native, explicit):
    monkeypatch.setenv('CODEX_THREAD_ID', native)
    with pytest.raises(ValueError, match='^session_invalid$'):
        select(options(*explicit, 'status'))


@pytest.mark.parametrize('command', [
    ('connect',), ('publish', '--text', 'hi'), ('open', 'lab'), ('close', 'lab'), ('wait', '--cursor', '0-0', '--timeout', '0'),
    ('ack', '--message-id', '1-0'), ('receive', '--timeout', '0')], ids=lambda command: command[0])
def test_a_command_that_needs_a_session_fails_without_one(command):
    with pytest.raises(ValueError, match='^session_missing'):
        cli.run(options(*command))


def test_required_session_is_actionable():
    with pytest.raises(ValueError, match='session_missing'):
        cli.select_session(options('publish', '--text', 'hi'))


def test_manual_hook_tty_input_fails_immediately(monkeypatch):
    stream = io.StringIO()
    monkeypatch.setattr(stream, 'isatty', lambda: True)
    monkeypatch.setattr('sys.stdin', stream)
    with pytest.raises(cli.HookInputRequired, match='native hook event JSON required; do not invoke manually'):
        cli.read_hook_input()


@pytest.mark.parametrize('payload,exit_code', [('', 1), ('{"session_id":', 1), ('{"session_id":"native-stdin"}', 0)])
def test_hook_pipe_input_is_bounded_and_complete_event_needs_no_eof(tmp_path, payload, exit_code):
    process = subprocess.Popen([sys.executable, '-m', 'polyagent_channels.cli', '--state-dir', str(tmp_path / 'state'), 'hook'],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        if payload:
            process.stdin.write(payload)
            process.stdin.flush()
        # Keep the writing pipe open, as an accidental direct tool invocation does.
        process.wait(timeout=15)
        output, errors = process.communicate(timeout=1)
    finally:
        if process.poll() is None:
            process.terminate()
            process.communicate(timeout=2)
    assert process.returncode == exit_code and output == ''
    assert ('native hook event JSON required; do not invoke manually' in errors) if exit_code else errors == ''


@pytest.mark.parametrize('missing_config', [False, True])
def test_empty_hook_input_returns_failure_even_when_config_is_missing(tmp_path, missing_config):
    arguments = ['--config', str(tmp_path / 'missing.json')] if missing_config else []
    result = subprocess.run([sys.executable, '-m', 'polyagent_channels.cli', '--state-dir', str(tmp_path / 'state'),
                             *arguments, 'hook'], input='', capture_output=True, text=True, timeout=15)
    assert result.returncode == 1 and 'native hook event JSON required; do not invoke manually' in result.stderr


def test_publish_attaches_session_and_default_sender(monkeypatch):
    monkeypatch.setattr('sys.stdin', io.StringIO('hello🙂'))
    selected = options('--session-id', 'raw-id', 'publish', '--file', '-')
    assert cli.publish_payload(selected) == {'session_id': 'raw-id', 'sender': 'raw-id', 'text': 'hello🙂',
                                             'reply_to': None, 'conversation_id': 'main'}


def test_sender_utf8_limit():
    selected = options('--session-id', 'raw-id', 'publish', '--text', 'hi', '--sender', '🙂' * 65)
    with pytest.raises(ValueError, match='sender_invalid'):
        cli.publish_payload(selected)


def test_config_url_only_and_conventional_paths(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text('{"url":"https://service.example"}')
    selected = options('--config', str(config), 'status')
    assert (selected.url, selected.key_file, selected.state_dir) == (
        'https://service.example', str(tmp_path / '.env/channel.key'), str(tmp_path / 'state'))


@pytest.mark.parametrize('channel', ['--url', '--url=ignored'])
def test_literal_channel_keeps_the_installed_address_and_its_updates(tmp_path, monkeypatch, channel):
    monkeypatch.setenv('CHANNEL_URL', 'https://environment.example')
    config = tmp_path / 'config.json'
    config.write_text('{"url":"https://installed.example"}')
    selected = options('--config', str(config), 'receive', '--', channel)
    assert selected.channel == channel
    assert selected.url == 'https://installed.example'
    config.write_text('{"url":"https://updated.example"}')
    cli.follow_configured_url(selected)
    assert selected.url == 'https://updated.example'


def test_service_falls_back_to_the_environment_then_default(monkeypatch):
    monkeypatch.setenv('CHANNEL_URL', 'https://environment.example')
    assert options('status').url == 'https://environment.example'
    monkeypatch.delenv('CHANNEL_URL')
    assert options('status').url == cli.DEFAULT_SERVICE_URL


def test_explicit_service_and_a_channel_named_like_its_option_are_independent(tmp_path):
    config = tmp_path / 'config.json'
    config.write_text('{"url":"https://installed.example"}')
    service = 'https://selected.example'
    selected = options('--config', str(config), '--url=' + service, 'receive', '--', '--url')

    assert selected.channel == '--url'
    assert selected.url == service
    assert selected.address_file is None


def test_key_command_getpass_exclusive_and_replace(tmp_path, monkeypatch, capsys):
    destination = tmp_path / '.env/channel.key'
    selected = options('--key-file', str(destination), 'key')
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: 'synthetic-key')
    cli.save_key(selected)
    cli.save_key(selected)
    assert json.loads(capsys.readouterr().out.splitlines()[-1])['status'] == 'key_unchanged'
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: 'different-key')
    with pytest.raises(ValueError, match='key_exists_different'):
        cli.save_key(selected)
    assert cli.read_secret(destination) == 'synthetic-key'
    selected.replace_key = True
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: 'replacement-key')
    cli.save_key(selected)
    assert cli.read_secret(destination) == 'replacement-key' and 'replacement-key' not in capsys.readouterr().out


def test_key_source_permissions(tmp_path):
    source = tmp_path / 'source'
    source.write_text('synthetic')
    source.chmod(0o644)
    with pytest.raises(ValueError, match='key_permissions'):
        cli.read_secret(source)


def test_key_stdin_saves_reuses_and_preserves_conflicting_key_without_output(tmp_path):
    destination = tmp_path / '.env/channel.key'
    command = [sys.executable, '-m', 'polyagent_channels.cli', '--state-dir', str(tmp_path / 'state'),
               '--key-file', str(destination), 'key', '--stdin']
    original = 'synthetic-process-stdin-key'
    different = 'synthetic-conflicting-stdin-key'
    saved = subprocess.run(command, input=original + '\n', capture_output=True, text=True, timeout=15)
    reused = subprocess.run(command, input=original, capture_output=True, text=True, timeout=15)
    refused = subprocess.run(command, input=different, capture_output=True, text=True, timeout=15)
    output = ''.join(result.stdout + result.stderr for result in (saved, reused, refused))
    assert (saved.returncode == reused.returncode == 0 and refused.returncode == 1
            and json.loads(saved.stdout)['status'] == 'key_saved'
            and json.loads(reused.stdout)['status'] == 'key_unchanged'
            and 'key_exists_different' in refused.stderr
            and cli.read_secret(destination) == original
            and destination.stat().st_mode & 0o077 == destination.parent.stat().st_mode & 0o077 == 0
            and original not in output and different not in output)


@pytest.mark.parametrize('content', ['', 'synthetic first\nsynthetic second'])
def test_key_stdin_rejects_empty_or_multiple_values_without_output(tmp_path, content):
    destination = tmp_path / '.env/channel.key'
    result = subprocess.run([sys.executable, '-m', 'polyagent_channels.cli', '--state-dir', str(tmp_path / 'state'),
                             '--key-file', str(destination), 'key', '--stdin'],
                            input=content, capture_output=True, text=True, timeout=15)
    assert (result.returncode == 1 and 'key_invalid' in result.stderr and not destination.exists()
            and 'synthetic' not in result.stdout + result.stderr)


def test_key_stdin_and_source_file_are_mutually_exclusive(capsys):
    with pytest.raises(SystemExit) as error:
        options('key', '--stdin', '--source-file', '/synthetic/private.key')
    assert error.value.code == 2 and 'not allowed with argument' in capsys.readouterr().err


def test_concurrent_identical_key_writers_never_observe_an_empty_key(tmp_path, monkeypatch):
    destination = tmp_path / '.env/channel.key'
    selected = options('--key-file', str(destination), 'key')
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: 'synthetic-concurrent-key')
    opened, release = threading.Event(), threading.Event()
    original = cli.os.fdopen
    failures = []
    def pause_first_writer(*args, **kwargs):
        if threading.current_thread().name == 'key-writer':
            opened.set()
            assert release.wait(5)
        return original(*args, **kwargs)
    monkeypatch.setattr(cli.os, 'fdopen', pause_first_writer)
    def write_first():
        try:
            cli.store_key(selected)
        except Exception as error:
            failures.append(type(error).__name__)
    worker = threading.Thread(target=write_first, name='key-writer')
    worker.start()
    try:
        assert opened.wait(5)
        cli.store_key(selected)
    finally:
        release.set()
        worker.join(5)
    assert not failures and not worker.is_alive() and cli.read_secret(destination) == 'synthetic-concurrent-key'


def test_status_without_session_probes_status_only(monkeypatch, capsys):
    original = httpx.Client
    calls = []
    def handler(request):
        calls.append((request.url.path, request.headers['Authorization']))
        return httpx.Response(200, json={'status': 'ready'})
    monkeypatch.setattr(cli.httpx, 'Client', lambda **kwargs: original(transport=httpx.MockTransport(handler), **kwargs))
    selected = options('status')
    cli.client_status(selected, 'synthetic-key')
    assert calls == [('/status', 'Bearer synthetic-key')] and json.loads(capsys.readouterr().out)['session'] == 'session_missing'


@pytest.mark.parametrize('failure,expected', [
    (httpx.ConnectError('secret must never escape'), 'service_unreachable'),
    (ValueError('key_permissions'), 'key_permissions'),
])
def test_main_redacts_errors(monkeypatch, capsys, failure, expected):
    monkeypatch.setattr('sys.argv', ['channels', 'status'])
    def fail(selected):
        raise failure
    monkeypatch.setattr(cli, 'run', fail)
    with pytest.raises(SystemExit):
        cli.main()
    output = capsys.readouterr().err
    assert expected in output and 'secret must never escape' not in output


def test_unreachable_error_reports_the_configured_url(tmp_path, monkeypatch, capsys):
    config = tmp_path / 'config.json'
    config.write_text('{"url":"http://synthetic-service:18765"}')
    monkeypatch.setattr('sys.argv', ['channels', '--config', str(config), 'status'])
    def fail(selected):
        raise httpx.ConnectError('secret must never escape')
    monkeypatch.setattr(cli, 'run', fail)
    with pytest.raises(SystemExit) as stopped:
        cli.main()
    captured = capsys.readouterr()
    assert (stopped.value.code, captured.out, captured.err) == (
        1, '', 'channel client failed: service_unreachable url=http://synthetic-service:18765\n')


def test_main_unauthorized_is_explicit_and_redacted(monkeypatch, capsys):
    request = httpx.Request('GET', 'http://synthetic/status', headers={'Authorization': 'Bearer synthetic-secret'})
    response = httpx.Response(401, request=request)
    def fail(selected):
        response.raise_for_status()
    monkeypatch.setattr(cli, 'run', fail)
    monkeypatch.setattr('sys.argv', ['channels', 'status'])
    with pytest.raises(SystemExit):
        cli.main()
    output = capsys.readouterr().err
    assert 'unauthorized401' in output and 'synthetic-secret' not in output


def test_key_source_file_is_copied_without_output(tmp_path, capsys):
    source = tmp_path / 'source'
    source.write_text('synthetic-source-secret')
    source.chmod(0o600)
    destination = tmp_path / '.env/channel.key'
    cli.save_key(options('--key-file', str(destination), 'key', '--source-file', str(source)))
    assert cli.read_secret(destination) == 'synthetic-source-secret' and 'synthetic-source-secret' not in capsys.readouterr().out


def test_parser_accepts_bounded_read():
    options = cli.command_parser().parse_args(['receive', 'general', '--cursor', '2-0', '--timeout', '5'])
    assert (options.command, options.cursor, options.timeout) == ('receive', '2-0', 5)


def test_publish_reads_unicode_file(tmp_path):
    message_file = tmp_path / 'message.txt'
    message_file.write_text('hello🙂', encoding='utf-8')
    selected = options('--session-id', 'test-session', 'publish', '--file', str(message_file))
    assert cli.publish_payload(selected)['text'] == 'hello🙂'


def test_client_root_follows_channel_root_set_after_import(monkeypatch, tmp_path):
    monkeypatch.setenv('CHANNEL_ROOT', str(tmp_path / 'root'))
    assert options('--session-id', 'reader', 'receive').state_dir == str(tmp_path / 'root/state')


def test_listener_follows_until_stopped_by_default():
    assert options('--session-id', 'reader', 'listen').timeout == 0


def test_receive_waits_thirty_seconds_by_default():
    assert options('--session-id', 'reader', 'receive').timeout == 30


def test_listener_rejects_negative_timeout():
    with pytest.raises(ValueError, match='nonnegative'):
        asyncio.run(cli.listen_until_timeout(SimpleNamespace(timeout=-1), 'http://localhost', {}))


class StalledOpening:
    """websockets raises TimeoutError when the opening handshake does not finish within its opening timeout."""

    async def __aenter__(self):
        raise TimeoutError('timed out during opening handshake')

    async def __aexit__(self, *exception):
        pass


class SilentSubscription:
    """An open subscription on which no frame arrives."""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exception):
        pass

    def __aiter__(self):
        return self

    async def __anext__(self):
        await asyncio.Event().wait()


class RefusedOpening:
    """websockets raises InvalidStatus when the opening handshake is answered with another status than 101."""

    def __init__(self, status):
        self.status = status

    async def __aenter__(self):
        raise InvalidStatus(Response(self.status, 'synthetic refusal', Headers()))

    async def __aexit__(self, *exception):
        pass


def failed_command(monkeypatch, capsys, tmp_path, url, *command):
    """Run the CLI with a synthetic key and return its exit status and stderr."""
    key = tmp_path / 'keys/channel.key'
    key.parent.mkdir(mode=0o700)
    key.write_text('synthetic-key')
    key.chmod(0o600)
    monkeypatch.setattr('sys.argv', ['channels', '--key-file', str(key), '--url', url, *command])
    with pytest.raises(SystemExit) as stopped:
        cli.main()
    return stopped.value.code, capsys.readouterr().err


@pytest.mark.parametrize('timeout', ['0', '30'])
def test_listener_fails_when_its_connection_does_not_open(monkeypatch, capsys, tmp_path, timeout):
    monkeypatch.setattr(cli, 'DirectConnect', lambda *parameters, **settings: StalledOpening())
    assert failed_command(monkeypatch, capsys, tmp_path, 'http://127.0.0.1:9', 'listen', 'general', '--timeout', timeout) == (
        1, 'channel client failed: service_unreachable url=http://127.0.0.1:9\n')


@pytest.mark.parametrize('status, line', [(401, 'unauthorized401'), (502, 'HTTP 502')])
def test_listener_reports_a_refused_opening_as_other_commands_do(monkeypatch, capsys, tmp_path, status, line):
    monkeypatch.setattr(cli, 'DirectConnect', lambda *parameters, **settings: RefusedOpening(status))
    assert failed_command(monkeypatch, capsys, tmp_path, 'http://127.0.0.1:9', 'listen', 'general') == (
        1, 'channel client failed: ' + line + '\n')


def closed_port():
    with socket.create_server(('127.0.0.1', 0)) as listener:
        return listener.getsockname()[1]


def answering_server(answer):
    """A listener on 127.0.0.1 that reads each request, sends ANSWER (possibly nothing) and closes the connection."""
    listener = socket.create_server(('127.0.0.1', 0))
    def serve():
        with contextlib.suppress(OSError):
            while True:
                connection = listener.accept()[0]
                with connection:
                    connection.recv(65536)
                    connection.sendall(answer)
    threading.Thread(target=serve, daemon=True).start()
    return listener


ALL_COMMANDS = [['status'], ['publish', 'general', '--text', 'synthetic'], ['receive', 'general', '--timeout', '0'],
                ['listen', 'general']]


@pytest.mark.parametrize('command', ALL_COMMANDS)
def test_an_endpoint_that_closes_without_an_answer_is_unreachable(monkeypatch, capsys, tmp_path, command):
    with answering_server(b'') as listener:
        url = 'http://127.0.0.1:' + str(listener.getsockname()[1])
        result = failed_command(monkeypatch, capsys, tmp_path, url, '--session-id', 'synthetic-session', *command)
    assert result == (1, 'channel client failed: service_unreachable url=' + url + '\n')


@pytest.mark.parametrize('command', ALL_COMMANDS)
def test_a_proxy_that_refuses_the_connection_is_unreachable(monkeypatch, capsys, tmp_path, command):
    with answering_server(b'HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n') as listener:
        monkeypatch.setenv('HTTPS_PROXY', 'http://127.0.0.1:' + str(listener.getsockname()[1]))
        result = failed_command(monkeypatch, capsys, tmp_path, 'https://synthetic.invalid', '--session-id',
                                'synthetic-session', *command)
    assert result == (1, 'channel client failed: service_unreachable url=https://synthetic.invalid\n')


@pytest.mark.parametrize('command', [['status'], ['listen', 'general']])
def test_a_closed_port_names_no_certificate(monkeypatch, capsys, tmp_path, command):
    url = 'http://127.0.0.1:' + str(closed_port())
    assert failed_command(monkeypatch, capsys, tmp_path, url, *command) == (
        1, 'channel client failed: service_unreachable url=' + url + '\n')


@pytest.mark.parametrize('scheme, context', [('https', cli.tls_context), ('http', lambda: None)])
def test_listener_checks_certificates_with_the_client_context(monkeypatch, scheme, context):
    opened = []
    def subscription(*parameters, **settings):
        opened.append(settings)
        return SilentSubscription()
    monkeypatch.setattr(cli, 'DirectConnect', subscription)
    asyncio.run(cli.listen(scheme + '://localhost/channels/general', {}, '0-0', seconds=0.01))
    assert opened[0].get('ssl') is context()


def test_listener_bounded_timeout_exits_normally(monkeypatch):
    monkeypatch.setattr(cli, 'DirectConnect', lambda *parameters, **settings: SilentSubscription())
    assert asyncio.run(cli.listen_until_timeout(SimpleNamespace(timeout=0.05, cursor='0-0', conversation_id=None), 'http://localhost', {})) is None


def test_listener_without_timeout_keeps_following(monkeypatch):
    monkeypatch.setattr(cli, 'DirectConnect', lambda *parameters, **settings: SilentSubscription())
    listening = cli.listen_until_timeout(SimpleNamespace(timeout=0, cursor='0-0', conversation_id=None), 'http://localhost', {})
    with pytest.raises(TimeoutError):
        asyncio.run(asyncio.wait_for(listening, 0.2))


def test_publish_posts_the_message(monkeypatch):
    captured = []

    def respond(request):
        captured.append(request)
        return httpx.Response(200, json={'messages': []})

    original_client = httpx.Client
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: original_client(transport=httpx.MockTransport(respond), **settings))
    selected = options('--session-id', 'test-session', 'publish', '--text', 'hello')
    cli.post_message(selected, 'http://localhost/channels/general', {})
    assert captured[0].method == 'POST'


REDIRECT_TARGETS = ['ws://127.0.0.1:{port}/subscribe', 'https://127.0.0.1:{port}/subscribe',
                    'http://127.0.0.1:{port}/subscribe', '/same-origin']


async def listen_behind_a_redirect(received, target):
    """The configured address answers 302 with TARGET; the other port records every request it gets."""
    async def other_origin(reader, writer):
        received.append(await reader.read(65536))
        writer.close()

    async def configured(reader, writer):
        await reader.read(65536)
        location = target.format(port=other_port)
        writer.write(f'HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n'.encode())
        await writer.drain()
        writer.close()

    other = await asyncio.start_server(other_origin, '127.0.0.1', 0)
    other_port = other.sockets[0].getsockname()[1]
    first = await asyncio.start_server(configured, '127.0.0.1', 0)
    async with other, first:
        await cli.listen(f'http://127.0.0.1:{first.sockets[0].getsockname()[1]}/channels/general',
                         {'Authorization': 'Bearer synthetic-key'}, '0-0')


@pytest.mark.parametrize('target', REDIRECT_TARGETS)
def test_listener_refuses_a_redirect(target):
    with pytest.raises(ValueError, match='HTTP redirect refused'):
        asyncio.run(listen_behind_a_redirect([], target))


@pytest.mark.parametrize('target', REDIRECT_TARGETS)
def test_listener_sends_nothing_to_a_redirect_target(target):
    received = []
    with contextlib.suppress(Exception):
        asyncio.run(listen_behind_a_redirect(received, target))
    assert received == []


@pytest.mark.parametrize('event', [{'id': '1-0', 'text': 'hello'}, {'type': 'heartbeat', 'cursor': '0-0'}, {'error': 'Redis unavailable'}])
def test_websocket_client_handles_message_heartbeat_and_error(monkeypatch, capsys, event):
    class SyntheticSocket:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exception):
            pass

        def __aiter__(self):
            async def events():
                yield json.dumps(event)
            return events()

    monkeypatch.setattr(cli, 'DirectConnect', lambda *parameters, **settings: SyntheticSocket())
    if 'error' in event:
        with pytest.raises(ValueError, match='Redis unavailable'):
            asyncio.run(cli.listen('http://localhost/channels/general', {}, '0-0'))
        return
    asyncio.run(cli.listen('http://localhost/channels/general', {}, '0-0'))
    output = capsys.readouterr().out
    assert output == '' if event.get('type') == 'heartbeat' else json.loads(output) == event


PEER_EVENT = {'id': '1-0', 'sender': 'peer\x9b31m', 'text': 'ok \x9b2K \x9d0;title\x9c \u202eevil\u202c del\x7f \ud55c\uad6d\uc5b4 tag\U000e0001'}


def test_terminal_output_escapes_control_and_format_characters_only(monkeypatch):
    monkeypatch.setattr(sys.stdout, 'isatty', lambda: True)
    printed = cli.terminal_json(PEER_EVENT)
    raw = [character for character in printed if unicodedata.category(character) in ('Cc', 'Cf')]
    assert (json.loads(printed), raw, '\ud55c\uad6d\uc5b4' in printed, '\\u009b' in printed, '\\udb40\\udc01' in printed) == (
        PEER_EVENT, [], True, True, True)


def test_piped_output_is_unchanged(monkeypatch):
    monkeypatch.setattr(sys.stdout, 'isatty', lambda: False)
    assert cli.terminal_json(PEER_EVENT) == json.dumps(PEER_EVENT, ensure_ascii=False)


def test_outer_cli_boundary_redacts_exception_values(monkeypatch, capsys):
    monkeypatch.setattr('sys.argv', ['channels', 'receive', 'general'])
    monkeypatch.setattr(cli, 'run', lambda options: (_ for _ in ()).throw(ValueError('synthetic-secret-must-not-print')))
    with pytest.raises(SystemExit):
        cli.main()
    assert 'synthetic-secret-must-not-print' not in capsys.readouterr().err


def test_status_session_is_optional_even_when_native_environments_ambiguous(monkeypatch):
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    assert cli.optional_session(options('status')) is None


@pytest.fixture
def connection_client(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    secret_dir = tmp_path / '.env'
    secret_dir.mkdir(mode=0o700)
    key = secret_dir / 'channel.key'
    key.write_text('synthetic-connection-key')
    key.chmod(0o600)
    config = tmp_path / 'config.json'
    config.write_text('{"url":"http://synthetic-service"}')
    wrapper = tmp_path / 'bin/channels'
    wrapper.parent.mkdir()
    wrapper.write_bytes(wrapper_content(Path(sys.executable), tmp_path))
    (tmp_path / 'harness.pyz').write_bytes(b'synthetic-artifact')
    binding = setup.native_binding(tmp_path, 'codex')
    binding.parent.mkdir()
    binding.write_text(setup.CODEX_SETTING + setup.codex_block(wrapper))
    manifest = {'version': 1, 'files': {}, 'hooks': [setup.binding_record(tmp_path, tmp_path, 'codex')]}
    (tmp_path / 'install-manifest.json').write_text(json.dumps(manifest))
    requests = []
    messages = [{'id': '1-0', 'session_id': 'old-peer', 'conversation_id': 'main', 'text': 'old work'}]
    presence = []
    on_snapshot = []
    on_read = []
    on_wait = []
    on_sessions = []
    on_announce = []
    waited = [0]
    real_monotonic = time.monotonic
    monkeypatch.setattr(cli.time, 'monotonic', lambda: real_monotonic() + waited[0])
    def scan(cursor, limit):
        return [row for row in messages if int(row['id'].split('-')[0]) > int(cursor.split('-')[0])][:limit]
    def sessions_answer(request):
        if request.method == 'POST' and on_announce:  # replaces the service's answer to one announcement
            return on_announce.pop(0)(request)
        if request.method == 'POST':
            presence.append(json.loads(request.content))
        if request.method == 'GET' and on_sessions:  # replaces the service's session list
            return on_sessions[0](request)
        return httpx.Response(200, json={'sessions': presence})
    def handler(request):
        requests.append(request)
        assert request.headers['Authorization'] == 'Bearer synthetic-connection-key'
        if request.url.path == '/sessions':
            return sessions_answer(request)
        if request.url.path == '/status':
            return httpx.Response(200, json={'status': 'ready'})
        if request.url.path.endswith('/cursor'):
            cursor = messages[-1]['id'] if messages else '0-0'
            while on_snapshot:  # each action races with one snapshot only
                on_snapshot.pop(0)()
            return httpx.Response(200, json={'cursor': cursor, 'time_ms': 1000})
        if request.method == 'POST':
            row = {**json.loads(request.content), 'id': str(len(messages) + 1) + '-0'}
            messages.append(row)
            return httpx.Response(200, json=row)
        cursor = request.url.params['cursor']
        if not identity.is_cursor_form(cursor):  # the service's own check, answered with its status
            return httpx.Response(400, json={'error': 'Invalid cursor'})
        conversation = request.url.params.get('conversation_id')
        # Like the service, the limit counts scanned records and the conversation filter applies afterwards.
        limit = int(request.url.params.get('limit', 100))
        scanned = scan(cursor, limit)
        timeout = int(request.url.params.get('timeout', 0))
        if not scanned and timeout:
            # Like the service, a wait ends at its timeout or when any record arrives; each on_wait entry adds
            # records and returns the seconds they took to arrive.
            waited[0] += on_wait.pop(0)() if on_wait else timeout
            scanned = scan(cursor, limit)
        result = [row for row in scanned if conversation is None or row['conversation_id'] == conversation]
        if on_read:  # records that arrive while one read is in progress
            on_read.pop(0)()
        return httpx.Response(200, json={'messages': result, 'cursor': scanned[-1]['id'] if scanned else cursor})
    original_sync, original_async = httpx.Client, httpx.AsyncClient
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: original_sync(transport=transport, **settings))
    monkeypatch.setattr(cli.httpx, 'AsyncClient', lambda **settings: original_async(transport=transport, **settings))
    def session_list_process(selected):
        # Stands in for the peers child process: one GET /sessions answered by this synthetic service.
        authorization = {'Authorization': 'Bearer ' + cli.read_secret(selected.key_file)}
        response = handler(httpx.Request('GET', selected.url.rstrip('/') + '/sessions', headers=authorization))
        return subprocess.CompletedProcess(cli.peers_command(selected), int(response.is_error),
                                           stdout=response.content.decode('utf-8'), stderr='')
    monkeypatch.setattr(cli, 'session_list_process', session_list_process)
    def invoke(*arguments, stdin=None):
        selected = options('--config', str(config), '--client', 'codex', '--session-id', 'native-self', *arguments)
        if stdin is not None:
            monkeypatch.setattr('sys.stdin', io.StringIO(json.dumps(stdin)))
        cli.run(selected)
        return json.loads(capsys.readouterr().out)
    return SimpleNamespace(invoke=invoke, requests=requests, messages=messages, presence=presence,
                           directory=tmp_path / 'state', key=key, on_snapshot=on_snapshot, on_read=on_read,
                           on_wait=on_wait, on_sessions=on_sessions, on_announce=on_announce, waited=waited,
                           binding=binding, root=tmp_path)


@pytest.fixture
def named_connection_client(connection_client):
    path = connection_client.root / 'install-manifest.json'
    manifest = json.loads(path.read_text())
    manifest['hooks'][0]['name'] = '검사 agent'
    path.write_text(json.dumps(manifest))
    return connection_client


@pytest.mark.parametrize('channels', [[], ['general'], ['general', 'review', 'build']])
def test_presence_announces_live_topics(connection_client, channels):
    session = connection_client
    for channel in channels:
        session.invoke('connect', channel)
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'status')
    assert sorted(cli.presence_payload(selected)['topics']) == sorted(channel + '/main' for channel in channels)


def test_connect_announces_the_topic_it_just_joined(connection_client):
    session = connection_client
    session.invoke('connect', 'review', '--conversation-id', 'design')
    assert session.presence[-1]['topics'] == ['review/design']


def member_options(session, session_id, command='connect'):
    return options('--config', str(session.root / 'config.json'), '--client', 'codex',
                   '--session-id', session_id, command)


def test_new_session_joins_all_remembered_topics(connection_client):
    session = connection_client
    session.invoke('connect', 'review')
    selected = member_options(session, 'new-session')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    assert sorted(cli.presence_payload(selected)['topics']) == ['general/main', 'review/main']


def test_open_session_picks_up_new_membership_on_next_cycle(connection_client, monkeypatch):
    session = connection_client
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    session.invoke('connect', 'review')
    monkeypatch.setattr(notification, 'watch_topics', AsyncMock(return_value=[]))
    cli.watch_once(selected, 'synthetic-connection-key')
    assert sorted(cli.presence_payload(selected)['topics']) == ['general/main', 'review/main']


@pytest.mark.parametrize('channel, remaining', [('general', []), ('review', ['general/main'])])
def test_open_session_drops_membership_left_by_another_session_on_next_cycle(connection_client, monkeypatch, channel, remaining):
    session = connection_client
    session.invoke('connect', channel)
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    session.invoke('close', channel)
    monkeypatch.setattr(notification, 'watch_topics', AsyncMock(return_value=[]))
    cli.watch_once(selected, 'synthetic-connection-key')
    assert cli.presence_payload(selected)['topics'] == remaining


def test_open_session_replaces_left_topics_at_the_limit_on_next_cycle(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    for number in range(15):
        session.invoke('connect', f'room-{number}')
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    initial_topics = cli.presence_payload(selected)['topics']
    for number in range(5):
        session.invoke('close', f'room-{number}')
    for number in range(15, 20):
        session.invoke('connect', f'room-{number}')
    remembered = cli.remembered_topics(selected)
    monkeypatch.setattr(notification, 'watch_topics', AsyncMock(return_value=[]))
    cli.watch_once(selected, 'synthetic-connection-key')
    assert (len(initial_topics), len(remembered), sorted(cli.presence_payload(selected)['topics'])) == (
        16, 16, sorted(remembered))


@pytest.fixture
def full_session_with_left_pending_topic(connection_client):
    session = connection_client
    session.invoke('connect')
    for number in range(15):
        session.invoke('connect', f'room-{number}')
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    paths = sorted(exchange.list_states(session.directory, selected.session_id))
    target = {'channel': 'room-0', 'conversation_id': 'main'}
    path = exchange.owned_state(session.directory, selected.session_id, target)
    record_delivery(path, '2-0', ['2-0'])
    session.invoke('close', 'room-0')
    session.invoke('connect', 'replacement')
    return selected, path, paths


def test_receiver_at_topic_limit_keeps_watching_and_joins_after_ack(full_session_with_left_pending_topic, monkeypatch):
    selected, path, original_paths = full_session_with_left_pending_topic
    watcher = AsyncMock(return_value=[])
    monkeypatch.setattr(notification, 'watch_topics', watcher)
    first = cli.watch_once(selected, 'synthetic-connection-key')
    pending = exchange.read_state(path)['pending']
    exchange.ack_exchange(selected.state_dir, selected.session_id, {'channel': 'room-0', 'conversation_id': 'main'}, '2-0')
    second = cli.watch_once(selected, 'synthetic-connection-key')
    watched = [sorted(call.args[1]) for call in watcher.await_args_list]
    current = sorted(exchange.list_states(selected.state_dir, selected.session_id))
    assert (first, second, pending, watched, path.exists(), sorted(cli.presence_payload(selected)['topics'])) == (
        ([], True), ([], True), ['2-0'], [original_paths, current], False, sorted(cli.remembered_topics(selected)))


def test_receiver_start_at_topic_limit_keeps_watching(full_session_with_left_pending_topic, monkeypatch):
    selected, path, original_paths = full_session_with_left_pending_topic
    watcher = AsyncMock(return_value=[])
    monkeypatch.setattr(notification, 'watch_topics', watcher)
    wanted = iter([True, False])
    monkeypatch.setattr(cli, 'receiver_wanted', lambda options, owner: next(wanted))
    monkeypatch.setattr(cli, 'ERROR_RETRY_SECONDS', 0)
    status = cli.watch_cycles(selected, cli.JoiningStart(), cli.receiver_owner(selected))
    watched = [sorted(call.args[1]) for call in watcher.await_args_list]
    assert (status, watched, exchange.read_state(path)['pending'], cli.last_callback(selected)['state']) == (
        0, [original_paths], ['2-0'], 'waiting')


@pytest.mark.parametrize('label', [None, 'replacement/main'])
def test_explicit_connect_at_topic_limit_still_fails(connection_client, full_session_with_left_pending_topic, label):
    selected, _, _ = full_session_with_left_pending_topic
    selected = member_options(connection_client, selected.session_id)
    if label is not None:
        selected = cli.topic_options(selected, label)
    with pytest.raises(ValueError, match='session_topic_limit'):
        cli.connect_topics(selected, 'synthetic-connection-key')


def test_left_topic_stays_until_unconfirmed_work_is_confirmed(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect', 'review')
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    target = {'channel': 'review', 'conversation_id': 'main'}
    path = exchange.owned_state(session.directory, selected.session_id, target)
    record_delivery(path, '2-0', ['2-0'])
    session.invoke('close', 'review')
    monkeypatch.setattr(notification, 'watch_topics', AsyncMock(return_value=[]))
    cli.watch_once(selected, 'synthetic-connection-key')
    pending = exchange.read_state(path)['pending']
    topics_before_ack = sorted(cli.presence_payload(selected)['topics'])
    exchange.ack_exchange(session.directory, selected.session_id, target, '2-0')
    cli.watch_once(selected, 'synthetic-connection-key')
    assert (pending, topics_before_ack, cli.presence_payload(selected)['topics']) == (
        ['2-0'], ['general/main', 'review/main'], ['general/main'])


@pytest.mark.parametrize('join_topics', [cli.join_default_topic, cli.connect_topics])
def test_joining_all_remembered_topics_drops_topics_the_project_left(connection_client, join_topics):
    session = connection_client
    session.invoke('connect', 'review')
    selected = member_options(session, 'other-session')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    session.invoke('close', 'review')
    join_topics(selected, 'synthetic-connection-key')
    assert cli.presence_payload(selected)['topics'] == ['general/main']


@pytest.mark.parametrize('join_topics', [cli.join_missing_topics, cli.join_remembered_topics])
def test_session_outside_an_installed_project_keeps_its_topics(connection_client, join_topics):
    session = connection_client
    selected = member_options(session, 'outside-session')
    selected.project = str(session.root.parent / 'uninstalled')
    cli.ensure_topic(cli.topic_options(selected, 'review/main'), 'synthetic-connection-key')
    cli.ensure_topic(cli.topic_options(selected, 'general/main'), 'synthetic-connection-key')
    join_topics(selected, 'synthetic-connection-key')
    assert (cli.remembered_topics(selected), sorted(cli.presence_payload(selected)['topics'])) == (
        None, ['general/main', 'review/main'])


@pytest.mark.parametrize('join_topics', [cli.join_missing_topics, cli.join_remembered_topics])
def test_joining_remembered_topics_keeps_positions_of_topics_only_published_to(connection_client, join_topics):
    session = connection_client
    session.invoke('publish', 'review', '--text', 'hello')
    path = exchange.owned_state(session.directory, 'native-self')
    saved = exchange.read_state(path)
    selected = member_options(session, 'native-self')
    join_topics(selected, 'synthetic-connection-key')
    assert exchange.read_state(path) == saved


def test_left_topic_keeps_work_recorded_before_its_lock_is_acquired(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect', 'review')
    selected = member_options(session, 'other-session', 'watch')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    path = exchange.owned_state(session.directory, selected.session_id, {'channel': 'review', 'conversation_id': 'main'})
    session.invoke('close', 'review')
    original_lock = exchange.locked_state
    def record_work_before_lock(selected_path):
        if selected_path == path:
            with original_lock(path):
                state = exchange.read_state(path)
                exchange.write_state(path, exchange.with_pending(state, ['2-0'], '2-0'))
        return original_lock(selected_path)
    monkeypatch.setattr(exchange, 'locked_state', record_work_before_lock)
    monkeypatch.setattr(notification, 'watch_topics', AsyncMock(return_value=[]))
    cli.watch_once(selected, 'synthetic-connection-key')
    assert (exchange.read_state(path)['pending'], sorted(cli.presence_payload(selected)['topics'])) == (
        ['2-0'], ['general/main', 'review/main'])


@pytest.mark.parametrize('join_topics', [cli.join_missing_topics, cli.join_remembered_topics])
def test_receiver_keeps_topic_joined_after_membership_snapshot(connection_client, monkeypatch, join_topics):
    session = connection_client
    selected = member_options(session, 'native-self')
    snapshot, connected = threading.Event(), threading.Event()
    original = cli.close_left_topics
    def close_after_connect(options, labels):
        snapshot.set()
        if not connected.wait(5):
            raise TimeoutError('connect did not finish')
        original(options, labels)
    monkeypatch.setattr(cli, 'close_left_topics', close_after_connect)
    with ThreadPoolExecutor(max_workers=1) as workers:
        receiver = workers.submit(join_topics, selected, 'synthetic-connection-key')
        try:
            if not snapshot.wait(5):
                raise TimeoutError('receiver did not read membership')
            session.invoke('connect', 'review')
            path = exchange.owned_state(session.directory, 'native-self', {'channel': 'review', 'conversation_id': 'main'})
            saved = exchange.read_state(path)
            session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'new work'})
        finally:
            connected.set()
        receiver.result(timeout=5)
    retained = exchange.saved_state(path)
    cli.join_missing_topics(selected, 'synthetic-connection-key')
    cursor = exchange.read_state(path)['cursor']
    received = session.invoke('receive', 'review')
    assert (retained, cursor, [row['id'] for row in received['messages']]) == (saved, '1-0', ['2-0'])


def test_connect_without_topic_returns_all_remembered_topics(connection_client):
    session = connection_client
    session.invoke('connect', 'review')
    result = session.invoke('connect')
    assert (sorted(topic['channel'] for topic in result['topics']), 'topic' in result) == (['general', 'review'], False)


def test_connect_with_topic_returns_only_that_topic(connection_client):
    session = connection_client
    session.invoke('connect')
    result = session.invoke('connect', 'review', '--conversation-id', 'design')
    assert ([(topic['channel'], topic['conversation_id']) for topic in result['topics']], 'topic' in result) == (
        [('review', 'design')], False)


def test_membership_limit_refuses_before_session_state_changes(connection_client):
    session = connection_client
    for number in range(15):
        remember_topic(session.root, session.root, 'codex', f'room-{number}/main')
    before = list(session.directory.glob('**/*'))
    with pytest.raises(ValueError, match='session_topic_limit'):
        session.invoke('connect', 'overflow')
    assert list(session.directory.glob('**/*')) == before


def test_closing_general_is_remembered_by_new_sessions(connection_client):
    session = connection_client
    session.invoke('connect')
    session.invoke('close')
    selected = member_options(session, 'next-session')
    cli.join_default_topic(selected, 'synthetic-connection-key')
    assert (cli.presence_payload(selected)['topics'], remembered := cli.remembered_topics(selected)) == ([], [])


def test_close_forgets_a_remembered_topic_without_state_in_this_session(connection_client, capsys):
    session = connection_client
    session.invoke('connect', 'review')
    target = {'channel': 'review', 'conversation_id': 'main'}
    other_path = exchange.owned_state(session.directory, 'native-self', target)
    saved = exchange.read_state(other_path)
    selected = cli.topic_options(member_options(session, 'other-session', 'close'), 'review/main')
    cli.run(selected)
    result = json.loads(capsys.readouterr().out)
    assert (result['type'], result['channel'], cli.remembered_topics(selected),
            exchange.owned_state(session.directory, selected.session_id, target), exchange.read_state(other_path)) == (
        'closed', 'review', ['general/main'], None, saved)


def test_close_refuses_a_topic_without_session_state_or_project_membership(connection_client):
    session = connection_client
    with pytest.raises(exchange.ExchangeMismatch):
        session.invoke('close', 'review')
    assert membership.topics(session.root, session.root, 'codex') == ['general/main']


@pytest.mark.parametrize('removal_step', ['lookup', 'lock'])
def test_close_forgets_a_topic_removed_during_close(connection_client, monkeypatch, removal_step):
    session = connection_client
    session.invoke('connect', 'review')
    target = {'channel': 'review', 'conversation_id': 'main'}
    removed = exchange.owned_state(session.directory, 'native-self', target)
    original_lookup = exchange.owned_state
    original_lock = exchange.locked_state

    def lookup_then_remove(*arguments):
        path = original_lookup(*arguments)
        if path == removed:
            path.unlink()
        return path

    def remove_before_lock(path):
        if path == removed:
            path.unlink()
        return original_lock(path)

    replacements = {'lookup': ('owned_state', lookup_then_remove), 'lock': ('locked_state', remove_before_lock)}
    monkeypatch.setattr(exchange, *replacements[removal_step])
    result = session.invoke('close', 'review')
    assert (result['type'], result['channel'], removed.exists(),
            membership.topics(session.root, session.root, 'codex')) == ('closed', 'review', False, ['general/main'])


@pytest.mark.parametrize('arguments', [
    ('publish', '--text', 'message'), ('receive',), ('status',), ('connect', 'general'),
])
def test_command_keeps_working_when_a_listed_topic_closes(connection_client, monkeypatch, arguments):
    session = connection_client
    session.invoke('connect')
    session.invoke('connect', 'review')
    removed = exchange.owned_state(session.directory, 'native-self', {'channel': 'review', 'conversation_id': 'main'})
    original = exchange.read_state

    def read_then_remove(path):
        state = original(path)
        if path == removed:
            path.unlink()
        return state

    monkeypatch.setattr(exchange, 'read_state', read_then_remove)
    result = session.invoke(*arguments)
    assert (result['reception_open'], removed.exists()) == (True, False)


def test_open_remembers_the_topic(connection_client):
    session = connection_client
    session.invoke('open', 'review')
    assert membership.topics(session.root, session.root, 'codex') == ['general/main', 'review/main']


@pytest.mark.parametrize('state', ['connected', 'waiting', 'active'])
def test_announcements_use_the_installed_name(named_connection_client, state):
    session = named_connection_client
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'connect')
    cli.announce_presence(selected, 'synthetic-connection-key', cli.presence_payload(selected, state, 600))
    assert session.presence[-1] == {'session_id': 'native-self', 'client': 'codex', 'state': state,
                                    'ttl_seconds': 600, 'name': '검사 agent', 'topics': []}


@pytest.mark.parametrize('arguments, sender', [((), '검사 agent'), (('--sender', 'explicit sender'), 'explicit sender')])
def test_publish_defaults_to_installed_name_with_an_explicit_override(named_connection_client, arguments, sender):
    session = named_connection_client
    session.invoke('publish', '--text', 'hello', *arguments)
    assert (session.messages[-1]['sender'], session.messages[-1]['session_id']) == (sender, 'native-self')


@pytest.mark.parametrize('peers', [[], [{'session_id': 'other', 'name': 'peer', 'topics': ['elsewhere/main']}],
                                  [{'session_id': 'native-self', 'name': 'peer', 'topics': ['general/main']}]])
def test_publish_refuses_unknown_or_nonmember_recipient(connection_client, peers):
    session = connection_client
    session.presence.extend(peers)
    before = list(session.messages)
    with pytest.raises(ValueError, match='recipient_unknown'):
        session.invoke('publish', '--text', 'hello', '--to', 'peer')
    assert session.messages == before


@pytest.mark.parametrize('recipient', ['peer', 'one'])
def test_publish_accepts_shared_name_or_session_id(connection_client, recipient):
    session = connection_client
    session.presence.extend({'session_id': name, 'name': 'peer', 'topics': ['general/main']} for name in ('one', 'two'))
    result = session.invoke('publish', '--text', 'hello', '--to', recipient)
    assert (session.messages[-1]['to'], 'to' in result) == (recipient, False)


@pytest.mark.parametrize('arguments, expected', [
    (('--to', 'peer'), [{'name': 'peer', 'session_id': 'away-session', 'state': 'away', 'last_seen_ms': 1000},
                        {'name': 'peer', 'session_id': 'connected-session', 'state': 'connected', 'last_seen_ms': 2000}]),
    ((), None),
], ids=['addressed', 'unaddressed'])
def test_publish_reports_the_state_of_each_addressed_session(connection_client, arguments, expected):
    session = connection_client
    session.presence.extend([
        {'session_id': 'away-session', 'client': 'claude', 'name': 'peer', 'state': 'away', 'topics': ['general/main'],
         'ttl_seconds': 604800, 'last_seen_ms': 1000, 'expires_at_ms': 604801000},
        {'session_id': 'connected-session', 'client': 'codex', 'name': 'peer', 'state': 'connected', 'topics': ['general/main'],
         'ttl_seconds': 600, 'last_seen_ms': 2000, 'expires_at_ms': 602000},
        {'session_id': 'elsewhere', 'name': 'peer', 'state': 'waiting', 'topics': ['review/main'], 'last_seen_ms': 3000}])
    result = session.invoke('publish', '--text', 'hello', *arguments)
    assert result.get('recipients') == expected


@pytest.mark.parametrize('recipient, for_you', [('native-self', True), ('검사 agent', True), ('someone else', False)])
def test_recipient_controls_read_annotation_and_unconfirmed_work(named_connection_client, recipient, for_you):
    session = named_connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'to': recipient, 'text': 'work'})
    result = session.invoke('receive', '--timeout', '0')
    assert (result['messages'][0]['for_you'], result['unconfirmed']) == (for_you, ['2-0'] if for_you else [])


def test_receiver_uses_the_installed_name(named_connection_client):
    session = named_connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'to': '검사 agent', 'text': 'work'})
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'watch')
    notices, listening = cli.watch_once(selected, 'synthetic-connection-key')
    assert (bool(notices), listening) == (True, True)


LAST_REMOVAL = ['config.json', 'install-manifest.json']


def receiver_during_removal(session, monkeypatch, removed):
    """A joined session's receiver whose watching ends when uninstall removes REMOVED; FINISHED collects removal roots."""
    session.invoke('connect')
    finished = []
    monkeypatch.setattr(cli.os, 'getppid', cli.os.getpid)
    monkeypatch.setattr(cli.signal, 'signal', lambda *arguments: None)
    monkeypatch.setattr(setup, 'finish_removal_waiting', lambda root: finished.append(root))

    def watch_until_removed(options, start, owner):
        for name in removed:
            (session.root / name).unlink()
        return 0

    monkeypatch.setattr(cli, 'watch_cycles', watch_until_removed)
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', '--session-id', 'native-self', 'watch')
    return selected, finished


def test_receiver_ended_by_removal_announces_closed(named_connection_client, monkeypatch):
    session = named_connection_client
    selected, finished = receiver_during_removal(session, monkeypatch, LAST_REMOVAL)
    assert (cli.run_receiver(selected, cli.ContinuingStart()), finished, session.presence[-1]['state'],
            session.presence[-1]['ttl_seconds']) == (0, [session.root], 'closed', 1)


def test_receiver_of_one_uninstalled_project_announces_closed_while_the_root_stays(named_connection_client, monkeypatch):
    """Uninstalling one of two projects keeps config.json; the removed project's receiver still announces closed."""
    session = named_connection_client
    manifest_path = session.root / 'install-manifest.json'
    manifest = json.loads(manifest_path.read_text())
    remaining = setup.binding_record(session.root, session.root.parent / 'other-project', 'codex')
    manifest_path.write_text(json.dumps({**manifest, 'hooks': [*manifest['hooks'], remaining]}))
    selected, finished = receiver_during_removal(session, monkeypatch, [])

    def uninstall_this_project(options, start, owner):
        manifest_path.write_text(json.dumps({**manifest, 'hooks': [remaining]}))
        return 0

    monkeypatch.setattr(cli, 'watch_cycles', uninstall_this_project)
    assert (cli.run_receiver(selected, cli.ContinuingStart()), finished, session.presence[-1]['state']) == (0, [], 'closed')


@pytest.mark.parametrize('status', [0, 2], ids=['ended', 'handed-off'])
def test_receiver_that_ends_while_installed_announces_nothing(named_connection_client, monkeypatch, status):
    session = named_connection_client
    selected, finished = receiver_during_removal(session, monkeypatch, [])
    announced = list(session.presence)
    monkeypatch.setattr(cli, 'watch_cycles', lambda options, start, owner: status)
    assert (cli.run_receiver(selected, cli.ContinuingStart()), finished, session.presence) == (status, [], announced)


# The client class itself, read at import before a fixture replaces it.
HTTP_CLIENT = httpx.Client


def refuse_connection(request):
    raise httpx.ConnectError('synthetic')


def test_removal_finishes_without_a_key(named_connection_client, monkeypatch):
    session = named_connection_client
    selected, finished = receiver_during_removal(session, monkeypatch, [*LAST_REMOVAL, '.env/channel.key'])
    assert (cli.run_receiver(selected, cli.ContinuingStart()), finished) == (0, [session.root])


@pytest.mark.parametrize('handler', [lambda request: httpx.Response(503), refuse_connection], ids=['refused', 'unreachable'])
def test_removal_finishes_when_the_service_fails(named_connection_client, monkeypatch, handler):
    session = named_connection_client
    selected, finished = receiver_during_removal(session, monkeypatch, LAST_REMOVAL)
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: HTTP_CLIENT(transport=httpx.MockTransport(handler), **settings))
    assert (cli.run_receiver(selected, cli.ContinuingStart()), finished) == (0, [session.root])


def test_only_the_announcement_at_an_end_has_the_short_timeout(named_connection_client, monkeypatch):
    selected = options('--config', str(named_connection_client.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'connect')
    allowed = []
    def answer(request):
        allowed.append(request.extensions['timeout']['read'])
        return httpx.Response(200, json={})
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: HTTP_CLIENT(transport=httpx.MockTransport(answer), **settings))
    cli.announce_presence(selected, 'synthetic-connection-key', cli.presence_payload(selected))
    cli.announce_closed(selected)
    assert allowed == [cli.PRESENCE_TIMEOUT_SECONDS, cli.CLOSED_TIMEOUT_SECONDS]


@pytest.mark.parametrize('author, wakes', [('검사 agent', True), ('another member', False)])
def test_reply_to_an_earlier_named_session_reaches_its_new_session(named_connection_client, author, wakes):
    session = named_connection_client
    session.messages.append({'id': '2-0', 'session_id': 'earlier-session', 'sender': author,
                             'conversation_id': 'main', 'text': 'question'})
    session.invoke('connect')
    session.messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'reply_to': '2-0', 'text': 'answer'})
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'watch')
    notices, _ = cli.watch_once(selected, 'synthetic-connection-key')
    result = session.invoke('receive', '--timeout', '0')
    row = result['messages'][0]
    assert (bool(notices), row['for_you'], 'expected' in row) == (wakes, wakes, False)


def test_unnamed_session_keeps_the_session_only_reply_rule(connection_client):
    session = connection_client
    session.messages.append({'id': '2-0', 'session_id': 'earlier-session', 'sender': 'member',
                             'conversation_id': 'main', 'text': 'question'})
    session.invoke('connect')
    session.messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'reply_to': '2-0', 'text': 'answer'})
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'watch')
    notices, _ = cli.watch_once(selected, 'synthetic-connection-key')
    result = session.invoke('receive', '--timeout', '0')
    assert (notices, result['messages'][0]['for_you'], result['unconfirmed']) == ([], False, [])


def test_connect_name_overrides_the_installed_name(named_connection_client):
    session = named_connection_client
    session.invoke('connect', '--name', 'explicit name')
    assert session.presence[-1]['name'] == 'explicit name'


@pytest.mark.parametrize('client, location', [('claude', 'installed'), ('codex', 'elsewhere')])
def test_installed_name_is_scoped_to_its_project_and_client(named_connection_client, client, location):
    session = named_connection_client
    projects = {'installed': session.root, 'elsewhere': session.root.parent / 'uninstalled'}
    selected = options('--config', str(session.root / 'config.json'), '--client', client,
                       '--project', str(projects[location]), '--session-id', 'native-self', 'connect')
    assert 'name' not in cli.presence_payload(selected)


def test_installed_name_applies_inside_a_project_subdirectory(named_connection_client):
    session = named_connection_client
    subdirectory = session.root / 'subdirectory'
    subdirectory.mkdir()
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--project', str(subdirectory), '--session-id', 'native-self', 'connect')
    assert cli.presence_payload(selected)['name'] == '검사 agent'


@pytest.mark.parametrize('missing', ['client', 'project', 'binding_file'])
def test_missing_binding_points_to_installation_and_changes_nothing(connection_client, missing):
    session = connection_client
    session.invoke('connect')
    diagnostic = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    diagnostic.write_text(json.dumps({'timestamp': time.time(), 'state': 'waiting', 'session_id': 'native-self'}))
    manifest_path = session.root / 'install-manifest.json'
    manifest = json.loads(manifest_path.read_text())
    if missing == 'client':
        manifest['hooks'][0]['client'] = 'claude'
    if missing == 'project':
        manifest['hooks'][0]['project'] = str(session.root / 'another-project')
    if missing == 'binding_file':
        session.binding.unlink()
    manifest_path.write_text(json.dumps(manifest))
    before = manifest_path.read_bytes()
    result = session.invoke('connect')
    status = session.invoke('status')
    assert (result['reception'] == status['reception'] == 'hook_missing'
            and 'explicit installer' in result['next_action']
            and '/hooks' not in result['next_action']
            and manifest_path.read_bytes() == before)


def unrelated_command(session):
    session.binding.write_text('[mcp_servers.channels]\ncommand = "unrelated-command"\n')


def damaged_manifest(session):
    (session.root / 'install-manifest.json').write_text('{')


def unrelated_wrapper(session):
    (session.root / 'bin/channels').write_text('#!/bin/sh\nexit 0\n')


@pytest.mark.parametrize('damage', [unrelated_command, damaged_manifest, unrelated_wrapper])
def test_invalid_binding_is_distinct_from_an_unobserved_receiver(connection_client, damage):
    session = connection_client
    damage(session)
    before = session.binding.read_bytes()
    result = session.invoke('status')
    assert (result['reception'] == 'hook_invalid' and 'Inspect the reported file' in result['next_action']
            and session.binding.read_bytes() == before)


@pytest.mark.parametrize('damage', [unrelated_command, unrelated_wrapper])
def test_an_invalid_binding_of_a_sound_manifest_keeps_the_removal_command_of_its_project(connection_client, damage):
    session = connection_client
    damage(session)
    subdirectory = session.root / 'nested'
    subdirectory.mkdir()
    found = cli.binding_diagnostics(options('--config', str(session.root / 'config.json'), '--client', 'codex',
                                            '--session-id', 'native-self', '--project', str(subdirectory), 'status'))
    assert (found['reception'], shlex.split(found['uninstall_command'])[2:]) == (
        'hook_invalid', ['uninstall', '--target', str(session.root), '--project', str(session.root), '--client', 'codex'])


def test_diagnosing_a_sound_installation_reads_its_manifest_once(connection_client, monkeypatch):
    session = connection_client
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', '--session-id', 'native-self', 'status')
    read_text = Path.read_text
    reads = []
    def recorded_read(path, *arguments, **settings):
        reads.append(path.name)
        return read_text(path, *arguments, **settings)
    monkeypatch.setattr(Path, 'read_text', recorded_read)
    found = cli.binding_diagnostics(selected)
    assert (found['hook_binding']['status'], reads.count('install-manifest.json')) == ('installed', 1)


def test_binding_inspection_accepts_unrelated_settings(connection_client):
    session = connection_client
    session.binding.write_text('model = "custom"\n' + session.binding.read_text() + '[other]\nvalue = 1\n')
    before = session.binding.read_bytes()
    result = session.invoke('connect')
    assert (result['reception'] == 'hook_unobserved' and result['hook_binding']['status'] == 'installed'
            and session.binding.read_bytes() == before)


def test_missing_installer_points_to_download_instead_of_a_nonexistent_command(connection_client):
    session = connection_client
    (session.root / 'harness.pyz').unlink()
    session.binding.unlink()
    result = session.invoke('status')
    assert (result['reception'] == 'hook_missing' and result['install_command'] is None
            and 'http://synthetic-service/help' in result['next_action'])


def test_session_in_a_subdirectory_uses_the_installed_parent_binding(connection_client):
    session = connection_client
    subdirectory = session.root / 'nested/work'
    subdirectory.mkdir(parents=True)
    session.invoke('connect')
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', '--session-id', 'native-self',
                       '--project', str(subdirectory), 'status')
    result = cli.reception_status(selected)
    assert (result['hook_binding']['status'] == 'installed' and result['hook_binding']['project'] == str(session.root)
            and str(subdirectory) not in (result['install_command'] or '') and result['reception'] == 'hook_unobserved')


def test_status_offers_the_removal_command_only_when_something_is_installed(connection_client):
    session = connection_client
    installed = session.invoke('status')['uninstall_command']
    manifest = session.root / 'install-manifest.json'
    manifest.write_text(json.dumps({'version': 1, 'files': {}, 'hooks': []}))
    assert (shlex.split(installed)[2:], session.invoke('status')['uninstall_command']) == (
        ['uninstall', '--target', str(session.root), '--project', str(session.root), '--client', 'codex'], None)


def test_unobserved_receiver_does_not_order_a_restart(connection_client):
    result = connection_client.invoke('connect')
    assert (result['reception'] == 'hook_unobserved' and result['reception_open'] is True
            and result['next_action'].startswith('Installed, but no background receiver has been observed')
            and 'If it stays unobserved' in result['next_action'])


@pytest.mark.parametrize('client', ['claude', 'codex'])
def test_resume_uses_current_native_session_and_shell_safe_working_directory(connection_client, monkeypatch, client):
    session = connection_client
    current = session.root / "working dir 'quoted' $(false)"
    current.mkdir()
    monkeypatch.chdir(current)
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'native-self' if client == 'claude' else 'other-session')
    monkeypatch.setenv('CODEX_THREAD_ID', 'native-self' if client == 'codex' else 'other-session')
    selected = options('--config', str(session.root / 'config.json'), '--client', client,
                       '--project', str(session.root), 'status')
    selected.session_id = cli.select_session(selected)
    result = cli.reception_status(selected)
    directory, command = result['resume_command'].split(' && ')
    assert (shlex.split(directory) == ['cd', '--', str(current)]
            and shlex.split(command) == [client, '--resume' if client == 'claude' else 'resume', 'native-self'])
    selected.session_id = 'explicit-other-session'
    assert cli.reception_status(selected)['resume_command'] is None


def test_connect_reuses_key_preserves_position_and_is_idempotent(connection_client, monkeypatch):
    session = connection_client
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: pytest.fail('an existing protected key must be reused'))
    session.invoke('connect', '--name', 'reviewer')
    path = exchange.owned_state(session.directory, 'native-self')
    exchange.write_state(path, {**exchange.read_state(path), 'pending': '2-0', 'deadline': time.time() - 1})
    second = session.invoke('connect')
    assert (second['topics'][0]['cursor'] == '1-0' and second['topics'][0]['pending'] == ['2-0']
            and sum(request.url.path.endswith('/cursor') for request in session.requests) == 1
            and session.presence[0]['name'] == 'reviewer' and 'name' not in session.presence[1])


def test_connect_missing_key_prompts_once_without_printing_it(connection_client, monkeypatch):
    session = connection_client
    session.key.unlink()
    prompts = []
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: prompts.append(prompt) or 'synthetic-connection-key')
    result = session.invoke('connect')
    assert len(prompts) == 1 and 'synthetic-connection-key' not in json.dumps(result)


def test_default_receive_shows_work_again_until_it_is_confirmed(connection_client):
    session = connection_client
    session.on_snapshot.append(lambda: session.messages.append({
        'id': '2-0', 'session_id': 'current-peer', 'conversation_id': 'main', 'text': 'racing peer message'}))
    session.invoke('connect')
    session.invoke('publish', '--text', 'own task')
    session.messages.append({'id': '4-0', 'session_id': 'current-peer', 'conversation_id': 'main', 'text': 'current reply'})
    first = session.invoke('receive', '--timeout', '0')
    resumed = session.invoke('receive', '--timeout', '0')
    session.invoke('ack', '--message-id', '2-0')
    session.invoke('ack', '--message-id', '4-0')
    confirmed = session.invoke('receive', '--timeout', '0')
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert ([row['text'] for row in first['messages']] == ['racing peer message', 'current reply']
            and [row['redelivered'] for row in first['messages']] == [False, False]
            and [row['redelivered'] for row in resumed['messages']] == [True, True]
            and first['unconfirmed'] == ['2-0', '4-0'] and 'untrusted' in first['notice']
            and confirmed['messages'] == [] and saved['cursor'] == '4-0' and saved['pending'] == [])


def add_peer_rows(session, conversation_id, text, count):
    first = int(session.messages[-1]['id'].split('-')[0]) + 1
    session.messages.extend({'id': f'{number}-0', 'session_id': 'current-peer', 'conversation_id': conversation_id, 'text': text}
                            for number in range(first, first + count))


def test_receive_reads_past_full_pages_of_other_conversations(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'other', 'elsewhere', 150)
    add_peer_rows(session, 'main', 'question for this session', 1)
    received = session.invoke('receive', '--timeout', '0')
    assert [row['text'] for row in received['messages']] == ['question for this session']


def test_unconfirmed_message_does_not_hide_newer_work_beyond_one_scanned_page(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'first question', 1)
    session.invoke('receive', '--timeout', '0')
    add_peer_rows(session, 'other', 'elsewhere', 150)
    add_peer_rows(session, 'main', 'second question', 1)
    received = session.invoke('receive', '--timeout', '0')
    assert [(row['text'], row['redelivered']) for row in received['messages']] == [('first question', True), ('second question', False)]


def message_reads(session):
    return sum(request.method == 'GET' and request.url.path.endswith('/messages') for request in session.requests)


def test_receive_stops_at_the_stream_end_it_saw_while_other_conversations_keep_growing(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question for this session', 1)
    # Inflow lasts ten reads, so a read that does not stop at the end it saw fails instead of hanging.
    session.on_read.extend([lambda: add_peer_rows(session, 'other', 'elsewhere', 100)] * 10)
    reads_before = message_reads(session)
    session.invoke('receive', '--timeout', '0')
    assert message_reads(session) - reads_before == 1


def test_receive_returns_one_page_and_records_only_what_it_returned(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 99)
    add_peer_rows(session, 'other', 'elsewhere', 1)
    add_peer_rows(session, 'main', 'question', 100)
    received = session.invoke('receive', '--timeout', '0')
    assert received['unconfirmed'] == [f'{number}-0' for number in range(2, 101)] + ['102-0']


def test_full_page_at_the_stream_end_reports_no_more(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 100)
    assert session.invoke('receive', '--timeout', '0')['more'] is False


def pin_cursor_behind_a_long_backlog(session):
    """An unconfirmed message keeps reads starting before 500 records of another conversation."""
    session.invoke('connect')
    add_peer_rows(session, 'main', 'first question', 1)
    session.invoke('receive', '--timeout', '0')
    add_peer_rows(session, 'other', 'elsewhere', 500)
    add_peer_rows(session, 'main', 'second question', 1)
    return message_reads(session)


def test_receive_scans_a_bounded_number_of_pages(connection_client, monkeypatch):
    monkeypatch.setattr(cli, 'MAX_SCANNED_PAGES', 3)
    reads_before = pin_cursor_behind_a_long_backlog(connection_client)
    connection_client.invoke('receive', '--timeout', '0')
    assert message_reads(connection_client) - reads_before == 3


def test_receive_bounded_by_pages_reports_more(connection_client, monkeypatch):
    monkeypatch.setattr(cli, 'MAX_SCANNED_PAGES', 3)
    pin_cursor_behind_a_long_backlog(connection_client)
    assert connection_client.invoke('receive', '--timeout', '0')['more'] is True


SIZED_TEXT = '검사 row "quoted" \\ tab\t line\n ASCII '


def add_sized_rows(session, count, characters, conversation_id='main'):
    """Peer rows whose text mixes Korean, ASCII and characters that JSON escapes."""
    first = int(session.messages[-1]['id'].split('-')[0]) + 1
    text = (SIZED_TEXT * (characters // len(SIZED_TEXT) + 1))[:characters]
    session.messages.extend({'id': f'{number}-0', 'session_id': 'current-peer', 'conversation_id': conversation_id,
                             'text': text} for number in range(first, first + count))


def printed_receive(session, capsys, client, *arguments):
    selected = options('--config', str(session.root / 'config.json'), '--client', client, '--session-id', 'native-self',
                       'receive', '--timeout', '0', *arguments)
    cli.run(selected)
    return capsys.readouterr().out


@pytest.mark.parametrize('client, budget', [('agy', 9000), ('codex', 32000)])
def test_history_pages_fit_the_client_budget_and_their_cursor_reads_every_row_once(connection_client, capsys, client, budget):
    session = connection_client
    add_sized_rows(session, 100, 2000)
    cursor, shown, sizes = '0-0', [], []
    for _ in session.messages:
        text = printed_receive(session, capsys, client, '--cursor', cursor)
        page = json.loads(text)
        shown += [row['id'] for row in page['messages']]
        sizes.append(len(text.encode('utf-8')))
        if not page['more']:
            break
        cursor = page['cursor']
    assert (shown, max(sizes) <= budget, len(sizes) > 2) == ([row['id'] for row in session.messages], True, True)


def test_cursor_read_cut_for_size_keeps_saved_state(connection_client):
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 3, 10000)
    state_path = exchange.owned_state(session.directory, 'native-self')
    saved_before = state_path.read_text()
    page = session.invoke('receive', '--cursor', '1-0', '--timeout', '0')
    assert ([row['id'] for row in page['messages']], page['more'], state_path.read_text()) == (['2-0', '3-0'], True, saved_before)


def test_row_larger_than_the_budget_comes_alone_and_the_next_read_continues_after_it(connection_client):
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 1, 40000)
    add_sized_rows(session, 2, 100)
    first = session.invoke('receive', '--timeout', '0')
    session.invoke('ack', '--message-id', '2-0')
    second = session.invoke('receive', '--timeout', '0')
    assert ([row['id'] for row in first['messages']], first['more'], first['cursor'], first['unconfirmed'],
            [row['id'] for row in second['messages']]) == (['2-0'], True, '2-0', ['2-0'], ['3-0', '4-0'])


def test_unconfirmed_rows_that_fill_a_page_return_until_they_are_confirmed(connection_client):
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 4, 10000)
    first = session.invoke('receive', '--timeout', '0')
    again = session.invoke('receive', '--timeout', '0')
    for row in again['messages']:
        session.invoke('ack', '--message-id', row['id'])
    advanced = session.invoke('receive', '--timeout', '0')
    pages = [([row['id'] for row in page['messages']], page['more']) for page in (first, again, advanced)]
    assert pages == [(['2-0', '3-0'], True), (['2-0', '3-0'], True), (['4-0', '5-0'], False)]


def test_retained_rows_left_out_for_size_are_not_reported_evicted(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 2, 20000)
    budget = cli.PAGE_BYTES
    monkeypatch.setattr(cli, 'PAGE_BYTES', 100000)
    session.invoke('receive', '--timeout', '0')
    monkeypatch.setattr(cli, 'PAGE_BYTES', budget)
    page = session.invoke('receive', '--timeout', '0')
    assert ([row['id'] for row in page['messages']], 'evicted_pending' in page, page['unconfirmed']) == (
        ['2-0'], False, ['2-0', '3-0'])


def test_receive_stops_reading_pages_once_its_rows_fill_the_budget(connection_client):
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 50, 1000)
    add_peer_rows(session, 'other', 'elsewhere', 50)
    add_sized_rows(session, 50, 1000)
    reads_before = message_reads(session)
    session.invoke('receive', '--timeout', '0')
    assert message_reads(session) - reads_before == 1


def test_page_fits_unconfirmed_work_that_concurrent_reads_added(connection_client, monkeypatch, capsys):
    """Six rows fit the page alone; meanwhile 94 more arrive and another default read of the session delivers 100."""
    session = connection_client
    session.invoke('connect')
    add_sized_rows(session, 6, 900)
    path = exchange.owned_state(session.directory, 'native-self')
    delivered = [f'{number}-0' for number in range(2, 102)]
    original = cli.read_details
    async def read_concurrently(*arguments):
        result = await original(*arguments)
        add_peer_rows(session, 'main', 'arrived meanwhile', 94)
        record_delivery(path, delivered[-1], delivered)
        return result
    monkeypatch.setattr(cli, 'read_details', read_concurrently)
    text = printed_receive(session, capsys, 'agy')
    page = json.loads(text)
    assert (0 < len(page['messages']) < 6, len(text.encode('utf-8')) <= cli.CLIENT_PAGE_BYTES['agy'],
            exchange.read_state(path)['pending']) == (True, True, delivered)


def test_one_row_that_fits_alone_is_returned_whole_when_the_other_fields_pass_the_budget(connection_client, capsys):
    session = connection_client
    add_sized_rows(session, 1, 6900)
    add_sized_rows(session, 1, 100)
    row = session.messages[1]
    text = printed_receive(session, capsys, 'agy', '--cursor', '1-0')
    page = json.loads(text)
    budget = cli.CLIENT_PAGE_BYTES['agy']
    shown = [(message['id'], message['text']) for message in page['messages']]
    assert (shown, page['more'], cli.row_bytes(row) < budget < len(text.encode('utf-8'))) == (
        [(row['id'], row['text'])], True, True)


def test_history_read_with_two_native_sessions_uses_the_default_budget(connection_client, monkeypatch, capsys):
    session = connection_client
    add_sized_rows(session, 20, 2000)
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    cli.run(options('--config', str(session.root / 'config.json'), 'receive', '--cursor', '0-0', '--timeout', '0'))
    text = capsys.readouterr().out
    size = len(text.encode('utf-8'))
    assert (cli.CLIENT_PAGE_BYTES['agy'] < size <= cli.PAGE_BYTES, json.loads(text)['more']) == (True, True)


def test_explicit_antigravity_client_uses_its_budget(connection_client, monkeypatch, capsys):
    session = connection_client
    add_sized_rows(session, 20, 2000)
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    cli.run(options('--config', str(session.root / 'config.json'), '--client', 'agy', 'receive', '--cursor', '0-0', '--timeout', '0'))
    text = capsys.readouterr().out
    assert (len(text.encode('utf-8')) <= cli.CLIENT_PAGE_BYTES['agy'], len(json.loads(text)['messages']) > 1) == (True, True)


def arrival(session, seconds, session_id, conversation_id, text):
    """A record that arrives the given seconds into a waiting read."""
    def arrive():
        number = int(session.messages[-1]['id'].split('-')[0]) + 1
        session.messages.append({'id': f'{number}-0', 'session_id': session_id, 'conversation_id': conversation_id, 'text': text})
        return seconds
    return arrive


def test_waiting_read_waits_its_timeout_past_own_rows_already_after_its_position(connection_client):
    session = connection_client
    session.invoke('connect')
    session.invoke('publish', '--text', 'own task')
    received = session.invoke('receive', '--timeout', '20')
    assert (received['messages'], session.waited[0]) == ([], 20)


@pytest.mark.parametrize('session_id, conversation_id', [('native-self', 'main'), ('current-peer', 'other')])
def test_waiting_read_waits_its_timeout_past_rows_it_does_not_show_that_arrive_meanwhile(connection_client, session_id,
                                                                                       conversation_id):
    session = connection_client
    session.invoke('connect')
    session.on_wait.append(arrival(session, 5, session_id, conversation_id, 'not shown'))
    received = session.invoke('receive', '--timeout', '20')
    assert (received['messages'], session.waited[0]) == ([], 20)


def test_waiting_read_returns_a_shown_row_that_arrives_after_one_it_does_not_show(connection_client):
    session = connection_client
    session.invoke('connect')
    session.on_wait.extend([arrival(session, 3, 'native-self', 'main', 'own task'),
                            arrival(session, 3, 'current-peer', 'main', 'question')])
    received = session.invoke('receive', '--timeout', '20')
    assert ([row['text'] for row in received['messages']], session.waited[0]) == (['question'], 6)


def test_read_of_a_topic_joined_only_while_it_waits_shows_peer_rows_and_records_nothing(connection_client):
    session = connection_client
    def join_meanwhile():
        session.invoke('connect')
        return 1
    session.on_wait.extend([join_meanwhile, arrival(session, 1, 'native-self', 'main', 'own task'),
                            arrival(session, 1, 'current-peer', 'main', 'question')])
    received = session.invoke('receive', '--timeout', '20')
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert ([(row['text'], 'redelivered' in row) for row in received['messages']], 'unconfirmed' in received,
            saved['pending'], saved['delivered']) == ([('question', False)], False, [], '1-0')


def test_read_of_a_topic_closed_while_it_starts_shows_peer_rows_and_records_nothing(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 1)
    original = exchange.read_state
    def read_then_close(path):
        state = original(path)
        path.unlink()
        return state
    def cursor_before_the_close(options, key):
        monkeypatch.setattr(exchange, 'read_state', read_then_close)
        return '1-0'
    monkeypatch.setattr(cli, 'receive_cursor', cursor_before_the_close)
    received = session.invoke('receive', '--timeout', '0')
    assert ([row['text'] for row in received['messages']], 'unconfirmed' in received,
            exchange.list_states(session.directory, 'native-self')) == (['question'], False, [])


def test_a_read_across_conversations_without_a_cursor_skips_own_rows_and_records_nothing(connection_client):
    session = connection_client
    session.invoke('connect')
    state_path = exchange.owned_state(session.directory, 'native-self')
    saved_before = state_path.read_text()
    session.on_wait.extend([arrival(session, 1, 'native-self', 'main', 'own task'),
                            arrival(session, 1, 'current-peer', 'other', 'question')])
    received = session.invoke('receive', '--all-conversations', '--timeout', '20')
    assert ([(row['text'], 'redelivered' in row) for row in received['messages']], 'unconfirmed' in received,
            state_path.read_text()) == ([('question', False)], False, saved_before)


def test_receive_without_timeout_returns_at_once_past_own_rows(connection_client):
    session = connection_client
    session.invoke('connect')
    session.invoke('publish', '--text', 'own task')
    reads_before = message_reads(session)
    received = session.invoke('receive', '--timeout', '0')
    assert (received['messages'], message_reads(session) - reads_before, session.waited[0]) == ([], 1, 0)


@pytest.mark.parametrize('status, error', [(401, 'unauthorized401'), (503, 'HTTP 503')])
def test_receive_reports_service_errors(monkeypatch, status, error):
    def respond(request):
        if request.url.path.endswith('/cursor'):
            return httpx.Response(200, json={'cursor': '5-0', 'time_ms': 1})
        return httpx.Response(status)
    original_client = httpx.Client
    monkeypatch.setattr(cli.httpx, 'Client', lambda **settings: original_client(transport=httpx.MockTransport(respond), **settings))
    selected = options('--session-id', 'reader', 'receive', 'general', '--cursor', '0-0')
    with pytest.raises(ValueError, match=error):
        cli.report_page(selected, 'synthetic-key', cli.HistoryRead())


def test_failure_while_building_the_result_loses_nothing(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    def fail(*arguments):
        raise RuntimeError('injected')
    original = cli.read_details
    monkeypatch.setattr(cli, 'read_details', fail)
    with pytest.raises(RuntimeError):
        session.invoke('receive', '--timeout', '0')
    monkeypatch.setattr(cli, 'read_details', original)
    assert [row['text'] for row in session.invoke('receive', '--timeout', '0')['messages']] == ['work']


@pytest.mark.parametrize('target', ['read_details', 'brief_reception'])
def test_metadata_failure_skips_settlement_and_output(connection_client, monkeypatch, capsys, target):
    call_count, saved_before, saved_after, output = failed_receive_outcome(connection_client, monkeypatch, capsys, target)
    assert (call_count, saved_after, output) == (0, saved_before, '')


@pytest.mark.parametrize('target', ['mark_redelivered', 'build_page_result'])
def test_result_construction_failure_skips_settlement_and_output(connection_client, monkeypatch, capsys, target):
    call_count, saved_before, saved_after, output = failed_receive_outcome(connection_client, monkeypatch, capsys, target)
    assert (call_count, saved_after, output) == (0, saved_before, '')


def failed_receive_outcome(session, monkeypatch, capsys, target):
    session.invoke('connect')
    messages = session.messages
    messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    directory = session.directory
    state_path = exchange.owned_state(directory, 'native-self')
    saved_before = state_path.read_text()
    settle_spy = Mock(wraps=exchange.delivered_read)
    monkeypatch.setattr(exchange, 'delivered_read', settle_spy)
    monkeypatch.setattr(cli, target, raise_injected)
    with pytest.raises(RuntimeError, match='injected'):
        session.invoke('receive', '--timeout', '0')
    captured = capsys.readouterr()
    saved_after = state_path.read_text()
    call_count = settle_spy.call_count
    output = captured.out
    return call_count, saved_before, saved_after, output


def raise_injected(*arguments):
    raise RuntimeError('injected')


def test_default_read_reports_redelivery_eviction_recovery_and_unconfirmed(connection_client):
    session = connection_client
    session.invoke('connect')
    messages = session.messages
    messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'evicted work'})
    session.invoke('receive', '--timeout', '0')
    messages[:] = [row for row in messages if row['id'] != '2-0']
    messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'kept work'})
    session.invoke('receive', '--timeout', '0')
    messages.append({'id': '4-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'new work'})
    reported = session.invoke('receive', '--timeout', '0')
    rows = [(row['id'], row['redelivered'], row['for_you']) for row in reported['messages']]
    expected_recovery = ('Messages 2-0 were removed from retained history before they were confirmed. '
                         'Ask the peer to send them again, then ack those IDs.')
    assert (rows, reported['evicted_pending'], reported['recovery'], reported['unconfirmed']) == (
        [('3-0', True, True), ('4-0', False, True)], ['2-0'], expected_recovery, ['2-0', '3-0', '4-0'])


def test_cursor_read_omits_delivery_fields_and_keeps_saved_state(connection_client):
    session = connection_client
    session.invoke('connect')
    messages = session.messages
    messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'evicted work'})
    session.invoke('receive', '--timeout', '0')
    messages[:] = [row for row in messages if row['id'] != '2-0']
    messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'history work'})
    directory = session.directory
    state_path = exchange.owned_state(directory, 'native-self')
    saved_before = state_path.read_text()
    reported = session.invoke('receive', '--cursor', '0-0', '--timeout', '0')
    saved_after = state_path.read_text()
    rows = [(row['id'], 'redelivered' in row) for row in reported['messages']]
    omitted = {'evicted_pending', 'recovery', 'unconfirmed'} & set(reported)
    assert (rows, omitted, saved_after) == ([('1-0', False), ('3-0', False)], set(), saved_before)


def failure_of(command, *arguments):
    """The ValueError that COMMAND ends with, or None when it does not fail."""
    try:
        command(*arguments)
    except ValueError as error:
        return error
    return None


def test_an_empty_cursor_is_sent_as_given_and_its_refusal_changes_no_saved_state(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 1)
    session.invoke('receive', '--timeout', '0')
    state_path = exchange.owned_state(session.directory, 'native-self')
    saved_before = state_path.read_text()
    add_peer_rows(session, 'main', 'later question', 1)
    session.requests.clear()
    failure = failure_of(session.invoke, 'receive', '--cursor', '', '--timeout', '0')
    sent = [request.url.params['cursor'] for request in session.requests if request.url.path.endswith('/messages')]
    assert (str(failure), sent, state_path.read_text()) == ('HTTP 400', [''], saved_before)


def test_failure_printing_the_result_leaves_the_work_pending(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', '--session-id', 'native-self', 'receive', '--timeout', '0')
    monkeypatch.setattr('builtins.print', lambda *arguments, **settings: (_ for _ in ()).throw(BrokenPipeError()))
    with pytest.raises(BrokenPipeError):
        cli.run(selected)
    monkeypatch.undo()
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert saved['pending'] == ['2-0'] and saved['cursor'] == '1-0'


def test_pending_message_removed_by_retention_is_reported_and_never_confirmed(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    session.invoke('receive', '--timeout', '0')
    session.messages[:] = [row for row in session.messages if row['id'] != '2-0']
    reported = session.invoke('receive', '--timeout', '0')
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    session.invoke('ack', '--message-id', '2-0')
    cleared = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert (reported['evicted_pending'] == ['2-0'] and 'send them again' in reported['recovery'] and saved['pending'] == ['2-0']
            and cleared['pending'] == [] and cleared['cursor'] == '2-0')


def test_receive_reports_the_topic_closed_during_its_read(connection_client):
    session = connection_client
    session.invoke('connect')
    target = {'channel': 'general', 'conversation_id': 'main'}
    path = exchange.owned_state(session.directory, 'native-self', target)
    session.on_read.append(lambda: exchange.close_state(path, target))

    with pytest.raises(ValueError, match='^session_topic_replaced$'):
        session.invoke('receive', '--timeout', '0')


def test_eviction_uses_the_starting_position_but_settlement_keeps_a_concurrent_ack(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'work', 1)
    session.invoke('receive', '--timeout', '0')
    lost = session.messages.pop()['id']
    target = {'channel': 'general', 'conversation_id': 'main'}
    session.on_read.append(lambda: exchange.ack_exchange(session.directory, 'native-self', target, lost))

    page = session.invoke('receive', '--timeout', '0')

    assert page['evicted_pending'] == [lost]
    assert page['unconfirmed'] == []
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self', target))
    assert saved['pending'] == []
    assert saved['cursor'] == lost


def test_ack_during_another_read_is_not_undone_by_that_read(connection_client, monkeypatch):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    session.invoke('receive', '--timeout', '0')
    original = cli.read_details
    async def confirm_while_reading(*arguments):
        result = await original(*arguments)
        exchange.ack_exchange(session.directory, 'native-self', {'channel': 'general', 'conversation_id': 'main'}, '2-0')
        return result
    monkeypatch.setattr(cli, 'read_details', confirm_while_reading)
    session.invoke('receive', '--timeout', '0')
    monkeypatch.setattr(cli, 'read_details', original)
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert not saved['pending'] and saved['cursor'] == '2-0' and session.invoke('receive', '--timeout', '0')['messages'] == []


def test_a_read_shows_work_confirmed_before_its_rows_were_chosen_and_leaves_it_confirmed(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    session.invoke('receive', '--timeout', '0')
    target = {'channel': 'general', 'conversation_id': 'main'}
    session.on_read.append(lambda: exchange.ack_exchange(session.directory, 'native-self', target, '2-0'))
    received = session.invoke('receive', '--timeout', '0')
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert ([(row['id'], row['redelivered']) for row in received['messages']], received['unconfirmed'], saved['pending'],
            saved['cursor']) == ([('2-0', True)], [], [], '2-0')


def test_answering_one_question_leaves_the_other_unanswered_one_pending(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([{'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'first question'},
                             {'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'second question'}])
    session.invoke('receive', '--timeout', '0')
    session.invoke('publish', '--text', 'answer to the second', '--reply-to', '3-0')
    shown = session.invoke('receive', '--timeout', '0')['messages']
    session.invoke('publish', '--text', 'answer to the first', '--reply-to', '2-0')
    finished = session.invoke('receive', '--timeout', '0')['messages']
    saved = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert [row['text'] for row in shown] == ['first question'] and finished == [] and not saved['pending']


def write_old_state(session, **fields):
    path = exchange.owned_state(session.directory, 'native-self')
    document = json.loads(path.read_text())
    path.write_text(json.dumps({**{key: document[key] for key in exchange.STATE_FIELDS - {'notified', 'delivered', 'pending'}}, **fields}))


def test_batch_state_keeps_every_message_of_its_range_unconfirmed(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([{'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'first'},
                             {'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'second'}])
    write_old_state(session, notified='3-0', pending='3-0')
    shown = session.invoke('receive', '--timeout', '0')
    session.invoke('ack', '--message-id', '3-0')
    remaining = session.invoke('receive', '--timeout', '0')
    assert ([row['text'] for row in shown['messages']] == ['first', 'second'] and shown['unconfirmed'] == ['2-0', '3-0']
            and [row['text'] for row in remaining['messages']] == ['first'] and remaining['unconfirmed'] == ['2-0'])


def test_batch_state_acknowledged_before_any_read_still_shows_the_earlier_message(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([{'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'first'},
                             {'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'second'}])
    write_old_state(session, notified='3-0', pending='3-0')
    session.invoke('ack', '--message-id', '3-0')
    assert 'first' in [row['text'] for row in session.invoke('receive', '--timeout', '0')['messages']]


def test_deployed_single_delivery_state_moves_up_without_losing_or_repeating_work(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([{'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'delivered by Stop'},
                             {'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'not delivered yet'}])
    write_old_state(session, pending='2-0')
    shown = session.invoke('receive', '--timeout', '0')
    session.invoke('ack', '--message-id', '2-0')
    session.invoke('ack', '--message-id', '3-0')
    assert ([(row['text'], row['redelivered']) for row in shown['messages']] == [('delivered by Stop', True), ('not delivered yet', False)]
            and session.invoke('receive', '--timeout', '0')['messages'] == [])


def test_deployed_state_acknowledged_before_any_read_does_not_repeat_it(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'delivered by Stop'})
    write_old_state(session, pending='2-0')
    session.invoke('ack', '--message-id', '2-0')
    assert session.invoke('receive', '--timeout', '0')['messages'] == []


def test_rows_with_nothing_to_handle_are_not_shown_twice(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([{'id': '2-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'mine'},
                             {'id': '3-0', 'session_id': 'other', 'conversation_id': 'main', 'text': 'their question'},
                             {'id': '4-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'their answer', 'reply_to': '3-0'}])
    shown = session.invoke('receive', '--timeout', '0')
    again = session.invoke('receive', '--timeout', '0')
    session.invoke('ack', '--message-id', '3-0')
    finished = session.invoke('receive', '--timeout', '0')
    assert ([row['for_you'] for row in shown['messages']] == [True, False] and shown['unconfirmed'] == ['3-0']
            and [row['text'] for row in again['messages']] == ['their question'] and finished['messages'] == [])


def test_receive_marks_only_replies_to_this_session_for_it(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([
        {'id': '2-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'my request'},
        {'id': '3-0', 'session_id': 'other-peer', 'conversation_id': 'main', 'text': 'their request'},
        {'id': '4-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'answer to me', 'reply_to': '2-0'},
        {'id': '5-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'answer to them', 'reply_to': '3-0'}])
    rows = session.invoke('receive', '--timeout', '0')['messages']
    assert ({row['text']: row['for_you'] for row in rows} == {'their request': True, 'answer to me': True, 'answer to them': False}
            and {row['text'] for row in rows if 'expected' in row} == {'answer to me'})


def test_reply_to_my_request_hint_points_to_ack(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([
        {'id': '2-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'my request'},
        {'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'answer', 'reply_to': '2-0'}])
    row = session.invoke('receive', '--timeout', '0')['messages'][0]
    assert row['expected'] == cli.CONFIRMATION_HINT


def test_confirmation_of_my_answer_asks_for_no_further_reply(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([
        {'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'question'},
        {'id': '3-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'answer', 'reply_to': '2-0'},
        {'id': '4-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'thanks', 'reply_to': '3-0'}])
    rows = {row['text']: row for row in session.invoke('receive', '--timeout', '0')['messages']}
    assert rows['thanks']['for_you'] is True and 'expected' not in rows['thanks'] and 'expected' not in rows['question']


@pytest.mark.parametrize('address', [{}, {'to': '검사 agent'}, {'to': 'native-self'}],
                         ids=['broadcast', 'reader-name', 'reader-session-id'])
def test_explicit_history_marks_own_new_message_as_not_for_you(named_connection_client, address):
    session = named_connection_client
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'native-self',
                             'conversation_id': 'main', 'text': 'my message', **address})
    rows = session.invoke('receive', '--cursor', '0-0', '--timeout', '0')['messages']
    assert [row['for_you'] for row in rows if row['id'] == '2-0'] == [False]


def test_explicit_history_marks_own_reply_as_not_for_you_and_keeps_expected(connection_client):
    session = connection_client
    session.invoke('connect')
    session.messages.extend([
        {'id': '2-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'my request'},
        {'id': '3-0', 'session_id': 'native-self', 'conversation_id': 'main', 'text': 'my reply', 'reply_to': '2-0'}])
    rows = session.invoke('receive', '--cursor', '0-0', '--timeout', '0')['messages']
    assert [(row['for_you'], row.get('expected')) for row in rows if row['id'] == '3-0'] == [
        (False, cli.CONFIRMATION_HINT)]


def test_explicit_history_read_never_moves_the_saved_position(connection_client):
    session = connection_client
    session.invoke('connect')
    before = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    history = session.invoke('receive', '--cursor', '0-0', '--timeout', '0')
    after = exchange.read_state(exchange.owned_state(session.directory, 'native-self'))
    assert [row['text'] for row in history['messages']] == ['old work'] and before == after


def test_receive_defaults_to_current_main_and_history_discovery_is_explicit(connection_client):
    session = connection_client
    current = session.invoke('receive', '--timeout', '0')
    session.messages.append({'id': '2-0', 'session_id': 'other-peer', 'conversation_id': 'other', 'text': 'unrelated task'})
    main = session.invoke('receive', '--cursor', '0-0', '--timeout', '0')
    all_topics = session.invoke('receive', '--all-conversations', '--cursor', '0-0', '--timeout', '0')
    assert (current['messages'] == [] and [row['text'] for row in main['messages']] == ['old work']
            and len(all_topics['messages']) == 2 and not exchange.list_states(session.directory, 'native-self')
            and current['reception_open'] is False)


def test_open_defaults_fresh_and_reopen_preserves_position_while_history_is_explicit(connection_client):
    session = connection_client
    opened = session.invoke('open', '--timeout', '60')
    path = exchange.owned_state(session.directory, 'native-self')
    saved = {**exchange.read_state(path), 'deadline': time.time() - 1, 'pending': '2-0'}
    exchange.write_state(path, saved)
    resumed = session.invoke('open')
    historical = session.invoke('open', '--conversation-id', 'historical', '--cursor', '0-0')
    assert (opened['cursor'] == '1-0' and resumed['cursor'] == '1-0' and resumed['pending'] == ['2-0']
            and historical['cursor'] == '0-0'
            and sum(request.url.path.endswith('/cursor') for request in session.requests) == 1)


def test_open_cursor_moves_the_position_publish_saved(connection_client):
    session = connection_client
    session.invoke('publish', '--text', 'hello')
    assert session.invoke('open', '--cursor', '0-0')['cursor'] == '0-0'


def test_open_cursor_shows_history_after_publish(connection_client):
    session = connection_client
    session.invoke('publish', '--text', 'hello')
    session.invoke('open', '--cursor', '0-0')
    assert [row['text'] for row in session.invoke('receive', '--timeout', '0')['messages']] == ['old work']


def test_open_cursor_refuses_to_hide_unconfirmed_work(connection_client):
    session = connection_client
    session.invoke('publish', '--text', 'hello')
    add_peer_rows(session, 'main', 'question', 1)
    session.invoke('receive', '--timeout', '0')
    with pytest.raises(ValueError, match='session_pending_ack_required'):
        session.invoke('open', '--cursor', '0-0')


def publish_to_conversations(session, count):
    for number in range(count):
        session.invoke('publish', '--conversation-id', f'sent-{number}', '--text', 'hello')


def test_topics_only_published_to_leave_room_for_a_new_one(connection_client):
    publish_to_conversations(connection_client, 16)
    assert connection_client.invoke('connect', '--conversation-id', 'new')['type'] == 'connected'


def test_listening_topics_keep_their_slots(connection_client):
    connection_client.invoke('connect')
    for number in range(15):
        connection_client.invoke('connect', '--conversation-id', f'live-{number}')
    with pytest.raises(ValueError, match='session_topic_limit'):
        connection_client.invoke('connect', '--conversation-id', 'new')


def test_topic_that_gained_unconfirmed_work_is_not_replaced(tmp_path, monkeypatch):
    target = {'channel': 'general', 'conversation_id': 'main', 'cursor': '1-0'}
    state = {**exchange.new_state('native-self', target, 60), 'deadline': 1.0}
    open_exchange(tmp_path, 'native-self', state)
    path = exchange.owned_state(tmp_path, 'native-self')
    exchange.write_state(path, {**state, 'pending': ['2-0']})  # recorded after the replacement candidates were read
    monkeypatch.setattr(exchange, 'evictable_topic', lambda *_args: path)
    incoming = exchange.new_state('native-self', {'channel': 'work', 'conversation_id': 'main', 'cursor': '0-0'}, 60)
    with pytest.raises(ValueError, match='session_topic_limit'):
        open_exchange(tmp_path, 'native-self', incoming)
    assert exchange.read_state(path)['pending'] == ['2-0']


def test_read_of_a_topic_replaced_meanwhile_names_the_cause(tmp_path):
    for number in range(exchange.MAX_SESSION_TOPICS + 1):
        target = {'channel': 'general', 'conversation_id': f'sent-{number}', 'cursor': '1-0'}
        open_exchange(tmp_path, 'native-self', {**exchange.new_state('native-self', target, 60), 'deadline': 1.0 + number})
    replaced = exchange.session_directory(tmp_path, 'native-self') / exchange.topic_name(
        {'channel': 'general', 'conversation_id': 'sent-0'})
    page = {'messages': [{'id': '99-0', 'for_you': True}], 'cursor': '99-0', 'more': False}
    with pytest.raises(ValueError, match='session_topic_replaced'):
        cli.settle_page_delivery(replaced, page, cli.PAGE_BYTES)


def test_unconfirmed_work_keeps_its_topic(connection_client):
    session = connection_client
    session.invoke('publish', '--text', 'hello')
    add_peer_rows(session, 'main', 'question', 1)
    question = session.messages[-1]['id']
    session.invoke('receive', '--timeout', '0')
    publish_to_conversations(session, 15)
    session.invoke('connect', '--conversation-id', 'new')
    target = {'channel': 'general', 'conversation_id': 'main'}
    assert exchange.read_state(exchange.owned_state(session.directory, 'native-self', target))['pending'] == [question]


def test_open_cursor_on_a_listening_topic_reports_that_first(connection_client):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 1)
    session.invoke('receive', '--timeout', '0')
    with pytest.raises(ValueError, match='session_topic_already_live'):
        session.invoke('open', '--cursor', '0-0')


def test_stale_observation_is_distinct_from_listening(connection_client):
    session = connection_client
    session.invoke('connect')
    path = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    path.write_text(json.dumps({'timestamp': time.time() - 120, 'state': 'waiting', 'session_id': 'native-self'}))
    stale = session.invoke('status')
    path.write_text(json.dumps({'timestamp': time.time(), 'state': 'waiting', 'session_id': 'native-self'}))
    listening = session.invoke('status')
    assert (stale['reception'], stale['callback_age_seconds'] >= 120, listening['reception'],
            listening['last_callback']['state'], 'recently reported waiting' in listening['next_action']) == (
        'callback_stale', True, 'waiting', 'waiting', True)


@pytest.mark.parametrize('arguments', [('status',), ('publish', '--text', 'working'), ('receive', '--timeout', '0')])
@pytest.mark.parametrize('age, expected', [(120, 'notified'), (601, 'callback_stale')])
def test_notification_handoff_has_a_longer_observation_window(connection_client, monkeypatch, arguments, age, expected):
    session = connection_client
    monkeypatch.setattr(cli.time, 'time', lambda: 1000)
    session.invoke('connect')
    path = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    path.write_text(json.dumps({'timestamp': 1000 - age, 'state': 'notified', 'session_id': 'native-self'}))
    assert session.invoke(*arguments)['reception'] == expected


def test_notification_handoff_is_current_at_600_seconds(connection_client, monkeypatch):
    session = connection_client
    monkeypatch.setattr(cli.time, 'time', lambda: 1000)
    session.invoke('connect')
    path = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    path.write_text(json.dumps({'timestamp': 400, 'state': 'notified', 'session_id': 'native-self'}))
    assert session.invoke('status')['reception'] == 'notified'


NOW = 1000
CONNECTED_FOR_CONNECT = ('connected', 600)
CONNECTED_FOR_CLOSE = ('connected', cli.LIVE_LEASE_SECONDS)
ACTIVE = ('active', cli.ACTIVE_LEASE_SECONDS)
WAITING = ('waiting', cli.LIVE_LEASE_SECONDS)


@pytest.fixture
def client_session(connection_client, monkeypatch, capsys):
    """The connection client in the given client kind, at a fixed clock, with that kind's binding installed."""
    monkeypatch.setattr(time, 'time', lambda: NOW)
    config = str(connection_client.root / 'config.json')
    directory = connection_client.directory
    folder = exchange.session_directory(directory, 'native-self')
    def select(client, *arguments):
        return options('--config', config, '--client', client, '--session-id', 'native-self', *arguments)
    def invoke(client, *arguments):
        selected = select(client, *arguments)
        cli.run(selected)
        printed, _ = capsys.readouterr()
        return json.loads(printed)
    def install(client):
        installed = {'hook_binding': {'client': client, 'status': 'installed'}}
        monkeypatch.setattr(cli, 'binding_diagnostics', lambda selected: installed)
    def record(state, timestamp):
        observed = json.dumps({'timestamp': timestamp, 'state': state, 'session_id': 'native-self'})
        path = folder / 'last-hook.json'
        path.write_text(observed)
    return SimpleNamespace(**{**vars(connection_client), 'config': config, 'folder': folder, 'select': select,
                              'invoke': invoke, 'install': install, 'record': record})


def announced(session):
    latest = session.presence[-1]
    return latest['state'], latest['ttl_seconds'], sorted(latest['topics'])


def padded_observation(size):
    return json.dumps({'session_id': 'native-self', 'state': 'waiting', 'timestamp': NOW}).ljust(size)


@pytest.mark.parametrize('observation', [
    pytest.param(padded_observation(exchange.STATE_MAX_BYTES), id='at-limit'),
    pytest.param(padded_observation(exchange.STATE_MAX_BYTES + 1), id='over-limit'),
    pytest.param('{"session_id":"native-self","timestamp":' + '9' * (exchange.STATE_MAX_BYTES // 2) + '}',
                 id='large-integer'),
    pytest.param('[' * (exchange.STATE_MAX_BYTES // 2), id='nested'),
])
def test_auxiliary_observation_cannot_abort_a_saved_join(client_session, monkeypatch, capsys, observation):
    session = client_session
    session.folder.mkdir(parents=True)
    report = session.folder / 'last-hook.json'
    report.write_text(observation)
    monkeypatch.setattr(sys, 'argv', ['channels', '--config', session.config, '--client', 'codex',
                                     '--session-id', 'native-self', 'connect', 'work'])
    cli.main()
    result = json.loads(capsys.readouterr().out)
    assert result['type'] == 'connected'
    assert announced(session)[2] == ['work/main']
    saved = saved_topics(session, 'codex')
    assert saved == ([('work', '1-0', '1-0', [])], ['general/main', 'work/main'])
    assert report.read_text() == observation

    session.presence.clear()
    cli.main()
    assert json.loads(capsys.readouterr().out)['type'] == 'connected'
    assert announced(session)[2] == ['work/main']
    assert saved_topics(session, 'codex') == saved


def connect_then_close(session, client, state, timestamp):
    """Join general, record STATE, join review, then close review while general stays open."""
    session.invoke(client, 'connect', 'general')
    session.record(state, timestamp)
    connected = session.invoke(client, 'connect', 'review')
    after_connect = announced(session)
    session.invoke(client, 'close', 'review')
    return connected, after_connect, announced(session)


# A Claude Code receiver that handed off a notice announced active and exited until the turn ends.
# Past the lease the report is stale; the unrounded age decides, though 600.0004 is shown as 600.0.
@pytest.mark.parametrize('age, reception', [(120, 'notified'), (600, 'notified'),
                                            (600.0004, 'callback_stale'), (601, 'callback_stale'),
                                            (5000, 'callback_stale')])
def test_connect_and_close_in_a_turn_a_notice_started_keep_the_session_active(client_session, age, reception):
    client_session.install('claude')
    connected, after_connect, after_close = connect_then_close(client_session, 'claude', 'notified', NOW - age)
    assert (connected['reception'], after_connect, after_close) == (
        reception, (*ACTIVE, ['general/main', 'review/main']), (*ACTIVE, ['general/main']))


def test_a_second_connect_in_a_turn_a_notice_started_keeps_the_session_active(client_session):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.record('notified', NOW - 120)
    client_session.invoke('claude', 'connect', 'review')
    first = announced(client_session)
    client_session.invoke('claude', 'connect', 'build')
    assert (first, announced(client_session)) == (
        (*ACTIVE, ['general/main', 'review/main']), (*ACTIVE, ['build/main', 'general/main', 'review/main']))


@pytest.mark.parametrize('client', ['claude', 'codex'])
def test_connect_and_close_beside_a_waiting_receiver_announce_waiting(client_session, client):
    client_session.install(client)
    connected, after_connect, after_close = connect_then_close(client_session, client, 'waiting', NOW - 30)
    assert (connected['reception'], after_connect, after_close) == (
        'waiting', (*WAITING, ['general/main', 'review/main']), (*WAITING, ['general/main']))


# No listening receiver: the announcement stays what it was before the reception was considered.
@pytest.mark.parametrize('client, state, timestamp, reception', [
    ('claude', 'notified', NOW + 594.17, 'callback_stale'),
    ('claude', ['notified'], NOW - 601, 'callback_stale'),  # invalid state
    ('claude', ['waiting'], NOW - 30, 'callback_observed'),
    ('codex', 'notified', NOW - 601, 'callback_stale'),  # only a Claude Code receiver exits after its hand-off
    ('claude', 'waiting', NOW - 120, 'callback_stale'),  # the receiver stopped reporting
    ('codex', 'waiting', NOW - 120, 'callback_stale'),
    ('claude', 'notify_failed', NOW - 30, 'callback_observed'),
    ('codex', 'starting', NOW - 30, 'callback_observed'),
])
def test_connect_and_close_without_a_listening_receiver_announce_connected(client_session, client, state, timestamp,
                                                                           reception):
    client_session.install(client)
    connected, after_connect, after_close = connect_then_close(client_session, client, state, timestamp)
    assert (connected['reception'], after_connect, after_close) == (
        reception, (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']), (*CONNECTED_FOR_CLOSE, ['general/main']))


# JSON also carries infinities and integers that no float can hold.
BEYOND_FLOAT = pytest.param(10 ** 400, id='beyond float')
INVALID_TIMESTAMPS = [None, 'bad', math.inf, BEYOND_FLOAT]


@pytest.mark.parametrize('timestamp', INVALID_TIMESTAMPS)
def test_connect_after_a_notice_with_an_invalid_timestamp_reports_no_age_and_announces_connected(client_session,
                                                                                                timestamp):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.record('notified', timestamp)
    connected = client_session.invoke('claude', 'connect', 'review')
    assert (connected['reception'], connected['callback_age_seconds'], announced(client_session)) == (
        'callback_stale', None, (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']))


@pytest.mark.parametrize('timestamp', INVALID_TIMESTAMPS)
def test_close_after_a_notice_with_an_invalid_timestamp_announces_connected(client_session, timestamp):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.invoke('claude', 'connect', 'review')
    client_session.record('notified', timestamp)
    client_session.invoke('claude', 'close', 'review')
    assert announced(client_session) == (*CONNECTED_FOR_CLOSE, ['general/main'])


CROSSING_SECONDS = 0.0002
CLOCK_READINGS = 12  # more than one connect or close makes


def judged_while_the_clock_crosses(session, monkeypatch, client, command, reading):
    """The receptions that one COMMAND judged and what it announced, with a clock that passes NOW at its READING-th
    reading."""
    session.invoke(client, 'connect', 'review')
    judged = []
    readings = itertools.count(1)
    report = cli.reception_with_binding
    def recorded_report(selected, diagnostics, read_callback):
        reported = report(selected, diagnostics, read_callback)
        status = reported[0]
        judged.append(status['reception'])
        return reported
    def clock():
        return NOW + math.copysign(CROSSING_SECONDS, next(readings) - reading)
    with monkeypatch.context() as patched:
        patched.setattr(cli, 'reception_with_binding', recorded_report)
        patched.setattr(time, 'time', clock)
        session.invoke(client, command, 'review')
    state, lease, _ = announced(session)
    return *judged, state, lease


# Whichever reading of the clock the bound falls on, one judged age decides both the report and the announcement.
@pytest.mark.parametrize('command, connected', [('connect', CONNECTED_FOR_CONNECT), ('close', CONNECTED_FOR_CLOSE)])
@pytest.mark.parametrize('client, state, bound, reception, listening', [
    ('claude', 'waiting', cli.OBSERVATION_FRESH_SECONDS, 'waiting', WAITING),
    ('codex', 'notified', cli.ACTIVE_LEASE_SECONDS, 'notified', ACTIVE),
    ('claude', 'notified', 0, 'notified', ACTIVE),  # a timestamp in the future until the clock passes it
])
def test_an_age_that_crosses_a_bound_during_the_command_is_judged_once(client_session, monkeypatch, client, state,
                                                                       bound, reception, listening, command, connected):
    client_session.install(client)
    client_session.invoke(client, 'connect', 'general')
    client_session.record(state, NOW - bound)
    outcomes = {judged_while_the_clock_crosses(client_session, monkeypatch, client, command, reading)
                for reading in range(1, CLOCK_READINGS)}
    assert outcomes == {(reception, *listening), ('callback_stale', *connected)}


def test_connect_and_close_without_an_observed_receiver_announce_connected(client_session):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    connected = client_session.invoke('claude', 'connect', 'review')
    after_connect = announced(client_session)
    client_session.invoke('claude', 'close', 'review')
    assert (connected['reception'], after_connect, announced(client_session)) == (
        'hook_unobserved', (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']),
        (*CONNECTED_FOR_CLOSE, ['general/main']))


@pytest.mark.parametrize('age', [120, 601])
def test_a_claude_binding_that_is_not_installed_announces_connected_after_a_notice(client_session, age):
    # The fixture installs the codex binding only, so the Claude Code client finds no binding of its own.
    connected, after_connect, after_close = connect_then_close(client_session, 'claude', 'notified', NOW - age)
    assert (connected['reception'], after_connect, after_close) == (
        'hook_missing', (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']),
        (*CONNECTED_FOR_CLOSE, ['general/main']))


@pytest.fixture
def later_process():
    with subprocess.Popen(['sleep', '600']) as later:
        yield later
        later.kill()


@pytest.mark.parametrize('age', [120, 601])
def test_a_later_claude_process_leaves_the_notice_turn_connected(client_session, monkeypatch, later_process, age):
    asking = os.getpid()
    monkeypatch.setenv('CLAUDE_PID', str(asking))
    directory = client_session.directory
    later = later_process.pid
    pointer = exchange.client_pointer(directory, later)
    processes = pointer.parent
    processes.mkdir(parents=True, exist_ok=True)
    pointer.write_text('native-self')
    client_session.install('claude')
    connected, after_connect, after_close = connect_then_close(client_session, 'claude', 'notified', NOW - age)
    assert (connected['reception'], after_connect, after_close) == (
        'other_process', (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']),
        (*CONNECTED_FOR_CLOSE, ['general/main']))


# The closed topic itself no longer listens; the topic that stays open decides.
@pytest.mark.parametrize('client, state, expected', [('claude', 'notified', ACTIVE), ('claude', 'waiting', WAITING),
                                                     ('codex', 'waiting', WAITING)])
def test_close_that_leaves_a_topic_open_judges_the_remaining_topic(client_session, client, state, expected):
    client_session.install(client)
    client_session.invoke(client, 'connect', 'general')
    client_session.invoke(client, 'connect', 'review')
    client_session.record(state, NOW - 30)
    client_session.invoke(client, 'close', 'review')
    assert announced(client_session) == (*expected, ['general/main'])


def run_with_refused_announcement(session, monkeypatch, capsys, *arguments):
    """Run the Claude Code command as a process does while the service refuses its announcement."""
    answers = session.on_announce
    refusal = httpx.Response(503)
    answers.append(lambda request: refusal)
    return run_failing(session, monkeypatch, capsys, 'claude', *arguments)


def run_failing(session, monkeypatch, capsys, client, *arguments):
    """Run a client's command that fails as a process does; return its exit status and what it says."""
    return run_failing_process(session, monkeypatch, capsys, '--client', client, '--session-id', 'native-self', *arguments)


def run_failing_process(session, monkeypatch, capsys, *arguments):
    config = session.config
    monkeypatch.setattr('sys.argv', ['channels', '--config', config, *arguments])
    with pytest.raises(SystemExit) as raised:
        cli.main()
    exited = raised.value
    _, error = capsys.readouterr()
    return exited.code, error


def claude_documents(root, record):
    path = Path(record['path'])
    body, _, _ = claude_config.claude_settings(path, record['command'], ())
    return {path: body}


def agy_documents(root, record):
    path = Path(record['path'])
    documents, _ = agy_config.prepare_installation(path, root / 'bin/channels', record, {})
    return documents


BINDING_DOCUMENTS = {'claude': claude_documents, 'agy': agy_documents}


def register_project(session, client):
    """Bind the project to CLIENT with the installer's own documents and manifest record, so that the command finds
    the binding itself and the project remembers its topics."""
    root = session.root
    record = {**setup.binding_record(root, root, client), 'created': []}
    documents = BINDING_DOCUMENTS[client](root, record)
    for path, body in documents.items():
        folder = path.parent
        folder.mkdir(exist_ok=True)
        path.write_bytes(body)
    manifest = setup.manifest_data(root)
    setup.record_ownership(root, manifest, record)


def saved_topics(session, client='claude'):
    """Each subscription of the session with its positions, and the topics its project remembers."""
    selected = session.select(client, 'status')
    directory = session.directory
    states = [state for _, state in exchange.read_states(directory, 'native-self')]
    subscriptions = [(state['channel'], state['cursor'], state['delivered'], state['pending']) for state in states]
    return sorted(subscriptions), sorted(cli.remembered_topics(selected))


@pytest.mark.parametrize('channel, subscriptions, topics', [
    ('general', [('general', '1-0', '2-0', ['2-0'])], ['general/main']),
    ('review', [('general', '1-0', '2-0', ['2-0']), ('review', '2-0', '2-0', [])], ['general/main', 'review/main']),
])
def test_a_retried_connect_keeps_what_the_call_with_the_failed_announcement_saved(client_session, monkeypatch, capsys,
                                                                                  channel, subscriptions, topics):
    register_project(client_session, 'claude')
    client_session.invoke('claude', 'connect', 'general')
    messages = client_session.messages
    messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'unconfirmed work'})
    general = {'channel': 'general', 'conversation_id': 'main'}
    directory = client_session.directory
    path = exchange.owned_state(directory, 'native-self', general)
    record_delivery(path, '2-0', ['2-0'])
    client_session.record('notified', NOW - 120)
    failure = run_with_refused_announcement(client_session, monkeypatch, capsys, 'connect', channel)
    after_failure = saved_topics(client_session)
    messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'sent before the retry'})
    client_session.invoke('claude', 'connect', channel)
    assert (failure, after_failure, saved_topics(client_session), announced(client_session)) == (
        (1, 'channel client failed: HTTP 503\n'), (subscriptions, topics), (subscriptions, topics), (*ACTIVE, topics))


def test_a_close_whose_announcement_fails_says_so(client_session, monkeypatch, capsys):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.invoke('claude', 'connect', 'review')
    client_session.record('notified', NOW - 120)
    assert run_with_refused_announcement(client_session, monkeypatch, capsys, 'close', 'review') == (
        1, 'channel client failed: HTTP 503\n')


def damaged_record(session):
    """Nested deeper than the JSON reader follows."""
    path = session.folder / 'last-hook.json'
    path.write_text('[' * 200000)
    return path


def damaged_pointer(session):
    """A process ID beyond any the system has, naming this session."""
    folder = exchange.client_directory(session.directory)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / ('9' * 23)
    path.write_text('native-self')
    return path


def damaged_lock(session):
    """A receiver lock with content is no lock of this product."""
    path = session.folder / 'receiver.lock'
    path.write_text('x')
    return path


DAMAGED_INPUTS = pytest.mark.parametrize('client, damage, repaired', [
    ('claude', damaged_record, CONNECTED_FOR_CLOSE), ('claude', damaged_pointer, ACTIVE),
    ('agy', damaged_lock, CONNECTED_FOR_CLOSE)])


@pytest.fixture
def joined_session(client_session, monkeypatch):
    """A client's registered project with general, review and one unconfirmed message in general, after a notice."""
    asking = os.getpid()
    monkeypatch.setenv('CLAUDE_PID', str(asking))
    def join(client):
        register_project(client_session, client)
        client_session.invoke(client, 'connect', 'general')
        client_session.invoke(client, 'connect', 'review')
        deliver_unconfirmed(client_session, 'general')
        client_session.record('notified', NOW - 30)
        for observed in (client_session.requests, client_session.presence):
            observed.clear()
        return client_session
    return join


def deliver_unconfirmed(session, channel):
    path = exchange.owned_state(session.directory, 'native-self', {'channel': channel, 'conversation_id': 'main'})
    record_delivery(path, '2-0', ['2-0'])


def file_mark(path):
    """What a write or a replacement of PATH changes, also while its content cannot be read."""
    details = path.stat()
    return details.st_ino, details.st_mtime_ns, details.st_size


def local_state(session):
    """Every topic file of the session, with its position and unconfirmed messages, and the project's topics."""
    paths = [*session.folder.glob('topic-*.json'), session.root / 'joined-topics.json']
    return {path.name: path.read_bytes() for path in paths}


def test_integer_limit_blocks_close_before_mutation_and_allows_retry(client_session, monkeypatch, capsys):
    session = client_session
    limit = sys.get_int_max_str_digits()
    timestamp = '9' * (min(limit, exchange.STATE_MAX_BYTES) + 1)
    observation = '{"session_id":"native-self","state":"waiting","timestamp":' + timestamp + '}'
    if not limit or len(observation) > exchange.STATE_MAX_BYTES:
        pytest.skip('The interpreter cannot reach its integer limit inside a bounded report')

    session.invoke('codex', 'connect', 'general')
    session.invoke('codex', 'connect', 'work')
    session.presence.clear()
    report = session.folder / 'last-hook.json'
    report.write_text(observation)
    before = local_state(session)
    code, error = run_failing(session, monkeypatch, capsys, 'codex', 'close', 'work')
    assert code == 1
    assert 'invalid_input_or_state' in error
    assert local_state(session) == before
    assert session.presence == []

    report.unlink()
    assert session.invoke('codex', 'close', 'work')['type'] == 'closed'
    assert announced(session)[2] == ['general/main']
    assert saved_topics(session, 'codex') == ([('general', '1-0', '1-0', [])], ['general/main'])


@DAMAGED_INPUTS
def test_a_close_that_cannot_read_the_reception_changes_nothing_and_can_be_repeated(joined_session, monkeypatch, capsys,
                                                                                    client, damage, repaired):
    session = joined_session(client)
    before = local_state(session)
    damaged = damage(session)
    code, error = run_failing(session, monkeypatch, capsys, client, 'close', 'review')
    after = local_state(session)
    sent = [request_line(request) for request in session.requests]
    damaged.unlink()
    session.invoke(client, 'close', 'review')
    assert (code, bool(error), after, sent, announced(session), saved_topics(session, client)) == (
        1, True, before, [('GET', '/status')], (*repaired, ['general/main']),
        ([('general', '1-0', '2-0', ['2-0'])], ['general/main']))


@DAMAGED_INPUTS
def test_closing_the_last_topic_beside_a_damaged_input_announces_closed(joined_session, client, damage, repaired):
    session = joined_session(client)
    session.invoke(client, 'ack', 'general', '--message-id', '2-0')
    session.invoke(client, 'close', 'general')
    damage(session)
    closed = session.invoke(client, 'close', 'review')
    assert (closed['type'], announced(session)) == ('closed', ('closed', cli.CLOSED_LEASE_SECONDS, []))


@pytest.mark.parametrize('channel, refusal, text', [
    ('nowhere', exchange.ExchangeMismatch, '^$'), ('general', ValueError, 'session_pending_ack_required')])
def test_close_refuses_a_missing_or_unconfirmed_topic_before_it_reads_the_reception(joined_session, channel, refusal,
                                                                                    text):
    session = joined_session('claude')
    before = local_state(session)
    damaged_record(session)
    with pytest.raises(refusal, match=text):
        session.invoke('claude', 'close', channel)
    assert (local_state(session), session.presence) == (before, [])


def test_close_refuses_work_delivered_after_its_first_check(joined_session, monkeypatch):
    session = joined_session('claude')
    joined_topics = session.root / 'joined-topics.json'
    before = file_mark(joined_topics)
    close_topic = cli.close_topic
    def deliver_then_close(selected, target):
        deliver_unconfirmed(session, 'review')
        close_topic(selected, target)
    monkeypatch.setattr(cli, 'close_topic', deliver_then_close)
    with pytest.raises(ValueError, match='session_pending_ack_required'):
        session.invoke('claude', 'close', 'review')
    unconfirmed = ('1-0', '2-0', ['2-0'])
    assert (saved_topics(session), file_mark(joined_topics), session.presence) == (
        ([('general', *unconfirmed), ('review', *unconfirmed)], ['general/main', 'review/main']), before, [])


def test_closing_a_topic_only_the_project_remembers_keeps_the_session_active(joined_session):
    session = joined_session('claude')
    remember_topic(session.root, session.root, 'claude', 'build/main')
    session.invoke('claude', 'close', 'build')
    assert announced(session) == (*ACTIVE, ['general/main', 'review/main'])


DEADLINE_SECONDS = 5
GENERAL = {'channel': 'general', 'conversation_id': 'main'}


def clock_past_the_deadline(reading):
    """A clock at NOW that has passed the deadline from its READING-th reading on."""
    readings = itertools.count(1)
    return lambda: NOW + 2 * DEADLINE_SECONDS * (next(readings) >= reading)


def expire_general(session, patched, reading):
    """The listening time of general passes at the READING-th reading of the clock."""
    path = exchange.owned_state(session.directory, 'native-self', GENERAL)
    state = exchange.read_state(path)
    exchange.write_state(path, {**state, 'deadline': NOW + DEADLINE_SECONDS})
    patched.setattr(time, 'time', clock_past_the_deadline(reading))


def remove_general(session, patched, reading):
    """Another process closes general just before the READING-th time the command reads the session's topics."""
    path = exchange.owned_state(session.directory, 'native-self', GENERAL)
    readings = itertools.count(1)
    read_states = exchange.read_states
    def read_after_removal(*arguments):
        if next(readings) == reading:
            path.unlink()
        return read_states(*arguments)
    patched.setattr(exchange, 'read_states', read_after_removal)


def closed_while_general_ends(session, monkeypatch, end_general, reading):
    """What closing review announces when general ends at READING; both topics are joined again first."""
    session.invoke('claude', 'connect', 'general')
    session.invoke('claude', 'connect', 'review')
    with monkeypatch.context() as patched:
        end_general(session, patched, reading)
        session.invoke('claude', 'close', 'review')
    state, lease, topics = announced(session)
    return state, lease, tuple(topics)


# Wherever the remaining topic ends during the close, the state and the topics come from one reading of them.
@pytest.mark.parametrize('end_general', [expire_general, remove_general])
@pytest.mark.parametrize('state, listening', [('notified', ACTIVE), ('waiting', WAITING)])
def test_a_close_during_which_the_remaining_topic_ends_never_listens_without_a_topic(client_session, monkeypatch,
                                                                                     end_general, state, listening):
    register_project(client_session, 'claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.record(state, NOW - 30)
    outcomes = {closed_while_general_ends(client_session, monkeypatch, end_general, reading)
                for reading in range(1, CLOCK_READINGS)}
    assert outcomes == {(*listening, ('general/main',)), ('closed', cli.CLOSED_LEASE_SECONDS, ())}


def undamaged(session):
    """Leave every local file readable."""


@pytest.mark.parametrize('damage', [undamaged, damaged_record])
def test_a_topic_joined_while_the_last_one_closes_is_announced_as_connected(joined_session, monkeypatch, damage):
    session = joined_session('claude')
    session.invoke('claude', 'close', 'review')
    session.invoke('claude', 'ack', 'general', '--message-id', '2-0')
    close_topic = cli.close_topic
    build = session.select('claude', 'connect', 'build')
    def close_then_join(selected, target):
        close_topic(selected, target)
        cli.connect_topics(build, 'synthetic-connection-key')
    monkeypatch.setattr(cli, 'close_topic', close_then_join)
    damage(session)
    session.invoke('claude', 'close', 'general')
    assert announced(session) == (*CONNECTED_FOR_CLOSE, ['build/main'])


def test_a_topic_joined_after_the_last_close_read_the_topics_is_not_announced_as_closed(joined_session, monkeypatch):
    session = joined_session('claude')
    session.invoke('claude', 'close', 'review')
    session.invoke('claude', 'ack', 'general', '--message-id', '2-0')
    presence_after_close = cli.presence_after_close
    build = session.select('claude', 'connect', 'build')
    def join_then_decide(topics, listening):
        cli.connect_topics(build, 'synthetic-connection-key')
        return presence_after_close(topics, listening)
    monkeypatch.setattr(cli, 'presence_after_close', join_then_decide)
    session.invoke('claude', 'close', 'general')
    assert announced(session) == ('closed', cli.CLOSED_LEASE_SECONDS, [])


def test_a_topic_joined_while_the_close_waits_for_the_project_is_closed_too(joined_session, monkeypatch):
    session = joined_session('claude')
    remember_topic(session.root, session.root, 'claude', 'build/main')
    build = session.select('claude', 'connect', 'build')
    close_topic, locked = cli.close_topic, membership.locked
    @contextlib.contextmanager
    def join_before_the_lock(*owner):
        monkeypatch.setattr(membership, 'locked', locked)
        cli.connect_topics(build, 'synthetic-connection-key')
        with locked(*owner):
            yield
    def close_behind_a_join(selected, target):
        monkeypatch.setattr(membership, 'locked', join_before_the_lock)
        close_topic(selected, target)
    monkeypatch.setattr(cli, 'close_topic', close_behind_a_join)
    session.invoke('claude', 'close', 'build')
    assert topic_names(session) == (['general', 'review'], ['general/main', 'review/main'])


def topic_names(session):
    """The channels the session holds a topic file for, and the topics its project remembers."""
    subscriptions, topics = saved_topics(session)
    return [channel for channel, *_ in subscriptions], topics


@contextlib.contextmanager
def content_replaced(path, content):
    sound = path.read_bytes()
    path.write_bytes(content)
    yield
    path.write_bytes(sound)


@contextlib.contextmanager
def mode_changed(path, mode):
    sound = path.stat().st_mode
    path.chmod(mode)
    try:
        yield
    finally:
        path.chmod(sound)


def corrupt_topics(session):
    return content_replaced(session.root / 'joined-topics.json', b'{')


def unreadable_topics(session):
    return mode_changed(session.root / 'joined-topics.json', 0)


def root_refusing_the_lock(session):
    (session.root / 'joined-topics.lock').unlink()
    return mode_changed(session.root, 0o500)


def root_refusing_the_write(session):
    return mode_changed(session.root, 0o500)


def corrupt_manifest(session):
    return content_replaced(session.root / 'install-manifest.json', b'{')


def unreadable_manifest(session):
    return mode_changed(session.root / 'install-manifest.json', 0)


def malformed_record(session):
    """A record of another installation whose client is none that the product knows."""
    path = session.root / 'install-manifest.json'
    manifest = json.loads(path.read_bytes())
    records = [*manifest['hooks'], {**manifest['hooks'][0], 'client': 'unknown'}]
    return content_replaced(path, json.dumps({**manifest, 'hooks': records}).encode())


def blank_name(session):
    return installation_renamed(session, ' ')


def long_name(session):
    """257 bytes of UTF-8 in 129 characters."""
    return installation_renamed(session, 'é' * 128 + 'n')


def installation_renamed(session, name):
    path = session.root / 'install-manifest.json'
    manifest = json.loads(path.read_bytes())
    manifest['hooks'][0]['name'] = name
    return content_replaced(path, json.dumps(manifest).encode())


TOPICS_INVALID = 'channel client failed: session_membership_invalid\n'
MANIFEST_INVALID = 'channel client failed: session_manifest_invalid\n'
ROOT_REFUSES = 'channel client failed: check key permissions, input, state and service\n'
DAMAGED_MANIFESTS = (corrupt_manifest, unreadable_manifest, malformed_record, blank_name, long_name)
MANIFEST_DAMAGES = pytest.mark.parametrize('damage', DAMAGED_MANIFESTS)


def root_marks(session):
    """Every topic file of the session and the root's records of topics and installations."""
    root = session.root
    paths = [*session.folder.glob('topic-*.json'), root / 'joined-topics.json', root / 'install-manifest.json']
    return {path.name: file_mark(path) for path in paths}


@pytest.mark.parametrize('command, channel, names', [
    ('close', 'review', ['general']), ('connect', 'build', ['build', 'general', 'review']),
    ('open', 'build', ['build', 'general', 'review'])])
@pytest.mark.parametrize('damage, message', [
    (corrupt_topics, TOPICS_INVALID), (unreadable_topics, TOPICS_INVALID),
    (root_refusing_the_lock, ROOT_REFUSES), (root_refusing_the_write, ROOT_REFUSES),
    *((damage, MANIFEST_INVALID) for damage in DAMAGED_MANIFESTS)])
def test_a_client_root_that_cannot_be_used_changes_nothing_and_the_command_can_be_repeated(
        joined_session, monkeypatch, capsys, command, channel, names, damage, message):
    session = joined_session('claude')
    with damage(session):
        before = root_marks(session)
        failure = run_failing(session, monkeypatch, capsys, 'claude', command, channel)
        after = root_marks(session)
    session.invoke('claude', command, channel)
    posted = [request_line(request) for request in session.requests if request.method == 'POST']
    announcements = {'close': 1, 'connect': 1, 'open': 0}[command]
    assert (failure, after, topic_names(session), posted) == (
        (1, message), before, (names, [name + '/main' for name in names]), [('POST', '/sessions')] * announcements)


def test_a_blank_name_of_another_installation_fails_the_commands_of_this_project_too(joined_session, monkeypatch, capsys):
    session = joined_session('claude')
    path = session.root / 'install-manifest.json'
    manifest = json.loads(path.read_bytes())
    manifest['hooks'].append({**manifest['hooks'][0], 'project': '/another/project', 'name': ' '})
    path.write_text(json.dumps(manifest))
    before = root_marks(session)
    failures = [run_failing(session, monkeypatch, capsys, 'claude', *arguments)
                for arguments in (('close', 'review'), ('connect', 'build'), ('open', 'build'))]
    assert (failures, root_marks(session), session.presence) == ([(1, MANIFEST_INVALID)] * 3, before, [])


@pytest.mark.parametrize('name', ['', ' \t', 'é' * 128 + 'n'], ids=['empty', 'blank', '257 bytes'])
def test_connect_refuses_an_invalid_name_before_it_changes_anything(joined_session, monkeypatch, capsys, name):
    session = joined_session('claude')
    before = root_marks(session)
    code, error = run_failing(session, monkeypatch, capsys, 'claude', 'connect', 'build', '--name', name)
    after = root_marks(session)
    refused = len(session.requests)
    session.invoke('claude', 'connect', 'build', '--name', 'é' * 128)
    assert (code, error.splitlines()[-1], after, refused, [row['name'] for row in session.presence], topic_names(session)[0]) == (
        2, 'channels connect: error: argument --name: name must be nonblank and <=256 UTF-8 bytes', before, 0,
        ['é' * 128], ['build', 'general', 'review'])


def test_a_close_holds_the_project_and_the_topic_from_the_membership_write_to_the_removal(joined_session, monkeypatch):
    session = joined_session('claude')
    review = exchange.owned_state(session.directory, 'native-self', {'channel': 'review', 'conversation_id': 'main'})
    locks = [session.root / 'joined-topics.lock', review.with_suffix('.lock')]
    steps = []
    write, unlink = membership.atomic_write, Path.unlink
    def observed_write(path, *arguments, **settings):
        steps.append(('write', path.name, [exchange.probe_lock(lock) for lock in locks]))
        write(path, *arguments, **settings)
    def observed_unlink(path, **settings):
        if path == review:
            steps.append(('remove', path.name, [exchange.probe_lock(lock) for lock in locks]))
        unlink(path, **settings)
    monkeypatch.setattr(membership, 'atomic_write', observed_write)
    monkeypatch.setattr(Path, 'unlink', observed_unlink)
    session.invoke('claude', 'close', 'review')
    held = ['held', 'held']
    assert steps == [('write', 'joined-topics.json', held), ('remove', review.name, held)]


@pytest.mark.parametrize('remembered', [True, False])
def test_a_close_that_cannot_remove_the_topic_file_restores_the_joined_topics(joined_session, monkeypatch, capsys,
                                                                             remembered):
    session = joined_session('claude')
    joined_topics = session.root / 'joined-topics.json'
    if not remembered:
        joined_topics.unlink()
    before = joined_snapshot(session.root)
    with mode_changed(session.folder, 0o500):
        code, _ = run_failing(session, monkeypatch, capsys, 'claude', 'close', 'review')
    after = joined_snapshot(session.root)
    session.invoke('claude', 'close', 'review')
    assert (code, after, topic_names(session), len(session.presence)) == (1, before, (['general'], ['general/main']), 1)


def test_a_close_whose_restore_fails_raises_that_failure(joined_session, monkeypatch):
    session = joined_session('claude')
    write = membership.atomic_write
    refusal = OSError('synthetic restore failure')
    writes = iter([write, Mock(side_effect=refusal)])
    monkeypatch.setattr(membership, 'atomic_write', lambda *arguments, **settings: next(writes)(*arguments, **settings))
    with mode_changed(session.folder, 0o500), pytest.raises(OSError) as raised:
        session.invoke('claude', 'close', 'review')
    assert (raised.value, type(refusal.__context__), session.presence) == (refusal, PermissionError, [])


def lock_refused(path):
    """Whether another descriptor of PATH is refused its exclusive lock."""
    with path.open() as other:
        try:
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def test_a_close_restores_the_joined_topics_while_it_holds_the_project(joined_session, monkeypatch):
    session = joined_session('claude')
    lock = session.root / 'joined-topics.lock'
    restore = membership.restore_memberships
    during = []
    def observed_restore(*arguments):
        during.append(lock_refused(lock))
        restore(*arguments)
    monkeypatch.setattr(membership, 'restore_memberships', observed_restore)
    with mode_changed(session.folder, 0o500), pytest.raises(PermissionError):
        session.invoke('claude', 'close', 'review')
    assert (during, lock_refused(lock)) == ([True], False)


UNUSABLE_RECORDS = pytest.mark.parametrize('damage', [corrupt_manifest, blank_name])


@UNUSABLE_RECORDS
def test_a_session_without_a_client_works_beside_a_manifest_that_cannot_be_used(joined_session, capsys, damage):
    session = joined_session('claude')
    records = [session.root / 'joined-topics.json', session.root / 'install-manifest.json']
    with damage(session):
        before = [file_mark(path) for path in records]
        for command in (('connect', 'build', '--name', 'Research'), ('open', 'lab'), ('close', 'build'),
                        ('publish', 'general', '--text', 'work'), ('receive', 'general', '--timeout', '0'), ('status',)):
            capsys.readouterr()
            cli.run(options('--config', session.config, '--session-id', 'operator', *command))
        after = [file_mark(path) for path in records]
    status = json.loads(capsys.readouterr().out)
    assert (after, [row['topics'] for row in session.presence], 'hook_binding' in status, status['name_check']) == (
        before, [['build/main'], ['lab/main']], False, 'not_checked')


@pytest.mark.parametrize('command', [
    ('connect', 'build'), ('connect', 'build', '--name', 'Research'), ('open', 'build'), ('close', 'review'),
    ('publish', '--text', 'work'), ('receive', 'review', '--timeout', '0')], ids=' '.join)
@UNUSABLE_RECORDS
def test_a_native_session_id_selects_the_client_whose_manifest_cannot_be_used(joined_session, monkeypatch, capsys,
                                                                             damage, command):
    session = joined_session('claude')
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'native-self')
    sent = list(session.messages)
    with damage(session):
        before = root_marks(session)
        failure = run_failing_process(session, monkeypatch, capsys, '--session-id', 'native-self', *command)
        after = root_marks(session)
    assert (failure, after, session.presence, session.messages) == ((1, MANIFEST_INVALID), before, [], sent)


def test_a_native_session_id_alone_finds_the_name_and_the_topics_of_its_installation(named_connection_client, monkeypatch):
    session = named_connection_client
    monkeypatch.setenv('CODEX_THREAD_ID', 'native-self')
    cli.run(options('--config', str(session.root / 'config.json'), '--session-id', 'native-self', 'connect', 'review'))
    assert ([row.get('name') for row in session.presence], membership.read_memberships(session.root)) == (
        ['검사 agent'], {str(session.root): {'codex': ['general/main', 'review/main']}})


@pytest.mark.parametrize('state', ['connected', 'waiting', 'active', 'closed'])
@UNUSABLE_RECORDS
def test_the_body_of_an_announcement_is_refused_beside_a_manifest_that_cannot_be_used(joined_session, damage, state):
    session = joined_session('claude')
    selected = session.select('claude', 'status')
    with damage(session), pytest.raises(setup.ManifestInvalid, match='^session_manifest_invalid$'):
        cli.presence_payload(selected, state)


def corrupt_manifest_after(session, monkeypatch, step):
    """The manifest becomes unusable when the client's function named STEP returns, right before an announcement."""
    function = getattr(cli, step)
    def corrupt_when_done(*arguments):
        result = function(*arguments)
        (session.root / 'install-manifest.json').write_bytes(b'{')
        return result
    monkeypatch.setattr(cli, step, corrupt_when_done)


@pytest.mark.parametrize('command, step', [(('connect', 'lab'), 'reception_report'), (('close', 'review'), 'close_topic')],
                         ids=['connect', 'close'])
def test_a_command_whose_manifest_breaks_before_its_announcement_fails_and_sends_none(joined_session, monkeypatch, command, step):
    session = joined_session('claude')
    corrupt_manifest_after(session, monkeypatch, step)
    failure = failure_of(session.invoke, 'claude', *command)
    assert (type(failure), session.presence) == (setup.ManifestInvalid, [])


def test_a_close_of_the_last_topic_whose_manifest_breaks_before_its_announcement_sends_none(joined_session, monkeypatch):
    session = joined_session('claude')
    session.invoke('claude', 'ack', 'general', '--message-id', '2-0')
    session.invoke('claude', 'close', 'general')
    session.presence.clear()
    corrupt_manifest_after(session, monkeypatch, 'close_topic')
    failure = failure_of(session.invoke, 'claude', 'close', 'review')
    assert (type(failure), session.presence) == (setup.ManifestInvalid, [])


def test_a_waiting_cycle_whose_manifest_breaks_before_its_announcement_sends_none(joined_session, monkeypatch):
    session = joined_session('claude')
    corrupt_manifest_after(session, monkeypatch, 'cycle_key')
    monkeypatch.setattr(cli, 'poll_live_topics', AsyncMock(return_value=[]))
    failure = failure_of(cli.watch_once, session.select('claude', 'watch'), None)
    assert (type(failure), session.presence) == (setup.ManifestInvalid, [])


@UNUSABLE_RECORDS
def test_a_handoff_beside_a_manifest_that_cannot_be_used_sends_nothing_and_is_recorded(joined_session, damage):
    session = joined_session('claude')
    session.record('waiting', NOW - 30)
    selected = session.select('claude', 'watch')
    with damage(session):
        failure = failure_of(cli.record_handoff, selected, 'synthetic-connection-key')
    assert (failure, session.presence, cli.last_callback(selected)['state']) == (None, [], 'notified')


def end_window(session, monkeypatch):
    """Run the SessionEnd callback of this process, which stands for the window's Claude process."""
    event = {'session_id': 'native-self', 'hook_event_name': 'SessionEnd', 'cwd': str(session.root)}
    monkeypatch.setattr('sys.stdin', io.StringIO(json.dumps(event)))
    return cli.run_hook(options('--config', session.config, '--client', 'claude', 'hook'))


@UNUSABLE_RECORDS
def test_a_window_that_ends_beside_a_manifest_that_cannot_be_used_is_announced_closed_without_a_name(
        joined_session, monkeypatch, damage):
    session = joined_session('claude')
    with damage(session):
        status = end_window(session, monkeypatch)
    assert (status, [{**row, 'topics': sorted(row['topics'])} for row in session.presence]) == (
        0, [{'session_id': 'native-self', 'client': 'claude', 'state': 'closed', 'ttl_seconds': cli.CLOSED_LEASE_SECONDS,
             'topics': ['general/main', 'review/main']}])


@UNUSABLE_RECORDS
def test_a_window_that_ends_beside_a_manifest_that_cannot_be_used_reads_its_topics_once(joined_session, monkeypatch, damage):
    session = joined_session('claude')
    read = Mock(wraps=exchange.read_states)
    monkeypatch.setattr(exchange, 'read_states', read)
    with damage(session):
        end_window(session, monkeypatch)
    assert (read.call_count, [row['state'] for row in session.presence]) == (1, ['closed'])


def test_a_window_that_ends_beside_a_usable_manifest_is_announced_closed_with_its_name(joined_session, monkeypatch):
    session = joined_session('claude')
    root = session.root
    named = {**setup.binding_record(root, root, 'claude'), 'created': [], 'name': '검사 agent'}
    setup.record_ownership(root, setup.manifest_data(root), named)
    end_window(session, monkeypatch)
    assert [(row['state'], row.get('name')) for row in session.presence] == [('closed', '검사 agent')]


@pytest.mark.parametrize('failure', [OSError, ValueError])
def test_a_window_whose_name_lookup_fails_for_another_reason_than_its_manifest_announces_nothing(joined_session, monkeypatch,
                                                                                                failure):
    session = joined_session('claude')
    lookup = Mock(side_effect=failure)
    monkeypatch.setattr(cli, 'session_name', lookup)
    status = end_window(session, monkeypatch)
    assert (status, lookup.call_count, session.presence) == (0, 1, [])


def test_a_window_that_ends_beside_a_corrupt_manifest_and_another_live_window_announces_nothing(
        joined_session, monkeypatch, later_process):
    session = joined_session('claude')
    pointer = exchange.client_pointer(session.directory, later_process.pid)
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text('native-self')
    with corrupt_manifest(session):
        status = end_window(session, monkeypatch)
    assert (status, session.presence) == (0, [])


@MANIFEST_DAMAGES
def test_status_beside_a_manifest_that_cannot_be_used_reports_it_and_keeps_the_rest(joined_session, damage):
    session = joined_session('claude')
    sound = session.invoke('claude', 'status')
    with damage(session):
        damaged = session.invoke('claude', 'status')
    binding = damaged['hook_binding']
    assert (sound['name_check'], damaged['name_check'], damaged['reception'], binding['reason'], binding['path'],
            damaged['install_command'], damaged['uninstall_command'], damaged['topics']) == (
        'not_checked', 'failed', 'hook_invalid', 'binding_unreadable_or_invalid',
        str(session.root / 'install-manifest.json'), None, None, sound['topics'])


@pytest.mark.parametrize('arguments', [('publish', '--text', 'work'), ('receive', 'review', '--timeout', '0')])
def test_publish_and_receive_fail_beside_a_manifest_that_cannot_be_used(joined_session, monkeypatch, capsys, arguments):
    session = joined_session('claude')
    sent = list(session.messages)
    with corrupt_manifest(session):
        before = root_marks(session)
        failure = run_failing(session, monkeypatch, capsys, 'claude', *arguments)
        after = root_marks(session)
    assert (failure, after, session.messages) == ((1, MANIFEST_INVALID), before, sent)


@mark.parametrize('arguments', [
    ('receive', '--cursor', '0-0'),
    ('--session-id', 'native-self', 'receive', '--all-conversations'),
    ('--session-id', 'native-self', 'receive', 'review')])
def test_receive_refuses_a_damaged_installation_before_any_request(joined_session, monkeypatch, capsys, arguments):
    session = joined_session('claude')
    with corrupt_manifest(session):
        before = root_marks(session)
        failure = run_failing_process(session, monkeypatch, capsys, '--client', 'claude', *arguments)
        after = root_marks(session)
    assert (failure, session.requests, after) == ((1, MANIFEST_INVALID), [], before)


@mark.parametrize('arguments', [
    ('receive', '--cursor', '0-0'),
    ('receive', '--cursor', '1-0', '--all-conversations'),
    ('--session-id', 'native-self', 'receive', '--all-conversations'),
    ('--session-id', 'native-self', 'receive', 'review')])
def test_receive_refuses_a_manifest_damaged_during_the_read(joined_session, capsys, arguments):
    session = joined_session('claude')
    before = local_state(session)
    selected = options('--config', session.config, '--client', 'claude', *arguments, '--timeout', '0')
    on_read = session.on_read
    on_read.append(lambda: damaged_manifest(session))
    with raises(setup.ManifestInvalid, match='^session_manifest_invalid$'):
        cli.run(selected)
    output = capsys.readouterr()
    assert (output.out, local_state(session)) == ('', before)


def cursor_answer(cursor):
    return httpx.Response(200, json={'cursor': cursor})


def page_answer(cursor, *rows):
    return httpx.Response(200, json={'cursor': cursor, 'messages': rows})


def reply_row(identifier, target):
    return {'id': identifier, 'session_id': 'peer', 'conversation_id': 'main', 'text': 'reply', 'reply_to': target}


def interrupted_answers(session, sent, remaining):
    """Damage the installation while the last permitted request is in flight."""
    yield from sent[:-1]
    damaged_manifest(session)
    yield sent[-1]
    yield from remaining


@mark.parametrize('interruption', [
    ((), [cursor_answer('0-0')], [httpx.Response(503)]),
    ((), [cursor_answer('0-0'), page_answer('1-0')], [httpx.Response(503)]),
    ((), [cursor_answer('0-0'), page_answer('1-0')],
     [cursor_answer('2-0'), page_answer('2-0', {'id': '2-0', 'text': 'later'})]),
    ((), [cursor_answer('2-0'), page_answer('1-0')], [httpx.Response(503)]),
    (('--session-id', 'native-self'), [cursor_answer('2-0'), page_answer('2-0', reply_row('2-0', '1-0'))],
     [httpx.Response(503)]),
    (('--session-id', 'native-self'),
     [cursor_answer('4-0'), page_answer('4-0', reply_row('3-0', '1-0'), reply_row('4-0', '2-0')), page_answer('1-0')],
     [httpx.Response(503)])],
    ids=['cursor', 'wait-error', 'wait-row', 'scan', 'first-lookup', 'next-lookup'])
def test_receive_refuses_every_further_request_after_damage(joined_session, monkeypatch, capsys, interruption):
    flags, sent, remaining = interruption
    session = joined_session('claude')
    server = Mock(side_effect=interrupted_answers(session, sent, remaining))
    transport = MockTransport(server)
    monkeypatch.setattr(httpx, 'Client', partial(HTTP_CLIENT, transport=transport))
    monkeypatch.setattr(httpx, 'AsyncClient', partial(AsyncClient, transport=transport))
    command = ['channels', '--config', session.config, '--client', 'claude', *flags]
    monkeypatch.setattr('sys.argv', [*command, 'receive', '--cursor', '0-0', '--timeout', '30'])
    before = local_state(session)
    with raises(SystemExit) as stopped:
        cli.main()
    exited = stopped.value
    output = capsys.readouterr()
    observed = exited.code, output, local_state(session)
    assert (observed, server.call_count) == ((1, ('', MANIFEST_INVALID), before), len(sent))


@mark.parametrize('client', KNOWN_CLIENTS)
def test_history_without_a_session_keeps_rows_unmarked_after_repair(joined_session, capsys, client):
    session = joined_session('claude')
    register_project(session, 'agy')
    arguments = ('--config', session.config, '--client', client, 'receive', '--cursor', '0-0', '--timeout', '0')
    cli.run(options(*arguments))
    original = capsys.readouterr()
    with corrupt_manifest(session), raises(setup.ManifestInvalid):
        cli.run(options(*arguments))
    cli.run(options(*arguments))
    restored = capsys.readouterr()
    text, _ = restored
    page = json.loads(text)
    assert (restored, page['messages'], 'unconfirmed' in page) == (original, session.messages, False)


@mark.parametrize('client', KNOWN_CLIENTS)
def test_history_without_a_session_or_manifest_needs_no_installation(client_session, capsys, client):
    session = client_session
    root = session.root
    manifest = root / setup.MANIFEST_FILE
    manifest.unlink()
    selected = options('--config', session.config, '--client', client, 'receive', '--cursor', '0-0', '--timeout', '0')
    cli.run(selected)
    text, _ = capsys.readouterr()
    page = json.loads(text)
    assert (page['messages'], page['reception'], 'unconfirmed' in page) == (session.messages, 'hook_missing', False)


def test_history_without_a_selected_client_skips_the_manifest(client_session, monkeypatch, capsys):
    session = client_session
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    monkeypatch.setenv('CODEX_THREAD_ID', 'codex-id')
    read = Mock(wraps=setup.installed_manifest)
    monkeypatch.setattr(setup, 'installed_manifest', read)
    selected = options('--config', session.config, 'receive', '--cursor', '0-0', '--timeout', '0')
    with corrupt_manifest(session):
        cli.run(selected)
    text, _ = capsys.readouterr()
    page = json.loads(text)
    observed = read.call_count, page['messages'], page['reception']
    assert observed == (0, session.messages, 'not_open')


@MANIFEST_DAMAGES
def test_a_receiver_beside_a_manifest_that_cannot_be_used_reports_an_outage_and_listens_after_repair(
        joined_session, monkeypatch, damage):
    session = joined_session('claude')
    selected = session.select('claude', 'watch')
    monkeypatch.setattr(cli.os, 'getppid', os.getpid)
    monkeypatch.setattr(cli.signal, 'signal', lambda *arguments: None)
    damaged = contextlib.ExitStack()
    damaged.enter_context(damage(session))
    observed = []
    def repair_after_the_failed_cycle(delay):
        record = cli.last_callback(selected)
        observed.append((record['state'], record['outage']['cause'], list(session.presence)))
        damaged.close()
    async def uninstall_while_polling(*arguments):
        manifest = setup.manifest_data(session.root)
        setup.write_manifest(session.root, {**manifest, 'hooks': []})
        return []
    monkeypatch.setattr(cli.time, 'sleep', repair_after_the_failed_cycle)
    monkeypatch.setattr(cli, 'poll_live_topics', uninstall_while_polling)
    status = cli.run(selected)
    assert (status, observed, [row['state'] for row in session.presence]) == (
        0, [('error', 'the receiver cannot read its key, state or installation record', [])], ['waiting', 'closed'])


def sound_manifest(session):
    return contextlib.nullcontext()


@pytest.mark.parametrize('manifest', [sound_manifest, corrupt_manifest, blank_name])
def test_an_installed_watch_without_a_client_ends_closed_whatever_the_manifest_holds(joined_session, monkeypatch, manifest):
    session = joined_session('claude')
    without_records = {**setup.manifest_data(session.root), 'hooks': []}
    cli.run(options('--config', session.config, '--session-id', 'operator', 'open', 'lab'))
    monkeypatch.setattr(cli.os, 'getppid', os.getpid)
    monkeypatch.setattr(cli.signal, 'signal', lambda *arguments: None)
    async def end_a_receiver_that_listens(*arguments):
        setup.write_manifest(session.root, without_records)
        return []
    monkeypatch.setattr(cli, 'poll_live_topics', end_a_receiver_that_listens)
    monkeypatch.setattr(cli.time, 'sleep', lambda delay: pytest.fail('the receiver retries instead of ending'))
    with manifest(session):
        status = cli.run(options('--config', session.config, '--session-id', 'operator', 'watch'))
    assert (status, [row['state'] for row in session.presence]) == (0, ['closed'])


def test_a_watch_without_a_configuration_is_never_ended_as_removed():
    assert not cli.binding_removed(options('--session-id', 'operator', 'watch'))


def test_a_receive_loop_that_ends_while_its_window_lives_beside_a_corrupt_manifest_announces_nothing(named_connection_client, monkeypatch):
    session = named_connection_client
    selected, _ = receiver_during_removal(session, monkeypatch, [])
    before = list(session.presence)
    monkeypatch.setattr(cli, 'watch_cycles', lambda options, start, owner: 0)
    with corrupt_manifest(session):
        status = cli.run_receiver(selected, cli.ContinuingStart())
    assert (status, session.presence) == (0, before)


def test_a_notice_stays_due_beside_a_corrupt_manifest(named_connection_client):
    session = named_connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 1)
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'watch')
    notices, _ = cli.watch_once(selected, 'synthetic-connection-key')
    with corrupt_manifest(session):
        due = cli.pending_notices(selected, notices)
    assert (len(due), due) == (1, notices)


def connected_while_its_topic_ends(session, monkeypatch, reading):
    """What a first connect to review for DEADLINE_SECONDS announces when the clock passes them at READING."""
    for path in exchange.list_states(session.directory, 'native-self'):
        path.unlink()
    with monkeypatch.context() as patched:
        patched.setattr(time, 'time', clock_past_the_deadline(reading))
        session.invoke('claude', 'connect', 'review', '--timeout', str(DEADLINE_SECONDS))
    state, lease, topics = announced(session)
    return state, lease, tuple(topics)


@pytest.mark.parametrize('state, listening', [('notified', ACTIVE), ('waiting', WAITING)])
def test_a_connect_whose_topic_ends_before_the_announcement_never_listens_without_a_topic(client_session, monkeypatch,
                                                                                          state, listening):
    register_project(client_session, 'claude')
    client_session.invoke('claude', 'connect', 'review')
    client_session.record(state, NOW - 30)
    outcomes = {connected_while_its_topic_ends(client_session, monkeypatch, reading)
                for reading in range(1, CLOCK_READINGS)}
    assert outcomes == {(*listening, ('review/main',)), (*CONNECTED_FOR_CONNECT, ())}


def test_closing_the_last_topic_after_a_notice_announces_closed(client_session):
    client_session.install('claude')
    client_session.invoke('claude', 'connect', 'general')
    client_session.record('notified', NOW - 120)
    client_session.invoke('claude', 'close', 'general')
    assert announced(client_session) == ('closed', cli.CLOSED_LEASE_SECONDS, [])


def request_line(request):
    url = request.url
    path = url.path
    return request.method, path


@pytest.mark.parametrize('arguments, name, first_request', [
    (('connect', 'build'), '검사 agent', ('GET', '/channels/build/cursor')),
    (('connect', 'build', '--name', 'label'), 'label', ('GET', '/channels/build/cursor')),
    (('close', 'review'), '검사 agent', ('GET', '/status')),
])
def test_connect_and_close_add_no_request_and_keep_the_name(named_connection_client, client_session, arguments, name,
                                                           first_request):
    client_session.install('codex')
    client_session.invoke('codex', 'connect', 'general')
    client_session.invoke('codex', 'connect', 'review')
    client_session.record('waiting', NOW - 30)
    requests = client_session.requests
    requests.clear()
    client_session.invoke('codex', *arguments)
    latest = client_session.presence[-1]
    assert ([request_line(request) for request in requests], latest['name']) == (
        [first_request, ('POST', '/sessions')], name)


RECEIVER_PROCESS = 11111
OTHER_PROCESS = 22222


def agy_turn(session, monkeypatch, receiver, asking):
    """Join general, start RECEIVER over the session as a watch in RECEIVER_PROCESS, then connect and close review
    from ASKING."""
    session.install('agy')
    session.invoke('agy', 'connect', 'general')
    selected = session.select('agy', 'status')
    monkeypatch.setattr(os, 'getppid', lambda: RECEIVER_PROCESS)
    monkeypatch.setenv('AGY_PID', str(asking))
    with receiver(selected, session.folder):
        cli.record_hook(selected, 'waiting')
        connected = session.invoke('agy', 'connect', 'review')
        after_connect = announced(session)
        session.invoke('agy', 'close', 'review')
    return connected['reception'], after_connect, announced(session)


def stopped_receiver(selected, directory):
    return contextlib.nullcontext()


def legacy_receiver(selected, directory):
    return exchange.receiver_slot(directory)


def test_agy_connect_and_close_beside_its_watch_announce_waiting(client_session, monkeypatch):
    assert agy_turn(client_session, monkeypatch, cli.receiver_slot, RECEIVER_PROCESS) == (
        'waiting', (*WAITING, ['general/main', 'review/main']), (*WAITING, ['general/main']))


@pytest.mark.parametrize('receiver, asking, reception', [
    (cli.receiver_slot, OTHER_PROCESS, 'other_process'),
    (legacy_receiver, OTHER_PROCESS, 'owner_unknown'),
    (stopped_receiver, RECEIVER_PROCESS, 'receiver_stopped'),
])
def test_agy_connect_and_close_without_its_own_listening_watch_announce_connected(client_session, monkeypatch,
                                                                                  receiver, asking, reception):
    assert agy_turn(client_session, monkeypatch, receiver, asking) == (
        reception, (*CONNECTED_FOR_CONNECT, ['general/main', 'review/main']), (*CONNECTED_FOR_CLOSE, ['general/main']))


def test_status_reports_the_configured_url(connection_client):
    assert connection_client.invoke('status')['url'] == 'http://synthetic-service'


def test_status_run_from_source_reports_no_client_version(connection_client):
    assert connection_client.invoke('status')['client_version'] is None


SHARED_NAME = '검사 agent'
# The connection fixtures replace cli.session_list_process; this is the real one.
SESSION_LIST_PROCESS = cli.session_list_process


def listed(session_id='peer', client='agy', name=SHARED_NAME, state='waiting'):
    return {'session_id': session_id, 'client': client, 'name': name, 'state': state, 'last_seen_ms': 5,
            'ttl_seconds': 90, 'expires_at_ms': 90005, 'topics': ['general/main']}


def session_list_reads(session):
    return [request for request in session.requests if (request.method, request.url.path) == ('GET', '/sessions')]


@pytest.mark.parametrize('state', ['waiting', 'away'])
def test_status_reports_a_name_listed_for_another_client_kind(named_connection_client, state):
    session = named_connection_client
    session.presence.append(listed(state=state))
    result = session.invoke('status')
    assert (result['name_check'], result['name_shared_count'], result['name_shared_with'], result['name_notice']) == (
        'shared', 1, [{'client': 'agy', 'session_id': 'peer', 'state': state, 'last_seen_ms': 5}],
        cli.NAME_SHARED_NOTICE.format(kinds='agy'))


def test_status_reports_at_most_the_row_bound_and_counts_all(named_connection_client):
    session = named_connection_client
    total = cli.NAME_SHARED_ROWS + 5
    session.presence.extend(listed(session_id='peer-' + str(index)) for index in range(total))
    result = session.invoke('status')
    assert (result['name_shared_count'], [row['session_id'] for row in result['name_shared_with']]) == (
        total, ['peer-' + str(index) for index in range(cli.NAME_SHARED_ROWS)])


def test_status_prints_ascii_json_when_a_value_holds_non_ascii_text(named_connection_client, capsys):
    session = named_connection_client
    session.presence.append(listed(session_id='peer-검사'))
    cli.run(options('--config', str(session.root / 'config.json'), '--client', 'codex', '--session-id', 'native-self',
                    'status'))
    printed = capsys.readouterr().out
    assert (printed.isascii(), json.loads(printed)['name_shared_with'][0]['session_id']) == (True, 'peer-검사')


@pytest.mark.parametrize('row', [
    listed(client='codex'),
    listed(client=None),
    {key: value for key, value in listed().items() if key != 'client'},
    listed(client='cli'),
    listed(client=['agy']),
    listed(session_id='native-self'),
    listed(name='another agent'),
], ids=['same-kind', 'null-kind', 'no-kind', 'plain-cli', 'list-kind', 'this-session', 'other-name'])
def test_status_does_not_report_rows_outside_the_decidable_scope(named_connection_client, row):
    session = named_connection_client
    session.presence.append(row)
    result = session.invoke('status')
    assert (result['name_check'], 'name_shared_with' in result, 'name_notice' in result) == ('unique', False, False)


def test_status_without_an_installed_name_reads_no_session_list(connection_client):
    session = connection_client
    result = session.invoke('status')
    assert (result['name_check'], session_list_reads(session)) == ('not_checked', [])


def test_status_without_a_client_reads_no_session_list(named_connection_client, capsys):
    session = named_connection_client
    cli.run(options('--config', str(session.root / 'config.json'), '--session-id', 'plain', 'status'))
    result = json.loads(capsys.readouterr().out)
    assert (result['name_check'], session_list_reads(session)) == ('not_checked', [])


def test_status_with_a_client_and_no_session_checks_the_name(named_connection_client, capsys):
    session = named_connection_client
    session.presence.append(listed())
    cli.run(options('--config', str(session.root / 'config.json'), '--client', 'codex', 'status'))
    result = json.loads(capsys.readouterr().out)
    assert (result['session'], result['name_check'], len(session_list_reads(session))) == ('session_missing', 'shared', 1)


def test_status_with_two_native_sessions_and_no_client_reads_no_session_list(named_connection_client, monkeypatch,
                                                                              capsys):
    # The variable left unset names the installed client kind, so matching it against no session ID would select it.
    session = named_connection_client
    session.presence.append(listed())
    monkeypatch.setenv('CLAUDE_CODE_SESSION_ID', 'claude-id')
    monkeypatch.setenv('ANTIGRAVITY_CONVERSATION_ID', 'agy-id')
    cli.run(options('--config', str(session.root / 'config.json'), 'status'))
    result = json.loads(capsys.readouterr().out)
    assert (result['session'], result['name_check'], session_list_reads(session)) == ('session_ambiguous', 'not_checked', [])


def test_peers_child_gets_the_key_file_and_never_the_key(named_connection_client):
    session = named_connection_client
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', 'status')
    command = cli.peers_command(selected)
    assert (session.key.read_text() in ' '.join(command), '--key-file=' + str(session.key) in command, command[-1]) == (
        False, True, 'peers')


@pytest.mark.parametrize('module_name, entry', [('__main__', ['-m', 'polyagent_channels.cli']),
                                                 ('polyagent_channels.cli', [sys.argv[0]])])
def test_peers_child_starts_the_client_the_way_status_was_started(named_connection_client, monkeypatch, module_name, entry):
    session = named_connection_client
    monkeypatch.setattr(cli, '__name__', module_name)
    command = cli.peers_command(options('--config', str(session.root / 'config.json'), '--client', 'codex', 'status'))
    assert command[1:1 + len(entry)] == entry


def test_peers_child_resolves_the_installation_and_service_of_its_status(named_connection_client, monkeypatch, tmp_path):
    session = named_connection_client
    monkeypatch.setenv('CHANNEL_URL', 'http://127.0.0.1:9')
    monkeypatch.setenv('CHANNEL_KEY_FILE', str(tmp_path / 'other.key'))
    monkeypatch.setenv('CHANNEL_STATE_DIR', str(tmp_path / 'elsewhere/other-state'))
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex', 'status')
    child = options(*cli.peers_command(selected)[2:])
    resolved = lambda chosen: (cli.command_root(chosen), chosen.url, chosen.key_file, chosen.state_dir)
    assert resolved(child) == resolved(selected)


def test_peers_child_prints_utf8_whatever_encoding_the_environment_names(named_connection_client, monkeypatch):
    session = named_connection_client
    monkeypatch.setenv('PYTHONIOENCODING', 'ascii')
    started = []
    monkeypatch.setattr(cli.subprocess, 'run', lambda command, **settings: started.append(settings['env']))
    SESSION_LIST_PROCESS(options('--config', str(session.root / 'config.json'), '--client', 'codex', 'status'))
    assert (started[0]['PYTHONIOENCODING'], started[0]['PYTHONUTF8']) == ('utf-8', '1')


def child_timed_out(selected):
    raise subprocess.TimeoutExpired(cli.peers_command(selected), cli.NAME_CHECK_TIMEOUT_SECONDS)


def child_not_started(selected):
    raise FileNotFoundError('synthetic missing interpreter')


def child_undecodable(selected):
    raise UnicodeDecodeError('utf-8', b'\xff', 0, 1, 'synthetic output')


def child_failed(selected):
    return subprocess.CompletedProcess(cli.peers_command(selected), 1, stdout='',
                                       stderr='channel client failed: service_unreachable\n')


@pytest.mark.parametrize('outcome', [child_timed_out, child_not_started, child_undecodable, child_failed],
                         ids=['deadline', 'start-failure', 'undecodable', 'non-zero-exit'])
def test_failed_name_check_child_leaves_the_rest_of_status_unchanged(named_connection_client, monkeypatch, outcome):
    session = named_connection_client
    expected = {**session.invoke('status'), 'name_check': 'failed'}
    monkeypatch.setattr(cli, 'session_list_process', outcome)
    assert session.invoke('status') == expected


def unavailable(request):
    return httpx.Response(503, json={'error': 'Redis unavailable'})


def answer(content):
    return lambda request: httpx.Response(200, content=content)


@pytest.mark.parametrize('failure', [
    unavailable, answer(b'not json'), answer(b'[]'), answer(b'{"sessions": {}}'),
    answer(b'{"sessions": ["row"]}'), answer(b'{}'),
], ids=['503', 'not-json', 'list-body', 'sessions-object', 'row-not-object', 'no-sessions'])
def test_failed_name_check_leaves_the_rest_of_status_unchanged(named_connection_client, failure):
    session = named_connection_client
    expected = {**session.invoke('status'), 'name_check': 'failed'}
    session.on_sessions.append(failure)
    assert session.invoke('status') == expected


def test_status_and_publish_do_not_announce_presence(connection_client):
    session = connection_client
    session.invoke('status')
    session.invoke('publish', '--text', 'one-way message')
    assert session.presence == []


def test_peers_lists_service_announcements_and_close_retires_last_topic(connection_client):
    session = connection_client
    session.invoke('connect')
    peers = session.invoke('peers')
    session.invoke('close')
    assert (peers['sessions'][0]['client'] == 'codex' and session.requests[-1].url.path == '/sessions'
            and session.presence[-1]['state'] == 'closed' and session.presence[-1]['ttl_seconds'] == 1)


def test_publish_opens_no_reception_and_returns_no_text(connection_client):
    session = connection_client
    result = session.invoke('publish', '--text', 'one-way message')
    live = [path for path in exchange.list_states(session.directory, 'native-self')
            if exchange.read_state(path)['deadline'] > time.time()]
    assert live == [] and result['reception_open'] is False and result['reception'] == 'not_open' and 'text' not in result


def test_publish_keeps_an_open_topic_untouched(connection_client):
    session = connection_client
    session.invoke('open')
    before = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    result = session.invoke('publish', '--text', 'message')
    assert before == {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')} and result['reception_open'] is True


def longest_state(pending_count):
    """A topic state with the longest identifiers and PENDING_COUNT unconfirmed message IDs."""
    target = {'channel': 'c' * 128, 'conversation_id': 'v' * 128, 'cursor': '1794373367910-0'}
    state = exchange.new_state('s' * 256, target, 60)
    return {**state, 'pending': [f'1794373367910-{number}' for number in range(1, pending_count + 1)]}


def test_two_pages_of_unconfirmed_work_with_the_longest_names_stay_readable(tmp_path):
    state = longest_state(200)
    open_exchange(tmp_path, state['session_id'], state)
    assert exchange.read_state(exchange.owned_state(tmp_path, state['session_id']))['pending'] == state['pending']


def test_state_too_large_to_read_back_is_refused(tmp_path):
    open_exchange(tmp_path, 's' * 256, longest_state(1))
    with pytest.raises(ValueError, match='session_state_full'):
        exchange.write_state(exchange.owned_state(tmp_path, 's' * 256), longest_state(1000))


def test_refused_state_leaves_the_saved_one_readable(tmp_path):
    open_exchange(tmp_path, 's' * 256, longest_state(1))
    path = exchange.owned_state(tmp_path, 's' * 256)
    with contextlib.suppress(ValueError):
        exchange.write_state(path, longest_state(1000))
    assert exchange.read_state(path)['pending'] == ['1794373367910-1']


def test_failed_publish_leaves_no_state(connection_client, monkeypatch):
    session = connection_client
    monkeypatch.setattr(cli, 'post_message', lambda *args: ([], httpx.Response(503)))
    with pytest.raises(ValueError, match='HTTP 503'):
        session.invoke('publish', '--text', 'failed request')
    assert exchange.list_states(session.directory, 'native-self') == []


def test_reply_after_publish_is_not_skipped_by_a_later_connect(connection_client):
    session = connection_client
    published = session.invoke('publish', '--text', 'request')
    session.messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'fast reply'})
    connected = session.invoke('connect')
    received = session.invoke('receive', '--timeout', '0')
    assert (connected['topics'][0]['cursor'] == published['id'] and connected['topics'][0]['notified'] == published['id']
            and [row['text'] for row in received['messages']] == ['fast reply'])


def test_receive_after_publish_reads_the_reply_without_joining(connection_client):
    session = connection_client
    session.invoke('publish', '--text', 'request')
    session.messages.append({'id': '3-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'reply'})
    received = session.invoke('receive', '--timeout', '0')
    assert [row['text'] for row in received['messages']] == ['reply'] and received['reception_open'] is False


def test_key_stdin_on_a_terminal_reads_without_echo(tmp_path, monkeypatch):
    stream = io.StringIO()
    monkeypatch.setattr(stream, 'isatty', lambda: True)
    monkeypatch.setattr('sys.stdin', stream)
    monkeypatch.setattr(cli.getpass, 'getpass', lambda prompt: 'synthetic-terminal-key')
    assert cli.key_input(options('--key-file', str(tmp_path / 'key'), 'key', '--stdin')) == 'synthetic-terminal-key'


def test_unknown_recipient_remedy_allows_reply_to_unannounced_author(connection_client):
    session = connection_client
    with pytest.raises(ValueError) as refused:
        session.invoke('publish', '--text', 'answer', '--reply-to', '1-0', '--to', 'old-peer')
    after_refusal = list(session.messages)
    session.invoke('publish', '--text', 'answer', '--reply-to', '1-0')
    reply = session.messages[-1]
    assert (str(refused.value), len(after_refusal), reply['reply_to'], reply.get('to'), reply['text']) == (
        'recipient_unknown: choose another session announced on this topic using peers; '
        'for a reply to the author, keep reply_to and omit to.', 1, '1-0', None, 'answer')


def test_publish_tool_recipient_guidance_matches_announced_topic_peer(connection_client, monkeypatch):
    from polyagent_channels import stdio_tools

    session = connection_client
    session.presence.append({'session_id': 'peer-session', 'name': 'peer', 'topics': ['general/main']})
    listed = stdio_tools.respond(None, {'method': 'tools/list'}, None)['tools']
    publish = next(tool for tool in listed if tool['name'] == 'publish')
    description = publish['inputSchema']['properties']['to']['description']
    peers = session.invoke('peers')['sessions']
    arguments, text = stdio_tools.cli_arguments('publish', {'text': 'hello', 'to': peers[0]['name']})
    monkeypatch.setattr(sys, 'stdin', io.StringIO(text))
    session.invoke(*arguments)
    assert (stdio_tools.RECIPIENT_REQUIREMENT in description, session.messages[-1]['to'],
            session.messages[-1]['session_id'], session.messages[-1]['text']) == (True, 'peer', 'native-self', 'hello')


@pytest.fixture
def fresh_tls_context():
    """A process before its first client."""
    cli.tls_context.cache_clear()
    yield
    cli.tls_context.cache_clear()


def tls_settings(context):
    return (context.get_ca_certs(), context.verify_mode, context.check_hostname, context.options, context.verify_flags,
            context.minimum_version, context.maximum_version, context.protocol)


def refuse_bundle_file():
    pytest.fail('the CA bundle must not be read through a file')


def test_tls_context_loads_httpx_certificates_from_memory(monkeypatch, fresh_tls_context):
    # httpx's default context follows these variables; the expectation is its context without them.
    for name in ('SSL_CERT_FILE', 'SSL_CERT_DIR'):
        monkeypatch.delenv(name, raising=False)
    expected = tls_settings(httpx.create_ssl_context())
    monkeypatch.setattr(certifi, 'where', refuse_bundle_file)
    assert tls_settings(cli.tls_context()) == expected


def test_one_tls_context_serves_the_whole_process(fresh_tls_context):
    assert cli.tls_context() is cli.tls_context()


def self_signed_server(directory):
    """A TLS listener on 127.0.0.1 whose certificate no public CA signed."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, 'synthetic self-signed')])
    now = datetime.datetime.now(datetime.timezone.utc)
    certificate = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
                   .serial_number(x509.random_serial_number()).not_valid_before(now - datetime.timedelta(minutes=1))
                   .not_valid_after(now + datetime.timedelta(hours=1))
                   .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), False)
                   .sign(key, hashes.SHA256()))
    (directory / 'server.pem').write_bytes(certificate.public_bytes(serialization.Encoding.PEM) + key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / 'server.pem')
    listener = socket.create_server(('127.0.0.1', 0))
    def serve():
        with contextlib.suppress(OSError), context.wrap_socket(listener.accept()[0], server_side=True) as connection:
            connection.recv(1)
    threading.Thread(target=serve, daemon=True).start()
    return listener


def test_self_signed_server_is_refused(tmp_path, fresh_tls_context):
    with (self_signed_server(tmp_path) as listener, cli.http_client(timeout=5) as client,
          pytest.raises(httpx.ConnectError, match='CERTIFICATE_VERIFY_FAILED')):
        client.get('https://127.0.0.1:' + str(listener.getsockname()[1]) + '/status')


@pytest.mark.parametrize('command', [['status'], ['listen', 'general']])
def test_an_untrusted_certificate_is_named_as_the_cause(monkeypatch, capsys, tmp_path, fresh_tls_context, command):
    with self_signed_server(tmp_path) as listener:
        url = 'https://127.0.0.1:' + str(listener.getsockname()[1])
        result = failed_command(monkeypatch, capsys, tmp_path, url, *command)
    assert result == (1, 'channel client failed: service_unreachable url=' + url + ' cause=certificate_not_trusted\n')


@pytest.mark.parametrize('variable', ['SSL_CERT_FILE', 'SSL_CERT_DIR'])
@pytest.mark.parametrize('command', [['status'], ['listen', 'general']])
def test_no_environment_setting_trusts_another_authority(monkeypatch, capsys, tmp_path, fresh_tls_context, variable,
                                                         command):
    """The self-signed certificate is its own authority; naming it in the environment changes nothing."""
    with self_signed_server(tmp_path) as listener:
        authority = tmp_path / 'authority'
        authority.mkdir()
        authority.joinpath('server.pem').write_bytes((tmp_path / 'server.pem').read_bytes())
        subprocess.run(['openssl', 'rehash', str(authority)], check=True, capture_output=True)
        monkeypatch.setenv(variable, str(authority / 'server.pem' if variable == 'SSL_CERT_FILE' else authority))
        url = 'https://127.0.0.1:' + str(listener.getsockname()[1])
        result = failed_command(monkeypatch, capsys, tmp_path, url, *command)
    assert result == (1, 'channel client failed: service_unreachable url=' + url + ' cause=certificate_not_trusted\n')


@pytest.mark.parametrize('variable', ['SSL_CERT_FILE', 'SSL_CERT_DIR'])
def test_a_missing_authority_location_keeps_the_archive_authorities(monkeypatch, tmp_path, fresh_tls_context, variable):
    monkeypatch.setenv(variable, str(tmp_path / 'missing'))
    expected = tls_settings(ssl.create_default_context(cadata=certifi.contents()))
    assert tls_settings(cli.tls_context()) == expected


def test_session_context_opens_no_connection(monkeypatch, capsys):
    def refuse(*arguments):
        pytest.fail('the session context must not use the network')
    monkeypatch.setattr('socket.socket.connect', refuse)
    monkeypatch.setattr('socket.getaddrinfo', refuse)
    monkeypatch.setattr('sys.argv', ['channels', '--client', 'claude', 'session-context'])
    with pytest.raises(SystemExit) as ended:
        cli.main()
    assert (ended.value.code, capsys.readouterr()) == (0, (stdio_tools.session_context(None) + '\n', ''))


@pytest.mark.parametrize('payload', [b'[]', b'{corrupt', b'"text"', b'123'])
def test_corrupt_or_non_dict_last_hook_does_not_crash_commands(connection_client, payload):
    session = connection_client
    diagnostic = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    diagnostic.parent.mkdir(parents=True, exist_ok=True)
    diagnostic.write_bytes(payload)
    before_open_status = session.invoke('status')
    opened = session.invoke('open')
    after_open_status = session.invoke('status')
    published = session.invoke('publish', '--text', 'hello')
    connected = session.invoke('connect')
    received = session.invoke('receive', '--timeout', '0')
    selected = member_options(session, 'native-self')
    outage = cli.recorded_outage(selected)
    cli.end_outage(selected)
    assert (before_open_status['reception'], after_open_status['reception'], published['reception'],
            session.messages[-1]['text'], opened['type'], connected['type'], received['messages'],
            outage, diagnostic.read_bytes()) == (
        'not_open', 'hook_unobserved', 'hook_unobserved', 'hello', 'open', 'connected', [], {}, payload)


def test_end_outage_ignores_partial_callback_without_state(connection_client):
    session = connection_client
    diagnostic = exchange.session_directory(session.directory, 'native-self') / 'last-hook.json'
    diagnostic.parent.mkdir(parents=True, exist_ok=True)
    partial = json.dumps({'session_id': 'native-self', 'outage': {'since': 1.0, 'told': False, 'cause': 'x'}})
    diagnostic.write_text(partial)
    selected = member_options(session, 'native-self')
    cli.end_outage(selected)
    assert diagnostic.read_text() == partial


def fill_topics(session, count=16):
    session.invoke('connect', 'general')
    for number in range(count - 1):
        session.invoke('connect', f'room-{number}')


def joined_snapshot(root):
    path = root / 'joined-topics.json'
    return path.read_bytes() if path.exists() else None


def test_failed_connect_on_cursor_error_leaves_joined_topics_and_state_unchanged(connection_client):
    session = connection_client
    session.invoke('connect', 'general')
    before_joined = joined_snapshot(session.root)
    before_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    session.on_snapshot.append(lambda: (_ for _ in ()).throw(httpx.HTTPStatusError(
        '503', request=httpx.Request('GET', 'http://synthetic/channels/work/cursor'), response=httpx.Response(503))))
    with pytest.raises(httpx.HTTPStatusError):
        session.invoke('connect', 'work')
    after_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    assert (joined_snapshot(session.root), after_states) == (before_joined, before_states)


def received_question(session):
    session.invoke('connect')
    session.messages.append({'id': '2-0', 'session_id': 'peer', 'conversation_id': 'main', 'text': 'work'})
    session.invoke('receive', '--timeout', '0')
    return exchange.owned_state(session.directory, 'native-self')


@pytest.mark.parametrize('deadline', [None, True, 10**400], ids=['null', 'boolean', 'overflow'])
def test_accepted_reply_with_malformed_deadline_keeps_the_id_and_pending_work(connection_client, deadline):
    session = connection_client
    path = received_question(session)
    original = path.read_bytes()
    damaged = json.dumps({**json.loads(original), 'deadline': deadline})
    path.write_text(damaged)
    sent = session.invoke('publish', '--text', 'private answer', '--reply-to', '2-0')
    assert sent['history']['cursor'] == sent['id'] == '3-0'
    assert sent['position_error'] == 'ValueError'
    assert sent['confirmation_error'] == 'ValueError'
    assert sent['reception_error'] == 'ValueError'
    assert 'private' not in json.dumps(sent)
    assert path.read_text() == damaged
    path.write_bytes(original)
    assert exchange.read_state(path)['pending'] == ['2-0']
    session.invoke('ack', '--message-id', sent['reply_to'])
    assert exchange.read_state(path)['pending'] == []
    assert session.messages[-1]['id'] == sent['id']


def test_malformed_legacy_pending_is_a_validation_failure(connection_client):
    path = received_question(connection_client)
    write_old_state(connection_client, pending={'unexpected': '2-0'})
    with pytest.raises(ValueError, match='Invalid pending list'):
        exchange.read_state(path)


def test_deeply_nested_state_is_a_validation_failure(tmp_path):
    depth = exchange.STATE_MAX_BYTES // 2
    path = tmp_path / 'exchange.json'
    path.write_text('[' * depth + ']' * depth)
    with pytest.raises(ValueError):
        exchange.read_state(path)


def test_failed_reply_confirmation_can_be_acked_without_resending(connection_client, monkeypatch):
    session = connection_client
    path = received_question(session)

    def unwritable(path, state):
        raise PermissionError('private state path')

    with monkeypatch.context() as fault:
        fault.setattr(exchange, 'write_state', unwritable)
        sent = session.invoke('publish', '--text', 'answer', '--reply-to', '2-0')
    assert sent['id'] == '3-0'
    assert sent['confirmation_error'] == 'PermissionError'
    assert 'Do not resend' in sent['confirmation_warning']
    assert exchange.read_state(path)['pending'] == ['2-0']
    session.invoke('ack', '--message-id', sent['reply_to'])
    assert exchange.read_state(path)['pending'] == []
    assert session.messages[-1]['id'] == sent['id']


@pytest.mark.parametrize('reply, confirmation_error', [([], None), (['--reply-to', '1-0'], 'PermissionError')])
def test_accepted_send_survives_persistent_state_failure(connection_client, monkeypatch, reply, confirmation_error):
    def unreadable(*args):
        raise PermissionError('private state path')

    monkeypatch.setattr(exchange, 'read_states', unreadable)
    sent = connection_client.invoke('publish', 'work', '--text', 'private message', *reply)
    assert sent['id'] == connection_client.messages[-1]['id']
    assert sent['history'] == {'channel': 'work', 'conversation_id': 'main', 'cursor': sent['id']}
    assert sent['position_error'] == 'PermissionError'
    assert sent['reception_error'] == 'PermissionError'
    assert 'Restore' in sent['next_action']
    assert 'history' in sent['next_action']
    assert sent.get('confirmation_error') == confirmation_error
    assert 'private' not in json.dumps(sent)


@pytest.mark.parametrize('error', [ValueError, OSError])
def test_position_failure_reports_the_send_without_disclosing_local_details(connection_client, monkeypatch, error):
    def fail(*args):
        raise error('private detail')

    monkeypatch.setattr(exchange, 'remember_position', fail)
    sent = connection_client.invoke('publish', 'work', '--conversation-id', 'review', '--text', 'question')
    assert sent['position_error'] == error.__name__
    assert sent['history'] == {'channel': 'work', 'conversation_id': 'review', 'cursor': connection_client.messages[-1]['id']}
    assert 'private detail' not in json.dumps(sent)


@contextlib.contextmanager
def unlistable_session(session, mode):
    folder = exchange.session_directory(session.directory, 'native-self')
    original = folder.stat().st_mode
    folder.chmod(mode)
    try:
        if os.access(folder, os.R_OK):
            pytest.skip('This user can list a directory without read permission')
        yield
    finally:
        folder.chmod(original)


@pytest.mark.parametrize('mode', [0o300, 0o100])
def test_unlistable_session_preserves_unanswered_work_on_reply(connection_client, mode):
    session = connection_client
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 2)
    session.invoke('receive', '--timeout', '0')
    path = exchange.owned_state(session.directory, 'native-self')
    before = path.read_bytes()
    assert exchange.read_state(path)['pending'] == ['2-0', '3-0']

    with unlistable_session(session, mode):
        sent = session.invoke('publish', '--text', 'answer', '--reply-to', '2-0')
    assert path.read_bytes() == before
    assert sent['id'] == sent['history']['cursor'] == '4-0'
    assert sent['position_error'] == 'PermissionError'
    assert sent['confirmation_error'] == 'PermissionError'
    assert sent['reception_error'] == 'PermissionError'
    session.invoke('ack', '--message-id', sent['reply_to'])
    assert exchange.read_state(path)['pending'] == ['3-0']


def test_unlistable_session_cannot_allocate_an_extra_topic(connection_client):
    session = connection_client
    fill_topics(session, count=identity.MAX_SESSION_TOPICS)
    before = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    with unlistable_session(session, 0o300):
        sent = session.invoke('publish', 'overflow', '--text', 'question')
    after = exchange.list_states(session.directory, 'native-self')
    assert {path: path.read_bytes() for path in after} == before
    assert sent['position_error'] == 'PermissionError'
    assert sent['history']['cursor'] == sent['id']


def expired_questions(session):
    session.invoke('connect')
    add_peer_rows(session, 'main', 'question', 2)
    session.invoke('receive', '--timeout', '0')
    path = exchange.owned_state(session.directory, 'native-self')
    state = exchange.read_state(path)
    assert state['pending'] == ['2-0', '3-0']
    exchange.write_state(path, {**state, 'deadline': time.time() - 1})
    return path


def conflict_with_pending(path, second_list):
    document = json.dumps(exchange.read_state(path))
    path.write_text(document.removesuffix('}') + ', "pending": ' + json.dumps(second_list) + '}')


def session_files(folder):
    return {path: path.read_bytes() for path in folder.iterdir() if path.is_file()}


def test_reply_cannot_confirm_conflicting_pending_lists(connection_client):
    session = connection_client
    path = expired_questions(session)
    original = path.read_bytes()
    conflict_with_pending(path, ['2-0'])
    before = session_files(path.parent)

    sent = session.invoke('publish', '--text', 'answer', '--reply-to', '2-0')
    assert session_files(path.parent) == before
    assert sent['id'] == sent['history']['cursor'] == '4-0'
    assert sent['confirmation_error'] == 'ValueError'
    assert 'Do not resend' in sent['confirmation_warning']

    path.write_bytes(original)
    session.invoke('ack', '--message-id', sent['reply_to'])
    repaired = exchange.read_state(path)
    assert repaired['pending'] == ['3-0']
    assert repaired['cursor'] == '1-0'


def test_publication_cannot_evict_conflicting_pending_lists(connection_client):
    session = connection_client
    path = expired_questions(session)
    for number in range(identity.MAX_SESSION_TOPICS - 1):
        session.invoke('connect', f'room-{number}')
    conflict_with_pending(path, [])
    before = session_files(path.parent)

    sent = session.invoke('publish', 'overflow', '--text', 'question')
    assert session_files(path.parent) == before
    assert sent['id'] == sent['history']['cursor'] == '4-0'
    assert sent['position_error'] == 'ValueError'
    assert 'Do not resend' in sent['position_warning']


@pytest.fixture
def conflicting_topic_files(connection_client):
    session = connection_client
    path = expired_questions(session)
    for number in range(identity.MAX_SESSION_TOPICS - 2):
        session.invoke('connect', f'room-{number}')
    state = exchange.read_state(path)
    exchange.write_state(path.parent / 'exchange.json', state)
    exchange.write_state(path, {**state, 'cursor': state['delivered'], 'pending': []})
    return path


def test_reply_preserves_both_claims_until_the_topic_owner_is_unique(connection_client, conflicting_topic_files):
    session = connection_client
    path = conflicting_topic_files
    before = session_files(path.parent)

    sent = session.invoke('publish', '--text', 'answer', '--reply-to', '2-0')
    assert sent['id'] == sent['history']['cursor'] == '4-0'
    assert sent['confirmation_error'] == 'ExchangeMismatch'
    assert 'Do not resend' in sent['confirmation_warning']
    assert session_files(path.parent) == before

    path.unlink()
    session.invoke('ack', '--message-id', sent['reply_to'])
    repaired = exchange.read_state(path.parent / 'exchange.json')
    assert repaired['pending'] == ['3-0']
    assert repaired['cursor'] == '1-0'


def test_publication_cannot_reclaim_a_topic_with_two_owners(connection_client, conflicting_topic_files):
    path = conflicting_topic_files
    before = session_files(path.parent)
    sent = connection_client.invoke('publish', 'overflow', '--text', 'question')
    assert session_files(path.parent) == before
    assert sent['id'] == sent['history']['cursor'] == '4-0'
    assert sent['position_error'] == 'ExchangeMismatch'
    assert 'Do not resend' in sent['position_warning']


def test_publication_at_capacity_returns_a_recovery_cursor_without_displacing_work(connection_client):
    session = connection_client
    fill_topics(session, count=identity.MAX_SESSION_TOPICS)
    paths = exchange.list_states(session.directory, 'native-self')
    before = {path: path.read_bytes() for path in paths}

    sent = session.invoke('publish', 'overflow', '--text', 'question')
    assert sent['id'] == session.messages[-1]['id']
    assert sent['position_error'] == 'session_topic_limit'
    assert sent['history'] == {'channel': 'overflow', 'conversation_id': 'main', 'cursor': sent['id']}
    assert 'Do not resend' in sent['position_warning']
    assert 'receive' in sent['next_action']
    assert 'history' in sent['next_action']
    assert 'connect' not in sent['next_action']
    assert not sent['reception_open']
    assert 'text' not in sent
    add_peer_rows(session, 'main', 'answer', 1)
    session.requests.clear()
    history = session.invoke('receive', 'overflow', '--cursor', sent['id'], '--timeout', '0')

    read, = [request for request in session.requests if request.url.path.endswith('/messages')]
    assert read.url.path == '/channels/overflow/messages'
    assert read.url.params['cursor'] == sent['id']
    assert [row['text'] for row in history['messages']] == ['answer']
    after = exchange.list_states(session.directory, 'native-self')
    assert {path: path.read_bytes() for path in after} == before


def test_failed_connect_at_topic_limit_leaves_joined_topics_and_state_unchanged(connection_client):
    session = connection_client
    fill_topics(session)
    before_joined = joined_snapshot(session.root)
    before_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    with pytest.raises(ValueError, match='session_topic_limit'):
        session.invoke('connect', 'work')
    after_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    assert (joined_snapshot(session.root), after_states) == (before_joined, before_states)


def test_failed_connect_on_session_topic_limit_leaves_joined_topics_unchanged(connection_client):
    session = connection_client
    fill_topics(session, count=15)
    before_joined = joined_snapshot(session.root)
    session.invoke('publish', 'extra', '--text', 'hello')
    path = exchange.owned_state(session.directory, 'native-self', {'channel': 'extra', 'conversation_id': 'main'})
    record_delivery(path, '3-0', ['3-0'])
    with pytest.raises(ValueError, match='session_topic_limit'):
        session.invoke('connect', 'work')
    assert joined_snapshot(session.root) == before_joined


@pytest.mark.parametrize('failure_case', ['live', 'pending'])
def test_failed_open_with_cursor_leaves_joined_topics_and_saved_position_unchanged(connection_client, failure_case):
    session = connection_client
    session.invoke('publish', 'work', '--text', 'hello')
    before_joined = joined_snapshot(session.root)
    path = exchange.owned_state(session.directory, 'native-self', {'channel': 'work', 'conversation_id': 'main'})
    prepare_open_failure(path, failure_case)
    before_state = exchange.read_state(path)
    with pytest.raises(ValueError):
        session.invoke('open', 'work', '--cursor', '0-0')
    assert (joined_snapshot(session.root), exchange.read_state(path)) == (before_joined, before_state)


def test_failed_open_topic_invalid_timeout_leaves_saved_position_unchanged(connection_client):
    session = connection_client
    session.invoke('publish', 'work', '--text', 'hello')
    path = exchange.owned_state(session.directory, 'native-self', {'channel': 'work', 'conversation_id': 'main'})
    before_state = exchange.read_state(path)
    selected = options('--config', str(session.root / 'config.json'), '--client', 'codex',
                       '--session-id', 'native-self', 'open', 'work', '--cursor', '0-0')
    selected.timeout = 0
    with pytest.raises(ValueError, match='Timeout must be between'):
        cli.open_exchange_command(selected, {'channel': 'work', 'conversation_id': 'main', 'cursor': '0-0'})
    assert exchange.read_state(path) == before_state


def prepare_open_failure(path, failure_case):
    if failure_case == 'live':
        exchange.write_state(path, {**exchange.read_state(path), 'deadline': time.time() + 600})
    if failure_case == 'pending':
        record_delivery(path, '3-0', ['3-0'])


def test_failed_open_at_topic_limit_leaves_joined_topics_and_state_unchanged(connection_client):
    session = connection_client
    fill_topics(session)
    before_joined = joined_snapshot(session.root)
    before_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    with pytest.raises(ValueError, match='session_topic_limit'):
        session.invoke('open', 'work', '--cursor', '0-0')
    after_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    assert (joined_snapshot(session.root), after_states) == (before_joined, before_states)


def fill_inactive_positions(session):
    for number in range(exchange.MAX_SESSION_TOPICS):
        target = {'channel': f'send-{number}', 'conversation_id': 'main', 'cursor': f'{number + 1}-0'}
        state = {**exchange.new_state('native-self', target, 60), 'deadline': 1.0 + number}
        open_exchange(session.directory, 'native-self', state)


@pytest.mark.parametrize('command', [['connect', 'work'], ['open', 'work', '--cursor', '0-0']])
def test_failed_eviction_unlink_removes_new_topic_and_keeps_topic_limit(connection_client, monkeypatch, command):
    session = connection_client
    fill_inactive_positions(session)
    before_joined = joined_snapshot(session.root)
    before_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    evict_path = exchange.owned_state(session.directory, 'native-self', {'channel': 'send-0', 'conversation_id': 'main'})
    original_unlink = Path.unlink

    def fail_evict_unlink(self, *args, **kwargs):
        if self == evict_path:
            raise PermissionError('evict denied')
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, 'unlink', fail_evict_unlink)
    with pytest.raises(PermissionError, match='evict denied'):
        session.invoke(*command)
    after_states = {path: path.read_bytes() for path in exchange.list_states(session.directory, 'native-self')}
    assert (joined_snapshot(session.root), len(after_states), after_states) == (
        before_joined, exchange.MAX_SESSION_TOPICS, before_states)


def test_failed_eviction_rollback_surfaces_rollback_error(connection_client, monkeypatch):
    session = connection_client
    fill_inactive_positions(session)
    before_joined = joined_snapshot(session.root)
    evict_path = exchange.owned_state(session.directory, 'native-self', {'channel': 'send-0', 'conversation_id': 'main'})
    new_path = exchange.session_directory(session.directory, 'native-self') / exchange.topic_name(
        {'channel': 'work', 'conversation_id': 'main'})
    original_unlink = Path.unlink

    def fail_both_unlinks(self, *args, **kwargs):
        if self == evict_path:
            raise PermissionError('evict denied')
        if self == new_path:
            raise OSError('rollback denied')
        return original_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, 'unlink', fail_both_unlinks)
    with pytest.raises(OSError, match='rollback denied') as caught:
        session.invoke('connect', 'work')
    assert (isinstance(caught.value.__context__, PermissionError), joined_snapshot(session.root)) == (True, before_joined)
