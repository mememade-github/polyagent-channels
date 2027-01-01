import asyncio
import functools
import hashlib
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import anyio
import pytest
from redis.exceptions import RedisError
from starlette.applications import Starlette
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from polyagent_channels import persistence
from polyagent_channels.auth import CredentialAuth


@pytest.mark.parametrize('authorization', [None, 'Bearer wrong'])
def test_http_rejects_missing_or_wrong_key(client, authorization):
    headers = {} if authorization is None else {'Authorization': authorization}
    assert client.get('/channels/general/messages', headers=headers).status_code == 401


def test_mcp_requires_authentication(client):
    assert client.post('/mcp', json={}).status_code == 401


def test_mcp_rejects_oversized_request(client, headers, server_module):
    assert client.post('/mcp', headers=headers, content=b'x' * (server_module.MAX_BODY + 1)).status_code == 413


def test_mcp_rejects_oversized_request_before_authentication(client, server_module):
    assert client.post('/mcp', content=b'x' * (server_module.MAX_BODY + 1)).status_code == 413


def test_mcp_rejects_chunked_request_with_411(client, headers):
    assert client.post('/mcp', headers=headers, content=iter([b'{}'])).status_code == 411


def test_mcp_rejects_missing_content_length_with_411(client, headers):
    request = client.build_request('POST', '/mcp', headers=headers, content=b'{}')
    del request.headers['Content-Length']
    assert client.send(request).status_code == 411


@pytest.mark.parametrize('headers,status', [
    *(([(b'content-length', value)], 400) for value in (b'abc', b'', b'-1', b'+5', b'1_0', b' 7 ',
                                                        b'9' * 4301, b'0' * 4999 + b'2', b'1' * 21)),
    ([(b'content-length', b'99999999'), (b'content-length', b'2')], 400), ([(b'content-length', b'2')] * 2, None),
    ([(b'content-length', b'2'), (b'transfer-encoding', b'chunked')], 411), ([], 411),
    ([(b'content-length', b'33')], 413), ([(b'content-length', b'32')], None),
    ([(b'content-length', b'0' * 20)], None), ([(b'content-length', b'0002')], None), ([(b'content-length', b'00033')], 413)])
def test_mcp_body_status_validates_content_length(headers, status):
    assert CredentialAuth(None, 'k', 32).mcp_body_status({'type': 'http', 'method': 'POST', 'path': '/mcp', 'headers': headers}) == status


@pytest.mark.parametrize('headers,status,error', [([(b'content-length', b'33')], 413, 'request exceeds size limit'),
                                                  ([(b'content-length', b'abc')], 400, 'invalid Content-Length'),
                                                  ([(b'transfer-encoding', b'chunked')], 411, 'Content-Length required')])
def test_mcp_guard_rejects_without_calling_application(headers, status, error):
    application, send = AsyncMock(), AsyncMock()
    asyncio.run(CredentialAuth(application, 'k', 32)({'type': 'http', 'method': 'POST', 'path': '/mcp', 'headers': headers}, AsyncMock(), send))
    start, body = (message.args[0] for message in send.await_args_list)
    assert (start['status'], json.loads(body['body']), application.await_count) == (status, {'error': error}, 0)


def test_websocket_requires_authentication(client):
    with pytest.raises(WebSocketDisconnect) as failure, client.websocket_connect('/channels/general/subscribe'):
        pass
    assert failure.value.code == 1008


def test_help_is_public(client, server_module):
    response = client.get('/help')
    assert (response.status_code, response.text) == (200, server_module.setup_help('http://testserver'))


def test_unchanged_harness_is_hashed_once_and_a_replaced_one_again(client, tmp_path):
    artifact = tmp_path / 'harness.pyz'
    first = client.get('/harness.sha256').text
    artifact.chmod(0)  # a request that opened the file again would fail
    unchanged = (client.get('/harness.sha256').text, client.get('/help').status_code)
    artifact.chmod(0o600)
    artifact.write_bytes(b'replaced-artifact')
    replaced = client.get('/harness')
    replaced_digest = client.get('/harness.sha256').text
    built_line = hashlib.sha256(b'synthetic-built-artifact').hexdigest() + '  harness.pyz\n'
    replaced_line = hashlib.sha256(b'replaced-artifact').hexdigest() + '  harness.pyz\n'
    assert (first, unchanged, replaced_digest, replaced.content, replaced.headers['content-disposition']) == (
        built_line, (first, 200), replaced_line, b'replaced-artifact', 'attachment; filename="harness.pyz"')


def replace_with_directory(path):
    path.unlink()
    path.mkdir()


@pytest.mark.parametrize('withdraw', [Path.unlink, functools.partial(Path.chmod, mode=0), replace_with_directory])
def test_unavailable_harness_is_unavailable(client, tmp_path, withdraw):
    withdraw(tmp_path / 'harness.pyz')
    assert [client.get(path).status_code for path in ('/harness', '/harness.sha256', '/help')] == [503, 503, 503]


def test_health_checks_storage(client):
    assert client.get('/health').json() == {'status': 'ready'}


def test_health_exposes_storage_failure(client, storage):
    storage.ping.side_effect = RedisError('synthetic outage')
    assert client.get('/health').status_code == 503


def test_http_publish_returns_message(client, headers):
    response = client.post('/channels/general/messages', headers=headers, json={'text': 'hello', 'session_id': 'synthetic-session', 'sender': 'writer'})
    assert response.json() == {'channel': 'general', 'sender': 'writer', 'session_id': 'synthetic-session', 'conversation_id': 'main', 'text': 'hello', 'reply_to': None, 'id': '1-0', 'cursor': '1-0'}


def test_http_read_uses_cursor(client, headers):
    assert client.get('/channels/general/messages?cursor=2-0', headers=headers).json() == {'messages': [], 'cursor': '2-0'}


@pytest.mark.parametrize('payload', ['{broken', '[]', '{}', '{"sender":"writer","text":"hello","extra":true}'])
def test_http_rejects_invalid_message_objects(client, headers, payload):
    assert client.post('/channels/general/messages', headers=headers, content=payload).status_code == 400


@pytest.mark.parametrize('path', ['/channels/general/messages', '/sessions'])
def test_http_rejects_deeply_nested_json(client, headers, path):
    assert client.post(path, headers=headers, content='[' * 200_000).status_code == 400


MCP_HEADERS = {'Accept': 'application/json, text/event-stream', 'Content-Type': 'application/json'}


def test_mcp_rejects_deeply_nested_json(client, headers):
    assert client.post('/mcp', headers={**headers, **MCP_HEADERS}, content='[' * 200_000).json()['error']['code'] == -32700


@pytest.mark.parametrize('path', ['/nope', '/mcp/', '/status'])
def test_nesting_guard_reads_no_body_outside_mcp(client, headers, path):
    response = client.post(path, headers={**headers, **MCP_HEADERS}, content='[' * 200_000, follow_redirects=False)
    assert response.status_code in (404, 405, 307)


def test_http_rejects_invalid_query(client, headers):
    assert client.get('/channels/general/messages?timeout=invalid', headers=headers).status_code == 400


def test_http_rejects_oversized_request(client, headers, server_module, monkeypatch):
    monkeypatch.setattr(server_module, 'MAX_BODY', 32)
    assert client.post('/channels/general/messages', headers=headers, content='x' * 33).status_code == 413


def test_http_exposes_storage_failure(client, headers, storage):
    storage.xread.side_effect = RedisError('synthetic outage')
    assert client.get('/channels/general/messages', headers=headers).status_code == 503


def test_websocket_reports_invalid_cursor(client, headers):
    with client.websocket_connect('/channels/general/subscribe?cursor=bad', headers=headers) as websocket:
        assert 'Invalid cursor' in websocket.receive_json()['error']


def test_websocket_reports_storage_failure(client, headers, storage):
    storage.xread.side_effect = RedisError('synthetic outage')
    with client.websocket_connect('/channels/general/subscribe', headers=headers) as websocket:
        assert websocket.receive_json() == {'error': 'Redis unavailable'}


@pytest.mark.parametrize('query,failure', [(b'', RedisError('synthetic outage')), (b'cursor=bad', None)])
def test_websocket_failure_after_subscriber_left_ends_quietly(inner, storage, query, failure):
    storage.xread.side_effect = failure
    async def send(message):
        if message['type'] == 'websocket.send':
            raise OSError('synthetic subscriber left')  # the server's send fails with an OSError once the client has gone
    pending = [{'type': 'websocket.connect'}]
    async def receive():
        if pending:
            return pending.pop()
        await anyio.sleep_forever()  # a vanished subscriber sends no close
    scope = {'type': 'websocket', 'path': '/channels/general/subscribe', 'root_path': '', 'query_string': query, 'headers': []}
    assert asyncio.run(inner(scope, receive, send)) is None


async def idle_read(*arguments, **options):
    await anyio.sleep_forever()


def test_websocket_client_data_ends_subscription(client, headers, storage):
    storage.xread.side_effect = idle_read
    with client.websocket_connect('/channels/general/subscribe', headers=headers) as websocket, pytest.raises(WebSocketDisconnect) as closed:
        websocket.send_text('unread')
        error = websocket.receive_json()
        websocket.receive_json()
    assert (error, closed.value.code) == ({'error': 'Subscribers send no data'}, 1008)


def test_websocket_client_close_ends_waiting_read(client, headers, storage):
    cancelled = []
    async def tracked_read(*arguments, **options):
        try:
            await idle_read()
        except anyio.get_cancelled_exc_class():
            cancelled.append('read')
            raise
    storage.xread.side_effect = tracked_read
    with client.websocket_connect('/channels/general/subscribe', headers=headers):
        pass
    assert cancelled == ['read']


def test_websocket_sends_message_and_advances_cursor(client, headers, storage):
    storage.xread.side_effect = [[('channel:general', [('5-0', {'text': 'hello'})])], WebSocketDisconnect()]
    with client.websocket_connect('/channels/general/subscribe', headers=headers) as websocket:
        message = websocket.receive_json()
    assert message['id'] == '5-0'
    assert message['text'] == 'hello'
    assert storage.xread.call_args.args == ({'channel:general': '5-0'},)
    assert storage.xread.call_args.kwargs['block'] == 30000


def test_websocket_sends_idle_heartbeat(client, headers, storage):
    storage.xread.side_effect = [[], WebSocketDisconnect()]
    with client.websocket_connect('/channels/general/subscribe', headers=headers) as websocket:
        assert websocket.receive_json() == {'type': 'heartbeat', 'cursor': '0-0'}


def test_mcp_lists_standard_tools(client, headers):
    response = client.post('/mcp', headers={**headers, 'Accept': 'application/json, text/event-stream'},
                           json={'jsonrpc': '2.0', 'id': 1, 'method': 'tools/list'})
    assert {tool['name'] for tool in response.json()['result']['tools']} == {'publish', 'receive'}


def test_mcp_publish_calls_shared_storage(client, headers):
    response = client.post('/mcp', headers={**headers, 'Accept': 'application/json, text/event-stream'}, json={
        'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
        'params': {'name': 'publish', 'arguments': {'channel': 'general', 'text': 'hello', 'session_id': 'synthetic-session'}},
    })
    assert not response.json()['result']['isError']


def test_mcp_validation_failure_is_tool_error(client, headers):
    response = client.post('/mcp', headers={**headers, 'Accept': 'application/json, text/event-stream'}, json={
        'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
        'params': {'name': 'publish', 'arguments': {'channel': 'general', 'text': ''}},
    })
    assert response.json()['result']['isError']


def test_retention_task_starts_and_stops_before_redis_closes(server_module, inner, storage, monkeypatch):
    import threading

    import anyio

    started, stopped = threading.Event(), threading.Event()

    async def sweep(store):
        assert store.redis is storage
        started.set()
        try:
            await anyio.sleep_forever()
        finally:
            assert storage.aclose.await_count == 0
            stopped.set()

    monkeypatch.setattr(server_module, 'sweep_history', sweep)
    with TestClient(inner):
        assert started.wait(1)
    assert stopped.is_set()
    storage.aclose.assert_awaited_once()


def test_importing_the_server_reads_no_key(monkeypatch, tmp_path):
    monkeypatch.setenv('CHANNEL_KEY_FILE', str(tmp_path / '.env/channel.key'))
    importlib.reload(importlib.import_module('polyagent_channels.server'))
    assert not (tmp_path / '.env').exists()


def test_importing_the_service_reads_no_storage_settings(tmp_path):
    environment = {**os.environ, 'PYTHONPATH': str(Path(__file__).parents[1] / 'src'),
                   'CHANNEL_MAX_STORAGE_BYTES': 'invalid', 'CHANNEL_RETENTION_DAYS': 'invalid'}
    imported = subprocess.run([sys.executable, '-c', 'import polyagent_channels.server'], cwd=tmp_path,
                              env=environment, capture_output=True, timeout=60)
    assert imported.returncode == 0


def test_service_start_reads_storage_settings(server_module, monkeypatch):
    monkeypatch.setenv('CHANNEL_MAX_STORAGE_BYTES', 'invalid')
    with pytest.raises(ValueError, match='CHANNEL_MAX_STORAGE_BYTES'):
        server_module.create_app()
    assert not Path(os.environ['CHANNEL_KEY_FILE']).exists()


def test_service_binds_the_configured_redis_address(server_module, monkeypatch):
    monkeypatch.setenv('REDIS_URL', 'redis://synthetic-redis:6390/3')
    build = Mock(wraps=server_module.service)
    monkeypatch.setattr(server_module, 'service', build)
    server_module.create_app()
    store, = build.call_args.args
    assert server_module.storage_address(store.redis) == 'synthetic-redis:6390/3'


def test_factories_keep_mcp_writes_and_shutdown_local(server_module, monkeypatch):
    clients = [AsyncMock(), AsyncMock()]
    for client in clients:
        client.eval.return_value = ['ok', '1-0']
    stores = [persistence.Storage(client, 0, persistence.DEFAULT_MAX_STORAGE_BYTES) for client in clients]
    headers = {'Authorization': 'Bearer ' + server_module.load_key()}
    monkeypatch.setattr(server_module, 'storage_factory', Mock(return_value=Mock(side_effect=stores)))
    first = server_module.create_app()
    second = server_module.create_app()
    with TestClient(first, headers=headers) as left:
        publish_with_both(left, second, headers)
        clients[1].aclose.assert_awaited_once()
        clients[0].aclose.assert_not_awaited()
        publish_via_mcp(left, 'again')
    clients[0].aclose.assert_awaited_once()
    assert appended_texts(clients[0]) == ['first', 'again']
    assert appended_texts(clients[1]) == ['second']


def publish_with_both(left, second, headers):
    with TestClient(second, headers=headers) as right:
        publish_via_mcp(left, 'first')
        publish_via_mcp(right, 'second')


def appended_texts(client):
    calls = [call.args for call in client.eval.await_args_list if call.args[6] == 'append']
    return [dict(zip(args[12::2], args[13::2]))['text'] for args in calls]


def publish_via_mcp(client, text):
    arguments = dict(channel='general', text=text, session_id='test')
    response = client.post('/mcp', headers=MCP_HEADERS, json={
        'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call',
        'params': {'name': 'publish', 'arguments': arguments},
    })
    response.raise_for_status()
    assert not response.json()['result']['isError']


def test_production_app_wires_guard_with_message_body_limit(server_module):
    app = server_module.create_app()
    assert isinstance(app, CredentialAuth)
    assert isinstance(app.application, Starlette)
    assert app.max_body == server_module.MAX_BODY == server_module.MAX_TEXT + 65536


@pytest.mark.parametrize('scope_type,method,path', [('http', 'GET', '/mcp'), ('http', 'DELETE', '/mcp'),
                                                    ('http', 'POST', '/agents'),
                                                    ('http', 'POST', '/channels/general/messages'),
                                                    ('websocket', None, '/mcp')])
def test_mcp_body_status_ignores_other_methods_paths_and_websockets(scope_type, method, path):
    scope = {'type': scope_type, 'path': path, 'headers': []}
    if method is not None:
        scope['method'] = method
    assert CredentialAuth(None, 'k', 32).mcp_body_status(scope) is None


def test_removed_registration_routes_are_unavailable(client, headers):
    assert client.post('/agents', headers=headers, json={'display_name': 'client'}).status_code == 404
    assert client.get('/agents/me', headers=headers).status_code == 404
