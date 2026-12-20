"""Start local Codex reception and check whether its thread is busy."""
import json
import os
import sys
import time
from pathlib import Path

from websockets.exceptions import WebSocketException
from websockets.sync.client import unix_connect

OPEN_SECONDS = 5
PASS_SECONDS = 90
CLOSE_SECONDS = 1
PROBE_SECONDS = 1
CLIENT_INFO = {'name': 'channels', 'title': 'Polyagent Channels', 'version': '1'}
CONTROL_ERRORS = (OSError, RuntimeError, WebSocketException, ValueError, KeyError, TypeError, AttributeError)


def run():
    try:
        threads = listen()
    except CONTROL_ERRORS as error:
        detail = ' '.join(str(error).splitlines()) or type(error).__name__
        print('codex-listen failed: ' + detail, file=sys.stderr)
        return 1
    print(json.dumps(threads))
    return 0


def codex_home():
    configured = os.getenv('CODEX_HOME')
    if configured:
        return Path(configured)
    return Path.home() / '.codex'


def control_socket_path():
    socket = codex_home() / 'app-server-control/app-server-control.sock'
    return socket.resolve(strict=True)


def listen():
    try:
        socket_path = control_socket_path()
    except FileNotFoundError:
        return {}
    with unix_connect(str(socket_path), open_timeout=OPEN_SECONDS, close_timeout=CLOSE_SECONDS) as connection:
        return listen_to_loaded_threads(connection)


def listen_to_loaded_threads(connection):
    deadline = time.monotonic() + PASS_SECONDS
    initialize(connection, deadline)
    threads = result(connection, deadline, {'id': 2, 'method': 'thread/loaded/list', 'params': {}})['data']
    outcomes = {}
    for index, thread in enumerate(threads):
        outcomes.update(listen_to_thread(connection, deadline, 3 + 2 * index, thread))
    return outcomes


def thread_active(thread):
    """Unknown status falls back to normal delivery through codex queue."""
    try:
        return probe_thread(thread)
    except CONTROL_ERRORS:
        return False


def probe_thread(thread):
    path = control_socket_path()
    deadline = time.monotonic() + PROBE_SECONDS
    with unix_connect(str(path), open_timeout=PROBE_SECONDS, close_timeout=CLOSE_SECONDS) as connection:
        initialize(connection, deadline)
        response = read_thread(connection, deadline, 2, thread)
    if 'error' in response:
        return False
    observed = response['result']['thread']
    return observed['id'] == thread and observed['status']['type'] == 'active'


def initialize(connection, deadline):
    result(connection, deadline, {'id': 1, 'method': 'initialize', 'params': {'clientInfo': CLIENT_INFO}})
    connection.send(json.dumps({'method': 'initialized'}))


def read_thread(connection, deadline, number, thread):
    parameters = {'threadId': thread, 'includeTurns': False}
    return request(connection, deadline, {'id': number, 'method': 'thread/read', 'params': parameters})


def listen_to_thread(connection, deadline, number, thread):
    response = read_thread(connection, deadline, number, thread)
    if 'error' in response:
        return {}
    source = response['result']['thread']['source']
    if isinstance(source, dict) and 'subAgent' in source:
        return {}
    return {thread: status_answered(connection, deadline, number + 1, thread)}


def result(connection, deadline, message):
    response = request(connection, deadline, message)
    if 'error' in response:
        raise ValueError(message['method'] + ' returned an error')
    return response['result']


def status_answered(connection, deadline, number, thread):
    parameters = {'threadId': thread, 'server': 'channels', 'tool': 'status', 'arguments': {}}
    response = request(connection, deadline, {'id': number, 'method': 'mcpServer/tool/call', 'params': parameters})
    return 'error' not in response


def request(connection, deadline, message):
    connection.send(json.dumps(message))
    reply = receive(connection, deadline)
    while reply.get('id') != message['id']:
        reply = receive(connection, deadline)
    return reply


def receive(connection, deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError('timed out waiting for a control socket reply')
    return json.loads(connection.recv(timeout=remaining))
