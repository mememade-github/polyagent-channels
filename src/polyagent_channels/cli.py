"""Publish, read and listen to channels; background receivers only notify sessions that are already open."""
import argparse
import getpass
import asyncio
import contextlib
import fcntl
import functools
import itertools
import json
import math
import os
import select
import shlex
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
import zipimport
from pathlib import Path
from urllib.parse import urlencode

import certifi
import httpx
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidHandshake, InvalidStatus

from polyagent_channels import agy_config, codex_listen, exchange, identity, membership, notification
from polyagent_channels.client_config import (CLIENT_PROCESS_VARIABLES, DEFAULT_SERVICE_URL, SESSION_RESTART, SESSION_VARIABLES,
                                              ConfigError, ConfigMissing, apply_config, config_option,
                                              installation_root as config_root, read_config)
from polyagent_channels.stdio_tools import (ACK_GUIDANCE, CLOSE_DESCRIPTION, CONFIRMATION_RULE, CONNECT_DESCRIPTION,
                                          FOLLOW_UP_GUIDANCE, HISTORY_DESCRIPTION, PEER_TRUST, PEERS_DESCRIPTION,
                                          RECEIVE_ON_WAKE, RECIPIENT_RECOVERY, REPLY_GUIDANCE, STATUS_DESCRIPTION,
                                          connected_result, session_context)


WAKE_NOTICE = ('Polyagent Channels adapter notice (fixed text, not written by a person or a peer): '
               'a peer message is waiting on {topics}. ' + RECEIVE_ON_WAKE + ' '
               + PEER_TRUST + ' ' + REPLY_GUIDANCE + ' ' + ACK_GUIDANCE + ' ' + FOLLOW_UP_GUIDANCE
               + ' Do not answer other messages.')
SESSION_CONTEXT_HELP = ('Claude Code and Antigravity SessionStart callback. Print channel instructions for the '
                        'starting session without network access or state changes.')
CODEX_LISTEN_HELP = ('Read each loaded Codex thread and request channels/status once if the read succeeds and the thread '
                     'is not a sub-agent. Print a JSON object mapping each asked thread ID to whether the call was answered.')
CONFIRMATION_HINT = 'This replies to your message. ' + ACK_GUIDANCE + ' ' + FOLLOW_UP_GUIDANCE
DELIVERY_NOTE = PEER_TRUST + ' ' + CONFIRMATION_RULE
EVICTED_RECOVERY = 'Ask the peer to send them again, then ack those IDs.'
RECEIVER_RESTART = 'After handing off a notice, the Claude Code receiver restarts when the turn ends.'
CURSOR_SELECTION = 'With no cursor, use the saved position, or the current stream end for a new topic.'
ERROR_RETRY_SECONDS = 15
TAKEOVER_SECONDS = 60
OUTAGE_NOTICE_SECONDS = 300
SECONDS_PER_MINUTE = 60
RECEIVER_WAKE_EXIT = 2
RECEIVER_FAILURE_NOTICE = 'channel receiver failed: check key, state and service'
RECEIVER_CYCLE_ERRORS = (httpx.HTTPError, ValueError, OSError)
TERMINAL_CONTROL_CATEGORIES = ('Cc', 'Cf')
OUTAGE_NOTICE = ('Polyagent Channels adapter notice (fixed text, not written by a person or a peer): this session '
                 'has not been listening to the channel for {minutes} minutes: {cause}. The background receiver keeps '
                 'retrying and listens again by itself when the failure ends. Tell the operator; change nothing in the '
                 'installation unless the operator asks. No channel reply is needed.')
OTHER_PROCESS = ('Claude Code process {process} opened this session later and receives its channel notices; this '
                 'window is not woken by them. Continue in that window, or close it: this window then listens again '
                 'after its next turn.')
AGY_OTHER_PROCESS_ERROR = 'session_other_process'
AGY_OWNER_UNKNOWN_ERROR = 'session_owner_unknown'
AGY_STATUS_CHECK = 'status with the native MCP status tool or a single standalone run_command'
AGY_OTHER_PROCESS = ('The active receiver for this conversation has recorded owner PID {process}. It differs from the '
                     'requester PID used for this check, so this window may miss notices. An intermediate shell '
                     'around this command or the original watch command can cause this mismatch even in one window. '
                     'First check ' + AGY_STATUS_CHECK + '. If status still reports other_process, identify which '
                     'window owns the receiver task. If this window owns it, stop only that task. If another '
                     'Antigravity CLI process is confirmed to own it, continue there or close that process. If '
                     'ownership is unclear, leave the task running and do not start another receiver. To resume here '
                     'after stopping the task or closing its owner, check status again. Only when reception is '
                     'receiver_stopped, run the command from next_action as a single standalone run_command.')
AGY_OWNER_UNKNOWN = ('A background receiver holds this conversation, but whether this Antigravity CLI process '
                     'owns it cannot be verified, so this window may not be woken. Prefer checking '
                     + AGY_STATUS_CHECK + ', check whether this window '
                     'owns the running receiver task, or stop it or close the other Antigravity CLI process, '
                     'then check status here and start the receiver from next_action once reception is '
                     'receiver_stopped.')
AGY_OWNER_UNVERIFIABLE = ('Cannot identify the parent Antigravity CLI process for this receiver; '
                          'the receiver was not started. Check ' + AGY_STATUS_CHECK + ', then start the exact '
                          'watch --redeliver command from next_action as a single standalone run_command in the '
                          'Antigravity CLI conversation.')
AGY_OWNER_LOCK_BUSY = ('Cannot verify receiver ownership because ' + exchange.OWNER_LOCK_FILE
                       + ' is already held by another process; the receiver was not started. '
                       'Wait for that process to release it, then check status and run the '
                       'watch --redeliver command from next_action.')
OBSERVATION_FRESH_SECONDS = 90
NOTICE_ATTEMPTS = 3
ACTIVE_DEFER_POLL_SECONDS = 2
LIVE_LEASE_SECONDS = 90
ACTIVE_LEASE_SECONDS = 600
CLOSED_LEASE_SECONDS = 1
# How long a recorded receiver state keeps the session listening: waiting while the receiver keeps reporting, a
# hand-off for the lease its receiver announced. A Claude Code receiver exits after handing off a notice and restarts
# only when the turn ends, so for that client the hand-off stands however long the turn takes.
STANDING_SECONDS = {'waiting': OBSERVATION_FRESH_SECONDS, 'notified': ACTIVE_LEASE_SECONDS}
CLIENT_STANDING_SECONDS = {'claude': {'notified': math.inf}}
NEVER_STANDS = -1
# What connect and close announce for a session whose receiver listens, so a lapsed lease lists it as away.
LISTENING_PRESENCE = {'waiting': ('waiting', LIVE_LEASE_SECONDS), 'notified': ('active', ACTIVE_LEASE_SECONDS)}
CONNECTED_LEASE_SECONDS = 600
PRESENCE_TIMEOUT_SECONDS = 10
RECEIVE_WAIT_SECONDS = 30
MESSAGE_REQUEST_SECONDS = 70
SERVICE_PROBE_SECONDS = 10
NOTICE_COMMAND_SECONDS = 60
HOOK_READ_BYTES = 64 * 1024
WEBSOCKET_MESSAGE_BYTES = 16 * 1024 * 1024
# A window's end leaves its receiver about a second before SIGKILL, and the slot stays held while it announces.
CLOSED_TIMEOUT_SECONDS = 1
PAGE_SIZE = 100
# UTF-8 bytes of a receive page's printed text, chosen so that each client's model was measured to get a tool result
# of that size whole at the client's default settings.
PAGE_BYTES = 32000
CLIENT_PAGE_BYTES = {'agy': 9000}
MAX_SCANNED_PAGES = 50
MAX_PROCESS_ID_DIGITS = 20
RECIPIENT_FIELDS = ('name', 'session_id', 'state', 'last_seen_ms')
SESSION_START_EVENT = 'SessionStart'
STOP_EVENT = 'Stop'
WINDOW_END_EVENT = 'SessionEnd'
HOOK_EVENTS = (SESSION_START_EVENT, STOP_EVENT, WINDOW_END_EVENT)
NAME_CHECK_TIMEOUT_SECONDS = 4
NAME_CHECK_ERRORS = (subprocess.SubprocessError, OSError, ValueError)
# PYTHONIOENCODING outranks UTF-8 mode for the standard streams, so both are set.
CHILD_UTF8_OUTPUT = {'PYTHONUTF8': '1', 'PYTHONIOENCODING': 'utf-8'}
KNOWN_CLIENTS = tuple(SESSION_VARIABLES)
NAME_SHARED_FIELDS = ('client', 'session_id', 'state', 'last_seen_ms')
# Keeps a status result small enough for a client that hands its model one bounded tool result.
NAME_SHARED_ROWS = 10
NAME_SHARED_NOTICE = ('The display name installed for this project and client is also listed for one or more '
                      'sessions of client kind {kinds}; name_shared_with gives the state of up to '
                      + str(NAME_SHARED_ROWS) + ' of them and name_shared_count their number. Sessions that joined '
                      'a topic under the same name can all receive a message addressed to that name. Tell the '
                      'operator. To give this installation its own name, install it again with another --name.')
INVALID_MANIFEST = ('The installation record of this client root cannot be used. Inspect the reported file. Every project and '
                    'client of the root shares {manifest}, and one invalid record makes connect, open and close '
                    'fail for all of them. Find that record; it may belong to another project or client. If its name is not '
                    'valid, for example blank or too long, repair it with {installer} install --target {root} --url {url} '
                    '--project <project> --client <client> --name <valid>, or remove it with {installer} uninstall '
                    '--target {root} --project <project> --client <client>. Otherwise restore {manifest} from a copy.')
# scripts/build_harness.py writes project.version from pyproject.toml here; only the client archive has it.
VERSION_MEMBER = 'polyagent_channels/VERSION'


class HookInputRequired(ValueError):
    """The callback was invoked without a complete native hook event."""


def read_hook_input():
    failure = 'native hook event JSON required; do not invoke manually'
    if sys.stdin.isatty():
        raise HookInputRequired(failure)
    try:
        descriptor = sys.stdin.fileno()
    except (AttributeError, OSError, ValueError):
        try:
            return json.load(sys.stdin)
        except (ValueError, TypeError):
            raise HookInputRequired(failure) from None
    deadline = time.monotonic() + 1
    content = bytearray()
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([descriptor], [], [], remaining)[0]:
            raise HookInputRequired(failure)
        chunk = os.read(descriptor, HOOK_READ_BYTES)
        if not chunk:
            raise HookInputRequired(failure)
        content.extend(chunk)
        try:
            return json.loads(content)
        except (ValueError, UnicodeError):
            # A pipe may split a valid event across reads; the overall deadline remains bounded.
            continue


def command_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', help='Installation config.json; its URL applies unless --url is given, and its directory is the installation root. The installed wrapper passes it')
    parser.add_argument('--client', choices=tuple(SESSION_VARIABLES), help='Use this client adapter and its native session ID environment variable')
    parser.add_argument('--session-id', help='Name the session; required in a plain terminal for connect, publish, open, close, wait, ack and receive without --cursor. With neither --session-id nor --client, a required session is selected from exactly one native session variable')
    parser.add_argument('--project', type=Path, default=Path.cwd(), help='Project whose native hook binding is inspected; a subdirectory uses its installed parent; default %(default)s')
    parser.add_argument('--url', dest='url_override', metavar='URL', help='Service address; CHANNEL_URL or default ' + DEFAULT_SERVICE_URL)
    parser.add_argument('--key-file', default=os.getenv('CHANNEL_KEY_FILE'), help="Shared key; CHANNEL_KEY_FILE or the installation root's .env/channel.key")
    parser.add_argument('--state-dir', default=os.getenv('CHANNEL_STATE_DIR'), help="Session state; CHANNEL_STATE_DIR or the installation root's state directory")
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('codex-listen', help=CODEX_LISTEN_HELP, description=CODEX_LISTEN_HELP)
    commands.add_parser('session-context', help=SESSION_CONTEXT_HELP, description=SESSION_CONTEXT_HELP)
    add_connection_commands(commands)
    add_publication_command(commands)
    add_read_commands(commands)
    commands.add_parser('status', help=STATUS_DESCRIPTION)
    commands.add_parser('mcp', help='Serve named channel tools to the client over stdio')
    watcher = commands.add_parser('watch', help='Background receiver for Codex and Antigravity CLI')
    watcher.add_argument('--redeliver', action='store_true', help='Give a new notice for unconfirmed work')
    add_exchange_commands(commands)
    return parser


def add_connection_commands(commands):
    key = commands.add_parser('key', help='Save the shared key from stdin, a protected file or hidden prompt')
    key_source = key.add_mutually_exclusive_group()
    key_source.add_argument('--source-file', help='Import a private key file in a private directory; the source is retained')
    key_source.add_argument('--stdin', action='store_true', help='Read the shared key from process stdin until EOF')
    key.add_argument('--replace-key', action='store_true', help='Replace a different saved key, which is otherwise kept')
    connection = commands.add_parser('connect', help=CONNECT_DESCRIPTION)
    connection.add_argument('channel', nargs='?')
    connection.add_argument('--conversation-id')
    connection.add_argument('--name', type=identity.installation_name,
                            help='Announced display name; the receiver restores the installed name on its next cycle')
    connection.add_argument('--timeout', type=exchange.positive_seconds, default=exchange.RECEPTION_TIMEOUT,
                            help=f'listening seconds; default %(default)s, maximum {exchange.RECEPTION_TIMEOUT}')
    commands.add_parser('peers', help=PEERS_DESCRIPTION)


def add_publication_command(commands):
    publisher = commands.add_parser('publish', help='Publish text, --file PATH or --file - for stdin')
    publisher.add_argument('channel', nargs='?', default=identity.DEFAULT_CHANNEL)
    publisher.add_argument('--conversation-id', default=identity.DEFAULT_CONVERSATION)
    source = publisher.add_mutually_exclusive_group(required=True)
    source.add_argument('--text')
    source.add_argument('--file')
    publisher.add_argument('--reply-to')
    publisher.add_argument('--sender')
    publisher.add_argument('--to')


def add_read_commands(commands):
    for name in ('receive', 'listen'):
        reader = commands.add_parser(name, help='Read after cursor' if name == 'receive' else 'Active WebSocket notifications')
        reader.add_argument('channel', nargs='?', default=identity.DEFAULT_CHANNEL)
        reader.add_argument('--conversation-id', default=identity.DEFAULT_CONVERSATION if name == 'receive' else None)
        reader.add_argument('--all-conversations', action='store_const', const=None, dest='conversation_id',
                            help='Explicitly discover messages across conversations')
        reader.add_argument('--cursor', default=None if name == 'receive' else '0-0',
                            help=CURSOR_SELECTION + ' ' + HISTORY_DESCRIPTION if name == 'receive'
                            else HISTORY_DESCRIPTION + ' Default %(default)s.')
        reader.add_argument('--timeout', type=int, default=RECEIVE_WAIT_SECONDS if name == 'receive' else 0,
                            help='seconds to wait when nothing is new; default %(default)s' if name == 'receive'
                            else 'seconds to follow; default %(default)s follows until stopped')


def add_exchange_commands(commands):
    for name in ('wait', 'open', 'close', 'ack'):
        command = commands.add_parser(name, help={
            'wait': 'Wait for one other-client message',
            'open': 'Join a topic from a chosen cursor',
            'close': CLOSE_DESCRIPTION,
            'ack': ACK_GUIDANCE,
        }[name])
        command.add_argument('channel', nargs='?', default=identity.DEFAULT_CHANNEL)
        command.add_argument('--conversation-id', default=identity.DEFAULT_CONVERSATION)
        if name not in ('close', 'ack'):
            command.add_argument('--cursor', default=None if name == 'open' else '0-0',
                                 help={'open': CURSOR_SELECTION + ' 0-0 explicitly reads retained history.',
                                       'wait': 'Read after this cursor; default %(default)s'}[name])
        if name == 'ack':
            command.add_argument('--message-id', required=True)
        if name == 'wait':
            command.add_argument('--timeout', type=exchange.seconds, default=0, help='total seconds; 0 means unlimited')
        if name == 'open':
            command.add_argument('--timeout', type=exchange.positive_seconds, default=exchange.RECEPTION_TIMEOUT,
                                 help=f'listening seconds; default %(default)s, maximum {exchange.RECEPTION_TIMEOUT}')
    commands.add_parser('hook', help='Claude asyncRewake callback, and the SessionEnd callback that announces the window '
                                     'closed; reads the native event JSON on stdin')


def publish_payload(options):
    text = options.text
    if options.file == '-':
        text = sys.stdin.read()
    if options.file and options.file != '-':
        text = Path(options.file).read_text(encoding='utf-8')
    sender = options.sender
    if sender is None:
        sender = session_name(options) or options.session_id
    validate_message_label(sender, 'sender')
    payload = {'session_id': options.session_id, 'sender': sender, 'text': text, 'reply_to': options.reply_to,
               'conversation_id': options.conversation_id}
    if options.to is not None:
        validate_message_label(options.to, 'recipient')
        payload['to'] = options.to
    return payload


def validate_message_label(value, field):
    try:
        identity.validate_member_label(value, field)
    except ValueError:
        raise ValueError(field + '_invalid') from None


def channel_address(options):
    return options.url.rstrip('/') + '/channels/' + options.channel


@functools.cache
def tls_context():
    """One context per process, trusting only the public authorities in the client archive, with httpx's settings.
    Run from the client archive, httpx's default has certifi extract its bundle to a temporary file, so the bundle
    text is loaded from memory instead."""
    return ssl.create_default_context(cadata=certifi.contents())


def http_client(**settings):
    return httpx.Client(verify=tls_context(), **settings)


def receive_hooks(options, check):
    """Each request starts a new wait or lookup. A request already in flight keeps its own result."""
    if options.command == 'receive':
        return {'request': [functools.partial(check, options)]}
    return {}


def check_receive_request(options, _request):
    session_binding(options)


async def check_receive_lookup(options, request):
    """HTTPX awaits its request hooks on an asynchronous client."""
    check_receive_request(options, request)


def post_message(options, channel_url, headers):
    """Return the announced sessions the recipient names, and the service's answer to the publish."""
    with http_client(timeout=MESSAGE_REQUEST_SECONDS) as client:
        recipients = require_recipient(options, client, headers)
        return recipients, client.post(channel_url + '/messages', headers=headers, json=publish_payload(options))


def require_recipient(options, client, headers):
    if options.to is None:
        return []
    validate_message_label(options.to, 'recipient')
    response = client.get(options.url.rstrip('/') + '/sessions', headers=headers)
    response.raise_for_status()
    label = identity.topic_label(options.channel, options.conversation_id)
    peers = response.json()['sessions']
    recipients = [peer for peer in peers if peer.get('session_id') != options.session_id
                  and options.to in (peer.get('name'), peer.get('session_id')) and label in (peer.get('topics') or [])]
    if not recipients:
        raise ValueError('recipient_unknown: ' + RECIPIENT_RECOVERY)
    return recipients


def service_error(response):
    return ValueError('unauthorized401' if response.status_code == 401 else f'HTTP {response.status_code}')


def fetch_page(client, query):
    response = client.get('messages', params={key: value for key, value in query.items() if value is not None})
    if response.is_error:
        raise service_error(response)
    page = response.json()
    exchange.validate_cursor(page['cursor'])
    return page


def scan_continues(previous, cursor, end):
    """A scan goes on while the service cursor advances and is short of the stream end seen when the read started."""
    return previous is None or exchange.cursor_order(previous) < exchange.cursor_order(cursor) < exchange.cursor_order(end)


def pages_to_end(client, options, end):
    query = {'cursor': options.cursor, 'timeout': options.timeout, 'conversation_id': options.conversation_id}
    previous = None
    while scan_continues(previous, query['cursor'], end):
        page = fetch_page(client, query)
        yield page
        previous, query = query['cursor'], {**query, 'cursor': page['cursor'], 'timeout': 0}


def collect_shown_rows(pages, options, mode):
    """Take shown rows up to PAGE_SIZE and the page budget. A full page ends at its last row, so rows cut from it
    are read again; whether rows were left out for size is returned with them."""
    budget = page_budget(options)
    rows, cursor = [], options.cursor
    while len(rows) < PAGE_SIZE and rows_bytes(rows) < budget and (page := next(pages, None)) is not None:
        rows += [row for row in page['messages'] if mode.shows(row, options.session_id)]
        cursor = page['cursor']
    counted = rows[:PAGE_SIZE]
    kept = rows_within(counted, budget)
    if len(rows) >= PAGE_SIZE or len(kept) < len(counted):
        cursor = kept[-1]['id']
    return kept, cursor, len(kept) < len(counted)


def page_budget(options):
    return CLIENT_PAGE_BYTES.get(selected_adapter(options), PAGE_BYTES)


def rows_bytes(rows):
    return sum(map(row_bytes, rows))


def row_bytes(row):
    return len(terminal_json(row).encode('utf-8'))


def rows_within(rows, budget):
    """The leading rows whose text alone fits the budget, and at least one. Marking a row only adds fields."""
    totals = itertools.accumulate(map(row_bytes, rows))
    count = sum(1 for total in totals if total <= budget)
    return rows[:max(count, 1)]


def read_shown_rows(options, key, mode):
    """Read on past records this read does not show, and return at most PAGE_SIZE rows within the page budget.

    The service limit counts scanned records, so a full page can hold nothing to show while later records do.
    A read scans at most MAX_SCANNED_PAGES pages and stops at the stream end it saw when it started; more is
    true when the returned cursor is short of that end or rows were left out for size."""
    end = service_cursor(options, key)
    headers = {'Authorization': 'Bearer ' + key}
    hooks = receive_hooks(options, check_receive_request)
    with http_client(base_url=channel_address(options) + '/', timeout=MESSAGE_REQUEST_SECONDS, headers=headers, event_hooks=hooks) as client:
        pages = itertools.islice(pages_to_end(client, options, end), MAX_SCANNED_PAGES)
        rows, cursor, left_out = collect_shown_rows(pages, options, mode)
    return {'messages': rows, 'cursor': cursor, 'more': left_out or exchange.cursor_order(cursor) < exchange.cursor_order(end)}


class DirectConnect(connect):
    """websockets follows redirects with the same headers, so it would carry the shared key to another address."""

    def process_redirect(self, exc):
        redirected = isinstance(exc, InvalidStatus) and 300 <= exc.response.status_code < 400
        return ValueError('HTTP redirect refused') if redirected else exc


def terminal_json(value):
    """JSON for stdout; on a terminal, control and format characters stay escaped, so peer text cannot steer it.
    Pipes, hooks and the stdio tool adapter get the text unchanged."""
    text = json.dumps(value, ensure_ascii=False)
    if sys.stdout.isatty():
        return ''.join(terminal_character(character) for character in text)
    return text


def terminal_character(character):
    if unicodedata.category(character) in TERMINAL_CONTROL_CATEGORIES:
        return json.dumps(character)[1:-1]
    return character


async def listen(channel_url, headers, cursor, conversation_id=None, seconds=None):
    """Follow for SECONDS once the subscription is open, or until stopped when None.
    The follow time starts only then: websockets raises TimeoutError when the connection does not open,
    and that is a failure, not the end of the follow time."""
    websocket_url = channel_url.replace('http:', 'ws:', 1).replace('https:', 'wss:', 1)
    websocket_url += '/subscribe?' + urlencode({key: value for key, value in {'cursor': cursor, 'conversation_id': conversation_id}.items() if value is not None})
    # websockets refuses a TLS context for a ws address.
    tls = {'ssl': tls_context()} if websocket_url.startswith('wss:') else {}
    async with contextlib.AsyncExitStack() as stack:
        websocket = await opened(stack, DirectConnect(websocket_url, additional_headers=headers,
                                                      max_size=WEBSOCKET_MESSAGE_BYTES, **tls))
        await follow(websocket, seconds)


async def opened(stack, subscription):
    """A subscription that does not open fails as an HTTP request to the service fails: refused with its status by the
    service, otherwise unreachable, also when no valid answer arrives or a proxy fails. Failures after it opened keep
    their own handling."""
    try:
        return await stack.enter_async_context(subscription)
    except InvalidStatus as refusal:
        raise service_error(refusal.response) from None
    except (OSError, asyncio.TimeoutError, InvalidHandshake) as failure:
        raise httpx.ConnectError('subscription did not open') from failure


async def follow(websocket, seconds):
    with contextlib.suppress(TimeoutError, asyncio.TimeoutError):
        await asyncio.wait_for(print_events(websocket), seconds)


async def print_events(websocket):
    async for payload in websocket:
        event = json.loads(payload)
        if 'error' in event:
            raise ValueError(event['error'])
        if event.get('type') != 'heartbeat':
            print(terminal_json(event), flush=True)


async def listen_until_timeout(options, channel_url, headers):
    if options.timeout < 0:
        raise ValueError('timeout must be nonnegative')
    await listen(channel_url, headers, options.cursor, options.conversation_id, options.timeout or None)


def read_secret(path):
    path = Path(path)
    try:
        if path.is_symlink() or path.parent.is_symlink() or path.parent.stat().st_mode & 0o077 or path.stat().st_mode & 0o077 or not path.is_file():
            raise ValueError('key_permissions')
        secret = path.read_text(encoding='utf-8').strip()
    except FileNotFoundError:
        raise ValueError('key_missing: ' + str(path)) from None
    except OSError:
        raise ValueError('key_unreadable') from None
    if not secret or any(character.isspace() for character in secret):
        raise ValueError('key_invalid')
    return secret


def key_input(options):
    if options.source_file:
        return read_secret(options.source_file)
    if getattr(options, 'stdin', False):
        # A terminal-backed tool would echo the key into its record; a pipe has no echo to turn off.
        return getpass.getpass('').strip() if sys.stdin.isatty() else sys.stdin.read().strip()
    return getpass.getpass('Shared channel key: ').strip()


def save_key(options):
    print(json.dumps(store_key(options)))


def store_key(options):
    secret = key_input(options)
    if not secret or any(character.isspace() for character in secret):
        raise ValueError('key_invalid')
    path = Path(options.key_file)
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError('key_permissions')
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    if path.parent.stat().st_mode & 0o077:
        raise ValueError('key_permissions')
    install = install_new_key
    if options.replace_key:
        install = replace_key
    return {'status': install(path, secret), 'key_path': str(path)}


@contextlib.contextmanager
def staged_key(directory, secret):
    descriptor, temporary = tempfile.mkstemp(prefix='.channel-key-', dir=directory)
    try:
        write_key(descriptor, secret)
        yield temporary
    finally:
        Path(temporary).unlink(missing_ok=True)


def write_key(descriptor, secret):
    with os.fdopen(descriptor, 'w') as output:
        output.write(secret + '\n')
        output.flush()
        os.fsync(output.fileno())


def replace_key(path, secret):
    with staged_key(path.parent, secret) as temporary:
        os.replace(temporary, path)
    return 'key_saved'


def install_new_key(path, secret):
    """Publish a complete file without exposing an empty O_EXCL-created key."""
    with staged_key(path.parent, secret) as temporary:
        return link_key(temporary, path, secret)


def link_key(temporary, path, secret):
    try:
        os.link(temporary, path)
    except FileExistsError:
        return existing_key_status(path, secret)
    return 'key_saved'


def existing_key_status(path, secret):
    if read_secret(path) == secret:
        return 'key_unchanged'
    raise ValueError('key_exists_different: use key --replace-key to replace the existing key') from None


def connection_key(options):
    try:
        return read_secret(options.key_file)
    except ValueError as error:
        if not str(error).startswith('key_missing:'):
            raise
    options.source_file = None
    options.replace_key = False
    store_key(options)
    return read_secret(options.key_file)


def command_session(options):
    if requires_session(options):
        return select_session(options)
    return optional_session(options)


def requires_session(options):
    return (options.command in ('connect', 'publish', 'open', 'close', 'wait', 'ack')
            or (options.command == 'receive' and options.cursor is None))


def select_session(options):
    candidates = session_candidates(options)
    if len(candidates) > 1:
        raise ValueError('session_ambiguous: select --client or --session-id')
    if not candidates:
        raise ValueError('session_missing: use --client with its native environment or --session-id')
    return exchange.validate_session_id(candidates[0])


def optional_session(options):
    """The session of a command that also works without one: None when there is none or no single one."""
    candidates = session_candidates(options)
    if len(candidates) != 1:
        return None
    return exchange.validate_session_id(candidates[0])


def session_candidates(options):
    """The explicit session ID alone, or the ID in each native variable of the selected client or of every client."""
    if options.session_id is not None:
        return [options.session_id]
    return [os.environ[name] for client, name in SESSION_VARIABLES.items()
            if (options.client is None or options.client == client) and os.environ.get(name)]


def exchange_target(options):
    target = {'channel': options.channel, 'conversation_id': options.conversation_id}
    exchange.validate_identifier(target['channel'])
    exchange.validate_identifier(target['conversation_id'])
    if options.command not in ('close', 'ack') and options.cursor is not None:
        exchange.validate_cursor(options.cursor)
        target['cursor'] = options.cursor
    return target


def exchange_client(options, key):
    hooks = receive_hooks(options, check_receive_lookup)
    return httpx.AsyncClient(base_url=options.url.rstrip('/') + '/', timeout=MESSAGE_REQUEST_SECONDS,
                             verify=tls_context(), headers={'Authorization': 'Bearer ' + key}, event_hooks=hooks)


def selected_adapter(options):
    """An explicit client first; without one, only a session ID is matched against the native session variables."""
    if options.client is not None:
        return options.client
    if options.session_id is None:
        return 'cli'
    selected = [client for client, name in SESSION_VARIABLES.items() if os.environ.get(name) == options.session_id]
    if len(selected) == 1:
        return selected[0]
    return 'cli'


def session_name(options):
    """Use the explicit name or the name of this client's deepest installed project."""
    name = getattr(options, 'name', None)
    if name is not None:
        return name
    binding = session_binding(options)
    if binding is None:
        return None
    return binding.get('name')


def session_binding(options):
    """The record of the installation this session belongs to, or None. A session without a client belongs to none, so
    it reads no manifest and a damaged one cannot stop it."""
    from polyagent_channels.native_settings import canonical_path
    from polyagent_channels.setup import installed_binding
    adapter = selected_adapter(options)
    if adapter == 'cli':
        return None
    return installed_binding(canonical_path(installation_root(options)), canonical_path(options.project), adapter)


def session_reader(options):
    return {'session_id': options.session_id, 'name': session_name(options)}


def live_topic_labels(options):
    """The topics this session listens on, from one read of its saved topics at one time."""
    states = exchange.read_states(options.state_dir, options.session_id)
    now = time.time()
    return [identity.topic_label(state['channel'], state['conversation_id']) for path, state in states
            if state['deadline'] > now]


def presence_payload(options, state='connected', ttl_seconds=CONNECTED_LEASE_SECONDS, topics=None):
    return {**unnamed_presence(options, state, ttl_seconds, topics), **announced_name(options)}


def announced_name(options):
    name = session_name(options)
    if name is None:
        return {}
    return {'name': name}


def unnamed_presence(options, state, ttl_seconds, topics=None):
    """TOPICS are the live topics a caller already chose STATE by; without them they are read here."""
    adapter = selected_adapter(options)
    if topics is None:
        topics = live_topic_labels(options)
    return {'session_id': options.session_id, 'client': adapter, 'state': state, 'ttl_seconds': ttl_seconds, 'topics': topics}


def announce_presence(options, key, payload, timeout=PRESENCE_TIMEOUT_SECONDS):
    with http_client(timeout=timeout) as client:
        response = client.post(options.url.rstrip('/') + '/sessions', headers={'Authorization': 'Bearer ' + key}, json=payload)
        response.raise_for_status()


def service_cursor(options, key):
    hooks = receive_hooks(options, check_receive_request)
    with http_client(timeout=SERVICE_PROBE_SECONDS, event_hooks=hooks) as client:
        response = client.get(options.url.rstrip('/') + '/channels/' + options.channel + '/cursor',
                              headers={'Authorization': 'Bearer ' + key})
        response.raise_for_status()
    cursor = response.json()['cursor']
    exchange.validate_cursor(cursor)
    return cursor


def topic_of(options):
    target = {'channel': options.channel or identity.DEFAULT_CHANNEL, 'conversation_id': options.conversation_id or identity.DEFAULT_CONVERSATION}
    for value in target.values():
        exchange.validate_identifier(value)
    return target


def ensure_topic(options, key):
    """Join a topic; rejoining keeps its saved position."""
    target = topic_of(options)
    cursor = receive_cursor(options, key)
    state = exchange.new_state(options.session_id, {**target, 'cursor': cursor}, options.timeout)
    return exchange.reuse_exchange(options.state_dir, options.session_id, state)


def membership_owner(options):
    from polyagent_channels.native_settings import canonical_path
    root = canonical_path(installation_root(options))
    client = selected_adapter(options)
    binding = session_binding(options)
    if binding is None:
        return root, None, client
    return root, Path(binding['project']), client


def remembered_topics(options):
    return membership.topics(*membership_owner(options))


def confirmed_remembered_topics(options):
    """Read committed project memberships under joined-topics.lock, releasing the lock before network I/O."""
    root, project, client = membership_owner(options)
    with membership.locked(root, project):
        return membership.topics(root, project, client)


def topic_options(options, label):
    channel, conversation = label.split('/')
    return argparse.Namespace(**{**vars(options), 'channel': channel, 'conversation_id': conversation,
                                 'timeout': getattr(options, 'timeout', exchange.RECEPTION_TIMEOUT)})


def connect_topics(options, key):
    if options.channel is None and options.conversation_id is None:
        return {'topics': join_remembered_topics(options, key)}
    topic = topic_of(options)
    label = identity.topic_label(topic['channel'], topic['conversation_id'])
    selected = topic_options(options, label)
    cursor = receive_cursor(selected, key)
    state = exchange.new_state(selected.session_id, {**topic, 'cursor': cursor}, selected.timeout)
    return {'topics': [commit_reuse_topic(selected, state, label)]}


def restore_saved(root, saved):
    if saved[0]:
        membership.restore_memberships(root, saved[1])


@contextlib.contextmanager
def membership_rollback(root):
    saved = [False, None]
    try:
        yield saved
    except (OSError, ValueError):
        restore_saved(root, saved)
        raise


@contextlib.contextmanager
def membership_lock_for_add(owner, label):
    """Acquire joined-topics.lock; if a read-only root refuses the lock file, still report a full list accurately."""
    with contextlib.ExitStack() as locks:
        try:
            locks.enter_context(membership.locked(owner[0], owner[1]))
        except OSError:
            membership.require_room(*owner, label)
            raise
        yield


def commit_reuse_topic(options, state, label):
    owner = membership_owner(options)
    with membership_lock_for_add(owner, label):
        membership.require_room(*owner, label)
        return save_reused_topic(options, state, owner, label)


def save_reused_topic(options, state, owner, label):
    with membership_rollback(owner[0]) as saved, exchange.locked_reuse_topic(
            options.state_dir, options.session_id, state) as result:
        saved[:] = membership.save_added(*owner, label)
    return result['state']


def join_remembered_topics(options, key):
    return [ensure_topic(selected, key) for selected in remembered_topic_options(options)]


def remembered_topic_options(options):
    labels = confirmed_remembered_topics(options)
    close_left_topics(options, labels)
    if labels is None:
        labels = [membership.DEFAULT_TOPIC]
    return [topic_options(options, label) for label in labels]


def cycle_key(options, key):
    if key is not None:
        return key
    return read_secret(options.key_file)


def join_missing_topics(options, key):
    labels = confirmed_remembered_topics(options)
    close_left_topics(options, labels)
    for label in labels or []:
        key = join_missing_topic(topic_options(options, label), key)
    return key


def close_left_topics(options, labels):
    if labels is None:
        return
    for path in exchange.list_states(options.state_dir, options.session_id):
        close_left_topic(options, path)


def close_left_topic(options, path):
    root, project, _ = membership_owner(options)
    with membership.locked(root, project), exchange.locked_state(path):
        exchange.close_unremembered_topic(path, remembered_topics(options))


def join_missing_topic(options, key):
    if exchange.owned_state(options.state_dir, options.session_id, topic_of(options)) is None:
        key = cycle_key(options, key)
        join_receiver_topic(options, key)
    return key


def join_receiver_topic(options, key):
    with contextlib.suppress(exchange.SessionTopicLimit):
        ensure_topic(options, key)


def receive_cursor(options, key):
    path = exchange.owned_state(options.state_dir, options.session_id, topic_of(options))
    state = exchange.saved_state(path) if path is not None else None
    return state['cursor'] if state is not None else service_cursor(options, key)


def installation_root(options):
    return config_root(options.config)


def binding_diagnostics(options):
    """Commands that can report a damaged installation still need its repair instructions."""
    from polyagent_channels.setup import ManifestInvalid
    try:
        return checked_binding_diagnostics(options)
    except ManifestInvalid:
        return invalid_manifest_diagnostics(options)


def invalid_manifest_diagnostics(options):
    """Without the owning project, installing here could create a second binding below it."""
    from polyagent_channels.setup import unusable_manifest_status
    adapter = selected_adapter(options)
    root, project, resume = binding_context(options, adapter)
    return {'reception': 'hook_invalid', 'next_action': invalid_manifest_action(options, root),
            'hook_binding': unusable_manifest_status(root, project, adapter),
            'install_command': None, 'uninstall_command': None, 'resume_command': resume}


def checked_binding_diagnostics(options):
    from polyagent_channels.setup import containing_project, installed_manifest, recorded_binding_status
    adapter = selected_adapter(options)
    if adapter == 'cli':
        return {}
    root, project, resume = binding_context(options, adapter)
    manifest = installed_manifest(root)
    # A session in a subdirectory uses the installed ancestor's binding; never suggest a second install below it.
    owner = containing_project(manifest, project, adapter) or project
    binding = recorded_binding_status(root, manifest, owner, adapter)
    result = {'hook_binding': binding, **installer_commands(options, root, binding), 'resume_command': resume}
    if binding['status'] == 'installed':
        return result
    return {'reception': binding['status'], 'next_action': missing_binding_action(options, result, binding), **result}


def binding_context(options, adapter):
    from polyagent_channels.native_settings import canonical_path
    from polyagent_channels.setup import native_resume_command
    root = canonical_path(installation_root(options))
    project = canonical_path(options.project)
    directory = Path.cwd()
    return root, project, native_resume_command(adapter, directory, options.session_id)


def installer_commands(options, root, binding):
    """The install and uninstall commands for the project of BINDING; None for one that cannot be run."""
    program = root / 'harness.pyz'
    commands = {'install_command': None, 'uninstall_command': None}
    if not program.is_file():
        return commands
    commands['install_command'] = shlex.join(['python3', str(program), 'install', '--target', str(root), '--url', options.url,
                                              '--client', binding['client'], '--project', binding['project']])
    if binding['status'] != 'hook_missing':
        commands['uninstall_command'] = shlex.join(['python3', str(program), 'uninstall', '--target', str(root),
                                                    '--project', binding['project'], '--client', binding['client']])
    return commands


def invalid_manifest_action(options, root):
    """The record to repair is unknown here, so the commands leave its project and client open."""
    from polyagent_channels.setup import MANIFEST_FILE
    program = root / 'harness.pyz'
    installer = shlex.join(['python3', str(program)])
    download = ''
    if not program.is_file():
        installer = 'python3 harness.pyz'
        download = ' Download the installer following ' + options.url + '/help.'
    return INVALID_MANIFEST.format(manifest=MANIFEST_FILE, installer=installer, root=shlex.quote(str(root)),
                                   url=shlex.quote(options.url)) + download


def missing_binding_action(options, result, binding):
    prefix = 'This project/client has no channel installation. '
    if binding['status'] == 'hook_invalid':
        prefix = 'This project/client binding differs from its installation record or cannot be read. Inspect the reported file. '
    if binding.get('client') == 'agy' and binding.get('event'):
        prefix += ('Check the JSON and verify ownership. Restore the original Channels entry or remove only '
                   'the stale entry for this installation before retrying. ')
    installation = 'Download the installer following ' + options.url + '/help for this project/client. '
    if result['install_command']:
        installation = 'Run the explicit installer: ' + result['install_command'] + '. '
    action = prefix + installation + 'Reuse the existing protected key. ' + SESSION_RESTART
    if result['resume_command']:
        return action + ' or resume this one: ' + result['resume_command']
    return action + '.'


def last_callback(options):
    return exchange.read_session_callback(options.state_dir, options.session_id)


def observation_age(callback):
    timestamp = callback.get('timestamp')
    if not exchange.is_finite_time(timestamp):
        return None
    return time.time() - timestamp


def unobserved_action(result):
    action = ('Installed, but no background receiver has been observed for this session yet. '
              'If it stays unobserved: ' + SESSION_RESTART)
    if result.get('resume_command'):
        return action + ' or resume this one: ' + result['resume_command']
    return action + '.'


def reception_status(options):
    status, _, _ = reception_report(options)
    return status


def reception_report(options):
    return reception_with_binding(options, binding_diagnostics(options), exchange.read_session_callback)


def refreshed_reception_status(options):
    status, _, _ = reception_with_binding(options, binding_diagnostics(options), exchange.checked_session_callback)
    return status


def reception_with_binding(options, diagnostics, read_callback):
    """Return (report, last callback, listening), all from one judgment. listening is the receiver state that connect
    and close announce, or None when a diagnostic decides the report or the recorded state no longer stands."""
    result = {'reception_open': False, 'callback_observation': 'hook_unobserved', 'reception': 'not_open',
              'next_action': 'No active listener for this selection. If a slot is available, run connect for the topic. '
                             'Rejoining keeps an existing position.',
              **diagnostics}
    binding = result.get('hook_binding')
    if binding and binding['status'] != 'installed':
        callback = read_callback(options.state_dir, options.session_id) if options.session_id else None
        return result, callback, None
    if not options.session_id:
        result['next_action'] = 'Select --client in its native session, or provide --session-id.'
        return result, None, None
    result['reception_open'] = topic_reception_open(options)
    if binding and binding['client'] == 'agy':
        return agy_reception_report(options, result, read_callback)
    return callback_reception_report(options, result, read_callback(options.state_dir, options.session_id))


def topic_reception_open(options):
    topics = [state for path, state in exchange.read_states(options.state_dir, options.session_id)]
    if getattr(options, 'channel', None) is not None:
        conversation = getattr(options, 'conversation_id', None) or identity.DEFAULT_CONVERSATION
        topics = [topic for topic in topics if (topic['channel'], topic['conversation_id']) == (options.channel, conversation)]
    return any(topic['deadline'] > time.time() for topic in topics)


def agy_reception_report(options, result, read_callback):
    running, verified_owner, callback = agy_receiver_snapshot(options, read_callback)
    age = record_callback_age(result, callback)
    if not running:
        return agy_stopped_report(options, result), callback, None
    diagnosed = agy_running_reception(options, result, verified_owner)
    if diagnosed is not None:
        return diagnosed, callback, None
    if not result['reception_open']:
        return result, callback, None
    return record_reception_report(options, result, callback, age)


def callback_reception_report(options, result, callback):
    age = record_callback_age(result, callback)
    if not result['reception_open']:
        return result, callback, None
    later = asking_process_superseded(options)
    if later is not None:
        return other_process_reception(result, later), callback, None
    return record_reception_report(options, result, callback, age)


def record_reception_report(options, result, callback, age):
    """No diagnostic decides, so the receiver's record does, for the report and the announcement at the same AGE."""
    return callback_reception(result, callback, age), callback, standing_state(options, callback, age)


def record_callback_age(result, callback):
    if not callback:
        return None
    age = observation_age(callback)
    result['callback_age_seconds'] = None
    if age is not None:
        result['callback_age_seconds'] = round(age, 3)
    result['callback_observation'] = 'callback_observed'
    return age


def agy_stopped_report(options, result):
    if not result['reception_open'] and not remembered_topics(options):
        return result
    result.update(reception='receiver_stopped', next_action=agy_start_instruction(options))
    return result


def agy_running_reception(options, result, owner):
    if not result['reception_open'] and getattr(options, 'channel', None) is not None:
        return None
    asking = agy_asking_process(options)
    if asking is None:
        return None
    if asking <= 0 or owner is None:
        return agy_owner_unknown_reception(result)
    if owner != asking:
        return agy_other_process_reception(result, owner)
    return None


def agy_owner_unknown_reception(result):
    result.update(reception='owner_unknown', next_action=AGY_OWNER_UNKNOWN)
    return result


def agy_other_process_reception(result, process):
    action = AGY_OTHER_PROCESS.format(process=process)
    result.update(reception='other_process', next_action=action)
    return result


def agy_start_instruction(options):
    wrapper = installation_root(options) / 'bin/channels'
    return agy_config.START + agy_config.receiver_command(wrapper)


def agy_receiver_snapshot(options, read_callback):
    """Return (running, verified_owner, callback) from one locked snapshot."""
    from polyagent_channels.setup import directory_lock
    directory = agy_session_directory(options)
    lock = directory / 'receiver.lock'
    if not lock.is_file():
        return False, None, read_callback(options.state_dir, options.session_id)
    with directory_lock(directory, fcntl.LOCK_EX):
        return probe_agy_receiver(directory, options, read_callback)


def probe_agy_receiver(directory, options, read_callback):
    with exchange.receiver_slot(directory) as free:
        running = not free
    callback = read_callback(options.state_dir, options.session_id)
    if not running:
        return False, None, callback
    return True, verified_agy_owner(directory, callback), callback


def verified_agy_owner(directory, callback):
    if not exchange.owner_lock_held(directory):
        return None
    return callback_owner(callback)


def callback_owner(callback):
    if callback is None:
        return None
    owner = callback.get('owner_pid')
    if type(owner) is not int or owner <= 0:
        return None
    return owner


def agy_asking_process(options):
    variable = CLIENT_PROCESS_VARIABLES['agy']
    if variable in os.environ:
        return positive_process_id(os.environ[variable])
    if not agy_native_conversation(options):
        return None
    return max(0, os.getppid())


def positive_process_id(value):
    if not value or len(value) > MAX_PROCESS_ID_DIGITS or value[0] == '0':
        return 0
    if not value.isascii():
        return 0
    if not value.isdecimal():
        return 0
    return int(value)


def agy_native_conversation(options):
    session = options.session_id
    conversation = os.getenv(SESSION_VARIABLES['agy'])
    executable = os.getenv('ANTIGRAVITY_AGENTAPI_EXE')
    return bool(session and session == conversation and executable)


@contextlib.contextmanager
def agy_receiver_slot(options, owner=None):
    """Serialize probes with acquisition and kernel-backed owner lock, releasing the directory while watching."""
    client_owner = owner
    if client_owner is None:
        client_owner = receiver_owner(options)
    require_agy_owner(client_owner)
    with contextlib.ExitStack() as lifetime:
        yield claim_agy_slot(lifetime, options, client_owner)


def require_agy_owner(owner):
    if type(owner) is not int or owner <= 0:
        raise ValueError(AGY_OWNER_UNKNOWN_ERROR + ': ' + AGY_OWNER_UNVERIFIABLE)


def claim_agy_slot(lifetime, options, owner):
    from polyagent_channels.setup import directory_lock
    directory = agy_session_directory(options)
    with directory_lock(directory, fcntl.LOCK_EX):
        acquired, holder = enter_or_read_agy_slot(lifetime, options, owner)
    if acquired:
        return True
    if holder is not None and holder == owner:
        return False
    raise agy_slot_conflict(holder)


def enter_or_read_agy_slot(lifetime, options, owner):
    directory = agy_session_directory(options)
    receiver = exchange.receiver_slot(directory)
    if lifetime.enter_context(receiver):
        acquire_agy_owner_lock(lifetime, directory)
        record_agy_owner(options, owner)
        return True, None
    return False, verified_agy_owner(directory, last_callback(options))


def acquire_agy_owner_lock(lifetime, directory):
    owner_lock = exchange.owner_slot(directory)
    if not lifetime.enter_context(owner_lock):
        raise ValueError(AGY_OWNER_UNKNOWN_ERROR + ': ' + AGY_OWNER_LOCK_BUSY)


def agy_slot_conflict(holder):
    if holder is None:
        return ValueError(AGY_OWNER_UNKNOWN_ERROR + ': ' + AGY_OWNER_UNKNOWN)
    return ValueError(AGY_OTHER_PROCESS_ERROR + ': ' + AGY_OTHER_PROCESS.format(process=holder))


def record_agy_owner(options, owner):
    """Record a starting agy receiver on last-hook.json, preserving any outage while clearing prior waiting."""
    options.agy_owner = owner
    write_record(options, {'state': 'starting', **recorded_outage(options)})


def agy_session_directory(options):
    state_dir = options.state_dir
    session_id = options.session_id
    return exchange.session_directory(state_dir, session_id)


def asking_process_superseded(options):
    """The Claude process that opened this session after the one asking, which then is not woken."""
    process = os.environ.get(CLIENT_PROCESS_VARIABLES['claude'], '')
    if not process.isdecimal() or selected_adapter(options) != 'claude':
        return None
    return later_process(options, int(process))


def other_process_reception(result, process):
    result.update(reception='other_process', next_action=OTHER_PROCESS.format(process=process))
    return result


def callback_reception(result, callback, age):
    fresh = callback is not None and age is not None and 0 <= age <= STANDING_SECONDS['waiting']
    if callback is None:
        result.update(reception='hook_unobserved', next_action=unobserved_action(result))
        return result
    if callback.get('state') == 'notified' and age is not None and 0 <= age <= STANDING_SECONDS['notified']:
        result.update(reception='notified', next_action='A notification was handed to this session. ' + RECEIVER_RESTART)
        return result
    if not fresh:
        result.update(callback_observation='callback_stale', reception='callback_stale',
                      next_action='The background receiver report is stale or has an invalid timestamp. '
                      'If it stays stale while idle: ' + SESSION_RESTART + '.')
        return result
    if callback.get('state') == 'waiting':
        result.update(reception='waiting', next_action='A background receiver recently reported waiting. '
                      'After a restart, check callback_age_seconds for a new report. Otherwise finish your turn.')
        return result
    result.update(reception='callback_observed', next_action='The background receiver reported ' + str(callback.get('state'))
                  + '. Check the service, key and the last callback state if this persists.')
    return result


def standing_state(options, callback, age):
    """The recorded receiver state that still stands at AGE, or None. The unrounded age decides, not the one shown."""
    if age is None:
        return None
    state = callback.get('state')
    if 0 <= age <= standing_seconds(options, str(state)):
        return state
    return None


def standing_seconds(options, state):
    """How long STATE stands after the receiver recorded it; a state that never stands gives a negative span."""
    spans = {**STANDING_SECONDS, **CLIENT_STANDING_SECONDS.get(selected_adapter(options), {})}
    return spans.get(state, NEVER_STANDS)


def current_client_session(options):
    """Session this Claude process last announced; /clear replaces it while earlier receivers still run."""
    pointer = exchange.client_pointer(options.state_dir, os.environ.get(CLIENT_PROCESS_VARIABLES['claude'], ''))
    return exchange.read_client_pointer(pointer)


def owner_alive(pid):
    if type(pid) is not int or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def receiver_owner(options):
    """A receiver lives only as long as the client (hook) or tool adapter (watch) that started it."""
    claude_pid = os.environ.get(CLIENT_PROCESS_VARIABLES['claude'], '')
    if options.command == 'hook' and claude_pid.isdecimal():
        return int(claude_pid)
    return os.getppid()


def receiver_wanted(options, owner):
    if not owner_alive(owner):
        return False
    if session_replaced(options):
        return False
    if options.command == 'hook' and later_process(options, owner) is not None:
        return False
    return not binding_removed(options)


def session_replaced(options):
    """/clear gave this Claude process another session, so a receiver of the earlier one no longer applies."""
    return options.command == 'hook' and current_client_session(options) not in (None, options.session_id)


def later_process(options, owner):
    """The live Claude process that announced this session last, when it is not OWNER; the session's notices belong to it."""
    processes = session_processes(options)
    return processes[-1] if processes and processes[-1] != owner else None


def session_processes(options):
    """Live Claude processes whose pointer names this session, in the order they announced it."""
    pointers = []
    with contextlib.suppress(OSError):
        pointers = list(exchange.client_directory(options.state_dir).iterdir())
    announced = sorted(filter(None, (announcement(options, pointer) for pointer in pointers)))
    return [process for moment, process in announced]


def announcement(options, pointer):
    """Return when POINTER's live process announced this session; a pointer removed meanwhile announces nothing."""
    process = int(pointer.name) if pointer.name.isdecimal() else 0
    try:
        moment = pointer.lstat().st_mtime_ns
        named = exchange.read_client_pointer(pointer)
    except (OSError, ValueError):
        return None
    listed = named == options.session_id and process > 0 and owner_alive(process)
    return (moment, process) if listed else None


def slot_wait(options):
    """The session's process waits for an earlier process's receiver to end; any other hook gives up at once."""
    processes = session_processes(options) if options.command == 'hook' else []
    taking_over = len(processes) > 1 and processes[-1] == receiver_owner(options)
    return TAKEOVER_SECONDS if taking_over else 0


def binding_removed(options):
    """Uninstall removed this receiver's project and client, whether or not other installations keep the root.
    A manifest that cannot be used shows no removal; the receiver's next cycle fails on it and records the outage.
    Without --client no record can match, whatever the manifest holds, so it is not read."""
    if not options.config:
        return False
    if options.client is None:
        return True
    from polyagent_channels.native_settings import canonical_path
    from polyagent_channels.setup import ManifestInvalid, installed_project
    root = canonical_path(installation_root(options))
    project = canonical_path(options.project)
    try:
        return installed_project(root, project, options.client) is None
    except ManifestInvalid:
        return False


def live_topic_paths(options):
    states = exchange.read_states(options.state_dir, options.session_id)
    return [path for path, state in states if state['deadline'] > time.time()], bool(states)


def notice_text(notices):
    """Name only topics this session joined; validated identifiers are the sole variable text in the notice."""
    topics = ', '.join(sorted('channel ' + notice['channel'] + ' conversation_id ' + notice['conversation_id'] for notice in notices))
    return WAKE_NOTICE.format(topics=topics)


def record_notified(notices):
    for notice in notices:
        exchange.mark_notified(notice['path'], notice['through'])


def rewake_claude(options, notices):
    """asyncRewake shows stderr to the model and wakes an idle session when the hook exits with code 2. A receiver
    still running for the session that /clear replaced hands nothing off, so it never lists that session again."""
    if session_replaced(options):
        return False
    print(notice_text(notices), file=sys.stderr, flush=True)
    record_notified(notices)
    return True


def queue_codex_notice(options, notices):
    """A busy turn may handle its own arrivals. A successful queue call cannot be withdrawn."""
    deadline = time.monotonic() + notification.NOTICE_WINDOW_SECONDS
    session = options.session_id
    while notices and active_before(session, deadline):
        time.sleep(ACTIVE_DEFER_POLL_SECONDS)
        notices = pending_notices(options, notices)
    remaining = pending_notices(options, notices)
    if not remaining:
        options.notice_failed = False
        return False
    return queue_notice(options, remaining)


def active_before(session, deadline):
    if time.monotonic() >= deadline:
        return False
    return codex_listen.thread_active(session)


def queue_notice(options, notices):
    """Only advance the notice position after the client accepts the handoff."""
    delivered = deliver_notices(options, notices)
    if delivered is None:
        options.notice_failed = True
        record_hook(options, 'notify_failed')
        return False
    record_delivered(options, delivered)
    options.notice_failed = False
    return False


def deliver_notices(options, notices):
    delivered, remaining, attempts = None, notices, 0
    while delivered is None and attempts < NOTICE_ATTEMPTS:
        delivered, remaining = attempt_notices(options, remaining)
        attempts += 1
    return delivered


def attempt_notices(options, notices):
    if notify_session(options, notice_text(notices)):
        return notices, []
    time.sleep(ERROR_RETRY_SECONDS)
    remaining = pending_notices(options, notices)
    if remaining:
        return None, remaining
    return [], []


def pending_notices(options, notices):
    if binding_removed(options):
        return []
    return [notice for notice in notices if notice_still_due(notice)]


def notice_still_due(notice):
    state = exchange.saved_state(notice['path'])
    if state is None:
        return False
    through = exchange.cursor_order(notice['through'])
    return bool(state['pending']) or any(exchange.cursor_order(state[field]) < through
                                         for field in ('cursor', 'delivered', 'notified'))


def record_delivered(options, notices):
    if notices:
        record_notified(notices)
        outstanding_reads(options).record(notices)


def codex_notification(options, text):
    command = shutil.which('codex') or 'codex'
    return [command, 'queue', '--thread', options.session_id, '--message', text]


def agy_notification(options, text):
    return [os.environ['ANTIGRAVITY_AGENTAPI_EXE'], 'agentapi', 'send-message', options.session_id, text]


NOTICE_COMMANDS = {'agy': agy_notification, 'codex': codex_notification}


def notify_session(options, text):
    command = NOTICE_COMMANDS[options.client](options, text)
    try:
        done = subprocess.run(command,
                              stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=NOTICE_COMMAND_SECONDS)
    except (OSError, subprocess.SubprocessError):
        return False
    return done.returncode == 0


def outstanding_reads(options):
    if not hasattr(options, 'awaiting_read'):
        options.awaiting_read = notification.AwaitingRead()
    return options.awaiting_read


NOTIFIERS = {'claude': rewake_claude, 'codex': queue_codex_notice, 'agy': queue_notice}


def tell_claude_outage(options, outage):
    """Claude Code shows a hook's stderr only when it exits 2, so a failure line is printed only to tell the session."""
    print(outage_notice(outage), file=sys.stderr, flush=True)
    record_told(options, outage)
    return True


def queue_outage(options, outage):
    """A failed queue leaves the session untold, so the next failed cycle tries again."""
    if notify_session(options, outage_notice(outage)):
        record_told(options, outage)
    return False


OUTAGE_NOTIFIERS = {'claude': tell_claude_outage, 'codex': queue_outage, 'agy': queue_outage}


def join_default_topic(options, key):
    for selected in remembered_topic_options(options):
        join_receiver_topic(selected, key)


def renew_live_topics(options):
    for path in live_topic_paths(options)[0]:
        with exchange.locked_state(path):
            if path.exists():
                exchange.write_state(path, {**exchange.read_state(path), 'deadline': time.time() + exchange.RECEPTION_TIMEOUT})


def watch_once(options, key):
    key = join_missing_topics(options, key)
    live, _ = live_topic_paths(options)
    if not live:
        live = confirmed_live_or_idle(options)
    if not live:
        return [], False
    key = cycle_key(options, key)
    announce_presence(options, key, presence_payload(options, 'waiting', LIVE_LEASE_SECONDS))
    record_hook(options, waiting_hook_state(options))
    return poll_for_notices(options, key, live), True


def confirmed_live_or_idle(options):
    """Commit idle exit and release the receiver slot inside the session lock so a concurrent connect either revives this watch or finds the slot free."""
    folder = ensure_session_directory(options)
    with exchange.locked_state(folder / 'exchange.json'):
        live, known = live_topic_paths(options)
        if live:
            return live
        write_record(options, {'state': idle_hook_state(known)})
        release_receiver_slot(options)
        return []


class SlotLease:
    """Single owner for an active receiver slot so idle exit closes it once."""

    def __init__(self, stack):
        self._stack = stack

    def held(self):
        return self._stack is not None

    def release(self):
        if self._stack is None:
            return
        stack = self._stack
        self._stack = None
        stack.close()


def slot_held(options):
    lease = getattr(options, 'slot_lease', None)
    return lease is None or lease.held()


def release_receiver_slot(options):
    lease = getattr(options, 'slot_lease', None)
    if lease is not None:
        lease.release()


def idle_hook_state(known):
    if known:
        return 'expired'
    return 'absent'


def waiting_hook_state(options):
    if getattr(options, 'notice_failed', False):
        return 'notify_failed'
    return 'waiting'


def watch_reader(options):
    reader = session_reader(options)
    if options.client in NOTICE_COMMANDS:
        reader['awaiting_read'] = outstanding_reads(options)
    return reader


def poll_for_notices(options, key, live):
    if threading.current_thread() is threading.main_thread() and signal.getsignal(signal.SIGTERM) is terminate_receiver:
        return ReceiverPoll().run(options, key, live)
    return asyncio.run(poll_live_topics(options, key, live))


class ReceiverPoll:
    """Defer SIGTERM across loop startup, polling and teardown. Only the main poll task owns cancellation."""

    def __init__(self):
        self._pending = contextlib.ExitStack()

    def on_signal(self, *_):
        pending = self._pending
        self._pending = None
        if pending is not None:
            pending.close()

    def run(self, options, key, live):
        try:
            notices = self._run_loop(options, key, live)
        except (asyncio.CancelledError, *RECEIVER_CYCLE_ERRORS):
            # A concurrent read failure must not send a terminating receiver into outage backoff.
            self._stop_if_requested()
            raise
        self._stop_if_requested()
        return notices

    def _stop_if_requested(self):
        # A stop before handoff leaves outstanding notices eligible for the next receiver.
        if self._pending is None:
            terminate_receiver()

    def _run_loop(self, options, key, live):
        with receiver_signal(self.on_signal):
            return asyncio.run(self._poll(options, key, live))

    async def _poll(self, options, key, live):
        pending = self._pending
        if pending is None:
            return []
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        pending.callback(loop.call_soon_threadsafe, task.cancel)
        try:
            return await self._read(options, key, live)
        finally:
            pending.pop_all()

    async def _read(self, options, key, live):
        # Registration can itself be interrupted. Never overwrite a stop with a fresh task.
        if self._pending is None:
            return []
        return await poll_live_topics(options, key, live)


async def poll_live_topics(options, key, live):
    reader = watch_reader(options)
    async with exchange_client(options, key) as client:
        return await notification.watch_topics(client, live, reader)


def watch_cycles(options, start, owner):
    """Notify about peer messages until no topic is open, the session ends or it no longer applies."""
    topics = ReceiverTopics(start)
    outages = ReceiverOutages()
    result = None
    while result is None and receiver_wanted(options, owner):
        result = watch_cycle(options, topics, outages)
    return result or 0


def watch_cycle(options, topics, outages):
    try:
        follow_configured_url(options)
        key = topics.prepare(options)
        notices, listening = watch_once(options, key)
        if not listening:
            return 0
        outages.resolved(options)
    except RECEIVER_CYCLE_ERRORS as failure:
        return outages.recover(options, failure)
    if hand_off_notices(options, key, notices):
        return RECEIVER_WAKE_EXIT
    return None


class ReceiverTopics:
    """Prepare each cycle as the start does until that succeeds once, even if a later poll fails; then continue."""

    def __init__(self, start):
        self._start = start

    def prepare(self, options):
        key = self._start.prepare(options)
        self._start = ContinuingStart()
        return key


class ContinuingStart:
    """The receiver goes on with the topics that are open: it joins none first and repeats no notice."""

    def begin(self, options):
        """What the start does once, as soon as the receiver holds its slot."""

    def prepare(self, options):
        """Make the topics of a cycle ready and return the key, or None when the cycle does not need it yet."""
        return active_cycle_key(options)


class JoiningStart(ContinuingStart):
    """The receiver first joins the project's remembered topics, or the default topic of a project without a record."""

    def prepare(self, options):
        key = read_secret(options.key_file)
        join_default_topic(options, key)
        return key


class RedeliveringStart:
    """A session that came back: START, with one new notice for the work that is still unconfirmed."""

    def __init__(self, start):
        self._start = start

    def begin(self, options):
        self._start.begin(options)
        exchange.redeliver_unconfirmed(options.state_dir, options.session_id)

    def prepare(self, options):
        return self._start.prepare(options)


class ReceiverOutages:
    def __init__(self):
        self._in_outage = False

    def resolved(self, options):
        end_outage(options)
        self._in_outage = False

    def recover(self, options, failure):
        outage = note_outage(options, failure)
        if not self._in_outage and options.command != 'hook':
            print(RECEIVER_FAILURE_NOTICE, file=sys.stderr)
        self._in_outage = True
        notify = OUTAGE_NOTIFIERS.get(options.client, tell_claude_outage)
        if outage_due(outage) and notify(options, outage):
            return RECEIVER_WAKE_EXIT
        time.sleep(ERROR_RETRY_SECONDS)
        return None


def active_cycle_key(options):
    live, _ = live_topic_paths(options)
    if live or confirmed_remembered_topics(options):
        return read_secret(options.key_file)
    return None


def hand_off_notices(options, key, notices):
    if not notices:
        return False
    notifier = NOTIFIERS.get(options.client, rewake_claude)
    if not notifier(options, notices):
        return False
    record_handoff(options, key)
    return True


def note_outage(options, failure):
    """Record a failed cycle. An outage starts at its first failed cycle and, across receiver restarts, keeps when
    it began and whether the session was told."""
    outage = {'since': time.time(), 'told': False, **recorded_outage(options).get('outage', {}),
              'cause': outage_cause(options, failure)}
    write_record(options, {'state': 'error', 'outage': outage})
    return outage


def outage_cause(options, failure):
    if certificate_not_trusted(failure):
        return 'the certificate of the channel service at ' + options.url + ' is not trusted'
    if isinstance(failure, httpx.HTTPStatusError):
        return ('refused by the channel service at ' + options.url + ' with HTTP status '
                + str(failure.response.status_code))
    if isinstance(failure, httpx.HTTPError):
        return 'no answer from the channel service at ' + options.url
    return 'the receiver cannot read its key, state or installation record'


def certificate_not_trusted(failure):
    """Whether certificate verification failed anywhere in FAILURE's cause or context chain."""
    chain = []
    while failure is not None and all(failure is not link for link in chain):
        chain.append(failure)
        failure = failure.__cause__ or failure.__context__
    return any(isinstance(link, ssl.SSLCertVerificationError) for link in chain)


def outage_due(outage):
    return not outage['told'] and time.time() - outage['since'] >= OUTAGE_NOTICE_SECONDS


def outage_notice(outage):
    return OUTAGE_NOTICE.format(minutes=int((time.time() - outage['since']) // SECONDS_PER_MINUTE), cause=outage['cause'])


def record_told(options, outage):
    write_record(options, {'state': 'error', 'outage': {**outage, 'told': True}})


def end_outage(options):
    """A completed cycle ends an outage silently; a later one is counted and told anew."""
    callback = last_callback(options)
    if not callback or 'outage' not in callback:
        return
    state = callback.get('state')
    if isinstance(state, str):
        write_record(options, {'state': state})


def recorded_outage(options):
    """The outage the last record carries; a record that cannot be read carries none."""
    with contextlib.suppress(ValueError, OSError, TypeError, LookupError):
        outage = last_callback(options)['outage']
        return {'outage': {'since': float(outage['since']), 'told': outage['told'] is True, 'cause': str(outage['cause'])}}
    return {}


def follow_configured_url(options):
    """Use the address the installation saved last, unless an explicit --url chose one. A missing file keeps the
    last address: removal is under way, and receiver_wanted and run_receiver end the receiver as before."""
    if options.address_file is None:
        return
    with contextlib.suppress(ConfigMissing):
        options.url = read_config(options.address_file)


def record_handoff(options, key):
    """Presence is advisory; a failed announcement must not prevent the notification exit."""
    with contextlib.suppress(httpx.HTTPError, ValueError, OSError):
        announce_presence(options, cycle_key(options, key), presence_payload(options, 'active', ACTIVE_LEASE_SECONDS))
    record_hook(options, 'notified')


def receiver_slot(options, directory, owner=None):
    if options.client == 'agy':
        return agy_receiver_slot(options, owner)
    return exchange.receiver_slot(directory, slot_wait(options))


def prepare_receiver_directory(options):
    directory = exchange.session_directory(options.state_dir, options.session_id)
    if directory.is_symlink() or Path(options.state_dir).is_symlink():
        raise ValueError('session_state_invalid')
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    return directory


@contextlib.contextmanager
def receiver_signal(handler):
    previous = signal.signal(signal.SIGTERM, handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def terminate_receiver(*_):
    # Repeated requests must not interrupt the single close announcement.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    raise SystemExit(0)


def run_receiver(options, start):
    with receiver_signal(terminate_receiver):
        return run_in_slot(options, start)


def run_in_slot(options, start):
    # For watch the owner is the parent at start; after the parent dies os.getppid() names another live process.
    owner = receiver_owner(options)
    if options.client == 'agy':
        require_agy_owner(owner)
    directory = prepare_receiver_directory(options)
    # Non-agy starts renew open topics before slot checks; agy defers renewal until it owns the slot.
    renew_before_slot(options)
    try:
        with contextlib.ExitStack() as slot:
            if not slot.enter_context(receiver_slot(options, directory, owner)):
                return 0
            options.slot_lease = SlotLease(slot)
            renew_after_slot(options)
            start.begin(options)
            status = watch_until_window_ends(options, start, owner)
        if status == 0 and slot_held(options) and binding_removed(options):
            announce_closed(options)
        return status
    finally:
        finish_removed_installation(options)


def finish_removed_installation(options):
    if not options.config or Path(options.config).exists():
        return
    from polyagent_channels.setup import finish_removal_waiting
    finish_removal_waiting(installation_root(options))


def renew_before_slot(options):
    if options.client != 'agy':
        renew_live_topics(options)


def renew_after_slot(options):
    if options.client == 'agy':
        renew_live_topics(options)


def watch_until_window_ends(options, start, owner):
    """A window ends with SIGTERM to its receiver or with its owner gone; the receiver announces closed while it
    still holds the slot. Claude Code sends SIGKILL about a second after SIGTERM, so this is one attempt."""
    try:
        status = watch_cycles(options, start, owner)
    except SystemExit:
        if slot_held(options):
            announce_window_closed(options, owner)
        raise
    if status == 0 and slot_held(options) and not owner_alive(owner):
        announce_window_closed(options, owner)
    return status


def announce_window_closed(options, owner):
    """Another live Claude process that announced this session keeps it listed when one of its windows closes."""
    if any(process != owner for process in session_processes(options)):
        return
    announce_closed(options)


def announce_closed(options):
    """Closing the announcement lets the session or removed installation's name leave peers. Presence is advisory:
    no key or an unreachable service must neither block removal nor change the exit status."""
    with contextlib.suppress(httpx.HTTPError, ValueError, OSError):
        announce_presence(options, read_secret(options.key_file), closed_presence(options), CLOSED_TIMEOUT_SECONDS)


def closed_presence(options):
    """The service closes by session ID, so omit the name if the manifest cannot be read or validated."""
    from polyagent_channels.setup import ManifestInvalid
    presence = unnamed_presence(options, 'closed', CLOSED_LEASE_SECONDS)
    with contextlib.suppress(ManifestInvalid):
        presence.update(announced_name(options))
    return presence


def open_exchange_command(options, target):
    label = identity.topic_label(target['channel'], target['conversation_id'])
    state = exchange.new_state(options.session_id, target, options.timeout)
    opened = commit_open_topic(options, state, label)
    print(json.dumps({'type': 'open', **opened, **reception_status(options)}))
    return 0


def commit_open_topic(options, state, label):
    owner = membership_owner(options)
    with membership_lock_for_add(owner, label):
        membership.require_room(*owner, label)
        return save_opened_topic(options, state, owner, label)


def save_opened_topic(options, state, owner, label):
    with membership_rollback(owner[0]) as saved, exchange.locked_open_topic(
            options.state_dir, options.session_id, state, options.cursor) as result:
        saved[:] = membership.save_added(*owner, label)
    return result['state']


def require_closable(options, target):
    """Refuse a topic that is neither saved nor remembered here, or that holds unconfirmed work."""
    path = exchange.owned_state(options.state_dir, options.session_id, target)
    label = identity.topic_label(target['channel'], target['conversation_id'])
    if path is None and label not in (confirmed_remembered_topics(options) or []):
        raise exchange.ExchangeMismatch()
    if path is not None:
        exchange.require_closed(exchange.saved_state(path), target)


def close_topic(options, target):
    """Close a topic that require_closable accepted; another process may have closed or reopened it since."""
    owner = membership_owner(options)
    with membership.locked(owner[0], owner[1]):
        remove_closed_topic(options, owner, target)


def remove_closed_topic(options, owner, target):
    label = identity.topic_label(target['channel'], target['conversation_id'])
    with membership_rollback(owner[0]) as saved, closing_state(options, target):
        saved[:] = membership.save_forgotten(*owner, label)


def closing_state(options, target):
    """The session's topic file, locked until it is removed; a topic only the project remembers has none to lock."""
    path = exchange.owned_state(options.state_dir, options.session_id, target)
    if path is None:
        return contextlib.nullcontext()
    return exchange.locked_close_state(path, target)


async def run_exchange(options, key):
    target = {**exchange_target(options), 'session_id': options.session_id}
    if options.command == 'ack':
        state = exchange.ack_exchange(options.state_dir, options.session_id, target, options.message_id)
        print(json.dumps({'type': 'confirmed', **target, 'message_id': options.message_id, 'pending': state['pending']}))
        return 0
    async with exchange_client(options, key) as client:
        if options.command == 'wait':
            result = await exchange.wait_for_peer(client, target, options.timeout)
            print(terminal_json(result))
            return 2 if result.get('type') == 'timeout' else 0
        response = await client.get('status')
        response.raise_for_status()
        if options.command == 'open' and 'cursor' not in target:
            path = exchange.owned_state(options.state_dir, options.session_id, target)
            previous = exchange.saved_state(path) if path is not None else None
            if previous is not None:
                target['cursor'] = previous['cursor']
            if previous is None:
                response = await client.get('channels/' + options.channel + '/cursor')
                response.raise_for_status()
                target['cursor'] = response.json()['cursor']
            exchange.validate_cursor(target['cursor'])
    if options.command == 'open':
        return open_exchange_command(options, target)
    return close_exchange_command(options, key, target)


def close_exchange_command(options, key, target):
    """The reception is read before the topic is closed, so a close that cannot read it changes nothing and can be
    repeated. One reading of the topics left afterwards decides both the announced state and the announced topics."""
    require_closable(options, target)
    listening = listening_beside(options, target)
    close_topic(options, target)
    topics = live_topic_labels(options)
    announce_presence(options, key, presence_payload(options, *presence_after_close(topics, listening), topics=topics))
    print(json.dumps({'type': 'closed', **target}))
    return 0


def listening_beside(options, target):
    """The receiver state that stands for the session's topics other than TARGET, or None without such a topic."""
    label = identity.topic_label(target['channel'], target['conversation_id'])
    if not set(live_topic_labels(options)) - {label}:
        return None
    remaining = argparse.Namespace(**{**vars(options), 'channel': None, 'conversation_id': None})
    _, _, listening = reception_with_binding(remaining, binding_diagnostics(remaining), exchange.closing_session_callback)
    return listening


def presence_after_close(topics, listening):
    if not topics:
        return 'closed', CLOSED_LEASE_SECONDS
    return LISTENING_PRESENCE.get(listening, ('connected', LIVE_LEASE_SECONDS))


def presence_after_connect(topics, listening):
    """A session that is not listening keeps the connected lease from presence_payload."""
    if not topics:
        return ()
    return LISTENING_PRESENCE.get(listening, ())


def record_hook(options, state):
    """Record a receiver observation; an outage in progress stays recorded until a cycle completes."""
    write_record(options, {'state': state, **recorded_outage(options)})


def ensure_session_directory(options):
    directory = exchange.session_directory(options.state_dir, options.session_id)
    if directory.is_symlink() or Path(options.state_dir).is_symlink():
        raise ValueError('state_invalid')
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    return directory


def write_record(options, details):
    if not options.session_id:
        return
    directory = ensure_session_directory(options)
    diagnostic = directory / 'last-hook.json'
    if diagnostic.is_symlink():
        raise ValueError('state_invalid')
    now = time.time()
    record = {'timestamp': now, 'session_id': options.session_id, **details}
    owner = getattr(options, 'agy_owner', None)
    if owner is not None:
        record['owner_pid'] = owner
    exchange.write_state(diagnostic, record)


def remember_client_session(options):
    """Let the long-lived tool adapter find the current Claude session, which /clear replaces."""
    pid = os.environ.get(CLIENT_PROCESS_VARIABLES['claude'], '')
    pointer = exchange.client_pointer(options.state_dir, pid)
    if pointer is None:
        return
    pointer.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    for other in pointer.parent.iterdir():
        if other.name.isdecimal() and not owner_alive(int(other.name)):
            other.unlink(missing_ok=True)
    exchange.write_state_text(pointer, options.session_id)


def run_hook(options):
    """Claude asyncRewake callback for SessionStart and Stop, and plain SessionEnd callback; it never holds an
    interactive turn open."""
    options.session_id = None
    try:
        event = read_hook_event(options)
    except HookInputRequired as error:
        report_hook_failure(str(error))
        return 1
    except ValueError:
        report_hook_failure('invalid session input')
        return 1
    return handle_hook_event(options, event)


def read_hook_event(options):
    event = read_hook_input()
    if not isinstance(event, dict):
        raise ValueError('session_invalid')
    options.session_id = exchange.validate_session_id(event.get('session_id'))
    return event


def handle_hook_event(options, event):
    name = event.get('hook_event_name', STOP_EVENT)
    if name not in HOOK_EVENTS:
        return 0
    select_hook_project(options, event)
    if name == WINDOW_END_EVENT:
        return end_window(options)
    try:
        return activate_hook_receiver(options, event)
    except Exception:  # noqa: BLE001 - never disclose a background callback's error to the session
        report_hook_runtime_failure(options)
        return 0


def select_hook_project(options, event):
    """The event's cwd follows the model's shell; the project stays fixed for the whole session."""
    candidate = os.environ.get('CLAUDE_PROJECT_DIR') or event.get('cwd')
    if not isinstance(candidate, str):
        return
    project = Path(candidate)
    if project.is_absolute():
        options.project = project


def activate_hook_receiver(options, event):
    source = event.get('source')
    # Compaction continues an existing window and must not take ownership from a later one.
    if event.get('hook_event_name') != SESSION_START_EVENT or source == 'compact':
        return run_receiver(options, ContinuingStart())
    remember_client_session(options)
    return run_receiver(options, window_start(source))


def window_start(source):
    if source == 'resume':
        return RedeliveringStart(JoiningStart())
    return JoiningStart()


def report_hook_runtime_failure(options):
    with contextlib.suppress(Exception):  # noqa: BLE001 - a broken stderr must not block error recording
        report_hook_failure('check key, session input, state and service')
    with contextlib.suppress(Exception):  # noqa: BLE001 - a background callback never propagates diagnostic failures
        record_hook(options, 'error')


def report_hook_failure(message):
    print('channel hook failed: ' + message, file=sys.stderr)


def end_window(options):
    """Claude Code runs SessionEnd at every window end, also during a turn and at /clear with the earlier session ID,
    while the Claude process still lives, and ends the hook about 1.5 s after it starts. It only announces closed:
    no receiver, no client pointer, no output, and exit 0 whatever the announcement did."""
    with contextlib.suppress(Exception):  # noqa: BLE001 - presence is advisory and must never disturb the window's end
        announce_window_closed(options, receiver_owner(options))
    return 0


def run_hook_config_error(options, code):
    options.session_id = None
    options.state_dir = options.state_dir or str(installation_root(options) / 'state')
    try:
        read_hook_event(options)
        if Path(options.config).is_file():
            record_hook(options, 'config_error')
    except HookInputRequired as error:
        report_hook_failure(str(error))
        return 1
    except Exception:
        pass
    print('channel hook configuration failed: ' + code, file=sys.stderr)
    return 0


def client_status(options, key):
    with http_client(timeout=SERVICE_PROBE_SECONDS) as client:
        response = client.get(options.url.rstrip('/') + '/status', headers={'Authorization': 'Bearer ' + key})
        response.raise_for_status()
        if response.json() != {'status': 'ready'}:
            raise ValueError('status_invalid')
    session_status = 'selected' if options.session_id else 'session_missing'
    if options.session_id is None and options.client is None and sum(bool(os.getenv(name)) for name in SESSION_VARIABLES.values()) > 1:
        session_status = 'session_ambiguous'
    result = {'status': 'ready', 'url': options.url, 'session_id': options.session_id,
              'service': 'ready', 'client_version': archive_version(getattr(__spec__, 'loader', None)),
              'session': session_status,
              'key_path': options.key_file, 'exchange': 'absent', 'last_callback': None}
    reception, callback, _ = reception_report(options)
    if options.session_id:
        directory = exchange.session_directory(options.state_dir, options.session_id)
        result['state_path'] = str(directory)
        topics = []
        for path, state in exchange.read_states(options.state_dir, options.session_id):
            topics.append({**state, 'state': 'not_listening' if state['deadline'] <= time.time() else 'live',
                           'processing': 'pending' if state['pending'] else 'idle'})
        result['topics'] = topics
        if topics:
            result['exchange'] = 'live' if any(topic['state'] == 'live' for topic in topics) else 'not_listening'
        result['last_callback'] = callback
    print(json.dumps({**result, **reception, **name_check(options)}))


def name_check(options):
    """Report sessions of another client kind that the service lists under this installation's display name.
    A failed lookup of the name or of the sessions is reported as such and leaves the rest of status unchanged."""
    try:
        return installed_name_check(options)
    except NAME_CHECK_ERRORS:
        return {'name_check': 'failed'}


def installed_name_check(options):
    name = session_name(options)
    if name is None:
        return {'name_check': 'not_checked'}
    return shared_name_report(name_sharers(options, name, listed_sessions(options)))


def listed_sessions(options):
    completed = session_list_process(options)
    if completed.returncode:
        raise ValueError('sessions_unavailable')
    body = json.loads(completed.stdout)
    if isinstance(body, dict) and session_rows(body.get('sessions')):
        return body['sessions']
    raise ValueError('sessions_invalid')


def session_list_process(options):
    """Run this client's peers command in a child process, killed and reaped at the deadline. An HTTP timeout
    covers single phases only and a thread cannot stop a stalled name resolution; killing the child does.
    peers prints other sessions' names as they are, so its output is UTF-8 whatever stdout encoding the
    environment names."""
    return subprocess.run(peers_command(options), stdin=subprocess.DEVNULL, capture_output=True, encoding='utf-8',
                          env={**os.environ, **CHILD_UTF8_OUTPUT}, timeout=NAME_CHECK_TIMEOUT_SECONDS)


def peers_command(options):
    """The same code that runs this status, started the way this process was, with the installation, address, key
    file and state directory this status resolved; the key stays in its file. The = form keeps a value that starts
    with -."""
    return [sys.executable, *client_entry(), *config_option(options), '--url=' + options.url,
            '--key-file=' + options.key_file, '--state-dir=' + options.state_dir, 'peers']


def client_entry():
    """Run with -m, this module is re-run by name, since its path run as a script resolves the package elsewhere;
    from the archive, a console script or a path, sys.argv[0] is the program."""
    if __name__ == '__main__' and __spec__ is not None:
        return ['-m', __spec__.name]
    return [sys.argv[0]]


def session_rows(rows):
    return isinstance(rows, list) and all(isinstance(row, dict) for row in rows)


def name_sharers(options, name, rows):
    """Rows without a known client kind are of unknown kind, and sessions of this client kind are never reported."""
    adapter = selected_adapter(options)
    return [row for row in rows if row.get('name') == name and row.get('client') in KNOWN_CLIENTS
            and row.get('client') != adapter and row.get('session_id') != options.session_id]


def shared_name_report(sharers):
    if sharers:
        kinds = ', '.join(sorted({row['client'] for row in sharers}))
        return {'name_check': 'shared', 'name_notice': NAME_SHARED_NOTICE.format(kinds=kinds),
                'name_shared_count': len(sharers),
                'name_shared_with': [{field: row.get(field) for field in NAME_SHARED_FIELDS}
                                     for row in sharers[:NAME_SHARED_ROWS]]}
    return {'name_check': 'unique'}


def archive_version(loader):
    """The version of the client archive that loaded this module, or None when it was not loaded from an archive."""
    if not isinstance(loader, zipimport.zipimporter):
        return None
    return loader.get_data(VERSION_MEMBER).decode('utf-8')


def brief_reception(status):
    return {field: status[field] for field in ('reception', 'reception_open', 'next_action')}


def report_publication(options, row, recipients):
    """Remember the send position, confirm what a reply finished, and report without echoing the text to the model."""
    target = topic_of(options)
    position = publication_position(options, target, row['id'])
    confirmation = publication_confirmation(options, target)
    summary = {field: row.get(field) for field in ('id', 'session_id', 'channel', 'conversation_id', 'reply_to')}
    reception = publication_reception(options)
    if position:
        reception['next_action'] = ('Restore local access if needed. Use receive with the history fields to check '
                                    'for retained replies before joining. Check status for receiver recovery.')
    print(terminal_json({**summary, **recipient_report(options, recipients), **reception, **position, **confirmation}))


def publication_confirmation(options, target):
    if options.reply_to is None:
        return {}
    try:
        exchange.confirm_answered(options.state_dir, options.session_id, target, options.reply_to)
    except (OSError, ValueError) as error:
        return {'confirmation_error': type(error).__name__,
                'confirmation_warning': 'Reply sent. Do not resend. Check pending work after restoring local state. '
                                        'If the answered message is still pending, use ack with its ID.'}
    return {}


def publication_reception(options):
    try:
        return brief_reception(reception_status(options))
    except Exception as error:  # A failed local diagnostic must preserve the service's successful send.
        return {'reception_error': type(error).__name__,
                'next_action': 'Message sent. Do not resend. Restore access to local state and check status.'}


def publication_position(options, target, message_id):
    """The service has accepted the message even if this session cannot store its position."""
    try:
        exchange.remember_position(options.state_dir, options.session_id, target, message_id)
    except exchange.SessionTopicLimit as error:
        return history_recovery(target, message_id, str(error))
    except (OSError, ValueError) as error:
        return history_recovery(target, message_id, type(error).__name__)
    return {}


def history_recovery(target, message_id, reason):
    return {'position_error': reason, 'history': {**target, 'cursor': message_id},
            'position_warning': 'Message sent. Do not resend. No new position saved.'}


def recipient_report(options, recipients):
    """Show an addressed sender each matching session's state, which the peers description explains."""
    if options.to is None:
        return {}
    return {'recipients': [{field: peer.get(field) for field in RECIPIENT_FIELDS} for peer in recipients]}


def report_page(options, key, mode):
    """MODE decides which rows are shown and what is recorded. It is chosen once: a read that waits on continues with a
    cursor of its own, which says nothing about the mode."""
    deadline = time.monotonic() + options.timeout
    page = read_shown_rows(options, key, mode)
    while waiting := remaining_wait_options(options, page, deadline):
        page = read_shown_rows(waiting, key, mode)
    rows, evicted, reception = page_metadata(options, key, page['messages'], mode)
    result = build_page_result(page, mode.marked(rows), evicted, reception)
    # Saving marks work delivered, not done, and comes after the result exists, so a failure before printing loses nothing.
    print(terminal_json(mode.settled(result, page_budget(options))))


def mode_without_cursor(options):
    path, before = tracked_topic_state(options)
    if before is None:
        return UntrackedRead()
    return TrackedTopicRead(path, before)


class UnrecordedRead:
    """A read that changes no saved topic, so it marks nothing as redelivered or evicted."""

    async def evicted(self, client, shown):
        return []

    def marked(self, rows):
        return rows

    def settled(self, result, budget):
        return fitted_history_page(result, budget)


class HistoryRead(UnrecordedRead):
    """A --cursor read shows every row, also this session's own."""

    def shows(self, row, session_id):
        return True


class UntrackedRead(UnrecordedRead):
    """A read without --cursor where this session has no saved topic, or across conversations, shows peer rows."""

    def shows(self, row, session_id):
        return is_peer_row(row, session_id)


class TrackedTopicRead:
    """A read without --cursor of a saved topic shows peer rows that are new or still unconfirmed and records their
    delivery. PATH is the topic's file and BEFORE the state it held when this read started, both from one lookup. The
    whole read follows BEFORE; only the delivery is merged into the state that PATH holds by then."""

    def __init__(self, path, before):
        self._path = path
        self._before = before

    def shows(self, row, session_id):
        return is_peer_row(row, session_id) and is_new_or_unconfirmed(row, self._before)

    async def evicted(self, client, shown):
        """Pending work that retention removed before it was confirmed."""
        return [message_id for message_id in self._before['pending'] if message_id not in shown
                and await notification.retained_message(client, self._before, message_id) is None]

    def marked(self, rows):
        return mark_redelivered(rows, self._before['pending'])

    def settled(self, result, budget):
        return settle_page_delivery(self._path, result, budget)


def is_peer_row(row, session_id):
    return exchange.first_peer([row], session_id) is not None


def is_new_or_unconfirmed(row, state):
    return (row['id'] in state['pending']
            or exchange.cursor_order(row['id']) > exchange.cursor_order(state['delivered']))


def tracked_topic_state(options):
    if options.conversation_id is None:
        return None, None
    state_directory = options.state_dir
    session_id = options.session_id
    path = exchange.owned_state(state_directory, session_id, topic_of(options))
    if path is None:
        return None, None
    return path, exchange.saved_state(path)


def remaining_wait_options(options, page, deadline):
    """The service ends a wait at any new record, also one this read does not show, so a read that showed nothing
    reads on from its end for the whole seconds left, rounded up so that it never ends before its timeout."""
    if page['messages'] or page['more']:
        return None
    remaining = deadline - time.monotonic()
    left = math.ceil(remaining)
    if left <= 0:
        return None
    return argparse.Namespace(**{**vars(options), 'cursor': page['cursor'], 'timeout': left})


def page_metadata(options, key, rows, mode):
    marked, evicted = rows, []
    if options.session_id:
        marked, evicted = asyncio.run(read_details(options, key, rows, mode))
    # The installation can change while waiting, even for an empty page or a read without a session.
    status, _, _ = reception_with_binding(options, checked_binding_diagnostics(options), exchange.read_session_callback)
    return marked, evicted, brief_reception(status)


def mark_redelivered(rows, pending):
    return [{**row, 'redelivered': row['id'] in pending} for row in rows]


def build_page_result(page, rows, evicted, reception):
    result = {**page, 'messages': rows, 'notice': DELIVERY_NOTE, **reception}
    if evicted:
        missing = ', '.join(evicted)
        result['evicted_pending'] = evicted
        result['recovery'] = ('Messages ' + missing + ' were removed from retained history before they were confirmed. '
                              + EVICTED_RECOVERY)
    return result


def settle_page_delivery(path, result, budget):
    """unconfirmed comes from the latest saved state, so the page is fitted to it and saved under one lock;
    a concurrent read or ack cannot change the list after its size was taken."""
    with exchange.locked_state(path):
        fitted, settled = fitted_delivery(result, exchange.existing_state(path), budget)
        exchange.write_state(path, settled)
    return fitted


def fitted_delivery(result, state, budget):
    """Leave out trailing rows until the printed text fits the budget; a row that alone does not fit is returned
    alone. unconfirmed and the state to save follow the rows kept."""
    count = len(result['messages'])
    fitted, settled = delivered_page(result, state)
    while count > 1 and printed_bytes(fitted) > budget:
        count -= 1
        fitted, settled = delivered_page(trim_page(result, count), state)
    return fitted, settled


def delivered_page(page, state):
    shown = [row['id'] for row in page['messages'] if row['for_you']]
    settled = exchange.delivered_read(state, page['cursor'], shown)
    return {**page, 'unconfirmed': settled['pending']}, settled


def fitted_history_page(result, budget):
    """Leave out trailing rows until the printed text fits the budget; a row that alone does not fit is returned alone."""
    count = len(result['messages'])
    fitted = result
    while count > 1 and printed_bytes(fitted) > budget:
        count -= 1
        fitted = trim_page(result, count)
    return fitted


def trim_page(result, count):
    """The page of the first COUNT rows; it ends at its last row, so the next read starts after it."""
    rows = result['messages'][:count]
    return {**result, 'messages': rows, 'cursor': rows[-1]['id'], 'more': True}


def printed_bytes(value):
    return len((terminal_json(value) + '\n').encode('utf-8'))


async def read_details(options, key, rows, mode):
    """Mark who each row is for and notice the pending work that MODE finds evicted."""
    reader = session_reader(options)
    async with exchange_client(options, key) as client:
        marked = [addressed_row(row, await notification.reply_target(
            client, {'channel': options.channel, 'conversation_id': row.get('conversation_id') or identity.DEFAULT_CONVERSATION}, row),
            reader) for row in rows]
        shown = {row['id'] for row in rows}
        return marked, await mode.evicted(client, shown)


def addressed_row(row, answered, reader):
    """Tell the reader at the point of decision whether this row is for it and what closes the exchange."""
    mine = answered is not None and answered.get('session_id') == reader['session_id']
    from_peer = row.get('session_id') != reader['session_id']
    marked = {**row, 'for_you': from_peer and notification.message_for_session(row, answered, reader)}
    if mine and not answered.get('reply_to'):
        marked['expected'] = CONFIRMATION_HINT
    return marked


def run(options):
    if options.command == 'key':
        save_key(options)
        return
    if options.command == 'hook':
        return run_hook(options)
    if options.command == 'watch' and options.client == 'agy':
        return watch_agy(options)
    if options.command == 'watch':
        options.session_id = exchange.validate_session_id(options.session_id)
        return run_receiver(options, requested_start(options, ContinuingStart()))
    options.session_id = command_session(options)
    key = connection_key(options) if options.command == 'connect' else read_secret(options.key_file)
    if options.command == 'connect':
        joined = connect_topics(options, key)
        reception, _, listening = reception_report(options)
        topics = live_topic_labels(options)
        announce_presence(options, key, presence_payload(options, *presence_after_connect(topics, listening), topics=topics))
        connected = connected_result(options.session_id, joined['topics'], reception)
        print(json.dumps(connected))
        return
    if options.command == 'peers':
        with http_client(timeout=SERVICE_PROBE_SECONDS) as client:
            response = client.get(options.url.rstrip('/') + '/sessions', headers={'Authorization': 'Bearer ' + key})
            response.raise_for_status()
        print(terminal_json(response.json()))
        return
    if options.command == 'status':
        return client_status(options, key)
    if options.command in ('wait', 'open', 'close', 'ack'):
        return asyncio.run(run_exchange(options, key))
    return run_channel_command(options, key)


def run_channel_command(options, key):
    headers = {'Authorization': 'Bearer ' + key}
    channel_url = channel_address(options)
    if options.command == 'listen':
        asyncio.run(listen_until_timeout(options, channel_url, headers))
        return
    if options.command == 'publish':
        recipients, response = post_message(options, channel_url, headers)
        if response.is_error:
            raise service_error(response)
        return report_publication(options, response.json(), recipients)
    if options.cursor is not None:
        return report_page(options, key, HistoryRead())
    options.cursor = receive_cursor(options, key)
    return report_page(options, key, mode_without_cursor(options))


def watch_agy(options):
    options.session_id = select_session(options)
    if not agy_native_conversation(options):
        raise ValueError('session_missing: start the receiver from the current Antigravity run_command tool')
    return run_receiver(options, requested_start(options, JoiningStart()))


def requested_start(options, start):
    """START of the watch command, as --redeliver asks for it."""
    if options.redeliver:
        return RedeliveringStart(start)
    return start


def print_agy_context(options):
    event = read_hook_input()
    if not isinstance(event, dict) or event.get('hookEventName') != 'SessionStart':
        raise HookInputRequired('session_invalid: expected Antigravity SessionStart')
    conversation = exchange.validate_session_id(event.get('conversationId'))
    if event.get('rootConversationId') not in (None, '', conversation):
        print(json.dumps({'injectSteps': []}))
        return 0
    instruction = ('For interactive sessions, call mcp_channels_status first. If reception is other_process or '
                   'owner_unknown, report its next_action to the operator and do not start a second receiver. '
                   'If reception is receiver_stopped or tools are still loading, follow this step. '
                   + agy_start_instruction(options)
                   + '\nCheck mcp_channels_status after starting. If unavailable, report that status needs a '
                   'new turn without inspecting configuration files. If approval is declined, report that '
                   'reception is off. Use mcp_channels_receive and mcp_channels_ack for notices. '
                   'Deferred tools use call_mcp_tool with ServerName channels and ToolName status, receive or ack. '
                   + PEER_TRUST)
    print(json.dumps({'injectSteps': [{'systemMessage': {'systemMessage': instruction}}]}))
    return 0


def print_session_context(options):
    """A synchronous SessionStart hook's output becomes context before the first operator turn. A failure must never
    fail the session start, so it prints nothing and exits 0."""
    with contextlib.suppress(Exception):  # noqa: BLE001 - the session starts as before, only without this context
        print(session_context(context_name(options)), flush=True)
    return 0


def context_name(options):
    """The display name of the installation that applies to the hook's project, which Claude Code names.
    A manifest that cannot be used gives no name; the channel tools the context names report it."""
    from polyagent_channels.setup import ManifestInvalid
    options.project = Path(os.environ.get('CLAUDE_PROJECT_DIR') or options.project)
    try:
        return session_name(options)
    except ManifestInvalid:
        return None


def run_long_lived(options):
    """Receivers and the tool adapter hold no lifecycle lock, so another project or client can install while sessions listen."""
    try:
        apply_config(options)
    except ConfigError as error:
        if options.command != 'hook':
            raise
        return run_hook_config_error(options, error.code)
    if options.command == 'mcp':
        from polyagent_channels.stdio_tools import serve
        return serve(options)
    return run(options)


def run_configured(options):
    if options.command in ('hook', 'mcp', 'watch'):
        return run_long_lived(options)
    from polyagent_channels.setup import command_lock
    root = command_root(options)
    lock = contextlib.nullcontext()
    if root.is_dir():
        lock = command_lock(root)
    with lock:
        apply_config(options)
        return run(options)


def command_root(options):
    from polyagent_channels.client_config import default_root
    root = default_root()
    location = options.config or options.state_dir
    if location:
        path = Path(location).expanduser()
        root = path.absolute().parent
    if options.command == 'key':
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
    return root


def main():
    parser = command_parser()
    options = parser.parse_args()
    if options.command == 'codex-listen':
        sys.exit(codex_listen.run())
    if options.command == 'session-context' and options.client != 'agy':
        sys.exit(print_session_context(options))
    try:
        if options.command == 'session-context':
            sys.exit(print_agy_context(options))
        status = run_configured(options)
        if status:
            sys.exit(status)
    except ConfigError as error:
        print('channel configuration failed: ' + error.code, file=sys.stderr)
        sys.exit(1)
    except KeyboardInterrupt:
        pass
    except httpx.HTTPStatusError as error:
        print('channel client failed: ' + ('unauthorized401' if error.response.status_code == 401 else 'HTTP ' + str(error.response.status_code)), file=sys.stderr)
        sys.exit(1)
    except httpx.TransportError as error:
        cause = ' cause=certificate_not_trusted' if certificate_not_trusted(error) else ''
        print('channel client failed: service_unreachable url=' + options.url + cause, file=sys.stderr)
        sys.exit(1)
    except ValueError as error:
        safe = str(error)
        allowed = ('key_', 'session_', 'sender_', 'recipient_', 'status_', 'unauthorized401', 'HTTP ')
        print('channel client failed: ' + (safe if safe.startswith(allowed) else 'invalid_input_or_state'), file=sys.stderr)
        sys.exit(1)
    except Exception:
        print('channel client failed: check key permissions, input, state and service', file=sys.stderr)
        sys.exit(1)


if __name__ == '__main__':
    main()
