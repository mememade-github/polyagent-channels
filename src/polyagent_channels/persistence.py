"""Redis Streams persistence and shared message validation."""
import asyncio
import json
import logging
import os
import re
import time
from importlib.resources import files
from typing import NamedTuple

from polyagent_channels.identity import (DEFAULT_CONVERSATION, MAX_IDENTIFIER_LENGTH, MAX_SESSION_TOPICS, is_cursor_form,
                                         is_identifier, validate_member_label, validate_sender, validate_session_id,
                                         validate_topics, within_cursor_range)

from redis.asyncio import ConnectionPool, Redis
from redis.exceptions import RedisError, ResponseError


DEFAULT_REDIS_URL = 'redis://127.0.0.1:6379/0'
DEFAULT_RETENTION_DAYS = 7
DEFAULT_MAX_STORAGE_BYTES = 1073741824
LISTENING_SESSION_CAPACITY = 256
REDIS_POOL_CONNECTIONS = LISTENING_SESSION_CAPACITY * MAX_SESSION_TOPICS


def retention_days():
    value = os.environ.get('CHANNEL_RETENTION_DAYS', str(DEFAULT_RETENTION_DAYS))
    if not re.fullmatch(r'[0-9]+', value):
        raise ValueError('CHANNEL_RETENTION_DAYS must be a nonnegative integer (0 disables expiration)')
    return int(value)


def max_storage_bytes():
    value = os.environ.get('CHANNEL_MAX_STORAGE_BYTES', str(DEFAULT_MAX_STORAGE_BYTES))
    if not re.fullmatch(r'[0-9]+', value) or not 0 < int(value) <= 2**53 - 1:
        raise ValueError('CHANNEL_MAX_STORAGE_BYTES must be a positive integer <= 9007199254740991')
    return int(value)


LIFECYCLE = files('polyagent_channels').joinpath('lifecycle.lua').read_text(encoding='utf-8')
STORAGE_KEYS = ('channels:heads', 'channels:bytes', 'channels:version', 'channels:clock')
MILLISECONDS_PER_DAY = 86_400_000
RETENTION_SWEEP_SECONDS = 60
MAX_TEXT = 8 * 1024 * 1024
READ_CURSOR = '0-0'
READ_TIMEOUT = 0
MAX_READ_TIMEOUT = 60
REDIS_CONNECT_SECONDS = 3
REDIS_RESPONSE_MARGIN_SECONDS = 5
MAX_READ_LIMIT = 100
SESSION_STATES = ('connected', 'waiting', 'active', 'closed')
LISTENING_STATES = ('waiting', 'active')
AWAY_STATE = 'away'
MAX_SESSION_TTL = 600
SESSION_SCAN_HINT = 100
SESSION_KEY = 'channels:session:'
REMEMBERED_KEY = 'channels:remembered:'
REMEMBERED_SESSION_DAYS = 7
REMEMBERED_SESSION_SECONDS = REMEMBERED_SESSION_DAYS * 86_400
MAX_CLIENT_LABEL_BYTES = 64
STORAGE_STATE_REPLIES = frozenset({
    'Invalid message lifecycle arguments', 'Unsupported message storage version', 'Message clock must be empty',
    'Invalid message byte counter', 'Missing message clock', 'Stream ID exhausted',
})
# Lua error() adds the script position; Redis and redis-py add the script SHA and source suffix.
STORAGE_TYPE_ERROR = re.compile(
    r'user_script:[0-9]+: Unexpected storage key type script: [0-9a-f]{40}, on @user_script:[0-9]+\.')


class Storage(NamedTuple):
    """One application's Redis client and the retention policy that governs its data."""

    redis: Redis
    days: int
    byte_limit: int


def storage_factory():
    """Validate settings before key creation. Defer client ownership until the key is valid."""
    days = retention_days()
    limit = max_storage_bytes()
    url = os.environ.get('REDIS_URL', DEFAULT_REDIS_URL)
    pool = redis_pool(url)

    def open_storage():
        return Storage(Redis.from_pool(pool), days, limit)

    return open_storage


def redis_pool(url):
    return ConnectionPool.from_url(url, decode_responses=True, max_connections=REDIS_POOL_CONNECTIONS,
                                   socket_connect_timeout=REDIS_CONNECT_SECONDS,
                                   socket_timeout=MAX_READ_TIMEOUT + REDIS_RESPONSE_MARGIN_SECONDS)


async def close_storage(storage, primary):
    redis = storage.redis
    closing = asyncio.create_task(redis.aclose())
    cancellation = None
    while not closing.done():
        request = await wait_for_close(closing)
        cancellation = cancellation or request
    if primary is not None and cancellation is not None:
        primary.add_note('Cancellation requested during storage shutdown')
    if primary is None and cancellation is not None:
        check_disconnect(closing, cancellation)
        raise cancellation
    check_disconnect(closing, primary)


async def wait_for_close(closing):
    # Direct Task.cancel() bypasses AnyIO's shield. Cancelling this wait leaves the close running.
    try:
        await asyncio.wait({closing})
    except asyncio.CancelledError as request:
        return request
    return None


def check_disconnect(closing, primary):
    if closing.cancelled() and primary is None:
        raise asyncio.CancelledError
    try:
        closing.result()
    except (Exception, asyncio.CancelledError) as error:
        report_shutdown_failure(primary, type(error).__name__)


def report_shutdown_failure(primary, cause):
    message = f'Storage shutdown failed: {cause}'
    if primary is None:
        raise RuntimeError(message) from None
    primary.add_note(message)


def storage_address(redis):
    """Display the Redis target without credentials, using database 0 if none is specified."""
    pool = redis.connection_pool
    settings = pool.connection_kwargs
    database = settings.get('db', 0)
    if 'path' in settings:
        return f"unix:{settings['path']}/{database}"
    return f"{settings.get('host', '')}:{settings.get('port', '')}/{database}"


class StorageStateError(RedisError):
    """Service-owned Redis metadata needs operator repair (see the REFERENCE.md recovery table)."""

    def __init__(self, phrase):
        super().__init__(f'storage state: {phrase}')


def storage_state_phrase(message):
    if message in STORAGE_STATE_REPLIES:
        return message
    if STORAGE_TYPE_ERROR.fullmatch(message):
        return 'Unexpected storage key type'
    return None


def retention_cutoff(days):
    if days == 0:
        return 0
    return max(0, int(time.time() * 1000) - days * MILLISECONDS_PER_DAY)


async def lifecycle(storage, key='', fields=None, reply_to=None, conversation_id=''):
    redis = storage.redis
    cutoff = retention_cutoff(storage.days)
    arguments = ['cleanup', key, str(cutoff), str(storage.byte_limit), reply_to or '', conversation_id]
    if fields is not None:
        arguments[0] = 'append'
        arguments.extend(value for pair in fields.items() for value in pair)
    try:
        result = await redis.eval(LIFECYCLE, len(STORAGE_KEYS), *STORAGE_KEYS, *arguments)
    except ResponseError as error:
        raise_storage_state(error)
        raise
    if result[0] == 'oversized':
        raise ValueError('message exceeds CHANNEL_MAX_STORAGE_BYTES')
    if result[0] == 'reply':
        raise ValueError('reply_to must exist in the same channel and conversation')
    return result[1]


def raise_storage_state(error):
    phrase = storage_state_phrase(str(error))
    if phrase is not None:
        raise StorageStateError(phrase) from None


async def sweep_history(storage):
    while True:
        await sweep_once(storage)
        await asyncio.sleep(RETENTION_SWEEP_SECONDS)


async def sweep_once(storage):
    try:
        await lifecycle(storage)
    except RedisError as error:
        report_sweep_failure(error)


def report_sweep_failure(error):
    reason = type(error).__name__
    if isinstance(error, StorageStateError):
        reason = error
    logger = logging.getLogger(__name__)
    logger.error('Message retention sweep failed: %s; retry in %s seconds', reason, RETENTION_SWEEP_SECONDS)


def channel_key(channel):
    if not is_identifier(channel):
        raise ValueError(f'Invalid channel: use 1..{MAX_IDENTIFIER_LENGTH} ASCII letters, digits, _ or -')
    return 'channel:' + channel


def validate_cursor(cursor):
    if not is_cursor_form(cursor):
        raise ValueError('Invalid cursor: expected milliseconds-sequence (e.g. 0-0)')
    if not within_cursor_range(cursor):
        raise ValueError('Cursor component exceeds unsigned 64-bit range')


def validate_conversation(conversation_id):
    channel_key(conversation_id)


async def server_time_ms(redis):
    seconds, microseconds = await redis.time()
    return seconds * 1000 + microseconds // 1000


async def channel_cursor(redis, channel: str) -> dict:
    """Observe the current stream end without changing retained messages."""
    rows = await redis.xrevrange(channel_key(channel), count=1)
    cursor = READ_CURSOR
    if rows:
        cursor = rows[0][0]
    return {'cursor': cursor, 'time_ms': await server_time_ms(redis)}


async def lease_session(redis, session_id: str, state: str, ttl_seconds: int,
                        client: str | None = None, name: str | None = None, topics: list[str] | None = None) -> dict:
    """Record a bounded, asserted observation, not model liveness or verified identity."""
    validate_session_id(session_id)
    if not isinstance(state, str) or state not in SESSION_STATES:
        raise ValueError('state must be ' + ', '.join(SESSION_STATES[:-1]) + ' or ' + SESSION_STATES[-1])
    if type(ttl_seconds) is not int or not 1 <= ttl_seconds <= MAX_SESSION_TTL:
        raise ValueError(f'ttl_seconds must be an integer in 1..{MAX_SESSION_TTL}')
    if client is not None and (not isinstance(client, str) or not client.strip()
                               or len(client.encode('utf-8')) > MAX_CLIENT_LABEL_BYTES):
        raise ValueError(f'client must be nonempty and <={MAX_CLIENT_LABEL_BYTES} UTF-8 bytes')
    if name is not None:
        validate_member_label(name, 'name')
    record = {'session_id': session_id, 'state': state, 'ttl_seconds': ttl_seconds}
    if client is not None:
        record['client'] = client
    if name is not None:
        record['name'] = name
    if topics is not None:
        validate_topics(topics)
        record['topics'] = json.dumps(topics)
    key = SESSION_KEY + session_id
    remembered = REMEMBERED_KEY + session_id
    async with redis.pipeline(transaction=True) as transaction:
        # The remembered copy outlives the lease, so a session that stops renewing during a long turn stays addressable.
        transaction.hset(remembered, mapping=record)
        transaction.expire(remembered, REMEMBERED_SESSION_SECONDS)
        transaction.copy(remembered, key, replace=True)
        transaction.expire(key, ttl_seconds)
        transaction.hgetall(key)
        transaction.pttl(key)
        transaction.time()
        results = await transaction.execute()
    return session_record(*results[-3:])


def session_record(fields, remaining_ms, now):
    seconds, microseconds = now
    expires_at_ms = seconds * 1000 + microseconds // 1000 + remaining_ms
    ttl_seconds = int(fields['ttl_seconds'])
    return {**fields, 'client': fields.get('client'), 'name': fields.get('name'),
            'topics': json.loads(fields['topics']) if 'topics' in fields else None,
            'ttl_seconds': ttl_seconds, 'last_seen_ms': expires_at_ms - ttl_seconds * 1000,
            'expires_at_ms': expires_at_ms}


def remembered_record(fields, remaining_ms, now):
    """The remembered lifetime replaces the lease's, so last_seen_ms is the time of the last announcement."""
    return session_record({**fields, 'ttl_seconds': str(REMEMBERED_SESSION_SECONDS)}, remaining_ms, now)


async def list_sessions(redis) -> dict:
    """List unexpired lease observations and away sessions; absent sessions may simply be disconnected."""
    lease_keys = [key async for key in redis.scan_iter(match=SESSION_KEY + '*', count=SESSION_SCAN_HINT)]
    remembered_keys = [key async for key in redis.scan_iter(match=REMEMBERED_KEY + '*', count=SESSION_SCAN_HINT)]
    stored, now = await stored_sessions(redis, lease_keys + remembered_keys)
    live = {fields['session_id']: session_record(fields, remaining_ms, now)
            for fields, remaining_ms in unexpired(stored[:len(lease_keys)])}
    remembered = {fields['session_id']: remembered_record(fields, remaining_ms, now)
                  for fields, remaining_ms in unexpired(stored[len(lease_keys):])}
    listed = {**away_records(live, remembered), **open_records(live)}
    return {'sessions': [listed[key] for key in sorted(listed)]}


async def stored_sessions(redis, keys):
    async with redis.pipeline(transaction=True) as transaction:
        queue_session_reads(transaction, keys)
        transaction.time()
        results = await transaction.execute()
    return list(zip(results[:-1:2], results[1:-1:2])), results[-1]


def queue_session_reads(transaction, keys):
    for key in keys:
        transaction.hgetall(key)
        transaction.pttl(key)


def unexpired(stored):
    return [(fields, remaining_ms) for fields, remaining_ms in stored if fields and remaining_ms > 0]


def open_records(records):
    return {session_id: record for session_id, record in records.items() if record['state'] != 'closed'}


def away_records(live, remembered):
    """A named session whose lease lapsed while it listened, unless a session announced its name since."""
    taken = {record['name'] for record in open_records(live).values()}
    latest = latest_by_name(remembered.values())
    return {session_id: {**record, 'state': AWAY_STATE} for session_id, record in remembered.items()
            if session_id not in live and record['state'] in LISTENING_STATES
            and record['name'] not in taken and latest.get(record['name']) is record}


def latest_by_name(records):
    """The last announcement under each name, whatever its state; equal times resolve by session ID."""
    ordered = sorted(records, key=lambda record: (record['last_seen_ms'], record['session_id']))
    return {record['name']: record for record in ordered if record['name'] is not None}


class MessageHistory:
    """The same application-bound operations serve HTTP, WebSocket and MCP."""

    def __init__(self, storage: Storage):
        self._storage = storage

    async def publish(self, channel: str, text: str, session_id: str, reply_to: str | None = None,
                      conversation_id: str = DEFAULT_CONVERSATION, sender: str | None = None, to: str | None = None) -> dict:
        """Publish with an asserted routing session, not a verified person identity."""
        validate_session_id(session_id)
        if sender is None:
            sender = session_id
        validate_sender(sender)
        if to is not None:
            validate_member_label(to, 'to')
        key = channel_key(channel)
        validate_conversation(conversation_id)
        validate_text(text)
        if reply_to is not None:
            validate_cursor(reply_to)
        fields = {'session_id': session_id, 'sender': sender, 'channel': channel,
                  'conversation_id': conversation_id, 'text': text}
        if reply_to is not None:
            fields['reply_to'] = reply_to
        if to is not None:
            fields['to'] = to
        message_id = await lifecycle(self._storage, key, fields, reply_to, conversation_id)
        return {**fields, 'reply_to': reply_to, 'id': message_id, 'cursor': message_id}

    async def receive(self, channel: str, cursor: str = READ_CURSOR, timeout: int = READ_TIMEOUT, limit: int = MAX_READ_LIMIT,
                      conversation_id: str | None = None) -> dict:
        """Read one bounded stream page, optionally filtered; cursor includes skipped rows."""
        key = channel_key(channel)
        validate_cursor(cursor)
        if conversation_id is not None:
            validate_conversation(conversation_id)
        if not 0 <= timeout <= MAX_READ_TIMEOUT or not 1 <= limit <= MAX_READ_LIMIT:
            raise ValueError(f'timeout must be 0..{MAX_READ_TIMEOUT}; limit must be 1..{MAX_READ_LIMIT}')
        storage = self._storage
        await lifecycle(storage, key)
        redis = storage.redis
        block = None
        if timeout:
            block = timeout * 1000
        rows = await redis.xread({key: cursor}, count=limit, block=block)
        return message_page(rows, cursor, conversation_id, retention_cutoff(storage.days))


def validate_text(text):
    if not isinstance(text, str) or not text:
        raise ValueError('text must be a nonempty string')
    if len(text.encode('utf-8')) > MAX_TEXT:
        raise ValueError(f'text exceeds {MAX_TEXT // (1024 * 1024)} MiB UTF-8 limit')


def message_page(rows, cursor, conversation_id, cutoff):
    entries = [entry for _, stream in rows for entry in stream]
    if entries:
        cursor = entries[-1][0]
    messages = [message_record(message_id, fields) for message_id, fields in entries
                if int(message_id.split('-')[0]) >= cutoff
                and (conversation_id is None or fields.get('conversation_id') == conversation_id)]
    return {'messages': messages, 'cursor': cursor}


def message_record(message_id, fields):
    return {**fields, 'session_id': fields.get('session_id'), 'agent_id': fields.get('agent_id'),
            'conversation_id': fields.get('conversation_id'), 'to': fields.get('to'),
            'id': message_id, 'cursor': message_id, 'reply_to': fields.get('reply_to')}
