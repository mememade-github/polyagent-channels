"""Peer waits, per-session topic state and the wake decision for background receivers."""
import asyncio
import contextlib
import hashlib
import json
import math
import os
import re
import sys
import stat
import tempfile
import fcntl
import time
from pathlib import Path

from polyagent_channels import identity
from polyagent_channels.identity import MAX_SESSION_TOPICS

try:
    from asyncio import timeout as timeout_context
except ImportError:  # Python 3.10, which the client installer still supports
    from async_timeout import timeout as timeout_context

RECEPTION_TIMEOUT = 604800
POLL_TIMEOUT = 60
WATCH_POLL = 30
NOTICE_WINDOW_SECONDS = 30
# The cycle's bound counts from its start, the service's wait from the arrival of each read, which can come many
# seconds late when many receivers start together. So this allowance is not the answer's travel time but the point
# at which a service that does not answer is given up: a cycle ends at most 60 s after its start, below the presence
# lease of a waiting receiver (cli.LIVE_LEASE_SECONDS, 90) and the request timeout of cli.exchange_client (70).
ANSWER_GRACE_SECONDS = 30
SLOT_RETRY_SECONDS = 1
STATE_MAX_BYTES = 16384
OWNER_LOCK_FILE = 'receiver-owner.lock'
STATE_FIELDS = {'session_id', 'channel', 'conversation_id', 'cursor', 'notified', 'delivered', 'deadline', 'errors', 'pending'}
LARGEST_SEQUENCE = 2**64 - 1


class ExchangeAlreadyOpen(FileExistsError, ValueError):
    """The selected topic is already live for this session."""


class ExchangeMismatch(ValueError):
    """The requested exchange does not match the authenticated local owner/target."""


class SessionTopicLimit(ValueError):
    """The session has no topic slot that can be replaced."""


def validate_identifier(value):
    if not identity.is_identifier(value):
        raise ValueError('Invalid exchange identifier')


def validate_cursor(value):
    if not (identity.is_cursor_form(value) and identity.within_cursor_range(value)):
        raise ValueError('Invalid exchange cursor')


def seconds(value):
    duration = float(value)
    if not math.isfinite(duration) or duration < 0:
        raise ValueError('Timeout must be finite and nonnegative')
    return duration


def positive_seconds(value):
    duration = seconds(value)
    if duration < 1 or duration > RECEPTION_TIMEOUT:
        raise ValueError('Timeout must be between 1 and ' + str(RECEPTION_TIMEOUT) + ' seconds')
    return duration


def validate_session_id(value):
    if not identity.is_session_id(value):
        raise ValueError('session_invalid')
    return value


async def wait_for_peer(client, target, timeout=0):
    """Carry scan cursors, but return a peer row's ID so later rows stay unread."""
    cursor = target['cursor']
    timer = timeout_context(seconds(timeout) or None)
    try:
        async with timer:
            validate_session_id(target['session_id'])
            while True:
                page = await read_page(client, target, cursor, poll_seconds(timer))
                message = first_peer(page['messages'], target['session_id'])
                if message is not None:
                    return {**message, 'cursor': message['id']}
                cursor = page['cursor']
                # Also honor cancellation when successive pages are immediately ready.
                await asyncio.sleep(0)
    except (TimeoutError, asyncio.TimeoutError):
        if not timer_expired(timer):
            raise
    return {'type': 'timeout', 'cursor': cursor}


def timer_expired(timer):
    if sys.version_info >= (3, 11):
        return timer.expired()
    return timer.expired


def timer_deadline(timer):
    if sys.version_info >= (3, 11):
        return timer.when()
    return timer.deadline


def poll_seconds(timer):
    deadline = timer_deadline(timer)
    if deadline is None:
        return POLL_TIMEOUT
    remaining = deadline - asyncio.get_running_loop().time()
    return min(POLL_TIMEOUT, max(1, math.ceil(remaining)))


async def read_page(client, target, cursor, timeout, limit=100):
    response = await client.get('channels/' + target['channel'] + '/messages', params={
        'conversation_id': target['conversation_id'], 'cursor': cursor, 'timeout': timeout, 'limit': limit,
    })
    response.raise_for_status()
    page = response.json()
    validate_cursor(page['cursor'])
    if not isinstance(page['messages'], list):
        raise ValueError('Invalid message page')
    return page


def first_peer(messages, session_id):
    for message in messages:
        validate_cursor(message['id'])
        if message.get('session_id') != session_id and (message.get('session_id') or message.get('agent_id')):
            return message
    return None


def new_state(session_id, target, timeout):
    state = {**target, 'session_id': session_id, 'notified': target['cursor'], 'delivered': target['cursor'],
             'deadline': time.time() + positive_seconds(timeout), 'errors': 0, 'pending': []}
    validate_state(state)
    return state


def validate_state(state):
    if not isinstance(state, dict) or set(state) != STATE_FIELDS:
        raise ValueError('Invalid exchange state')
    validate_session_id(state['session_id'])
    for field in ('channel', 'conversation_id'):
        validate_identifier(state[field])
    validate_cursor(state['cursor'])
    validate_cursor(state['notified'])
    validate_cursor(state['delivered'])
    if not isinstance(state['pending'], list):
        raise ValueError('Invalid pending list')
    for message_id in state['pending']:
        validate_cursor(message_id)
    if not math.isfinite(state['deadline']) or state['deadline'] <= 0:
        raise ValueError('Invalid deadline')
    if type(state['errors']) is not int or state['errors'] < 0:
        raise ValueError('Invalid exchange error count')


def session_directory(directory, session_id):
    validate_session_id(session_id)
    return Path(directory) / hashlib.sha256(session_id.encode('ascii')).hexdigest()


def client_directory(directory):
    return Path(directory) / 'clients'


def client_pointer(directory, pid):
    return client_directory(directory) / str(pid) if str(pid).isdecimal() else None


def read_client_pointer(pointer):
    """Return the trimmed session ID stored in POINTER, or None when absent or a symlink."""
    if pointer is None or pointer.is_symlink() or not pointer.is_file():
        return None
    return pointer.read_text(encoding='utf-8').strip()


def read_session_callback(directory, session_id):
    """Return this session's last receiver observation, or None when none was recorded."""
    diagnostic = session_directory(directory, session_id) / 'last-hook.json'
    if diagnostic.is_symlink() or not diagnostic.is_file():
        return None
    try:
        callback = json.loads(diagnostic.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None
    if not isinstance(callback, dict) or callback.get('session_id') != session_id:
        return None
    return callback


def topic_name(target):
    label = identity.topic_label(target['channel'], target['conversation_id'])
    return 'topic-' + hashlib.sha256(label.encode('ascii')).hexdigest() + '.json'


def list_states(directory, session_id):
    return [path for path, state in read_states(directory, session_id)]


def read_states(directory, session_id):
    """Read each listed topic once; a file removed meanwhile is already closed."""
    folder = session_directory(directory, session_id)
    if Path(directory).is_symlink() or folder.is_symlink():
        raise ExchangeMismatch()
    paths = [path for path in sorted(folder.glob('topic-*.json'))
             if re.fullmatch(r'topic-[a-f0-9]{64}\.json', path.name)] + list(folder.glob('exchange.json'))
    states = [(path, state) for path in paths if (state := saved_state(path)) is not None]
    if any(state['session_id'] != session_id for path, state in states):
        raise ExchangeMismatch()
    return states


def owned_state(directory, session_id, target=None):
    states = read_states(directory, session_id)
    if target is None:
        if len(states) > 1:
            raise ValueError('session_topic_required')
        return next((path for path, state in states), None)
    return next((path for path, state in states if all(state[field] == target[field]
                 for field in ('channel', 'conversation_id'))), None)


def upgrade_state(state):
    """Read earlier state files in place. The single-delivery format left nothing unread before its pending ID;
    the batch format that has notified kept only the newest ID, so its whole range after the cursor stays undelivered."""
    if not isinstance(state, dict):
        raise ValueError('Invalid exchange state')
    pending = state.get('pending')
    batch = 'notified' in state
    state['pending'] = [pending] if isinstance(pending, str) else [] if pending is None else pending
    state.setdefault('notified', state.get('cursor'))
    state.setdefault('delivered', state['pending'][-1] if state['pending'] and not batch else state.get('cursor'))


def read_state(path):
    if path.is_symlink() or path.parent.is_symlink():
        raise ValueError('Exchange state must be a local regular file')
    details = path.stat()
    if not stat.S_ISREG(details.st_mode) or details.st_size > STATE_MAX_BYTES:
        raise ValueError('Invalid exchange state file')
    state = json.loads(path.read_text(encoding='utf-8'))
    upgrade_state(state)
    validate_state(state)
    if path.name != 'exchange.json' and path.name != topic_name(state):
        raise ExchangeMismatch()
    if hashlib.sha256(state['session_id'].encode('ascii')).hexdigest() != path.parent.name:
        raise ExchangeMismatch()
    return state


def acquire_lock(path, operation):
    """Lock PATH, retrying when a finishing uninstall unlinked the inode this process waited on."""
    while True:
        descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            details = os.fstat(descriptor)
            if not stat.S_ISREG(details.st_mode) or details.st_size or details.st_nlink > 1:
                raise ValueError('Invalid lock destination')
            fcntl.flock(descriptor, operation)
            if os.path.exists(path) and os.path.samestat(os.stat(path), details):
                return descriptor
        except BaseException:
            os.close(descriptor)
            raise
        os.close(descriptor)


@contextlib.contextmanager
def locked_state(path):
    descriptor = acquire_lock(path.with_suffix('.lock'), fcntl.LOCK_EX)
    try:
        yield
    finally:
        os.close(descriptor)


@contextlib.contextmanager
def receiver_slot(directory, wait_seconds=0):
    """Yield whether this process became the session's one receiver within WAIT_SECONDS; the kernel frees it at exit."""
    descriptor = slot_within(directory / 'receiver.lock', time.monotonic() + wait_seconds)
    if descriptor is None:
        yield False
        return
    try:
        yield True
    finally:
        os.close(descriptor)


def slot_within(path, deadline):
    descriptor = free_slot(path)
    while descriptor is None and time.monotonic() < deadline:
        time.sleep(SLOT_RETRY_SECONDS)
        descriptor = free_slot(path)
    return descriptor


@contextlib.contextmanager
def owner_slot(directory):
    """Yield whether this process claimed OWNER_LOCK_FILE without blocking; the kernel frees it at exit."""
    descriptor = free_slot(directory / OWNER_LOCK_FILE)
    if descriptor is None:
        yield False
        return
    try:
        yield True
    finally:
        os.close(descriptor)


def matches_lock_path(path, details):
    try:
        return os.path.samestat(os.lstat(path), details)
    except OSError:
        return False


def valid_existing_lock(details):
    return stat.S_ISREG(details.st_mode) and not details.st_size and details.st_nlink == 1


def lock_probe_state(path, details, state):
    if not matches_lock_path(path, details):
        return None
    return state


def probe_open_lock(path, descriptor):
    details = os.fstat(descriptor)
    if not valid_existing_lock(details):
        return None
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return lock_probe_state(path, details, 'held')
    return lock_probe_state(path, details, 'free')


def probe_lock(path):
    """Return 'held' when locked, 'free' when unlocked, or None when absent, replaced or invalid."""
    if path is None:
        return None
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        return probe_open_lock(path, descriptor)
    except OSError:
        return None
    finally:
        os.close(descriptor)


def owner_lock_held(directory):
    """Return whether a live receiver holds OWNER_LOCK_FILE, preserving symlinks, hardlinks and non-empty files."""
    return probe_lock(directory / OWNER_LOCK_FILE) == 'held'


def free_slot(path):
    """Return the slot's descriptor, or None while another receiver holds it."""
    try:
        return acquire_lock(path, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return None


def write_state(path, state):
    text = json.dumps(state) + '\n'
    # A larger file would make read_state refuse the topic; refusing the write keeps the saved state usable.
    if len(text.encode('utf-8')) > STATE_MAX_BYTES:
        raise ValueError('session_state_full')
    descriptor, temporary = tempfile.mkstemp(prefix='.exchange-', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'w', encoding='utf-8') as output:
            output.write(text)
            output.flush()
            os.fsync(output.fileno())
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def write_state_text(path, text):
    descriptor, temporary = tempfile.mkstemp(prefix='.pointer-', dir=path.parent)
    try:
        with os.fdopen(descriptor, 'w', encoding='ascii') as output:
            output.write(text)
        os.replace(temporary, path)
    finally:
        Path(temporary).unlink(missing_ok=True)


def evictable_topic(directory, session_id):
    """Find the oldest idle topic that can be dropped at the topic limit, or None when room remains."""
    states = read_states(directory, session_id)
    if len(states) < MAX_SESSION_TOPICS:
        return None
    idle = sorted((state['deadline'], str(path)) for path, state in states
                  if state['deadline'] <= time.time() and not state['pending'])
    if not idle:
        raise SessionTopicLimit('session_topic_limit')
    return Path(idle[0][1])


def require_idle(state):
    if state is not None and (state['deadline'] > time.time() or state['pending']):
        raise SessionTopicLimit('session_topic_limit')


def topic_directory(directory, session_id, state):
    """Check STATE against this session and create the session directory."""
    validate_state(state)
    if state['session_id'] != session_id:
        raise ExchangeMismatch()
    folder = session_directory(directory, session_id)
    if Path(directory).is_symlink() or folder.is_symlink():
        raise ValueError('Exchange directory must not be a symlink')
    folder.mkdir(parents=True, exist_ok=True, mode=0o700)
    return folder


def saved_state(path):
    try:
        return read_state(path)
    except FileNotFoundError:
        return None


def refuse_live(existing):
    if existing and existing['deadline'] > time.time():
        raise ExchangeAlreadyOpen('session_topic_already_live')
    return existing


def save_opened(path, state, existing):
    """Write STATE, keeping an existing topic's position, deliveries and later deadline."""
    if existing:
        state = {**state, 'cursor': existing['cursor'], 'notified': existing['notified'], 'delivered': existing['delivered'],
                 'pending': existing['pending'], 'deadline': max(state['deadline'], existing['deadline'])}
    write_state(path, state)
    return state


def enter_topic_lock(locks, path):
    """Guard PATH with its topic lock unless it is the legacy exchange.json already guarded by the session lock."""
    if path.name != 'exchange.json':
        locks.enter_context(locked_state(path))


def lock_evictable(locks, directory, session_id):
    evict = evictable_topic(directory, session_id)
    if evict is None:
        return None
    enter_topic_lock(locks, evict)
    require_idle(saved_state(evict))
    return evict


def acquire_topic_slot(locks, directory, session_id, state):
    folder = topic_directory(directory, session_id, state)
    locks.enter_context(locked_state(folder / 'exchange.json'))
    existing_path = owned_state(directory, session_id, state)
    if existing_path is None:
        evict = lock_evictable(locks, directory, session_id)
        path = folder / topic_name(state)
        locks.enter_context(locked_state(path))
        return path, evict, None
    enter_topic_lock(locks, existing_path)
    return existing_path, None, saved_state(existing_path)


def checked_open_existing(existing, cursor):
    if existing is None:
        return None
    refuse_live(existing)
    if cursor is None:
        return existing
    movable(existing)
    return {**existing, 'cursor': cursor, 'notified': cursor, 'delivered': cursor}


def commit_topic_slot(path, state, existing, evict):
    """Write the topic and drop any evicted idle slot; on eviction failure, remove the new file inside the locks."""
    saved = save_opened(path, state, existing)
    if evict is None:
        return saved
    try:
        evict.unlink(missing_ok=True)
    except Exception:
        path.unlink(missing_ok=True)
        raise
    return saved


@contextlib.contextmanager
def locked_reuse_topic(directory, session_id, state):
    """Validate room and lock the topic so callers commit membership before mutating topic files."""
    result = {}
    with contextlib.ExitStack() as locks:
        path, evict, existing = acquire_topic_slot(locks, directory, session_id, state)
        yield result
        result['state'] = commit_topic_slot(path, state, existing, evict)


@contextlib.contextmanager
def locked_open_topic(directory, session_id, state, cursor=None):
    """Validate room/openability and lock the topic so callers commit membership before mutating topic files."""
    result = {}
    with contextlib.ExitStack() as locks:
        path, evict, existing = acquire_topic_slot(locks, directory, session_id, state)
        existing = checked_open_existing(existing, cursor)
        yield result
        result['state'] = commit_topic_slot(path, state, existing, evict)


def reuse_exchange(directory, session_id, state):
    """Open a topic or keep listening on it; rejoining keeps the saved position."""
    with locked_reuse_topic(directory, session_id, state) as result:
        pass
    return result['state']


@contextlib.contextmanager
def locked_close_state(path, target):
    """Refuse unconfirmed work and lock the topic so callers commit membership before the topic file is removed."""
    with locked_state(path):
        require_closed(saved_state(path), target)
        yield
        path.unlink(missing_ok=True)


def close_state(path, target):
    with locked_close_state(path, target):
        pass


def require_closed(state, target):
    if state is None:
        return
    if any(state[field] != target[field] for field in ('channel', 'conversation_id')):
        raise ExchangeMismatch()
    if state['pending']:
        raise ValueError('session_pending_ack_required')


def close_unremembered_topic(path, labels):
    """Close a listening topic the project left, keeping work recorded before this lock was acquired."""
    state = saved_state(path)
    if state is None or state['deadline'] <= time.time() or state['pending'] or labels is None:
        return
    if identity.topic_label(state['channel'], state['conversation_id']) not in labels:
        path.unlink()


def movable(state):
    """A listening topic is not reopened, and moving the position would hide unconfirmed work."""
    if state['deadline'] > time.time():
        raise ExchangeAlreadyOpen('session_topic_already_live')
    if state['pending']:
        raise ValueError('session_pending_ack_required')
    return state


def remember_position(directory, session_id, target, cursor):
    """Keep where a send-only session stood so a later connect cannot miss the reply; opens no reception."""
    if owned_state(directory, session_id, target) is None:
        expired = {**new_state(session_id, {**target, 'cursor': cursor}, 1), 'deadline': time.time()}
        reuse_exchange(directory, session_id, expired)


def cursor_order(cursor):
    return tuple(map(int, cursor.split('-')))


def later_cursor(first, second):
    return max(first, second, key=cursor_order)


def with_pending(state, pending, delivered):
    """The confirmed position moves only when nothing delivered is left, and it never moves back."""
    cursor = later_cursor(state['cursor'], delivered) if not pending else state['cursor']
    return {**state, 'pending': pending, 'delivered': delivered, 'cursor': cursor,
            'notified': later_cursor(state['notified'], delivered)}


def existing_state(path):
    """A topic replaced while a read was in flight has no file left to record into."""
    if not path.exists():
        raise ValueError('session_topic_replaced')
    return read_state(path)


def delivered_read(state, page_cursor, shown_ids):
    """The state after a default read. IDs at or before the delivered position were handled while this read was in flight."""
    fresh = [message_id for message_id in shown_ids if cursor_order(message_id) > cursor_order(state['delivered'])]
    pending = sorted({*state['pending'], *fresh}, key=cursor_order)
    return with_pending(state, pending, later_cursor(state['delivered'], page_cursor))


def confirm_processed(path, message_id):
    """Confirm one delivered message. Others stay pending; confirming one again changes nothing."""
    with locked_state(path):
        state = read_state(path)
        if message_id in state['pending']:
            updated = with_pending(state, [other for other in state['pending'] if other != message_id], state['delivered'])
            write_state(path, updated)
            return updated
        if cursor_order(message_id) > cursor_order(state['delivered']):
            raise ValueError('session_pending_message_mismatch')
        return state


def ack_exchange(directory, session_id, target, message_id):
    validate_cursor(message_id)
    path = owned_state(directory, session_id, target)
    if path is None:
        raise ExchangeMismatch()
    return confirm_processed(path, message_id)


def confirm_answered(directory, session_id, target, reply_to):
    """A reply finishes the one message it answers."""
    path = owned_state(directory, session_id, target)
    state = saved_state(path) if path is not None else None
    if state is not None and reply_to and reply_to in state['pending']:
        confirm_processed(path, reply_to)


def redeliver_unconfirmed(directory, session_id):
    """A session that came back gets one new notice for what it had not confirmed before it stopped."""
    for path in list_states(directory, session_id):
        with locked_state(path):
            state = saved_state(path)
            if state is not None and state['notified'] != state['cursor']:
                write_state(path, {**state, 'notified': state['cursor']})


def mark_notified(path, cursor):
    """Record that CURSOR needs no further notice for this topic; a closed topic has nothing to record."""
    with locked_state(path):
        if path.exists():
            state = read_state(path)
            write_state(path, {**state, 'notified': later_cursor(state['notified'], cursor)})


def preceding_cursor(message_id):
    milliseconds, sequence = cursor_order(message_id)
    if sequence:
        return f'{milliseconds}-{sequence - 1}'
    return f'{max(milliseconds - 1, 0)}-{LARGEST_SEQUENCE if milliseconds else 0}'


async def retained_message(client, target, message_id):
    """Return the retained row with this ID, or None when retention or capacity removed it."""
    rows = (await read_page(client, target, preceding_cursor(message_id), 0, limit=1))['messages']
    return rows[0] if rows and rows[0].get('id') == message_id else None


async def reply_target(client, target, message):
    """Return the retained message this one answers, or None for a new or evicted target."""
    reply_to = message.get('reply_to')
    return await retained_message(client, target, reply_to) if reply_to else None


async def addressed_to(client, target, message, reader):
    """Resolve the reply target before applying the shared recipient and author rule."""
    answered = await reply_target(client, target, message)
    return message_for_session(message, answered, reader)


def message_for_session(message, answered, reader):
    """An explicit recipient wins; otherwise replies follow the target's session or installed name."""
    if message.get('to') is not None:
        return message['to'] in (reader['session_id'], reader['name'])
    return (answered is None or answered.get('session_id') == reader['session_id']
            or (reader['name'] is not None and answered.get('sender') == reader['name']))


class AwaitingRead:
    """Group arrivals per topic until the first read, with a deadline for interrupted turns."""

    def __init__(self):
        self.positions = {}

    def record(self, notices):
        deadline = time.monotonic() + NOTICE_WINDOW_SECONDS
        for item in notices:
            self.positions[item['path']] = (cursor_order(item['through']), deadline)

    def waiting(self, path, state):
        if path not in self.positions:
            return False
        position, deadline = self.positions[path]
        unread = cursor_order(state['delivered']) < position <= cursor_order(state['notified'])
        if unread and time.monotonic() < deadline:
            return True
        del self.positions[path]
        return False


async def next_notice(client, path, reader, duration):
    """Long-poll one topic. Peer work is returned unrecorded so a failed notice stays due; a quiet page is recorded."""
    state = saved_state(path)
    if state is None:
        return None
    outstanding = reader.get('awaiting_read')
    if outstanding and outstanding.waiting(path, state):
        await asyncio.sleep(min(duration, SLOT_RETRY_SECONDS))
        return None
    page = await read_page(client, state, state['notified'], duration)
    current = saved_state(path)
    if current is None:
        return None
    for message in page['messages']:
        validate_cursor(message['id'])
        unseen = cursor_order(message['id']) > cursor_order(current['notified'])
        if unseen and first_peer([message], reader['session_id']) and await addressed_to(client, state, message, reader):
            return {'path': path, 'channel': state['channel'], 'conversation_id': state['conversation_id'], 'through': page['cursor']}
    mark_notified(path, page['cursor'])
    return None


async def watch_topics(client, paths, reader, duration=WATCH_POLL):
    """Wait on every open topic at once so a quiet topic never delays another; return all topics now due.
    Reads stop starting at the deadline; the answers of reads in flight may arrive up to ANSWER_GRACE_SECONDS later,
    so an idle cycle ends with the service's answers rather than cancelled requests."""
    deadline = time.monotonic() + duration
    answers_due = deadline + ANSWER_GRACE_SECONDS
    tasks = {asyncio.create_task(watch_topic(client, path, reader, deadline)) for path in paths}
    all_tasks = set(tasks)
    try:
        while tasks:
            remaining = max(0, answers_due - time.monotonic()) if duration else None
            done, tasks = await asyncio.wait(tasks, timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
            notices = [notice for notice in [task.result() for task in done] if notice]
            if notices or not done:
                return notices
        return []
    finally:
        for task in all_tasks:
            task.cancel()
        await asyncio.gather(*all_tasks, return_exceptions=True)


async def watch_topic(client, path, reader, deadline):
    remaining = max(0, deadline - time.monotonic())
    notice = None
    while path.exists() and notice is None and remaining >= 0:
        notice = await next_notice(client, path, reader, math.ceil(remaining))
        await asyncio.sleep(0)
        remaining = deadline - time.monotonic()
    return notice
