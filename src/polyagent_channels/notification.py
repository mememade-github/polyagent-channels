"""Select recipients for reads and coalesce wakes across the watched topics."""
import asyncio
import math
import time

from polyagent_channels import exchange
from polyagent_channels.exchange import cursor_order
from polyagent_channels.identity import CURSOR_PART_MAX

WATCH_POLL = 30
NOTICE_WINDOW_SECONDS = 30
# The service starts its wait when each read arrives. Allow late arrivals at startup,
# keeping the whole cycle below both the live lease and the HTTP request timeout.
ANSWER_GRACE_SECONDS = 30


def preceding_cursor(message_id):
    milliseconds, sequence = cursor_order(message_id)
    if sequence:
        return f'{milliseconds}-{sequence - 1}'
    if milliseconds:
        return f'{milliseconds - 1}-{CURSOR_PART_MAX}'
    return '0-0'


async def retained_message(client, target, message_id):
    """Return the retained row with this ID, or None when retention or capacity removed it."""
    rows = (await exchange.read_page(client, target, preceding_cursor(message_id), 0, limit=1))['messages']
    if rows and rows[0].get('id') == message_id:
        return rows[0]
    return None


async def reply_target(client, target, message):
    """Return the retained message this one answers, or None for a new or evicted target."""
    reply_to = message.get('reply_to')
    if reply_to:
        return await retained_message(client, target, reply_to)
    return None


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
    state = exchange.saved_state(path)
    if state is None:
        return None
    outstanding = reader.get('awaiting_read')
    if outstanding and outstanding.waiting(path, state):
        await asyncio.sleep(min(duration, exchange.SLOT_RETRY_SECONDS))
        return None
    page = await exchange.read_page(client, state, state['notified'], duration)
    current = exchange.saved_state(path)
    if current is None:
        return None
    peers = unseen_peers(page['messages'], current['notified'], reader['session_id'])
    if await has_recipient(client, state, peers, reader):
        return {'path': path, 'channel': state['channel'], 'conversation_id': state['conversation_id'], 'through': page['cursor']}
    exchange.mark_notified(path, page['cursor'])
    return None


def unseen_peers(messages, notified, session_id):
    through = cursor_order(notified)
    return (message for message in messages
            if exchange.first_peer([message], session_id) and cursor_order(message['id']) > through)


async def has_recipient(client, state, peers, reader):
    """Stop at the first match so later replies need no lookup."""
    addressed = (message for message in peers if await addressed_to(client, state, message, reader))
    return await anext(addressed, None) is not None


async def watch_topics(client, paths, reader, duration=WATCH_POLL):
    """Wait on every open topic at once so a quiet topic never delays another; return all topics now due.
    Reads stop starting at the deadline; the answers of reads in flight may arrive up to ANSWER_GRACE_SECONDS later,
    so an idle cycle ends with the service's answers rather than cancelled requests."""
    deadline = time.monotonic() + duration
    answers_due = None
    if duration:
        answers_due = deadline + ANSWER_GRACE_SECONDS
    tasks = {asyncio.create_task(watch_topic(client, path, reader, deadline)) for path in paths}
    try:
        return await first_notices(tasks, answers_due)
    finally:
        await stop_watches(tasks)


async def first_notices(tasks, answers_due):
    notices = []
    timed_out = False
    while tasks and not notices and not timed_out:
        done, tasks = await asyncio.wait(tasks, timeout=answer_timeout(answers_due),
                                         return_when=asyncio.FIRST_COMPLETED)
        notices = [notice for task in done if (notice := task.result())]
        timed_out = not done
    return notices


def answer_timeout(answers_due):
    if answers_due is None:
        return None
    return max(0, answers_due - time.monotonic())


async def stop_watches(tasks):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


async def watch_topic(client, path, reader, deadline):
    remaining = max(0, deadline - time.monotonic())
    notice = None
    while path.exists() and notice is None and remaining >= 0:
        notice = await next_notice(client, path, reader, math.ceil(remaining))
        await asyncio.sleep(0)
        remaining = deadline - time.monotonic()
    return notice
