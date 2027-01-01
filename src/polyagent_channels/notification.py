"""Select recipients for reads and coalesce wakes across the watched topics."""
import asyncio
import math
import time

from polyagent_channels import exchange

WATCH_POLL = 30
NOTICE_WINDOW_SECONDS = 30
# The cycle's bound counts from its start, the service's wait from the arrival of each read, which can come many
# seconds late when many receivers start together. So this allowance is not the answer's travel time but the point
# at which a service that does not answer is given up: a cycle ends at most 60 s after its start, below the presence
# lease of a waiting receiver (cli.LIVE_LEASE_SECONDS, 90) and the request timeout of cli.exchange_client (70).
ANSWER_GRACE_SECONDS = 30
LARGEST_SEQUENCE = 2**64 - 1


def preceding_cursor(message_id):
    milliseconds, sequence = exchange.cursor_order(message_id)
    if sequence:
        return f'{milliseconds}-{sequence - 1}'
    return f'{max(milliseconds - 1, 0)}-{LARGEST_SEQUENCE if milliseconds else 0}'


async def retained_message(client, target, message_id):
    """Return the retained row with this ID, or None when retention or capacity removed it."""
    rows = (await exchange.read_page(client, target, preceding_cursor(message_id), 0, limit=1))['messages']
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
            self.positions[item['path']] = (exchange.cursor_order(item['through']), deadline)

    def waiting(self, path, state):
        if path not in self.positions:
            return False
        position, deadline = self.positions[path]
        unread = exchange.cursor_order(state['delivered']) < position <= exchange.cursor_order(state['notified'])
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
    for message in page['messages']:
        exchange.validate_cursor(message['id'])
        unseen = exchange.cursor_order(message['id']) > exchange.cursor_order(current['notified'])
        if unseen and exchange.first_peer([message], reader['session_id']) and await addressed_to(client, state, message, reader):
            return {'path': path, 'channel': state['channel'], 'conversation_id': state['conversation_id'], 'through': page['cursor']}
    exchange.mark_notified(path, page['cursor'])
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
