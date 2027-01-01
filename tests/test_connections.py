"""Connection observations use isolated fake storage, never a running service."""
import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from redis.exceptions import RedisError

from polyagent_channels import persistence


@pytest.fixture
def session_storage(storage):
    storage.time.return_value = (1700, 123000)
    transaction = MagicMock()
    transaction.__aenter__.return_value = transaction
    transaction.execute = AsyncMock()
    storage.pipeline = MagicMock(return_value=transaction)
    return storage, transaction


def stored_session(session_id='synthetic-session', **updates):
    return {'session_id': session_id, 'state': 'waiting', 'ttl_seconds': '90',
            'last_seen_ms': '1700123', 'expires_at_ms': '1790123', **updates}


@pytest.mark.parametrize('rows,expected', [([], '0-0'), ([('1700000-4', {'text': 'old'})], '1700000-4')])
def test_cursor_reports_stream_end_and_server_time_without_mutation(storage, rows, expected):
    storage.xrevrange.return_value = rows
    storage.time.return_value = (1700, 123000)
    result = asyncio.run(persistence.channel_cursor(storage, 'general'))
    assert (result, [call[0] for call in storage.mock_calls]) == (
        {'cursor': expected, 'time_ms': 1700123}, ['xrevrange', 'time'])


def test_lease_stores_atomic_expiring_observation_and_preserves_omitted_labels(session_storage):
    storage, transaction = session_storage
    transaction.execute.return_value = [1, True, stored_session(client='codex', name='Synthetic peer'), 90000, (1700, 123000)]
    record = asyncio.run(persistence.lease_session(storage, 'synthetic-session', 'waiting', 90))
    mapping = transaction.hset.call_args.kwargs['mapping']
    assert (record, storage.pipeline.call_args.kwargs, mapping, transaction.expire.call_args.args) == (
        {'session_id': 'synthetic-session', 'client': 'codex', 'name': 'Synthetic peer', 'state': 'waiting',
         'topics': None, 'ttl_seconds': 90, 'last_seen_ms': 1700123, 'expires_at_ms': 1790123},
        {'transaction': True},
        {'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90},
        ('channels:session:synthetic-session', 90))


def test_lease_accepts_client_and_name_labels(session_storage):
    storage, transaction = session_storage
    transaction.execute.return_value = [1, True, stored_session(client='cli', name='peer'), 600000, (1700, 123000)]
    asyncio.run(persistence.lease_session(storage, 'synthetic-session', 'connected', 600, client='cli', name='peer'))
    assert transaction.hset.call_args.kwargs['mapping'] == {
        'session_id': 'synthetic-session', 'client': 'cli', 'name': 'peer', 'state': 'connected',
        'ttl_seconds': 600}


@pytest.mark.parametrize('topics', [[], ['general/main'], [f'room-{number}/main' for number in range(16)]])
def test_sessions_accept_store_and_return_topics(client, headers, session_storage, topics):
    storage, transaction = session_storage
    transaction.execute.return_value = [1, True, stored_session(topics=json.dumps(topics)), 90000, (1700, 123000)]
    response = client.post('/sessions', headers=headers, json={
        'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90, 'topics': topics})
    assert (response.status_code, response.json()['topics'], transaction.hset.call_args.kwargs['mapping']['topics']) == (
        200, topics, json.dumps(topics))


def test_omitted_topics_preserve_the_stored_list(session_storage):
    storage, transaction = session_storage
    transaction.execute.return_value = [1, True, stored_session(topics='["general/main"]'), 90000, (1700, 123000)]
    record = asyncio.run(persistence.lease_session(storage, 'synthetic-session', 'waiting', 90))
    assert (record['topics'], 'topics' in transaction.hset.call_args.kwargs['mapping']) == (['general/main'], False)


@pytest.mark.parametrize('topics', ['general/main', {}, [1], ['general'], ['a/b/c'], ['x/main'] * 17])
def test_sessions_reject_malformed_or_excess_topics(client, headers, session_storage, topics):
    storage, _ = session_storage
    response = client.post('/sessions', headers=headers, json={
        'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90, 'topics': topics})
    assert (response.status_code, storage.pipeline.call_count) == (400, 0)


def test_lease_timestamps_follow_delayed_redis_commit(session_storage):
    storage, transaction = session_storage
    storage.time.return_value = (100, 0)
    transaction.execute.return_value = [1, True, stored_session(ttl_seconds='60'), 60000, (161, 0)]
    record = asyncio.run(persistence.lease_session(storage, 'synthetic-session', 'waiting', 60))
    assert (record['last_seen_ms'], record['expires_at_ms'], storage.time.await_count) == (161000, 221000, 0)


@pytest.mark.parametrize('updates', [
    {'session_id': '../bad'}, {'state': 'online'}, {'state': []}, {'ttl_seconds': True},
    {'ttl_seconds': 0}, {'ttl_seconds': 601}, {'ttl_seconds': 1.5}, {'ttl_seconds': '90'},
    {'client': ''}, {'client': 'x' * 65}, {'client': 1}, {'name': ' '}, {'name': '🙂' * 65}, {'state': 'away'},
])
def test_invalid_lease_is_rejected_before_storage(storage, updates):
    arguments = {'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90, **updates}
    with pytest.raises(ValueError):
        asyncio.run(persistence.lease_session(storage, **arguments))
    assert storage.mock_calls == []


def test_list_sessions_excludes_expired_closed_and_expired_during_scan(session_storage, monkeypatch):
    storage, transaction = session_storage
    async def keys(**options):
        for key in ('live', 'expired', 'closed', 'gone', 'live'):
            yield 'channels:session:' + key

    monkeypatch.setattr(storage, 'scan_iter', keys)
    transaction.execute.return_value = [
        stored_session('live'), 90000,
        stored_session('expired'), 0,
        stored_session('closed', state='closed'), 90000,
        {}, -2, stored_session('live'), 90000, (1700, 123000)]
    result = asyncio.run(persistence.list_sessions(storage))
    assert result == {'sessions': [{'session_id': 'live', 'client': None, 'name': None, 'state': 'waiting',
                                   'topics': None, 'ttl_seconds': 90, 'last_seen_ms': 1700123, 'expires_at_ms': 1790123}]}


def test_list_sessions_sorts_by_session_id(session_storage, monkeypatch):
    storage, transaction = session_storage
    async def keys(**options):
        for key in ('zulu', 'alpha', 'mike'):
            yield 'channels:session:' + key

    monkeypatch.setattr(storage, 'scan_iter', keys)
    transaction.execute.return_value = [
        stored_session('zulu'), 90000, stored_session('alpha'), 90000,
        stored_session('mike'), 90000, (1700, 123000)]
    result = asyncio.run(persistence.list_sessions(storage))
    assert [record['session_id'] for record in result['sessions']] == ['alpha', 'mike', 'zulu']


REMEMBERED_MS = persistence.REMEMBERED_SESSION_SECONDS * 1000


def listed_sessions(session_storage, monkeypatch, leases, remembered):
    """Serve lease rows under channels:session:* and remembered rows under channels:remembered:*; the transaction
    answers each queued command for the key it names."""
    storage, transaction = session_storage
    stored = {**{'channels:session:' + row['session_id']: (row, remaining) for row, remaining in leases},
              **{'channels:remembered:' + row['session_id']: (row, remaining) for row, remaining in remembered}}
    queued = []

    async def scan(match, count):
        for key in [key for key in stored if key.startswith(match[:-1])]:
            yield key

    monkeypatch.setattr(storage, 'scan_iter', scan)
    transaction.hgetall.side_effect = lambda key: queued.append(stored[key][0])
    transaction.pttl.side_effect = lambda key: queued.append(stored[key][1])
    transaction.execute.side_effect = lambda: [*queued, (1700, 123000)]
    return asyncio.run(persistence.list_sessions(storage))['sessions']


def remembered_row(session_id, age_ms, **updates):
    """A remembered record last announced age_ms before the listing."""
    return stored_session(session_id, name='peer', topics='["general/main"]', **updates), REMEMBERED_MS - age_ms


@pytest.mark.parametrize('state', ['waiting', 'active'])
def test_session_that_lapsed_while_listening_is_listed_as_away(session_storage, monkeypatch, state):
    sessions = listed_sessions(session_storage, monkeypatch, [], [remembered_row('lapsed', 5000, state=state)])
    assert sessions == [{'session_id': 'lapsed', 'client': None, 'name': 'peer', 'state': 'away', 'topics': ['general/main'],
                         'ttl_seconds': 604800, 'last_seen_ms': 1695123, 'expires_at_ms': 1700123 + REMEMBERED_MS - 5000}]


@pytest.mark.parametrize('leases, remembered, expected', [
    ([], [(stored_session('unnamed'), REMEMBERED_MS - 5000)], []),
    ([], [remembered_row('lapsed', 5000, state='connected')], []),
    ([], [remembered_row('lapsed', 5000, state='closed')], []),
    ([(stored_session('live', name='peer'), 90000)], [remembered_row('lapsed', 5000)], [('live', 'waiting')]),
    ([(stored_session('live', name='peer', state='connected'), 90000)], [remembered_row('lapsed', 5000)], [('live', 'connected')]),
    ([], [remembered_row('older', 9000), remembered_row('newer', 5000, state='closed')], []),
    ([], [remembered_row('older', 9000), remembered_row('newer', 5000, state='connected')], []),
    ([], [remembered_row('older', 9000), remembered_row('newer', 5000)], [('newer', 'away')]),
    ([(stored_session('lapsed', name='peer'), 90000)], [remembered_row('lapsed', 5000)], [('lapsed', 'waiting')]),
], ids=['unnamed', 'last-connected', 'last-closed', 'live-name', 'connected-name', 'later-closed', 'later-connected',
        'later-waiting', 'own-lease'])
def test_away_listing_excludes_sessions_superseded_or_not_listening(session_storage, monkeypatch, leases, remembered, expected):
    """A lapsed session under another name stays away beside each excluded case."""
    control = remembered_row('control', 7000)
    control[0]['name'] = 'other'
    sessions = listed_sessions(session_storage, monkeypatch, leases, [*remembered, control])
    assert [(session['session_id'], session['state']) for session in sessions] == sorted([*expected, ('control', 'away')])


def test_lease_remembers_the_session_in_the_same_transaction(session_storage):
    storage, transaction = session_storage
    transaction.execute.return_value = [1, True, 1, True, stored_session(), 90000, (1700, 123000)]
    asyncio.run(persistence.lease_session(storage, 'synthetic-session', 'waiting', 90, name='peer'))
    record = {'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90, 'name': 'peer'}
    assert (storage.pipeline.call_args.kwargs, [call.args for call in transaction.expire.call_args_list],
            [call.kwargs['mapping'] for call in transaction.hset.call_args_list],
            [(call.args, call.kwargs) for call in transaction.copy.call_args_list]) == (
        {'transaction': True}, [('channels:remembered:synthetic-session', 604800), ('channels:session:synthetic-session', 90)],
        [record], [(('channels:remembered:synthetic-session', 'channels:session:synthetic-session'), {'replace': True})])


@pytest.mark.parametrize('method,path', [('GET', '/channels/general/cursor'), ('GET', '/sessions'), ('POST', '/sessions')])
def test_connection_endpoints_require_shared_key(client, method, path):
    assert client.request(method, path).status_code == 401


def test_cursor_http_returns_latest_position(client, headers, storage):
    storage.xrevrange.return_value = [('1700000-4', {})]
    storage.time.return_value = (1700, 123000)
    assert client.get('/channels/general/cursor', headers=headers).json() == {'cursor': '1700000-4', 'time_ms': 1700123}


def test_sessions_http_creates_observation(client, headers, session_storage):
    _, transaction = session_storage
    transaction.execute.return_value = [1, True, stored_session(), 90000, (1700, 123000)]
    response = client.post('/sessions', headers=headers, json={
        'session_id': 'synthetic-session', 'state': 'waiting', 'ttl_seconds': 90})
    assert (response.status_code, response.json()['expires_at_ms']) == (200, 1790123)


@pytest.mark.parametrize('payload', [None, [], {}, {'session_id': 's', 'state': 'waiting', 'ttl_seconds': 90, 'key': 'bad'}])
def test_sessions_http_rejects_invalid_schema(client, headers, payload):
    assert client.post('/sessions', headers=headers, json=payload).status_code == 400


@pytest.mark.parametrize('path', ['/channels/general/cursor', '/sessions'])
def test_connection_storage_errors_are_masked(client, headers, session_storage, monkeypatch, path):
    storage, transaction = session_storage
    async def keys(**options):
        yield 'channels:session:synthetic-session'

    monkeypatch.setattr(storage, 'scan_iter', keys)
    storage.xrevrange.side_effect = transaction.execute.side_effect = RedisError('private Redis details')
    response = client.get(path, headers=headers)
    assert (response.status_code, response.json()) == (503, {'error': 'Redis unavailable'})


def test_reference_help_is_public(client, server_module):
    response = client.get('/help/reference')
    assert (response.status_code, response.text) == (200, server_module.HELP)
