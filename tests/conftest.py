import os
from unittest.mock import AsyncMock

import pytest
from starlette.testclient import TestClient

from polyagent_channels import cli, persistence, server
from polyagent_channels.auth import CredentialAuth

# The service container exports settings for the live deployment, including the path of its shared key, and client
# sessions export their own IDs. Tests that need one set it themselves; REDIS_TEST_URL is the opt-in exception.
AMBIENT_VARIABLES = ('REDIS_URL', 'CLAUDE_PID', 'AGY_PID', 'CLAUDE_PROJECT_DIR', 'CLAUDE_CODE_SESSION_ID', 'CODEX_THREAD_ID',
                     'ANTIGRAVITY_CONVERSATION_ID', 'ANTIGRAVITY_AGENTAPI_EXE')


@pytest.fixture(autouse=True)
def isolated_environment(monkeypatch, tmp_path_factory):
    for name in [name for name in os.environ if name.startswith('CHANNEL_') or name in AMBIENT_VARIABLES]:
        monkeypatch.delenv(name)
    # The default client root is otherwise the real installation under HOME, which installers lock while they run.
    monkeypatch.setenv('CHANNEL_ROOT', str(tmp_path_factory.mktemp('client-root')))


@pytest.fixture
def storage():
    connection = AsyncMock()
    connection.eval.return_value = ['ok', '1-0']
    connection.xread.return_value = []
    connection.xrange.return_value = [('0-1', {'conversation_id': 'main'})]
    return connection


@pytest.fixture
def store(storage):
    # Synthetic stream IDs have no wall-clock expiration.
    return persistence.Storage(storage, 0, persistence.DEFAULT_MAX_STORAGE_BYTES)


@pytest.fixture
def history(store):
    return persistence.MessageHistory(store)


@pytest.fixture
def server_module(monkeypatch, tmp_path):
    artifact = tmp_path / 'harness.pyz'
    artifact.write_bytes(b'synthetic-built-artifact')
    monkeypatch.setenv('CHANNEL_HARNESS_FILE', str(artifact))
    monkeypatch.setenv('CHANNEL_KEY_FILE', str(tmp_path / '.env/channel.key'))
    return server


@pytest.fixture
def inner(server_module, store):
    return server_module.service(store)


@pytest.fixture
def client(inner, server_module):
    with TestClient(CredentialAuth(inner, 'synthetic-admin-key', server_module.MAX_BODY)) as client:
        yield client


@pytest.fixture
def headers():
    return {'Authorization': 'Bearer synthetic-admin-key'}


@pytest.fixture
def live_receiver_parent(monkeypatch):
    # Direct container executions (e.g. docker exec) have PPID 0; tests exercising a live receiver need a live owner.
    monkeypatch.setattr(cli.os, 'getppid', os.getpid)
