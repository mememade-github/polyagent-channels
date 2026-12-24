"""Topics remembered by each installed project and client, independently of session state."""
import contextlib
import json

from polyagent_channels import exchange, identity
from polyagent_channels.client_config import SESSION_VARIABLES
from polyagent_channels.setup import atomic_write


DEFAULT_TOPIC = identity.topic_label(identity.DEFAULT_CHANNEL, identity.DEFAULT_CONVERSATION)


@contextlib.contextmanager
def locked(root, project):
    """Hold joined-topics.lock when PROJECT is installed; always acquire before any session/topic lock."""
    if project is None:
        yield
        return
    with exchange.locked_state(root / 'joined-topics.json'):
        yield


def read_memberships(root):
    path = root / 'joined-topics.json'
    if not path.exists():
        return {}
    try:
        document = json.loads(path.read_text(encoding='utf-8'))
        validate_memberships(document)
        return document
    except (OSError, ValueError, TypeError, RecursionError):
        raise ValueError('session_membership_invalid') from None


def validate_memberships(document):
    if not isinstance(document, dict):
        raise ValueError('Invalid joined topics')
    for project, clients in document.items():
        validate_project(project, clients)
        validate_clients(clients)


def validate_project(project, clients):
    if not project or not isinstance(clients, dict):
        raise ValueError('Invalid joined project')


def validate_clients(clients):
    for client, labels in clients.items():
        validate_client(client)
        identity.validate_topics(labels)


def validate_client(client):
    if client not in SESSION_VARIABLES:
        raise ValueError('Invalid joined client')


def topics(root, project, client):
    if project is None:
        return None
    return project_topics(read_memberships(root), project, client)


def project_topics(document, project, client):
    clients = document.get(str(project), {})
    return clients.get(client, [DEFAULT_TOPIC])[:]


def restore_memberships(root, snapshot):
    path = root / 'joined-topics.json'
    if snapshot is None:
        path.unlink(missing_ok=True)
        return
    atomic_write(path, snapshot, mode=0o600)


def require_room(root, project, client, label):
    """Fail before opening a topic when the project/client already remembers the limit."""
    if project is not None:
        added_topic(project_topics(read_memberships(root), project, client), label)


def save_added(root, project, client, label):
    """Persist LABEL while the caller holds membership.locked(root, project); return (saved, previous_bytes)."""
    if project is None:
        return False, None
    document = read_memberships(root)
    labels = project_topics(document, project, client)
    document.setdefault(str(project), {})[client] = added_topic(labels, label)
    return replace_memberships(root, document)


def save_forgotten(root, project, client, label):
    """Persist the topics without LABEL while the caller holds membership.locked(root, project); return
    (saved, previous_bytes)."""
    if project is None:
        return False, None
    document = read_memberships(root)
    labels = project_topics(document, project, client)
    document.setdefault(str(project), {})[client] = [topic for topic in labels if topic != label]
    return replace_memberships(root, document)


def replace_memberships(root, document):
    snapshot = read_snapshot(root / 'joined-topics.json')
    save_topics(root, document)
    return True, snapshot


def read_snapshot(path):
    if not path.exists():
        return None
    return path.read_bytes()


def added_topic(labels, label):
    if label in labels:
        return labels
    if len(labels) >= identity.MAX_SESSION_TOPICS:
        raise ValueError('session_topic_limit')
    return [*labels, label]


def forget(root, project, client, label):
    with locked(root, project):
        save_forgotten(root, project, client, label)


def save_topics(root, document):
    validate_memberships(document)
    atomic_write(root / 'joined-topics.json', (json.dumps(document, indent=2) + '\n').encode(), mode=0o600)
