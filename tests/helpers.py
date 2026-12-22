"""Shared helpers for exchange and membership tests."""
from polyagent_channels import exchange, membership


def open_exchange(directory, session_id, state):
    with exchange.locked_open_topic(directory, session_id, state) as result:
        pass
    return result['state']


def remember_topic(root, project, client, label):
    with membership.locked(root, project):
        membership.save_added(root, project, client, label)


def record_delivery(path, page_cursor, shown_ids):
    """Save a default read's delivery under the state lock, as a receive does."""
    with exchange.locked_state(path):
        updated = exchange.delivered_read(exchange.existing_state(path), page_cursor, shown_ids)
        exchange.write_state(path, updated)
    return updated
