"""Shared identifier formats, asserted session routing identifiers and display senders.

The service and the client installer both use these formats, so each rule is written once here; callers keep their
own error messages, which belong to their interfaces."""
import argparse
import re

DEFAULT_CHANNEL = 'general'
DEFAULT_CONVERSATION = 'main'
MAX_IDENTIFIER_LENGTH = 128
MAX_MEMBER_LABEL_BYTES = 256
MAX_SESSION_ID_LENGTH = 256
IDENTIFIER_PATTERN = rf'[A-Za-z0-9_-]{{1,{MAX_IDENTIFIER_LENGTH}}}'
CURSOR_PATTERN = '[0-9]{1,20}-[0-9]{1,20}'
SESSION_ID_PATTERN = rf'[A-Za-z0-9._:-]{{1,{MAX_SESSION_ID_LENGTH}}}'
CURSOR_PART_MAX = 2**64 - 1
MAX_SESSION_TOPICS = 16


def topic_label(channel, conversation_id):
    if not is_identifier(channel) or not is_identifier(conversation_id):
        raise ValueError('Invalid topic label')
    return channel + '/' + conversation_id


def is_topic_label(value):
    return isinstance(value, str) and len(value.split('/')) == 2 and all(is_identifier(part) for part in value.split('/'))


def validate_topics(topics):
    if not isinstance(topics, list) or len(topics) > MAX_SESSION_TOPICS or not all(is_topic_label(topic) for topic in topics):
        raise ValueError('topics must be a list of at most ' + str(MAX_SESSION_TOPICS) + ' channel/conversation_id labels')


def is_identifier(value):
    """A channel or conversation name."""
    return isinstance(value, str) and re.fullmatch(IDENTIFIER_PATTERN, value) is not None


def is_cursor_form(value):
    """A stream ID written as milliseconds-sequence."""
    return isinstance(value, str) and re.fullmatch(CURSOR_PATTERN, value) is not None


def within_cursor_range(value):
    """Both parts of a stream ID written in cursor form fit an unsigned 64-bit number."""
    return all(int(part) <= CURSOR_PART_MAX for part in value.split('-'))


def is_session_id(value):
    return isinstance(value, str) and re.fullmatch(SESSION_ID_PATTERN, value) is not None


def validate_session_id(session_id):
    if not is_session_id(session_id):
        raise ValueError(f'session_id must use 1..{MAX_SESSION_ID_LENGTH} ASCII letters, digits, . _ : or -')


def installation_name(value):
    """A display name given on the command line of the installer or of a channel command."""
    try:
        validate_member_label(value, 'name')
    except ValueError:
        raise argparse.ArgumentTypeError(f'name must be nonblank and <={MAX_MEMBER_LABEL_BYTES} UTF-8 bytes') from None
    return value


def validate_sender(sender):
    validate_member_label(sender, 'sender')


def validate_member_label(value, field):
    if not isinstance(value, str) or not value.strip() or len(value.encode('utf-8')) > MAX_MEMBER_LABEL_BYTES:
        raise ValueError(f'{field} must be nonempty and <={MAX_MEMBER_LABEL_BYTES} UTF-8 bytes')
