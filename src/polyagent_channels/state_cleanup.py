"""Generated state inspection, diagnostic ownership validation, idle lock cleanup and discard commands."""
from contextlib import contextmanager
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shlex
import stat

from polyagent_channels import exchange
from polyagent_channels.codex_config import SetupError
from polyagent_channels.identity import is_session_id
from polyagent_channels.native_settings import settings_document

LEGACY_LOCK_FILES = {'root': ('.install.lock', '.lifecycle.lock'),
                     'project': ('.claude/settings.local.json.channels.lock', '.codex/hooks.json.channels.lock')}
DIAGNOSTIC_REQUIRED_FIELDS = frozenset({'timestamp', 'state', 'session_id'})
DIAGNOSTIC_OPTIONAL_FIELDS = frozenset({'callback_id', 'owner_pid', 'outage'})
DIAGNOSTIC_STATES = frozenset({'absent', 'expired', 'starting', 'wait', 'waiting', 'callback_observed', 'peer',
                               'error', 'config_error', 'notify_failed', 'notified'})
OUTAGE_FIELDS = frozenset({'since', 'told', 'cause'})


def digest(content):
    return hashlib.sha256(content).hexdigest()


def remove_if_empty_command(path):
    quoted = shlex.quote(str(path))
    return f"if [ -d {quoted} ]; then case $(ls -A -- {quoted}) in '') rmdir -- {quoted};; esac; fi"


def remaining_paths(root):
    """List what stays without traversing unknown directories such as a manual virtual environment."""
    if not root.is_dir():
        return []
    paths = [*root.iterdir()]
    env = root / '.env'
    if env.is_dir() and not env.is_symlink():
        paths.extend(env.iterdir())
    return sorted({str(path) for path in paths})


def remove_legacy_lock_files(base, kind):
    """Earlier releases left empty lock files; they coordinate nothing with directory locks."""
    for name in LEGACY_LOCK_FILES[kind]:
        path = base / name
        if not path.is_symlink() and path.is_file() and not path.stat().st_size:
            path.unlink()


def prune_empty_directories(root):
    for directory in (root / 'state/clients', root / 'state', root / 'bin', root / '.env', root):
        if directory.is_dir() and not directory.is_symlink() and not any(directory.iterdir()):
            directory.rmdir()


def session_directories(root):
    directory = root / 'state'
    if directory.is_symlink() or not directory.is_dir():
        return []
    return [session for session in directory.iterdir()
            if not session.is_symlink() and session.is_dir() and re.fullmatch(r'[a-f0-9]{64}', session.name)]


def generated_topic_paths(session):
    return [session / 'exchange.json', *sorted(session.glob('topic-*.json'))]


def refuse_busy_session_locks(root):
    """A held receiver lock only means an open session is listening, and that receiver stops by itself."""
    for session in session_directories(root):
        for lock in [session / 'exchange.lock', session / 'connection-probe.lock', *session.glob('topic-*.lock')]:
            if lock.is_symlink() or not lock.is_file():
                continue
            descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise SetupError('Session lock in use; stop hooks before uninstall') from None
            finally:
                os.close(descriptor)


def unconfirmed_work(root):
    """List delivered messages no session has confirmed; removal keeps this record and never confirms it."""
    work = []
    for session in session_directories(root):
        for path in generated_topic_paths(session):
            try:
                state = exchange.read_state(path)
            except (OSError, ValueError, TypeError, KeyError):
                continue
            if state['pending']:
                work.append({'session_id': state['session_id'], 'channel': state['channel'], 'conversation_id': state['conversation_id'],
                             'message_ids': state['pending'], 'state_path': str(path)})
    return work


def is_empty_regular_stats(details):
    return stat.S_ISREG(details.st_mode) and not details.st_size and details.st_nlink == 1


def is_empty_regular_file(path):
    if path.is_symlink() or not path.is_file():
        return False
    return is_empty_regular_stats(path.stat())


def is_generated_lock(path):
    """The product's locks are empty files with these exact names; any other file is left alone."""
    return is_empty_regular_file(path) and is_generated_lock_name(path.name)


def unlink_idle_lock(lock):
    """Unlink LOCK only if nobody holds it; every holder re-checks its inode, so exclusion stays intact."""
    if not is_empty_regular_file(lock):
        return False
    descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        lock.unlink()
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(descriptor)


def is_generated_lock_name(name):
    if name in ('exchange.lock', 'receiver.lock', exchange.OWNER_LOCK_FILE, 'connection-probe.lock'):
        return True
    return bool(re.fullmatch(r'topic-[a-f0-9]{64}\.lock', name))


def is_generated_session_file(path):
    """Recognize session files by their expected names, paths and contents."""
    if path.is_symlink() or not path.is_file():
        return False
    if path.name == 'last-hook.json':
        return valid_diagnostic(path)
    if path.name == 'connection-probe.json':
        return valid_connection_probe(path)
    if path.suffix == '.lock':
        return is_generated_lock(path)
    try:
        return path in generated_topic_paths(path.parent) and bool(exchange.read_state(path))
    except (OSError, ValueError, TypeError, KeyError):
        return False


def discard_command(root, unconfirmed):
    """Name exact verified files, and only directories they empty, so dropping the record stays an explicit, narrow choice."""
    if not unconfirmed:
        return None
    sessions = sorted({Path(item['state_path']).parent for item in unconfirmed})
    files = [path for session in sessions for path in sorted(session.iterdir()) if is_generated_session_file(path)]
    emptied = [session for session in sessions if all(path in files for path in session.iterdir())]
    state = root / 'state'
    if all(path in emptied for path in state.iterdir()):
        emptied.append(state)
    return shlex.join(['rm', '--', *map(str, files)]) + discard_cleanup(root, state, emptied)


def discard_cleanup(root, state, emptied):
    if not emptied:
        return ''
    cleanup = ' && ' + shlex.join(['rmdir', '--', *map(str, emptied)])
    if state not in emptied:
        return cleanup
    return f'{cleanup} && {remove_if_empty_command(root)}'


def valid_diagnostic(path):
    if not is_local_diagnostic_file(path):
        return False
    data = read_diagnostic_document(path)
    if data is None:
        return False
    return valid_diagnostic_record(data, path.parent)


def is_local_diagnostic_file(path):
    if path.is_symlink():
        return False
    parent = path.parent
    if parent.is_symlink():
        return False
    return is_bounded_regular_file(path)


def is_bounded_regular_file(path):
    try:
        details = path.lstat()
    except OSError:
        return False
    mode = details.st_mode
    if not stat.S_ISREG(mode):
        return False
    return details.st_size <= exchange.STATE_MAX_BYTES


def read_diagnostic_document(path):
    try:
        data = settings_document(path)
    except (OSError, ValueError, RecursionError):
        return None
    if not data:
        return None
    return data


def valid_diagnostic_record(data, directory):
    if set(data) - DIAGNOSTIC_OPTIONAL_FIELDS != DIAGNOSTIC_REQUIRED_FIELDS:
        return False
    if not valid_diagnostic_session(data['session_id'], directory.name):
        return False
    if not is_finite_time(data['timestamp']):
        return False
    if not valid_diagnostic_state(data['state']):
        return False
    if not valid_callback_id(data):
        return False
    if not valid_owner_pid(data):
        return False
    return valid_outage(data)


def valid_diagnostic_session(session_id, directory_name):
    if not is_session_id(session_id):
        return False
    encoded = session_id.encode('ascii')
    return digest(encoded) == directory_name


def valid_diagnostic_state(state):
    if type(state) is not str:
        return False
    return state in DIAGNOSTIC_STATES


def valid_callback_id(data):
    if 'callback_id' not in data:
        return True
    callback = data['callback_id']
    if callback is None:
        return True
    return is_session_id(callback)


def valid_owner_pid(data):
    if 'owner_pid' not in data:
        return True
    owner = data['owner_pid']
    return type(owner) is int and owner > 0


def valid_outage(data):
    if 'outage' not in data:
        return True
    outage = data['outage']
    if type(outage) is not dict:
        return False
    if set(outage) != OUTAGE_FIELDS:
        return False
    return valid_outage_fields(outage)


def valid_outage_fields(outage):
    if not is_finite_time(outage['since']):
        return False
    if type(outage['told']) is not bool:
        return False
    return valid_outage_cause(outage['cause'])


def is_finite_time(value):
    if type(value) not in (int, float):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def valid_outage_cause(cause):
    if type(cause) is not str:
        return False
    return bool(cause.strip())


def remove_generated_state(root, removed):
    pointers = root / 'state/clients'
    if pointers.is_dir() and not pointers.is_symlink():
        for pointer in pointers.iterdir():
            if pointer.name.isdecimal() and pointer.is_file():
                pointer.unlink()
    for session in session_directories(root):
        safe = True
        for state in generated_topic_paths(session):
            safe = remove_generated_topic(state, removed) and safe
        diagnostic = session / 'last-hook.json'
        if safe and valid_diagnostic(diagnostic):
            diagnostic.unlink()
            removed.append(str(diagnostic))
        probe = session / 'connection-probe.json'
        if safe and valid_connection_probe(probe):
            probe.unlink()
            removed.append(str(probe))
        remove_idle_locks(session)
        if not any(session.iterdir()):
            session.rmdir()
    remove_orphan_membership_lock(root, removed)


def remove_orphan_membership_lock(root, removed):
    if (root / 'joined-topics.json').exists() or (root / 'joined-topics.json').is_symlink():
        return
    lock = root / 'joined-topics.lock'
    if unlink_idle_lock(lock):
        removed.append(str(lock))


def remove_idle_locks(session):
    """Unlink only locks nobody holds; every holder re-checks its inode, so exclusion stays intact."""
    for lock in session.glob('*.lock'):
        if is_generated_lock_name(lock.name):
            unlink_idle_lock(lock)


def valid_connection_probe(path):
    if path.is_symlink() or not path.is_file():
        return False
    try:
        data = json.loads(path.read_text())
        return (set(data) == {'session_id'}
                and digest(exchange.validate_session_id(data['session_id']).encode('ascii')) == path.parent.name)
    except (OSError, ValueError, TypeError, KeyError):
        return False


def readable_topic_record(state):
    try:
        return exchange.read_state(state)
    except (OSError, ValueError, TypeError, KeyError):
        return None


def try_lock_empty_regular(descriptor):
    if not is_empty_regular_stats(os.fstat(descriptor)):
        return False
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return False
    return True


@contextmanager
def idle_topic_lock(lock):
    if not lock.exists() and not lock.is_symlink():
        yield True
        return
    if lock.is_symlink():
        yield False
        return
    descriptor = os.open(lock, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        yield try_lock_empty_regular(descriptor)
    finally:
        os.close(descriptor)


def unlink_unchanged_topic(state, record, removed):
    if record is not None and exchange.read_state(state) == record:
        state.unlink()
        removed.append(str(state))


def remove_generated_topic(state, removed):
    record = readable_topic_record(state)
    # Unknown state also protects the session's diagnostics.
    if state.is_symlink() or (state.exists() and (record is None or record['pending'])):
        return False
    with idle_topic_lock(state.with_suffix('.lock')) as unlocked:
        if unlocked:
            unlink_unchanged_topic(state, record, removed)
        return unlocked
