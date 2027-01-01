"""Start and supervise the Codex receiver for each client thread."""
from collections import defaultdict
from contextlib import ExitStack
import stat
import subprocess
import time

from polyagent_channels import exchange

RECEIVER_START_SECONDS = 3
REPORT_POLL_SECONDS = 0.1
CLI_TIMEOUT_SECONDS = 70
REPORT_OBSERVED = object()
EXIT_REPORTED = object()
JOIN_PENDING = object()
JOIN_CONFIRMED = object()


class Receivers:
    """Supervise each thread until shutdown. Only a confirmed join ends automatic attempts."""

    def __init__(self):
        self._threads = defaultdict(lambda: (JOIN_PENDING, ThreadWatches()))

    def ensure(self, options, session, prefix):
        initial = None
        join, _ = self._threads[session]
        if join is JOIN_PENDING:
            initial = join_topics(prefix, session)
            if initial is None:
                self.confirm_join(session)
        return [initial, *self.ensure_after_connect(options, session, prefix)]

    def confirm_join(self, session):
        _, watches = self._threads[session]
        self._threads[session] = JOIN_CONFIRMED, watches

    def ensure_after_connect(self, options, session, prefix):
        try:
            notice = self.ensure_watch(options, session, prefix)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            notice = startup_failure('watch inspection', type(error).__name__)
        notices = self.observe_exits(session)
        if notice:
            notices.append(notice)
        return notices

    def observe_exits(self, session):
        if session not in self._threads:
            return []
        _, watches = self._threads[session]
        return watches.observe_exits()

    def ensure_watch(self, options, session, prefix):
        _, watches = self._threads[session]
        watch = watches.next_launch(options, session, prefix)
        if watch:
            return self.start_watch(options, session, watch)
        return None

    def track(self, session, process, stamp):
        _, watches = self._threads[session]
        watches.track(process, stamp)

    def start_watch(self, options, session, watch):
        report = report_path(options, session)
        previous = report_stamp(report)
        discard = subprocess.DEVNULL
        try:
            process = subprocess.Popen(watch, stdin=discard, stdout=discard, stderr=discard)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            return startup_failure('watch', type(error).__name__)
        self.track(session, process, previous)
        _, watches = self._threads[session]
        if wait_for_first_report(options, session, previous, process):
            watches.note_report(process)
        return None

    def children(self):
        for _, watches in self._threads.values():
            yield from watches

    def stop(self):
        with ExitStack() as shutdown:
            self.schedule_stop(shutdown)

    def schedule_stop(self, shutdown):
        for process in self.children():
            shutdown.callback(process.terminate)


class ThreadWatches:
    """Keep the latest launch first and retain displaced children until their exits are observed."""

    def __init__(self):
        self._entries = ()

    def __iter__(self):
        return (process for process, _ in self._entries)

    def track(self, process, stamp):
        self._entries = ((process, stamp), *self._entries)

    def next_launch(self, options, session, prefix):
        if not self._entries:
            return [*prefix, 'watch', '--redeliver']
        if self._needs_restart(options, session):
            return [*prefix, 'watch']
        return None

    def _needs_restart(self, options, session):
        process, before_start = self._entries[0]
        if before_start is EXIT_REPORTED or process.poll() is not None:
            return True
        if self._awaiting_first_report(options, session):
            return False
        return slot_is_free(lock_path(options, session))

    def _awaiting_first_report(self, options, session):
        process, before_start = self._entries[0]
        if before_start is REPORT_OBSERVED:
            return False
        report = report_path(options, session)
        if report is not None and not report_changed(report, before_start):
            return True
        self.note_report(process)
        return False

    def note_report(self, process):
        if not self._entries:
            return
        (owner, state), *displaced = self._entries
        if owner is process and state is not EXIT_REPORTED:
            self._entries = ((owner, REPORT_OBSERVED), *displaced)

    def observe_exits(self):
        if not self._entries:
            return []
        notices = []
        current, *displaced = self._entries
        running = [child for child in displaced if not self._finished(child, notices)]
        if self._finished(current, notices):
            current = (current[0], EXIT_REPORTED)
        self._entries = (current, *running)
        return notices

    def _finished(self, entry, notices):
        process, state = entry
        return state is EXIT_REPORTED or observe_exit(process, notices)


def observe_exit(process, notices):
    try:
        code = process.poll()
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        notices.append(startup_failure('watch inspection', type(error).__name__))
        return False
    if code is None:
        return False
    if code:
        notices.append(startup_failure('watch', exit_reason(code)))
    return True


def exit_reason(code):
    if code < 0:
        return f'signal {-code}'
    return f'exit {code}'


def join_topics(prefix, session):
    """Return only a sanitized startup notice, never the child's private output."""
    try:
        joined = subprocess.run([*prefix, 'connect'], stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=CLI_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        return startup_failure('initial connect', type(error).__name__)
    if joined.returncode:
        return startup_failure('initial connect', exit_reason(joined.returncode))
    if connected_payload(joined.stdout, session) is None:
        return startup_failure('initial connect', 'invalid response')
    return None


def connected_payload(stdout, session):
    """The command and every joined topic must confirm the requested thread, even on an empty join."""
    from polyagent_channels.native_settings import parse_document

    try:
        payload = parse_document(stdout)
    except (ValueError, TypeError, RecursionError):
        return None
    if payload.get('type') != 'connected' or payload.get('session_id') != session:
        return None
    topics = payload.get('topics')
    if not isinstance(topics, list):
        return None
    if any(not isinstance(topic, dict) or topic.get('session_id') != session for topic in topics):
        return None
    return payload


def startup_failure(operation, reason):
    return (f'channels {operation} failed ({reason}). '
            'Check status and run connect to retry joining topics.')


def session_directory(options, session):
    state_dir = getattr(options, 'state_dir', None)
    if state_dir is None:
        return None
    return exchange.session_directory(state_dir, session)


def report_path(options, session):
    directory = session_directory(options, session)
    if directory is None:
        return None
    return directory / 'last-hook.json'


def lock_path(options, session):
    directory = session_directory(options, session)
    if directory is None:
        return None
    return directory / 'receiver.lock'


def report_stamp(report):
    if report is None:
        return None
    try:
        details = report.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(details.st_mode):
        raise ValueError('Invalid receiver report file')
    return details.st_ino, details.st_mtime_ns


def slot_is_free(lock):
    return lock is not None and exchange.probe_lock(lock) == 'free'


def report_changed(report, previous):
    current = report_stamp(report)
    return current is not None and current != previous


def wait_for_first_report(options, session, previous, process):
    """Let this tool call's result say that the session is listening instead of racing the receiver's start."""
    report = report_path(options, session)
    if report is None:
        return True
    deadline = time.monotonic() + RECEIVER_START_SECONDS
    changed = False
    while not changed and process.poll() is None and time.monotonic() < deadline:
        changed = check_or_pause(report, previous)
    return changed


def check_or_pause(report, previous):
    if report_changed(report, previous):
        return True
    time.sleep(REPORT_POLL_SECONDS)
    return False
