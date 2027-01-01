"""Start and supervise the Codex receiver for each client thread."""
from contextlib import ExitStack
import json
import subprocess
import time

from polyagent_channels import exchange

RECEIVER_START_SECONDS = 3
REPORT_POLL_SECONDS = 0.1
CLI_TIMEOUT_SECONDS = 70
REPORT_OBSERVED = object()
EXIT_REPORTED = object()


class Receivers:
    """A seen thread can have no watch yet, or a new watch while older children finish releasing their slots."""

    def __init__(self):
        self.threads = {}

    def ensure(self, options, session, prefix):
        initial = None
        if session not in self.threads:
            self.threads[session] = []
            initial = join_topics(prefix)
        return [initial, *self.ensure_after_connect(options, session, prefix)]

    def ensure_after_connect(self, options, session, prefix):
        entries = self.threads.setdefault(session, [])
        notices = []
        try:
            collect_exits(entries, notices)
            self.ensure_watch(options, session, prefix, entries)
            collect_exits(entries, notices)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            notices.append(startup_failure('watch', type(error).__name__))
        return notices

    def ensure_watch(self, options, session, prefix, entries):
        if entries and not self.needs_restart(options, session, entries[0]):
            return
        watch = [*prefix, 'watch']
        if not entries:
            watch.append('--redeliver')
        self.start_watch(options, session, watch)

    def needs_restart(self, options, session, entry):
        process, before_start = entry
        if before_start is EXIT_REPORTED or process.poll() is not None:
            return True
        if self.awaiting_first_report(options, session, process, before_start):
            return False
        return slot_is_free(lock_path(options, session))

    def awaiting_first_report(self, options, session, process, before_start):
        if before_start is REPORT_OBSERVED:
            return False
        report = report_path(options, session)
        if report is not None and not report_changed(report, before_start):
            return True
        self.note_report(session, process)
        return False

    def note_report(self, session, process):
        entries = self.threads.get(session)
        if entries:
            entries[0] = (process, REPORT_OBSERVED)

    def track(self, session, process, stamp):
        # Keep the new owner first. A free slot does not imply that its previous owner has exited.
        self.threads.setdefault(session, []).insert(0, (process, stamp))

    def start_watch(self, options, session, watch):
        report = report_path(options, session)
        previous = report_stamp(report)
        discard = subprocess.DEVNULL
        process = subprocess.Popen(watch, stdin=discard, stdout=discard, stderr=discard)
        self.track(session, process, previous)
        wait_for_first_report(options, session, previous, process)
        if report is None or report_changed(report, previous):
            self.note_report(session, process)

    def children(self):
        return (process for entries in self.threads.values() for process, _ in entries)

    def stop(self):
        with ExitStack() as shutdown:
            self.schedule_stop(shutdown)

    def schedule_stop(self, shutdown):
        for process in self.children():
            shutdown.callback(process.terminate)


def collect_exits(entries, notices):
    """Report each failure once. Retain the latest entry for restart and first-launch replay decisions."""
    if not entries:
        return
    current, *displaced = entries
    running = []
    for child in displaced:
        retain_running(child, notices, running)
    if finished(current, notices):
        current = (current[0], EXIT_REPORTED)
    entries[:] = [current, *running]


def retain_running(child, notices, running):
    if not finished(child, notices):
        running.append(child)


def finished(entry, notices):
    process, state = entry
    if state is EXIT_REPORTED:
        return True
    code = process.poll()
    if code is None:
        return False
    if code:
        notices.append(startup_failure('watch', exit_reason(code)))
    return True


def exit_reason(code):
    if code < 0:
        return f'signal {-code}'
    return f'exit {code}'


def join_topics(prefix):
    """Return only a sanitized startup notice, never the child's private output."""
    try:
        joined = subprocess.run([*prefix, 'connect'], stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=CLI_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        return startup_failure('initial connect', type(error).__name__)
    if joined.returncode:
        return startup_failure('initial connect', exit_reason(joined.returncode))
    if connected_payload(joined.stdout) is None:
        return startup_failure('initial connect', 'invalid response')
    return None


def connected_payload(stdout):
    """A successful connect returns a connected object even when its topics list is empty."""
    try:
        payload = json.loads(stdout)
    except (ValueError, TypeError, RecursionError):
        return None
    if not isinstance(payload, dict) or payload.get('type') != 'connected':
        return None
    if not isinstance(payload.get('topics'), list):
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
    if report is None or report.is_symlink() or not report.is_file():
        return None
    try:
        details = report.stat()
    except OSError:
        return None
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
        return
    deadline = time.monotonic() + RECEIVER_START_SECONDS
    while process.poll() is None and not report_changed(report, previous) and time.monotonic() < deadline:
        time.sleep(REPORT_POLL_SECONDS)
