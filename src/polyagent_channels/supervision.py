"""Start and supervise the Codex receiver for each client thread."""
import subprocess
import time

from polyagent_channels import exchange

RECEIVER_START_SECONDS = 3
REPORT_POLL_SECONDS = 0.1
CLI_TIMEOUT_SECONDS = 70
REPORT_OBSERVED = object()
EXIT_REPORTED = object()


class Receivers:
    """Codex has no native background event, so this adapter keeps one receiver per thread it has seen."""

    def __init__(self):
        self.processes = {}

    def ensure(self, options, session, prefix):
        # Only the first sight of a thread joins its topics and replays unconfirmed work.
        initial = None
        if session not in self.processes:
            initial = join_topics(prefix)
        return [initial, *self.ensure_after_connect(options, session, prefix)]

    def ensure_after_connect(self, options, session, prefix):
        notices = []
        try:
            self.ensure_watch(options, session, prefix, notices)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            notices.append(startup_failure('watch', type(error).__name__))
        return notices

    def ensure_watch(self, options, session, prefix, notices):
        entry = self.processes.get(session)
        if entry is not None and not self.needs_restart(options, session, entry):
            return
        watch = [*prefix, 'watch']
        if entry is None:
            watch.append('--redeliver')
        if entry is not None:
            notices.append(self.exit_notice(session))
        self.start_watch(options, session, watch)
        notices.append(self.exit_notice(session))

    def exit_notice(self, session):
        """Record each failed child once, even if launching its replacement also fails."""
        process, state = self.processes[session]
        if state is EXIT_REPORTED:
            return None
        code = process.poll()
        if code is None or code == 0:
            return None
        self.processes[session] = (process, EXIT_REPORTED)
        if code < 0:
            return startup_failure('watch', f'signal {-code}')
        return startup_failure('watch', f'exit {code}')

    def needs_restart(self, options, session, entry):
        process, before_start = entry
        if process.poll() is not None:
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
        self.processes[session] = (process, REPORT_OBSERVED)
        return False

    def start_watch(self, options, session, watch):
        report = report_path(options, session)
        previous = report_stamp(report)
        discard = subprocess.DEVNULL
        process = subprocess.Popen(watch, stdin=discard, stdout=discard, stderr=discard)
        # Retain ownership even if observing the first report is interrupted.
        self.processes[session] = (process, previous)
        wait_for_first_report(options, session, previous, process)
        if report is None or report_changed(report, previous):
            self.processes[session] = (process, REPORT_OBSERVED)

    def stop(self):
        for process, _ in self.processes.values():
            process.terminate()


def join_topics(prefix):
    """Return only a sanitized startup notice, never the child's private output."""
    try:
        joined = subprocess.run([*prefix, 'connect'], stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=CLI_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        return startup_failure('initial connect', type(error).__name__)
    if joined.returncode:
        return startup_failure('initial connect', f'exit {joined.returncode}')
    return None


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
