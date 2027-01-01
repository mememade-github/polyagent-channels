"""Start and supervise the Codex receiver for each client thread."""
import subprocess
import sys
import time

from polyagent_channels import exchange

RECEIVER_START_SECONDS = 3
REPORT_POLL_SECONDS = 0.1
CLI_TIMEOUT_SECONDS = 70
REPORT_OBSERVED = object()


class Receivers:
    """Codex has no native background event, so this adapter keeps one receiver per thread it has seen."""

    def __init__(self):
        self.processes = {}

    def ensure(self, options, session, prefix):
        if session not in self.processes:
            # Only the first sight of a thread joins its topics and replays unconfirmed work.
            join_topics(prefix)
        self.ensure_after_connect(options, session, prefix)

    def ensure_after_connect(self, options, session, prefix):
        try:
            self.ensure_watch(options, session, prefix)
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            report_startup_failure('watch', type(error).__name__)

    def ensure_watch(self, options, session, prefix):
        entry = self.processes.get(session)
        if entry is None:
            self.start_watch(options, session, [*prefix, 'watch', '--redeliver'])
            return
        if self.needs_restart(options, session, entry):
            self.start_watch(options, session, [*prefix, 'watch'])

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
        if report is not None and not report_ready(report, before_start, process):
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
        if report is None or report_ready(report, previous, process):
            self.processes[session] = (process, REPORT_OBSERVED)

    def stop(self):
        for process, _ in self.processes.values():
            process.terminate()


def join_topics(prefix):
    """Keep startup diagnostics off the stdio protocol and out of the requested tool result."""
    try:
        joined = subprocess.run([*prefix, 'connect'], stdin=subprocess.DEVNULL, capture_output=True,
                                timeout=CLI_TIMEOUT_SECONDS)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        report_startup_failure('initial connect', type(error).__name__)
        return
    if joined.returncode:
        report_startup_failure('initial connect', f'exit {joined.returncode}')


def report_startup_failure(operation, reason):
    print(f'channels {operation} failed ({reason}). '
          'Check status and run connect to retry joining topics.', file=sys.stderr)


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


def report_ready(report, previous, process):
    current = report_stamp(report)
    if current is not None and current != previous:
        return True
    return process is not None and process.poll() is not None


def wait_for_first_report(options, session, previous=None, process=None):
    """Let this tool call's result say that the session is listening instead of racing the receiver's start."""
    report = report_path(options, session)
    if report is None:
        return
    deadline = time.monotonic() + RECEIVER_START_SECONDS
    while not report_ready(report, previous, process) and time.monotonic() < deadline:
        time.sleep(REPORT_POLL_SECONDS)
