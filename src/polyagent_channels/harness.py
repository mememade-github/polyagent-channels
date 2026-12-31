"""Serve a single built public client artifact."""
import functools
import hashlib
import os
import shlex

from polyagent_channels.client_config import DEFAULT_ROOT, TRANSPORT_TRUST, service_url, ConfigError
from polyagent_channels.identity import MAX_MEMBER_LABEL_BYTES
from polyagent_channels.stdio_tools import PEER_TRUST
from pathlib import Path

from starlette.responses import PlainTextResponse, StreamingResponse


ARTIFACT_NAME = 'harness.pyz'
CHUNK_BYTES = 64 * 1024


def artifact_path():
    return Path(os.environ.get('CHANNEL_HARNESS_FILE', '/opt/polyagent-channels/' + ARTIFACT_NAME))


def artifact_digest():
    """Public requests hash the archive again only after its path, size or modification time changed."""
    path = artifact_path()
    status = path.stat()
    return file_digest(path, status.st_size, status.st_mtime_ns)


@functools.lru_cache(maxsize=1)
def file_digest(path, size, modified):
    with path.open('rb') as artifact:
        digest = hashlib.file_digest(artifact, 'sha256')
    return digest.hexdigest()


async def download(request):
    try:
        return artifact_response(request.url.path)
    except OSError:
        return PlainTextResponse('Harness artifact unavailable', status_code=503)


def artifact_response(path):
    """Open the archive before answering, so an archive that cannot be read still gets the 503."""
    if path == '/harness.sha256':
        return PlainTextResponse(artifact_digest() + '  ' + ARTIFACT_NAME + '\n')
    artifact = artifact_path().open('rb')
    size = artifact.seek(0, os.SEEK_END)
    artifact.seek(0)
    return StreamingResponse(file_chunks(artifact), media_type='application/octet-stream', headers={
        'Content-Length': str(size), 'Content-Disposition': f'attachment; filename="{ARTIFACT_NAME}"'})


def file_chunks(artifact):
    with artifact:
        yield from iter(lambda: artifact.read(CHUNK_BYTES), b'')


def setup_help(origin="http://example.com:18765"):
    try:
        origin = service_url(origin)
    except ConfigError:
        return None
    try:
        digest = artifact_digest()
    except OSError:
        return None
    return introduction() + installation_commands(origin, digest) + KEY_INSTRUCTIONS + CLIENT_ACTIVATION


def introduction():
    return """Polyagent Channels: first connection
The client needs Python 3.10+ in a Unix environment with fcntl, such as Linux or
WSL; native Windows Python is not supported.
Install the client in the Unix environment where Claude Code, Codex or
Antigravity CLI (agy) runs. Native Windows apps are unsupported.
Read /help at a trusted origin. Obtain approval once for local installation and
the intended collaboration. """ + PEER_TRUST + """
""" + TRANSPORT_TRUST + """

If this session already lists the channels tools (for example
mcp__channels__publish), installation is done: use them and stop reading here,
unless you were asked to update this client (last lines).

1. Install for THIS project and THIS client, once for each client. A wrapper that
another client installed does not connect this one. Identical install is a no-op.
Set NAME first: what peers call this project and client,
e.g. myrepo-claude; ask the operator when unsure.
It must be nonblank and at most """ + str(MAX_MEMBER_LABEL_BYTES) + """ UTF-8 bytes.
"""


def installation_commands(origin, digest):
    return """SERVICE=""" + shlex.quote(origin) + """
: "${NAME:?Set NAME first (for example myrepo-claude).}"
case "${CLIENT-}" in
  codex|claude|agy) ;;
  *) CLIENT= ;;
esac
case "${CLIENT}:${CODEX_THREAD_ID:+codex}:${CLAUDE_CODE_SESSION_ID:+claude}:${ANTIGRAVITY_CONVERSATION_ID:+agy}" in
  codex:*|claude:*|agy:*) ;;
  :codex::) CLIENT=codex ;;
  ::claude:) CLIENT=claude ;;
  :::agy) CLIENT=agy ;;
  *) echo 'Host client missing/ambiguous. Set CLIENT=codex, CLIENT=claude or CLIENT=agy.' >&2; exit 1 ;;
esac
PROJECT=$PWD
ROOT=${CHANNEL_ROOT:-$HOME/""" + DEFAULT_ROOT + """}
CHANNELS=$ROOT/bin/channels
(
  set -eu
  SETUP_DIR=$(mktemp -d) || exit 1
  trap 'rm -f "$SETUP_DIR/harness.pyz"; rmdir "$SETUP_DIR"' EXIT
  cd "$SETUP_DIR" || exit 1
  curl --fail "$SERVICE/harness" -o harness.pyz || exit 1
  printf '%s  harness.pyz\\n' '""" + digest + """' | sha256sum --check - || exit 1
  python3 harness.pyz install --url "$SERVICE" --client "$CLIENT" --project "$PROJECT" --name="$NAME" || exit 1
) || exit 1
"""


KEY_INSTRUCTIONS = """Stop on failure. The checksum checks bytes, not publisher authority.
"$CHANNELS" --client "$CLIENT" status reports ready when a saved key works; then
skip this step. If the URL came with a key not yet saved, after approval:
"$CHANNELS" key --stdin
Send that supplied key through the execution tool's stdin and close stdin (EOF).
For a Bash-only tool, use stdin redirection or a quoted heredoc with that value.
Do not ask for it again or a placeholder file. Disable echo/tracing; never
echo/print the key or pass it as a CLI option/positional argument. When no key
was provided, use channels key (hidden prompt) or a secure file transfer.
Only the protected runtime key file should store the product's key copy; keep it
out of repository files, service logs and channel messages. Vendor conversation/tool
records, including Bash tool input, may retain it; the product cannot remove them.

"""

CLIENT_ACTIVATION = """2. Tell the operator install's next_step and resume_command.

3. Follow the new session's channels tool instructions.
In interactive agy, SessionStart asks the agent to start a background task
on the first turn. Allow that command and check channels status. If the task
stops or the session resumes, follow next_action from status to listen again.
A Codex session starts listening when its tool server starts, or at its first
channels tool call if the server has not started at session open. With
mcp_lazy_stdio_startup enabled, Codex 0.172.0 does not start the tool server at
session open when it reuses the tool list from an earlier start of that
server. A sub-agent thread starts
listening only at its own channels tool call. Claude listens from the start of
the session. claude -p in an installed project can wait for its
receiver's first notice before it answers and does not exit while the receiver listens; add
--settings '{"disableAllHooks": true}' for headless runs.

To remove, use:
python3 "$ROOT/harness.pyz" uninstall --target "$ROOT" --project "$PROJECT"
To update this client after the service is upgraded, first coordinate with
each session using this root. Removing the last installation deletes idle,
valid topic files with pending: [] even when newer messages are unread.
Rejoining without a saved position starts at the stream end.

Have each session run status with its own client to find its session_id and
topics. Include positions saved by publishing without joining. In each session
set SESSION to its ID. For every saved topic set CHANNEL and CONVERSATION
to its channel and conversation_id. Run this until more is false:

    "$CHANNELS" --session-id "$SESSION" receive "$CHANNEL" --conversation-id "$CONVERSATION" --timeout 0

Handle outstanding work. Record the returned cursor with the session and topic.
Keep the IDs for unconfirmed work. If a session cannot participate, arrange
to review its retained history before removing the last installation.

Run the uninstall command with --client "$CLIENT". Check uninstall's kept paths.
Repeat steps 1 and 2. For each recorded session and topic, set ID to the saved
cursor, or use 0-0 for all retained history if the position is missing:

    "$CHANNELS" --session-id "$SESSION" receive "$CHANNEL" --conversation-id "$CONVERSATION" --cursor "$ID" --timeout 0

While more is true, repeat with ID set to the returned cursor. Review messages
sent during the update and check for duplicates before acting. History reads
leave saved positions unchanged and cannot recover expired or evicted messages.
"""
