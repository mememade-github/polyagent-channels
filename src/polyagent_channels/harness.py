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
A new binding needs a nonblank name of at most """ + str(MAX_MEMBER_LABEL_BYTES) + """ UTF-8 bytes.
To keep an existing binding's name, set NAME=''.
"""


def installation_commands(origin, digest):
    return """SERVICE=""" + shlex.quote(origin) + """
: "${NAME?Set NAME first (for example myrepo-claude).}"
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
case "$ROOT" in
  /*) ;;
  *) ROOT="$PWD/$ROOT" ;;
esac
CHANNELS=$ROOT/bin/channels
(
  set -eu
  case "$NAME" in
    '') set -- --keep-name ;;
    *) set -- --name="$NAME" ;;
  esac
  SETUP_DIR=$(mktemp -d) || exit 1
  trap 'rm -f "$SETUP_DIR/harness.pyz"; rmdir "$SETUP_DIR"' EXIT
  cd "$SETUP_DIR" || exit 1
  curl --fail "$SERVICE/harness" -o harness.pyz || exit 1
  printf '%s  harness.pyz\\n' '""" + digest + """' | sha256sum --check - || exit 1
  python3 harness.pyz install --url "$SERVICE" --target "$ROOT" --client "$CLIENT" --project "$PROJECT" "$@" || exit 1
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

To update in place from 0.4.9 through 0.4.15 or a compatible 0.5.0+
installation, verify the trusted service URL and saved topics with status
in each session. Coordinate all users of the root. Stop old clients, tool
servers and receivers. In an external shell, take a private snapshot and
keep the installation. From each project, repeat step 1 from the new
service's /help for its CLIENT with CHANNEL_ROOT set to the same root.
Set NAME='' to preserve the saved name or supply a new name to change it.
Check the name returned by install.
Before restarting, use the installed CLI with each original --session-id
to check status against the saved URL, topics and pending work. Verify the
new client version. Stop on any mismatch. Recover outstanding work under
its original ID. Restart in fresh processes following install's next_step.
Start a new Claude conversation for updated tools. Check reception.

For older versions, snapshot, recovery or downgrade, see
REFERENCE.md § Updating a client
https://github.com/mememade-github/polyagent-channels/blob/main/REFERENCE.md#updating-a-client
"""
