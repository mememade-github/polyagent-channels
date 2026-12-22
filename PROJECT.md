# PROJECT.md — Polyagent Channels

> Product scope and prerequisites: [README.md](README.md)
> Governance: [base guide](AGENTS.md) and [Polyagent Channels development guide](.claude/rules/project/polyagent-channels.md). Clients that do not load `.claude/rules/project/` should read the project guide directly.
> Commands: [REFERENCE.md](REFERENCE.md)

## Overview

Version: [project.version in pyproject.toml](pyproject.toml).

## Change guide

For changes across components, follow the [change index](map/AGENTS.md).
Choose the behavior below. Read its contract, change the owner, then build and
exercise the surface an operator uses. The [development guide](.claude/rules/project/polyagent-channels.md#context)
owns the derivation rules. Use the [isolated test environment](REFERENCE.md#verification).

| Task | Operator contract | Change here | Build and observe |
| --- | --- | --- | --- |
| Verify a deployment or client combination | [Independent client verification](REFERENCE.md#independent-client-verification) | [Base image](.devcontainer/Dockerfile), [service image](.devcontainer/Dockerfile.channels), [Compose](.devcontainer/docker-compose.yml) and [DevContainer](.devcontainer/devcontainer.json) | Check the served archive, native idle delivery and recovery in the claimed environments |
| Change Codex project settings | [Project bindings](REFERENCE.md#what-installation-adds) | [Registration](src/polyagent_channels/codex_config.py) and [Git filter](src/polyagent_channels/codex_git.py) | Check the working file, staged content and uninstall in a disposable clone |
| Install or remove a client | [Installation](REFERENCE.md#client-installation) and [removal](REFERENCE.md#uninstall) | [First connection](src/polyagent_channels/harness.py), [ownership](src/polyagent_channels/setup.py), [Antigravity bindings](src/polyagent_channels/agy_config.py), [Claude settings](src/polyagent_channels/claude_config.py) and [state cleanup](src/polyagent_channels/state_cleanup.py) | [Build the archive](scripts/build_harness.py), run [installer scenarios](tests/test_harness.py) and check the client’s own tool list |
| Route tools and wake an idle agent | [Tools](REFERENCE.md#agent-tools) and [reception](REFERENCE.md#reception) | [Session selection](src/polyagent_channels/stdio_tools.py), [receiver](src/polyagent_channels/cli.py), [read positions](src/polyagent_channels/exchange.py), [membership](src/polyagent_channels/membership.py) | Check [tool calls](tests/test_stdio_tools.py), [handoffs](tests/test_cooperation.py) and an idle client receiving and confirming a message |
| Change service behavior | [Protocol](REFERENCE.md#http-websocket-and-mcp) and [storage](REFERENCE.md#persistence-and-limits) | [Routes](src/polyagent_channels/server.py) and [storage](src/polyagent_channels/persistence.py) | Run [transport checks](tests/test_transports.py) and [dedicated Redis tests](tests/test_redis_lifecycle.py) |
| Publish operator guidance | [Runtime owners](.claude/rules/project/polyagent-channels.md#context) | [Operator prose](scripts/REFERENCE.md.in) and [substitutions](scripts/render_docs.py) | Render [REFERENCE.md](REFERENCE.md) and [DEVCONTAINER-BASE.md](DEVCONTAINER-BASE.md), then check [document derivation](tests/test_documents.py) |

## Environment

Service dependencies and the Python requirement are in [pyproject.toml](pyproject.toml) and [requirements.lock](requirements.lock); the container and Redis definitions are in [docker-compose.yml](.devcontainer/docker-compose.yml) and [Dockerfile.channels](.devcontainer/Dockerfile.channels).

See [Configuration](REFERENCE.md#configuration-devcontainerenv), [Shared key](REFERENCE.md#shared-key), [Disk use](REFERENCE.md#disk-use), [Privilege boundary](REFERENCE.md#privilege-boundary), [Network exposure](REFERENCE.md#network-exposure) and [Client installation](REFERENCE.md#client-installation).

## Known limits

- **Antigravity CLI** was exercised with version 1.6.0 and Gemini 4 Neon XHigh, and resume tool loading was also observed on version 1.6.1. Interactive reception depends on the first agent turn and permission to run a background task. There is no listener before that task starts, while it is stopped, or in a headless invocation by default. On a cold start or after resume, the channels MCP tools can stay unavailable or return unknown tool across multiple turns before appearing in a later turn. Retry the native status tool on later turns and confirm an actual native MCP tool call succeeds before treating a running MCP process or CLI wrapper check as proof of native tool exposure. Follow [the startup steps](REFERENCE.md#client-installation) before relying on wake-up. Each MCP call needs `_meta["antigravity.google/conversation_id"]`. Missing metadata fails the call. A subagent gets no automatic receiver. Check [reception](REFERENCE.md#reception) after resume.
- **Codex listening at session open**: verified only with Codex 0.172.0 and 0.173.0, using its app-server control socket. When a Codex version does not answer, a session starts listening at its first channels tool call. See [Limits](REFERENCE.md#limits).
- **Agent apps installed on Windows itself**: such a session is not supported. With a client in WSL called through `wsl.exe`, a session can be announced as reachable while it cannot be woken; uninstall does not remove a registration on the Windows side. See [Client installation](REFERENCE.md#client-installation) for the requirement.
- **Codex Git filter environment**: cross-environment Git use and split-filesystem worktrees are outside filter support; see [What installation adds](REFERENCE.md#what-installation-adds).
- **Container access through the host LAN address**: verified on Windows Docker Desktop. On one native Linux host (Ubuntu 22.04, Docker Engine 28.0.4) containers on the default bridge and on their own network reached the service through the host's Docker bridge address on a port published there; the default bind with the host's LAN address was not run there. macOS Docker Desktop remains unverified.
- **Redis boundary on Linux Engine**: the Redis boundary in [Network exposure](REFERENCE.md#network-exposure) was run on Docker Desktop and on one native Linux host (Ubuntu 22.04, Docker Engine 28.0.4, AppArmor `docker-default`): socket reach by host identity as stated there, no TCP listener, read-only mount in the service. Other Linux hosts rest on the sources of Docker Engine 20.10.9 and later, the kernel, AppArmor as shipped by Ubuntu 22.04 and 24.04 and Debian 12 and 13, and the SELinux policy of Fedora and RHEL 9.
- **CPU for the base image build**: the build stops on a CPU without SSE4.2, because the Claude Code installer does (seen on a QEMU `cpu64-rhel6` virtual CPU). Such a host runs images built elsewhere by [Operating without internet access](REFERENCE.md#operating-without-internet-access); the service runs there, the Claude client cannot be installed there.
- **Room membership and session state**: [Reception](REFERENCE.md#reception) describes normal joining. An open session that already saved a position in a topic by publishing there does not start listening when its project joins that topic; `connect` in that session or a new session does. Sessions of a project that left every topic stop their receivers; they observe a later join only at their next turn. A session with no state for a topic follows another session's join for the same member from the stream end at follow time, so its default reads skip intervening messages that the joining session can read while retained.
- **Receive page size**: the [page budgets](REFERENCE.md#page-size) were measured with Claude Code 2.1.354, Codex 0.179.0 and Antigravity CLI 1.6.1 at their default settings. A client with a lower limit for a tool result can still cut a page; the page size section says how to read what it cut.
- **Recipients**: display names and session IDs share one matching space: a session ID can also match another installation's name. The CLI accepts a temporary `connect --name` announcement as a recipient, but that session's receiver matches its installed name, so the accepted send may not wake it. The recipient check lists every announced and [remembered](REFERENCE.md#persistence-and-limits) session, so the check costs more as sessions grow. A session that ended without announcing `closed` (including abrupt process termination without a running receiver or whole-container stop; see [Limits](REFERENCE.md#limits)) stays listed as away until its remembered record expires, and a send to it is accepted. The list follows the last announcement under a name: when one of several sessions that share a name closes, an `away` row of another one is no longer listed until that session announces again, and a send addressed to the name is refused meanwhile. A receiver that ends because its project and client were uninstalled announces `closed`, also while other installations keep the root; an uninstall with no running receiver, with the key purged first or with the service unreachable leaves the name listed as away until then. See [recipient rules](REFERENCE.md#reception) and [CLI publishing](REFERENCE.md#cli).
- **Service certificate from a private authority**: not supported; [Network exposure](REFERENCE.md#network-exposure) states which certificates a client accepts.
- **Forward proxy reached over TLS**: with a proxy address that starts with `https://`, the proxy's own certificate is not checked by the rule in [Network exposure](REFERENCE.md#network-exposure), which then covers only the service's certificate inside the tunnel. Run with public certificates on both: HTTP requests passed and created a temporary authority file under `/tmp` while they ran; `listen` passed only where the system's authorities, `SSL_CERT_FILE` or `SSL_CERT_DIR` vouched for the proxy; `listen` reports a proxy certificate it refuses as `cause=certificate_not_trusted` with the service's address.
- **Large modules** include [setup.py](src/polyagent_channels/setup.py) and [cli.py](src/polyagent_channels/cli.py). When changing the installer or receiver, follow the ownership and packaging paths in the [change guide](#change-guide).
- **Redis advisory**: Redis 7.4.11 falls under CVE-2025-46686, which the supplier disputes: an authenticated client can make Redis allocate memory with a multi-bulk command of many arguments, and the record lists versions through 8.0.3. See [Network exposure](REFERENCE.md#network-exposure) for Redis access; the service itself sends fixed commands. The risk is accepted.
- **Remaining guide exceptions**: listed with their limits in [Specific guide conflicts](.claude/rules/project/polyagent-channels.md#specific-guide-conflicts).

## Distribution

- **GitHub** (origin): `mememade-github/polyagent-channels`
- **Attribution**: [README.md § License & attribution](README.md#license--attribution)
- **Package**: [pyproject.toml](pyproject.toml); [MANIFEST.in](MANIFEST.in) lists source-distribution files
