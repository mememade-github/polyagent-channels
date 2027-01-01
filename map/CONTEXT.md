# Change impact

Use the active paths below to find what to rebuild, what to observe and which
state to preserve. Check the matching operator contract in [REFERENCE.md](../REFERENCE.md)
and run linked tests in [Verification](../REFERENCE.md#verification). Trace inputs from
outside the checkout too. Never put a running project's installed entries in a release.

## Client registration

- **Active path.** The native client reads project settings written by
  [setup](../src/polyagent_channels/setup.py). Trace its ownership record and
  the [client root](../src/polyagent_channels/client_config.py) before changing
  [Antigravity entries](../src/polyagent_channels/agy_config.py),
  [Claude settings](../src/polyagent_channels/claude_config.py) or
  [Codex TOML](../src/polyagent_channels/codex_config.py). Removal also traces
  [state cleanup](../src/polyagent_channels/state_cleanup.py).
- **Impact.** Exercise plan, interrupted install, retry and removal against
  pre-existing user settings with [installer tests](../tests/test_harness.py).
  For a tracked Codex file compare the staged and working copies with
  [filter tests](../tests/test_codex_git.py). A new client also reaches the
  [archive](#distribution) and [session routing](#message-delivery).
- **Boundary.** Legacy Codex hook cleanup in setup handles upgrades only.
  Native folder trust and vendor authentication belong to the client.
  An installation record alone cannot establish either.

## Message delivery

- **Active path.** Trace native metadata through [stdio tools](../src/polyagent_channels/stdio_tools.py)
  and [receiver dispatch](../src/polyagent_channels/cli.py).
  [Thread supervision](../src/polyagent_channels/supervision.py) checks the Codex
  receiver slot and its first report before deciding when to restart a watch.
  It tracks the thread's initial join and the exits of displaced children separately.
  For a session missing at startup, check [Codex startup](../src/polyagent_channels/codex_listen.py)
  or [Antigravity startup](../src/polyagent_channels/agy_config.py) first.
- **Impact.** [Membership](../src/polyagent_channels/membership.py) restores
  project topics. [Notification decisions](../src/polyagent_channels/notification.py)
  select recipients for both reads and wakes and group arrivals until a read.
  [Exchange state](../src/polyagent_channels/exchange.py)
  tracks notices, reads and unconfirmed work per session. Check each position
  after bursts and interruption in [receiver tests](../tests/test_cooperation.py)
  and [independent clients](../REFERENCE.md#independent-client-verification).
- **Boundary.** Changing notification timing alone leaves stored message IDs
  and recipient selection intact. A change to addressing also reaches
  [identity and service data](#service-data) and [tool definitions](../tests/test_stdio_tools.py).

## Service data

- **Active path.** Follow the [authentication boundary](../src/polyagent_channels/auth.py)
  and [routes](../src/polyagent_channels/server.py) to [identity validation](../src/polyagent_channels/identity.py)
  and [Redis operations](../src/polyagent_channels/persistence.py).
- **Impact.** Exercise [authentication](../tests/test_auth.py),
  [transports](../tests/test_transports.py) and [Redis lifecycle](../tests/test_redis_lifecycle.py).
  For changes to storage format or retention, check [recovery](../REFERENCE.md#storage-state-recovery)
  and [upgrade compatibility](../UPGRADING.md) against retained data.
- **Boundary.** The Redis volume and a client's local read positions have separate
  [backup requirements](../REFERENCE.md#upgrade-and-rollback). Restoring one cannot recover the other.

## Distribution

- **Active path.** [Archive inputs](../scripts/build_harness.py) flow through
  the [service image](../.devcontainer/Dockerfile.channels) to the
  [download and first connection](../src/polyagent_channels/harness.py).
  Check the installed archive from the served download after rebuilding.
- **Impact.** Follow [document generation](../scripts/render_docs.py) for changes
  to help, defaults or policy and check [derived documents](../tests/test_documents.py).
  Keep the [code guide](CODE-GUIDE.md) in the [source distribution](../MANIFEST.in).
  A change to the project rule flows through [mirror sync](../scripts/sync-agents-mirror.sh).
- **Boundary.** The [upstream pin](../DEVCONTAINER-BASE.md#shared-paths)
  has a separate update path. A release of client code alone leaves the
  pin, native trust and existing client processes untouched.
