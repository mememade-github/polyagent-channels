# Upgrading an installation

The procedure, backup and rollback are in
[REFERENCE.md § Upgrade and rollback](REFERENCE.md#upgrade-and-rollback). This
file lists only what a release needs beyond that procedure.

## Client updates

Choose the [update procedure](REFERENCE.md#updating-a-client) by the installed
client version, even when skipping service releases. Check the relevant
downgrade steps below before restoring an older client to a shared root.

## 0.5.1

[Rebuild the service container once](REFERENCE.md#upgrade-and-rollback) on
0.5.1. From 0.4.14 or earlier, also run the [rebuild check](#rebuild-check).
[Update clients in place](REFERENCE.md#updating-a-client) from 0.4.9 through
0.5.0 and start fresh sessions. For older clients, use the replacement
procedure in that section.

Use the new installer if other MCP servers or connectors prevented a fresh
Claude installation or removal after the `channels` registration disappeared.

## 0.5.0

[Rebuild the service container once on 0.5.0](REFERENCE.md#upgrade-and-rollback).
When upgrading from 0.4.14 or earlier, also run the [rebuild check](#rebuild-check).

[Update each client](REFERENCE.md#updating-a-client) in place from 0.4.9
through 0.4.15, then restart it in a fresh session. For older clients,
follow the replacement instructions in that section. The new client archive
fixes receiver shutdown on SIGTERM, retries the Codex join after an offline
first call and stops Claude setup when the registry lookup fails.

## 0.4.15

### Upgrading from 0.4.14 or earlier — container rebuild required

Rebuild once on 0.4.15 using the [upgrade procedure](REFERENCE.md#upgrade-and-rollback).
The image now runs downloaded installers from temporary files and reports
more detail when the Codex launcher or startup script encounters a problem.
From 0.4.13 or earlier, the same rebuild also supplies `shfmt` for the pre-push
gate. You can skip 0.4.14.

Restart the agent sessions and run the [rebuild check](#rebuild-check).

## 0.4.14

### Upgrading from 0.4.13 or earlier — container rebuild required

The agents' pre-push gate now parses commands with `shfmt`, which only the
rebuilt image has. The same image carries the updated Codex launcher and startup
script. Recreate the service container from it with the
[upgrade procedure](REFERENCE.md#upgrade-and-rollback), then start the agent
sessions again in the new container.

### Rebuild check

Run `bash .devcontainer/verify-template.sh` in the new container from the root of
the Git checkout. Expect status 0. If the check exits 2 naming `shfmt` as
missing, or if session-start context reports `shfmt` or `agy` not found in
container, check the session's `PATH` and confirm that the service container was
recreated from the rebuilt image.

If `shfmt` is missing from the container's `PATH`, session-start context
reports `shfmt not found in container`.
The gate still blocks a command whose text matches a credential pattern, but
reports one that contains `git` and `push` as not checked and does not read the
stored Git configuration, so a credential stored there does not block a push.

## 0.4.9

For the updated Codex notification behavior, [update the client](REFERENCE.md#updating-a-client)
and restart the session. To add Antigravity, follow [client installation](REFERENCE.md#client-installation)
in each intended project.

### Rolling a client root back to 0.4.8

Stop every client and receiver using this root. Make the private [client root
backup](REFERENCE.md#upgrade-and-rollback) while 0.4.9 is installed. Set
`ROOT` to the absolute path of the installed root and `BACKUP` to a separate
private copy of that root including its trusted 0.4.9 archive. Keep this copy
until the next upgrade. [Uninstall](REFERENCE.md#uninstall) all Antigravity
bindings in this root with the 0.4.9 installer and `--client agy`. Keep the
shared key and pending work.

Even an empty Antigravity topic list prevents 0.4.8 from reading the other
clients' memberships. Before installing 0.4.8, remove just those lists from
the working copy. Stop on any failure.

```bash
PYTHONPATH="${BACKUP:?}/harness.pyz" python3 - "${ROOT:?}" "$BACKUP" <<'PY'
from pathlib import Path
import sys
from polyagent_channels import exchange, membership

root, backup = map(Path, sys.argv[1:])
if root.samefile(backup):
    raise ValueError('A separate 0.4.9 backup is required')
with exchange.locked_state(root / 'joined-topics.json'):
    current = membership.read_memberships(root)
    if current != membership.read_memberships(backup):
        raise ValueError('Back up the current memberships before downgrading')
    for clients in current.values():
        clients.pop('agy', None)
    membership.save_topics(root, current)
PY
```

When returning to 0.4.9, install it before starting clients. Restore the
Antigravity lists from the same backup. Preserve subscriptions changed under
0.4.8 and stop if Antigravity already has conflicting choices.

```bash
PYTHONPATH="${BACKUP:?}/harness.pyz" python3 - "${ROOT:?}" "$BACKUP" <<'PY'
from pathlib import Path
import sys
from polyagent_channels import exchange, membership

root, backup = map(Path, sys.argv[1:])
saved = membership.read_memberships(backup)
with exchange.locked_state(root / 'joined-topics.json'):
    current = membership.read_memberships(root)
    for project, clients in saved.items():
        if 'agy' not in clients:
            continue
        active = current.setdefault(project, {})
        if active.setdefault('agy', clients['agy']) != clients['agy']:
            raise ValueError('Resolve conflicting Antigravity memberships first')
    membership.save_topics(root, current)
PY
```

## 0.4.8

### Upgrading from 0.4.7 or earlier

If an installation set `SSL_CERT_FILE` or `SSL_CERT_DIR` for the client, or its
`listen` passed only because the system store held the service's certificate
authority: from 0.4.8 neither affects the check of the service's certificate. Every command checks the
certificate against the public authorities in the client archive only
([Network exposure](REFERENCE.md#network-exposure)), so such a service needs a
valid certificate from a public authority, or the clients use its direct
`http` address on a trusted network.

[Update each Codex client](REFERENCE.md#updating-a-client) whose environment
sets a proxy. Until then Codex passes its tools and receiver none of the proxy
variables, so they contact the service directly.

### Rolling back to 0.4.7

Before installing a 0.4.7 client in a Codex project, remove the 0.4.8 client
there with its [removal command](REFERENCE.md#uninstall) plus
`--client codex`. The 0.4.7 installer refuses the 0.4.8 registration.

## 0.4.5

### Upgrading from 0.4.4 or earlier

A client older than 0.4.5 refuses an address with a path. To move to such an
address, either [update each client](REFERENCE.md#updating-a-client) at its
current address and then [change the address](REFERENCE.md#changing-the-service-address),
or remove every project and client of the installation root using
[legacy replacement](REFERENCE.md#legacy-client-replacement) and install each from
the new address's `/help`. While one of them remains, the `address` command
that installation's refusal names runs the root's older client, which refuses
the path.

## 0.4.4

### Upgrading from 0.4.3 or earlier

[Update each client](REFERENCE.md#updating-a-client) before printing peer text
to a terminal. Earlier CLIs print control and format characters raw.

## 0.4.3

### Upgrading from 0.4.2 or earlier

[Update each client](REFERENCE.md#updating-a-client). Until then a Claude
project keeps listening, `status` reports its hook binding as `hook_invalid`,
a closed window is announced only by its receiver, and a new session is not
told at start that the channel is installed.

### Rolling back to 0.4.2

Before installing a 0.4.2 client in a Claude project, remove the 0.4.3 client
there with the [removal command](REFERENCE.md#uninstall) of the 0.4.3 client
plus `--client claude`. The 0.4.2 client neither knows nor removes the
`SessionEnd` callback and the second `SessionStart` callback: installed over
them it keeps them and that `SessionStart` callback fails at every session
start, and its uninstall leaves both behind, which a later uninstall then
refuses as an ambiguous receiver. Delete such leftover entries from the
project's `.claude/settings.local.json` by hand.

## 0.3.0

### Upgrading from 0.2.x

The product Compose file moves to `.devcontainer/docker-compose.yml`, the file
that the base DevContainer's Compose command selects. Select the file for each
tree from the release-tree table in the
[upgrade and rollback procedure](REFERENCE.md#upgrade-and-rollback). Carry any
local edits of the 0.2.x product Compose file into the new file.

A 0.2.x tree's `.devcontainer/docker-compose.yml` started with this instance's
env file created a container of the service `polyagent-devcontainer` in the
instance's project under the instance's container name (`CONTAINER_NAME`). In
that state, `up` with the 0.3.0 file warns of orphan containers and fails
because the container name is already in use; the old container keeps running.
Copy out anything you need from it as the
[upgrade and rollback procedure](REFERENCE.md#upgrade-and-rollback) describes,
then add `--remove-orphans` to that `up` command. It removes every container of
the project whose service the selected file does not define. Named volumes
mounted in a removed container stay, with their contents.

## 0.2.1

### Upgrading from 0.2.0

[Update each Codex client](REFERENCE.md#updating-a-client) to forward
`CHANNEL_KEY_FILE` and `CHANNEL_STATE_DIR` to its tools and receiver.
Upgrading the service alone leaves the registration's old variable list in place.

Before downgrading a Codex client to 0.2.0,
[uninstall it with its installed harness](REFERENCE.md#uninstall), then
[install the 0.2.0 client](REFERENCE.md#client-installation). The 0.2.0 installer
refuses this release's registration, and its uninstaller leaves it behind.

## 0.2.0

### Upgrading from 0.1.x

The product Compose file moves to `.devcontainer/compose.channels.yml`.
In this release, `.devcontainer/docker-compose.yml` defines the generic
DevContainer service. Select the product file for each tree using the
[upgrade and rollback procedure](REFERENCE.md#upgrade-and-rollback). Check the
[Compose and Buildx requirements](README.md#requirements) before rebuilding.

For a closed-network upgrade, bring the two images and matching release tree
described in [Operating without internet access](REFERENCE.md#operating-without-internet-access).
Keep the existing instance settings and set the update-check overrides before
recreating the container if its network cannot reach the update servers.

[Update the client](REFERENCE.md#updating-a-client) to refresh an existing
Codex registration. The new registration passes the container's
`SKIP_CODEX_UPDATE` setting through to Codex session wakes. The update also
sets up the clone-local Git filter for a tracked configuration.
If installation enables the filter and reports a staged or committed server
block, review the diff, then stage and commit `.codex/config.toml` to remove
that block from the next revision. Earlier revisions keep their original content. Review the
[legacy registration cleanup limits](REFERENCE.md#what-installation-adds)
when taking a config from an earlier revision.

Before downgrading the client, uninstall its Codex registration with the
current harness, then install the older release. The older uninstaller
leaves the filtered registration, its ownership comment and the Git filter
in place. The filter can restore the registration on a subsequent Git checkout.

## 0.1.5

### Upgrading from 0.1.4 or earlier — join topics again and name each client

Topics joined with an earlier client are not remembered: after
[updating a client](REFERENCE.md#updating-a-client), its project has only the
[initial membership](REFERENCE.md#agent-tools), and a resumed session stops listening on its other topics
unless they hold unconfirmed work. Run `connect` once for each other topic.

`/help` step 1 requires a [display name](REFERENCE.md#display-name) for each
project and client; choose it before reinstalling.

Consumers of the former `channels connect` result key `topic` must use the
[`topics` result](REFERENCE.md#cli).

A client from an earlier release keeps working with this service until it is
updated. It ignores `to` and wakes for every new message.

## 0.1.2

### Upgrading from 0.1.1 or earlier — container rebuild required

The root `compose.yaml` is gone; use [the current Compose invocation](REFERENCE.md#configuration-devcontainerenv).

Before the upgrade procedure:

1. Find the project name the running service uses: `docker compose ls -a`
   prints it in the NAME column of the row whose CONFIG FILES lie in this
   repository. Earlier releases took it from the repository folder name.
2. In `.devcontainer/.env`, created by [Configuration](REFERENCE.md#configuration-devcontainerenv) if it is missing, set
   `COMPOSE_PROJECT_NAME` to that name; see the [volume identity constraint](REFERENCE.md#configuration-devcontainerenv).
3. If `.devcontainer/.env` sets `INSTANCE_NAME`, rename it to `CONTAINER_NAME`.
4. For another instance on the same Docker host, follow the
   [instance configuration](REFERENCE.md#configuration-devcontainerenv); the image is
   now named by `IMAGE_NAME` rather than by the project.

The [agent volumes](REFERENCE.md#upgrade-and-rollback) start empty on this
upgrade. To keep the old container's logins and sessions, close the agent
sessions, archive the folders listed there and `~/.claude.json` into the ignored
`.env/` folder before the upgrade and unpack the archive in the new container.

Read [REFERENCE.md § Privilege boundary](REFERENCE.md#privilege-boundary) before
upgrading a service that other computers reach.
