---
trigger: always_on
---
# Polyagent Channels development guide

Before writing, modifying, debugging or reviewing code, read and apply the [code guide and its specific exceptions](../../../map/CODE-GUIDE.md) under the [behavioral rules](../../../AGENTS.md#behavioral-rules).

Claude Code loads this project rule. Other clients can find it through [PROJECT.md](../../../PROJECT.md).

## Core principles

- **Used knowledge.** Documents, settings and notes hold what a reader acts on. History is not used knowledge.
- **Evidence from behavior.** A claim holds once the real behavior was run and observed.
- **No proof by form.** Counting items, checklists, gates and repeated audits do not show compliance.
- **Knowledge SoT/DAG.** Each fact has one owner; every other place links to it or is derived from it, and derivation runs one way. The aim is knowledge free of duplication and contradiction in meaning, which rewording sentences does not give.
- **Occam's razor.** Use the fewest mechanisms that meet the need; for code, the need includes the structure that the [behavioral rules](../../../AGENTS.md#behavioral-rules) require.
- **Concurrency.** State that several sessions or processes change at once stays correct; show it by running them together.
- **Concurrent throughput.** After a change the service still serves many sessions at once.

## Context

- Code and Compose originate behavior facts from executable definitions through shared run-time text, consuming surfaces, operator docs and entry-point docs. Summaries never supply evidence for their origin. Links serve for navigation only.
- `scripts/render_docs.py` derives `REFERENCE.md` (`reference`, using `scripts/REFERENCE.md.in`) from package, `pyproject.toml` and Compose defaults. It derives [Shared paths](../../../DEVCONTAINER-BASE.md#shared-paths) in `DEVCONTAINER-BASE.md` from `SHARED_PATHS` in `scripts/update_devcontainer_base.py` only. Edit those sources and regenerate from root using the `scripts/render_docs.py` command in [Verification](../../../REFERENCE.md#verification). `tests/test_documents.py` checks committed files. Other docs link rendered facts, and source links give provenance.
- Enforcing code owns shared validation limits and defaults. Keep only what readers need now, importing or generating required repetition.

| Owner | Responsibility |
| --- | --- |
| `harness.py` | First-connection and update procedure. `/help` points to the install result. |
| `stdio_tools.py` | Agent instructions and tool descriptions. CLI notices and hints use its policy. |
| `cli.py` | Option help and diagnostic actions. |
| `setup.py` | Client next step and removal notice. |
| `state_cleanup.py` | Uninstall state validation, idle lock cleanup and unconfirmed-work discard commands. |
| `agy_config.py` | Antigravity entries, ownership checks and receiver command. |
| `claude_config.py` | Claude settings, hook ownership and MCP tool registration. |
| `server.py` | HTTP, WebSocket and MCP protocol. |
| `client_config.py` | Shared root, restart and transport guidance for client surfaces. |
| `REFERENCE.md` | Configuration, lifecycle, membership, reception, storage, recovery and verification. Link internally to owning sections and to run-time owners. |
| `.devcontainer/.env.example` | Override form only. Deployed defaults live in `.devcontainer/docker-compose.yml` and explanations in `REFERENCE.md`. Python fallbacks apply outside Compose only and are never deployment defaults. |
| `UPGRADING.md` | Release-specific actions beyond `REFERENCE.md` only. |
| `PROJECT.md` | Known limits, [change guide](../../../PROJECT.md#change-guide), and links to `pyproject.toml` for version, operational owners, [map/AGENTS.md](../../../map/AGENTS.md) and [map/CONTEXT.md](../../../map/CONTEXT.md). |
| `README.md` | Scope, prerequisites, discovery and attribution, linking owners for procedures and limits. |
| [Code guide](../../../map/CODE-GUIDE.md) | Coding guidance and the limits of each named exception. |
| This guide | Product rules. Repeated items link to their owner. Apply [Knowledge SoT/DAG](#core-principles) everywhere, including here. |

- Upstream files hold shared governance, roles, skills, hooks and mirrors. For container setup in `AGENTS.md`, see [DEVCONTAINER-BASE.md](../../../DEVCONTAINER-BASE.md) (settings, Compose and base inputs).
- The advisory gate in `AGENTS.md` describes the push gate. Its upstream `REFERENCE §Hooks` citation links from [DevContainer lifecycle](../../../REFERENCE.md#devcontainer-lifecycle). See the [Claude](../../../.claude/hooks/pre-push-gate.sh) and [Codex](../../../.codex/hooks/pre-push-gate.sh) push gates.
- Test commands and the opt-in real-Redis suite live in [REFERENCE.md § Verification](../../../REFERENCE.md#verification), with tests under `tests/`.

## Development

Keep changes within the scope that [AGENTS.md § Automated workflow](../../../AGENTS.md#automated-workflow) sets for the request and avoid unrelated cleanup. State assumptions. Apply the [Core principles](#core-principles) when verifying results.

Use explicit failures and clear error boundaries. Keep secrets out of tracked files, logs and messages. Read the README for public use and [REFERENCE.md](../../../REFERENCE.md) for operating constraints. Use isolated synthetic test data. When a check needs an existing workload, observe its relevant characteristics without changing live state or copying live content, then reproduce them in isolation. At each milestone, inventory task-owned temporary resources (files, processes, worktrees and Docker resources), release only those no longer needed and verify what remains. Preserve live settings, rollback assets, requested evidence and others' work. Run checks appropriate to the changed behavior and report actual commands, results and limitations. Documentation work alone does not authorize source refactoring.

When planning and reviewing an integration, map each requested outcome to the environment and observation that can establish it. For deployment or cross-client claims use [Independent client verification](../../../REFERENCE.md#independent-client-verification). Give reviewers the original scope, actual changes and access to relevant sources and safe evidence. Ask them to identify missing scenarios and challenge the adequacy of the evidence, including after corrections. Report what a reviewer could not inspect. A passing suite or an agreement limited to previously reported defects leaves other claims open.

The supplied code guide is not a claim that current source mechanically satisfies every item. When an item conflicts with a required library interface or minimal standard idiom, surface the specific conflict and its consequences for resolution within the task's authorized scope; do not assume a blanket waiver or silently redefine the item.

**Release.** The operator approves each release, and that approval covers every step below. Bump `pyproject.toml` and re-render `REFERENCE.md` in `chore: release Channels X.Y.Z`. Push `main` and the annotated tag `vX.Y.Z` together (`--atomic` when supported), then confirm with `git ls-remote` that `refs/heads/main` and `refs/tags/vX.Y.Z^{}` both name the tested final commit. Only after that confirmation, verify that each earlier release commit is reachable from `main`, then delete every earlier tag locally and on the remote so the repository keeps only `vX.Y.Z` and `main` never stays ahead of the tag. Commit messages carry no `Claude-Session:` line. Close out by verifying that no stash, additional worktree, in-progress Git operation or running `git` process exists and inspecting the unreachable object list (`git fsck --full --unreachable --no-reflogs`), then prune those objects in the working repository; defer the pruning while any listed object is unaccounted for or concurrent writes cannot be excluded.

## Licensing and attribution

Preserve the notices and distribution locations specified in [README.md § License & attribution](../../../README.md#license--attribution).
