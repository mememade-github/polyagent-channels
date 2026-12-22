---
trigger: always_on
---
# Polyagent Channels development guide

Governance for any coding agent working in this repository. Claude Code loads this project rule. Other clients can find it through [PROJECT.md](../../../PROJECT.md).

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
| This guide | Product rules. Repeated items link to their owner. Specific guide conflicts owns named exceptions only. Apply [Knowledge SoT/DAG](#core-principles) everywhere, including here. |

- Upstream files hold shared governance, roles, skills, hooks and mirrors. For container setup in `AGENTS.md`, see [DEVCONTAINER-BASE.md](../../../DEVCONTAINER-BASE.md) (settings, Compose and base inputs).
- The advisory gate in `AGENTS.md` describes the push gate. Its upstream `REFERENCE §Hooks` citation links from [DevContainer lifecycle](../../../REFERENCE.md#devcontainer-lifecycle). See the [Claude](../../../.claude/hooks/pre-push-gate.sh) and [Codex](../../../.codex/hooks/pre-push-gate.sh) push gates.
- Test commands and the opt-in real-Redis suite live in [REFERENCE.md § Verification](../../../REFERENCE.md#verification), with tests under `tests/`.

## Development

Keep changes within the scope that [AGENTS.md § Automated workflow](../../../AGENTS.md#automated-workflow) sets for the request and avoid unrelated cleanup. State assumptions. Apply the [Core principles](#core-principles) when verifying results and the [supplied code guide](#supplied-code-guide) under the [behavioral rules](../../../AGENTS.md#behavioral-rules) when implementing or reviewing code.

Use explicit failures and clear error boundaries. Keep secrets out of tracked files, logs and messages. Read the README for public use and [REFERENCE.md](../../../REFERENCE.md) for operating constraints. Use isolated synthetic test data. When a check needs an existing workload, observe its relevant characteristics without changing live state or copying live content, then reproduce them in isolation. At each milestone, inventory task-owned temporary resources (files, processes, worktrees and Docker resources), release only those no longer needed and verify what remains. Preserve live settings, rollback assets, requested evidence and others' work. Run checks appropriate to the changed behavior and report actual commands, results and limitations. Documentation work alone does not authorize source refactoring.

When planning and reviewing an integration, map each requested outcome to the environment and observation that can establish it. For deployment or cross-client claims use [Independent client verification](../../../REFERENCE.md#independent-client-verification). Give reviewers the original scope, actual changes and access to relevant sources and safe evidence. Ask them to identify missing scenarios and challenge the adequacy of the evidence, including after corrections. Report what a reviewer could not inspect. A passing suite or an agreement limited to previously reported defects leaves other claims open.

The supplied code guide is not a claim that current source mechanically satisfies every item. When an item conflicts with a required library interface or minimal standard idiom, surface the specific conflict and its consequences for resolution within the task's authorized scope; do not assume a blanket waiver or silently redefine the item.

**Release.** The operator approves each release, and that approval covers every step below. Bump `pyproject.toml` and re-render `REFERENCE.md` in `chore: release Channels X.Y.Z`. Push `main` and the annotated tag `vX.Y.Z` together (`--atomic` when supported), then confirm with `git ls-remote` that `refs/heads/main` and `refs/tags/vX.Y.Z^{}` both name the tested final commit. Only after that confirmation, verify that each earlier release commit is reachable from `main`, then delete every earlier tag locally and on the remote so the repository keeps only `vX.Y.Z` and `main` never stays ahead of the tag. Commit messages carry no `Claude-Session:` line. Close out by verifying that no stash, additional worktree, in-progress Git operation or running `git` process exists and inspecting the unreachable object list (`git fsck --full --unreachable --no-reflogs`), then prune those objects in the working repository; defer the pruning while any listed object is unaccounted for or concurrent writes cannot be excluded.

## Licensing and attribution

Preserve the notices and distribution locations specified in [README.md § License & attribution](../../../README.md#license--attribution).

## Specific guide conflicts

The following exceptions retain existing Python/library idioms at the named boundaries. They do not waive the guide for other code or declare the remaining code smells resolved. These exceptions apply only to the named project guidance. Apply the [behavioral rules](../../../AGENTS.md#behavioral-rules) in their stated order of precedence and handle any violation under [Automated workflow](../../../AGENTS.md#automated-workflow). Module names below refer to the product's Python package.

| Rule | Location and reason | Consequence and limit |
| --- | --- | --- |
| [S004](#s004) | `persistence.publish` and `persistence.lease_session` take one keyword per wire field: FastMCP derives the `publish` tool schema from its signature, and HTTP routes pass validated JSON objects as keywords. | An optional wire field adds a parameter. This covers wire fields only, never behavior flags. |
| [C009](#c009) | `auth.CredentialAuth` stores the downstream ASGI application, expected authorization header and body limit. These three values serve one authentication boundary; a class is a standard ASGI middleware idiom, though ASGI does not require this storage layout. | Keep these three fields together. Splitting them into single-field wrappers would add indirection without separating a responsibility. This exception is specific to this middleware. |
| [C005](#c005), [C010](#c010) | `persistence.publish`/`receive` exchange strings, numbers, dictionaries and lists with Redis, JSON and FastMCP. `exchange.new_state`/`validate_state` use a JSON state document. `cli.write_record` writes `last-hook.json` and its `outage` entry through `exchange.write_state`. On read, `exchange.read_session_callback` checks `session_id` (used by `cli.last_callback`) and `cli.recorded_outage` extracts `outage` fields. During cleanup, `state_cleanup.valid_diagnostic` validates `last-hook.json`. `agy_config` and `claude_config` read and update the native hook and tool JSON objects that `setup` writes, and `agy_config.removal_decisions` and `claude_config.remaining_entries` / `claude_settings_removed` preserve unrelated entries during removal. The announced `topics` list and `membership` joined-topics file are JSON at their boundary and validated there. `cli.read_shown_rows` and the functions it calls page through the service's JSON message pages and cursor strings; `cli.name_check` and the functions it calls read the service's JSON session list from the `peers` output of a child process. | Preserve the wire and stored shapes and their boundary validation. Do not introduce wrappers that only unwrap for serialization. This does not excuse missing validation or unrelated groups of domain data. |
| [C005](#c005), [C010](#c010) | Wire-format limits and defaults in `identity` and `persistence`, the client root in `client_config`, the receive page budgets `PAGE_BYTES` and `CLIENT_PAGE_BYTES` in `cli`, the archive member that carries the client version and the name-check timeout, row bound and child output encoding in `cli`, and shared run-time text in `stdio_tools`, `cli`, `setup` and `client_config` feed validation, library defaults and rendered output directly. | Keep these boundary constants as strings, numbers or a plain lookup table; wrapping them would only require unwrapping for regex, argument parsing or formatting. Limited to these shared boundary definitions. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010), [behavior selection](#behavior-selection) | `scripts/render_docs.py` consumes module dictionaries, argparse namespaces, AST nodes and Path interfaces to render text. `re.sub` requires a replacement callback for named substitutions; help capture and validation keep exception handling inside temporary context overrides. | Keep these library interfaces and serialized values at the documentation boundary; wrapper objects or split cleanup scopes would obscure the derivation. This covers the renderer only, not product domain data or behavior selection. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010) | `scripts/update_devcontainer_base.py` reads NUL-delimited Git tree records and retains mode and blob strings until writing each file; `tests/test_devcontainer_base.py` compares the JSON lock with dictionaries keyed by Git path strings. The importer keeps per-record validation with its loops and uses standard Path and subprocess interfaces directly. | Keep these serialized values, collections and direct library calls at the Git, JSON and filesystem boundaries. Wrappers would add conversions at those same boundaries; splitting per-record checks would separate a record from its failure. Limited to the base importer and lock test. |
| [C009](#c009), [C011](#c011) | `codex_git.CodexGit` stores the frozen worktree, common Git directory, project and client wrapper paths alongside operational Git methods. Its properties derive Git paths, rules, prefixes and driver identity from those four inputs. | Keep these four frozen paths together. The properties compute Git boundary values and expose no mutable state. This exception covers only those four fields and derived properties and does not waive `CodexGit`'s operational methods. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010) | `codex_git` uses standard subprocess, Path and ZIP interfaces and retains Git's bytes, modes, object IDs, config strings and settings map at those boundaries. Index refresh keeps locking, copying and publication in one cleanup scope. `codex_config` uses the TOML parser's dictionaries, scalars and text and records owned shapes in tuples. | Keep the serialized forms at these boundaries. Wrappers would require conversions back to the same types, and splitting index cleanup would obscure lock ownership. Limited to Git, archive and TOML integration and their shared run-time text. |
| [Behavior selection](#behavior-selection) | `agy_config.owned_documents` validates both project documents during planning before either file changes. `setup.agy_removal_plan` binds the hooks removal step with `partial` and passes a no-op callback for that inner step so `setup.apply_removal` updates or removes `.agents/hooks.json` before `.agents/mcp_config.json`. | Keep this callback limited to ordering removal of the two validated files. Ownership validation in `agy_config.owned_documents` during planning must continue to block both file changes when either document fails. |
| [Flag arguments](#flag-arguments) | `codex_config.add_registration(..., filtered=...)` selects whether a new registration carries Git-filter ownership metadata and whether an owned plain block migrates to that form. Both paths share TOML validation and block replacement; the filter needs the added setting and separator recorded in the file after Git rewrites it. | Keep this choice at the shared registration transformation. Limited to the ownership representation and its migration, not new behavior flags. |
| [C003](#c003), [C004](#c004) | `setup.atomic_write` nests file ownership inside `try`/`finally`; `exchange.acquire_lock` and `setup.directory_lock` nest the inode re-check inside descriptor cleanup; `server.lifespan` nests task lifetime and cancellation; `auth.load_key` uses `try`/`except`/`else` to write only a newly created key. | Keep resource acquisition, cleanup and exception scope visible together. Limit this exception to these resource lifetimes and the successful key creation branch. |
| [C006](#c006), [C011](#c011) | `client_config.service_url` reads `urlsplit` properties; `cli.DirectConnect` reads the status of websockets' `InvalidStatus` response; `server.messages` and `subscribe` use Starlette request/WebSocket attributes; `native_settings.canonical_path` uses chained `Path` transformations; `cli.outage_cause` and `cli.main` read the status of httpx's `HTTPStatusError` response; `cli.announcement` reads a client pointer's `lstat().st_mtime_ns` and `exchange.read_client_pointer` reads `read_text().strip()` for `cli.announcement` and `cli.current_client_session`; `harness.download` reads Starlette's `request.url.path`, and `harness.artifact_digest` reads the `stat()` fields `st_size` and `st_mtime_ns`. | Use the libraries' public interfaces directly. Wrapper getters and temporary variables added solely to count dots would obscure those interfaces; this does not permit exposing product internals through new getters. |
| [S010](#s010) | `client_config.ConfigError` subclasses carry distinct diagnostic codes; `server.RequestTooLarge`, `exchange.ExchangeMismatch`, `exchange.ExchangeAlreadyOpen`, `exchange.SessionTopicLimit` and `stdio_tools.InvalidParams` distinguish catchable failures. | Retain named exception types for error routing. They are not placeholder domain classes and must not accumulate unrelated state. |
| [Flag arguments](#flag-arguments) | `cli.report_page`, `read_shown_rows`, `collect_shown_rows` and `shown_by_read` take `default_read`. A default read and a `--cursor` history read share one paging and reporting path and differ only in which rows they show and whether they record delivery. Separate paths would duplicate the paging limits, and selecting the filter by passing a function conflicts with [behavior selection](#behavior-selection). | Keep the two read modes on one path so paging limits and the result shape cannot drift apart. This covers `default_read` only, not new flags. |
| [S010](#s010) | `cli.DirectConnect` subclasses websockets' `connect` only to override `process_redirect`, the hook through which the library decides whether to follow a redirect. | Keep it stateless and limited to refusing redirects, so the shared key never reaches another address. |
| [Flag arguments](#flag-arguments) | `cli.run_receiver(options, join_default, redeliver)` takes the start flags selected by `SessionStart.source` (startup, resume or compact) and `watch --redeliver`. `cli.watch_agy` passes `join_default=True` and the requested redelivery mode to the same receiver. Both apply after acquiring the single receiver slot. `redeliver` runs before the retry loop. In `cli.watch_cycles`, `join_default` initializes `ReceiverTopics`. Its `prepare` method retries the initial join until it succeeds. Later poll failures leave that join intact. | Separate entry points would duplicate slot acquisition and the retry loop. Limited to `join_default` and `redeliver`. A new start condition needs its own review. |
| [Dependency injection](#dependency-injection), [logical dependency](#logical-dependency) | `persistence.configure_storage()` sets the module's Redis client and storage limits with `global`, once, from `server.create_app()`. FastMCP's `mcp.tool()` registers module functions and `StreamableHTTPSessionManager.run()` runs once per process, so the service is a single module-level application and passing a storage object would not make it reusable. | `create_app()` is the only caller and this is the package's only `global`. A second `create_app()` in one process is unsupported. Tests replace `persistence.redis` directly. |
| [One assertion](#one-assert) | A test may compare the outcomes of one behavior as one tuple, `assert (a, b) == (x, y)`; pytest's assertion rewriting reports which element differs. `tests/test_identity_conversations.py::test_shared_auth_never_looks_up_redis_identity` also checks the response and that Redis identity lookup was never awaited in the same request. | A tuple holds only the outcomes of one behavior, including the setup checks it depends on; independently triggered behaviors get their own tests. Do not chain conditions with `and` in one assert, and do not split a scenario solely to satisfy an assertion count. |

## Supplied code guide

### Code smells — causes

- <a id="s001"></a>**S001. Duplicated functionality.** Data or code is written more than once.
- <a id="s002"></a>**S002. Long methods.** Apply [C008](#c008) to methods.
- <a id="s003"></a>**S003. Large classes.** Too many attributes and methods; apply [C008](#c008) and [C009](#c009).
- <a id="s004"></a>**S004. Too many parameters.** Keep method parameter lists small.
- <a id="s005"></a>**S005. More than one reason to change.** A class must have one kind of responsibility and therefore one reason to change.
- <a id="s006"></a>**S006. Changes spread across classes.** Changing one class requires changes in several others.
- <a id="s007"></a>**S007. Data clumps.** Data that belongs together is not in one class.
- <a id="s008"></a>**S008. Primitive obsession.** See [C005](#c005).
- <a id="s009"></a>**S009. Switch statements.** For behavior selected with `switch` or `if`, see [Design rules](#design-rules).
- <a id="s010"></a>**S010. Lazy classes.** A class has too little behavior to justify its existence.
- <a id="s011"></a>**S011. Speculative generality.** Generalization assumes that an extension will be needed someday.
- <a id="s012"></a>**S012. Inconsistent class interfaces.** A class has an unsuitable interface.
- <a id="s013"></a>**S013. Incomplete library classes.** An existing library class is difficult to use.
- <a id="s014"></a>**S014. Parallel inheritance.** Adding a subclass requires another subclass elsewhere in the hierarchy.
- <a id="s015"></a>**S015. Explanatory comments.** Detailed comments compensate for shortcomings in the code; see [Comment rules](#comment-rules).

### Checklist — solution alternatives

- <a id="c001"></a>**C001.** Commit only one feature addition or one refactoring at a time.
- <a id="c002"></a>**C002.** Check code coverage; interpret it under [Evidence from behavior and No proof by form](#core-principles).
- <a id="c003"></a>**C003.** Use only one level of indentation per method.
- <a id="c004"></a>**C004.** Do not use the `else` keyword.
- <a id="c005"></a>**C005.** Wrap all primitives, such as `int`, and strings in dedicated objects.
- <a id="c006"></a>**C006.** Use only one dot per line.
- <a id="c007"></a>**C007.** Do not abbreviate names.
- <a id="c008"></a>**C008.** Keep every entity small.
- <a id="c009"></a>**C009.** Do not use classes with **two or more** instance variables.
- <a id="c010"></a>**C010.** Use first-class collections.
- <a id="c011"></a>**C011.** Do not use getters, setters or properties.

### Clean Code

#### General rules

- Follow standard language and library conventions: coding style agreements that make code easy to read and maintain.
- For simplicity and reducing complexity, apply [Occam's razor](#core-principles).
- Leave code cleaner than you found it, within the [Development scope](#development).
- Always find the root cause of a problem.

#### Design rules

- Keep data at a high level of abstraction.
- Prefer polymorphism to `if/else` or `switch/case`; [C004](#c004) governs `else` use.
- Separate multithreading code.
- For avoiding overdesign, apply [S011](#s011) and [Occam's razor](#core-principles).
- <a id="dependency-injection"></a>Use dependency injection.
- Classes should know only their direct dependencies.

#### Improving understanding

- Be consistent: apply a chosen approach consistently wherever it is used.
- For explanatory variables and encapsulated boundary conditions, see [behavioral rule 6](../../../AGENTS.md#6-clean-code-craft).
- For dedicated objects instead of primitives, see [C005](#c005).
- <a id="logical-dependency"></a>Avoid logical dependencies: do not write a method that depends on something else in the same class to work correctly.
- Avoid negative conditions.

#### Naming rules

- For clear, meaningfully distinct, pronounceable and searchable names, see [behavioral rule 6](../../../AGENTS.md#6-clean-code-craft).
- Replace magic numbers (numeric literals embedded in code) with named constants.
- Avoid encodings: do not add prefixes or type information to names.

#### Function rules

- For function size, see [C008](#c008).
- A function should perform one operation.
- For descriptive function names, see [Naming rules](#naming-rules).
- For fewer arguments, see [S004](#s004).
- For side effects, see [behavioral rule 6](../../../AGENTS.md#6-clean-code-craft).
- <a id="flag-arguments"></a>Do not use flag arguments.

#### Comment rules

- Express intent in code whenever possible.
- For repeating information, apply [Knowledge SoT/DAG](#core-principles).
- Do not add noise.
- Do not add comments at closing braces.
- For commented-out code and comments that explain intent or warn of consequences, see [behavioral rule 6](../../../AGENTS.md#6-clean-code-craft).
- Use comments to clarify meaning.

#### Source code structure

- For blank lines between concepts, vertical closeness of related, similar and dependent code, variables declared near their use, whitespace grouping and indentation, see [behavioral rule 6](../../../AGENTS.md#6-clean-code-craft).
- Order functions downward from callers to the functions they call.
- For short code units, see [C008](#c008).
- Do not align code horizontally.

#### Objects and data structures

- Hide internal structure.
- Prefer data structures.
- Do not mix objects and data structures into hybrids.
- For size, see [C008](#c008).
- For a single responsibility, see [S005](#s005).
- For instance-variable count, see [C009](#c009).
- Base classes should not know the internals of the objects they manipulate.
- <a id="behavior-selection"></a>Prefer more methods to passing code into a method to select its behavior.
- Prefer instance methods to static methods.

#### Tests

- <a id="one-assert"></a>One assertion per test, interpreted under [No proof by form](#core-principles) and the [project guidance on grouping observations](#specific-guide-conflicts).
- For readable, fast, independent and repeatable tests, see [behavioral rule 5](../../../AGENTS.md#5-lean-falsification-and-mandatory-double-check).

#### Code smells

- Rigidity: see [S006](#s006) for changes that spread through the code.
- Fragility: a small change can break the code.
- Immobility: reusing part of the code in another project carries a high risk.
- Needless complexity: see [Occam's razor](#core-principles).
- Needless repetition: see [S001](#s001).
- Opacity: code is difficult to understand. These are code guidelines.
