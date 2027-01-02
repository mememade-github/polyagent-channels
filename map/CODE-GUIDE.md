# Channels code guide

## Specific guide conflicts

The following exceptions retain existing Python/library idioms at the named boundaries. They do not waive the guide for other code or declare the remaining code smells resolved. These exceptions apply only to the named project guidance. Apply the [behavioral rules](../AGENTS.md#behavioral-rules) in their stated order of precedence and handle any violation under [Automated workflow](../AGENTS.md#automated-workflow). Module names below refer to the product's Python package.

| Rule | Location and reason | Consequence and limit |
| --- | --- | --- |
| [S004](#s004) | `persistence.MessageHistory.publish` uses the storage bound to its instance. `persistence.lease_session` takes the application's Redis client first. Both accept one parameter per wire field. FastMCP derives the `publish` schema from its signature and HTTP routes pass validated JSON fields as keywords. | Keep the injected client separate from the wire fields. Limit this exception to that dependency and the fields exposed by these operations. |
| [C009](#c009) | `persistence.Storage` is an immutable input record. The Redis client, retention days and byte limit belong to the same application. The startup check, sweep and requests must all use that same snapshot. | Keep those inputs together. Passing them independently would let a caller apply another application's limits to this client's data. Keep behavior outside the record. |
| [C009](#c009) | `auth.CredentialAuth` stores the downstream ASGI application, expected authorization header and body limit. These three values serve one authentication boundary; a class is a standard ASGI middleware idiom, though ASGI does not require this storage layout. | Keep these three fields together. Splitting them into single-field wrappers would add indirection without separating a responsibility. This exception is specific to this middleware. |
| [C005](#c005), [C010](#c010) | `persistence.MessageHistory.publish`/`receive` exchange strings, numbers, dictionaries and lists with Redis, JSON and FastMCP. `exchange.new_state`/`validate_state` use a JSON state document. `notification.next_notice` compares saved cursor strings with the wire page and `notification.message_for_session` reads the recipient and sender fields from those JSON messages. `cli.write_record` writes `last-hook.json` and its `outage` entry through `exchange.write_state`. On read, `exchange.read_session_callback` checks `session_id` (used by `cli.last_callback`) and `cli.recorded_outage` extracts `outage` fields. During cleanup, `state_cleanup.valid_diagnostic` validates `last-hook.json`. `agy_config` and `claude_config` read and update the native hook and tool JSON objects that `setup` writes, and `agy_config.removal_decisions` and `claude_config.remaining_entries` / `claude_settings_removed` preserve unrelated entries during removal. At the Claude CLI boundary only, `claude_config` validates subprocess exit codes, stdout and stderr directly as Python `int`, `bytes` and decoded `str`. The announced `topics` list and `membership` joined-topics file are JSON at their boundary and validated there. `cli.read_shown_rows` and the functions it calls page through the service's JSON message pages and cursor strings; `cli.name_check` and the functions it calls read the service's JSON session list from the `peers` output of a child process. | Preserve the wire and stored shapes and their boundary validation. Do not introduce wrappers that only unwrap for serialization. This does not excuse missing validation or unrelated groups of domain data. |
| [C005](#c005), [C010](#c010) | Wire-format limits and defaults in `identity` and `persistence`, Redis transport settings in `persistence`, the subscription timeout in `server`, the CLI subprocess deadline and report timing in `supervision`, the registry timeout in `claude_config`, the client root in `client_config`, the client deadlines, hook and WebSocket buffers and receive page budgets in `cli`, the archive member that carries the client version and the name-check timeout, row bound and child output encoding in `cli`, and shared run-time text in `stdio_tools`, `cli`, `setup` and `client_config` feed validation, library defaults and rendered output directly. | Keep these boundary constants as strings, numbers or a plain lookup table; wrapping them would only require unwrapping for regex, argument parsing or formatting. Limited to these shared boundary definitions. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010), [behavior selection](#behavior-selection) | `scripts/render_docs.py` consumes module dictionaries, argparse namespaces and Path interfaces to render text. `re.sub` requires a replacement callback for named substitutions; help capture and validation keep exception handling inside temporary context overrides. | Keep these library interfaces and serialized values at the documentation boundary; wrapper objects or split cleanup scopes would obscure the derivation. This covers the renderer only, not product domain data or behavior selection. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010) | `scripts/update_devcontainer_base.py` reads NUL-delimited Git tree records and retains mode and blob strings until writing each file; `tests/test_devcontainer_base.py` compares the JSON lock with dictionaries keyed by Git path strings. The importer keeps per-record validation with its loops and uses standard Path and subprocess interfaces directly. | Keep these serialized values, collections and direct library calls at the Git, JSON and filesystem boundaries. Wrappers would add conversions at those same boundaries; splitting per-record checks would separate a record from its failure. Limited to the base importer and lock test. |
| [C005](#c005), [C006](#c006), [C010](#c010) | The local link check in `tests/test_documents.py` reads Git paths, the base lock and Markdown via Path, MarkdownIt, BeautifulSoup and urlsplit. It checks the index before resolving links and keeps relative path resolution beside the fragment check. | Use the libraries' paths, URL fields, text and collections directly in that test. Wrapping these values would obscure which checkout and page own a target. |
| [C009](#c009), [C011](#c011) | `codex_git.CodexGit` stores the frozen worktree, common Git directory, project and client wrapper paths alongside operational Git methods. Its properties derive Git paths, rules, prefixes and driver identity from those four inputs. | Keep these four frozen paths together. The properties compute Git boundary values and expose no mutable state. This exception covers only those four fields and derived properties and does not waive `CodexGit`'s operational methods. |
| [C003](#c003), [C005](#c005), [C006](#c006), [C010](#c010) | `codex_git` uses standard subprocess, Path and ZIP interfaces and retains Git's bytes, modes, object IDs, config strings and settings map at those boundaries. Index refresh keeps locking, copying and publication in one cleanup scope. `codex_config` uses the TOML parser's dictionaries, scalars and text and records owned shapes in tuples. | Keep the serialized forms at these boundaries. Wrappers would require conversions back to the same types, and splitting index cleanup would obscure lock ownership. Limited to Git, archive and TOML integration and their shared run-time text. |
| [Behavior selection](#behavior-selection) | `cli.reception_with_binding`, `agy_reception_report`, `agy_receiver_snapshot` and `probe_agy_receiver` pass the callback reader so an Antigravity probe can read the record under the same directory lock as the receiver slot. | Limit the reader to `exchange.read_session_callback`, `checked_session_callback` and `closing_session_callback`. Reading before the lock could pair a record with a different owner. |
| [Behavior selection](#behavior-selection) | `agy_config.owned_documents` validates both project documents during planning before either file changes. `setup.agy_removal_plan` binds the hooks removal step with `partial` and passes a no-op callback for that inner step so `setup.apply_removal` updates or removes `.agents/hooks.json` before `.agents/mcp_config.json`. | Keep this callback limited to ordering removal of the two validated files. Ownership validation in `agy_config.owned_documents` during planning must continue to block both file changes when either document fails. |
| [Flag arguments](#flag-arguments) | `codex_config.add_registration(..., filtered=...)` selects whether a new registration carries Git-filter ownership metadata and whether an owned plain block migrates to that form. Both paths share TOML validation and block replacement; the filter needs the added setting and separator recorded in the file after Git rewrites it. | Keep this choice at the shared registration transformation. Limited to the ownership representation and its migration, not new behavior flags. |
| [C003](#c003), [C004](#c004) | `setup.atomic_write` nests file ownership inside `try`/`finally`; `exchange.acquire_lock` and `setup.directory_lock` nest the inode re-check inside descriptor cleanup. `server.lifespan` nests task lifetime and cancellation; `auth.load_key` uses `try`/`except`/`else` to write only a newly created key. | Keep resource acquisition, cleanup and exception scope visible together. Limit this exception to these resource lifetimes and the successful key creation branch. |
| [C006](#c006), [C011](#c011) | `client_config.service_url` reads `urlsplit` properties; `cli.DirectConnect` reads the status of websockets' `InvalidStatus` response; `server.channel_request`, `cursor`, `subscribe` and `stream_messages` use Starlette request and WebSocket attributes; `native_settings.canonical_path` uses chained `Path` transformations; `cli.outage_cause` and `cli.main` read the status of httpx's `HTTPStatusError` response; `cli.announcement` reads a client pointer's `lstat().st_mtime_ns` and `exchange.read_client_pointer` reads `read_text().strip()` for `cli.announcement` and `cli.current_client_session`; `harness.download` reads Starlette's `request.url.path`, and `harness.artifact_digest` reads the `stat()` fields `st_size` and `st_mtime_ns`. | Use the libraries' public interfaces directly. Wrapper getters and temporary variables added solely to count dots would obscure those interfaces; this does not permit exposing product internals through new getters. |
| [S010](#s010) | `client_config.ConfigError` subclasses carry distinct diagnostic codes; `server.RequestTooLarge`, `exchange.ExchangeMismatch`, `exchange.ExchangeAlreadyOpen`, `exchange.SessionTopicLimit`, `setup.ManifestInvalid`, `claude_config.RegistryError`, `cli.HookInputRequired`, `codex_config.SetupError`, `persistence.StorageStateError` and `stdio_tools.InvalidParams` distinguish catchable failures. | Retain named exception types for error routing. They are not placeholder domain classes and must not accumulate unrelated state. |
| [C009](#c009) | `cli.TrackedTopicRead` stores the saved topic file path (`_path`) and the initial state (`_before`) captured together by one lookup at the start of a read. Filtering, eviction checks and redelivery marking use `_before` throughout the read, while settlement locks `_path` and merges against the latest state there; a concurrent `ack` can change the pending set and a concurrent `close` can remove the file before settlement, so separating or re-looking up these two values would change the read's contract. | Keep only these two fields from the same initial topic lookup together in `cli.TrackedTopicRead`. Do not add other state or re-lookup behavior, and do not extend this exception to other read modes or classes. |
| [S010](#s010) | `cli.DirectConnect` subclasses websockets' `connect` only to override `process_redirect`, the hook through which the library decides whether to follow a redirect. | Keep it stateless and limited to refusing redirects, so the shared key never reaches another address. |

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
- <a id="c002"></a>**C002.** Check code coverage; interpret it under [Evidence from behavior and No proof by form](../.claude/rules/project/polyagent-channels.md#core-principles).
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
- For simplicity and reducing complexity, apply [Occam's razor](../.claude/rules/project/polyagent-channels.md#core-principles).
- Leave code cleaner than you found it, within the [Development scope](../.claude/rules/project/polyagent-channels.md#development).
- Always find the root cause of a problem.

#### Design rules

- Keep data at a high level of abstraction.
- Prefer polymorphism to `if/else` or `switch/case`; [C004](#c004) governs `else` use.
- Separate multithreading code.
- For avoiding overdesign, apply [S011](#s011) and [Occam's razor](../.claude/rules/project/polyagent-channels.md#core-principles).
- <a id="dependency-injection"></a>Use dependency injection.
- Classes should know only their direct dependencies.

#### Improving understanding

- Be consistent: apply a chosen approach consistently wherever it is used.
- For explanatory variables and encapsulated boundary conditions, see [behavioral rule 6](../AGENTS.md#6-clean-code-craft).
- For dedicated objects instead of primitives, see [C005](#c005).
- <a id="logical-dependency"></a>Avoid logical dependencies: do not write a method that depends on something else in the same class to work correctly.
- Avoid negative conditions.

#### Naming rules

- For clear, meaningfully distinct, pronounceable and searchable names, see [behavioral rule 6](../AGENTS.md#6-clean-code-craft).
- Replace magic numbers (numeric literals embedded in code) with named constants.
- Avoid encodings: do not add prefixes or type information to names.

#### Function rules

- For function size, see [C008](#c008).
- A function should perform one operation.
- For descriptive function names, see [Naming rules](#naming-rules).
- For fewer arguments, see [S004](#s004).
- For side effects, see [behavioral rule 6](../AGENTS.md#6-clean-code-craft).
- <a id="flag-arguments"></a>Do not use flag arguments.

#### Comment rules

- Express intent in code whenever possible.
- For repeating information, apply [Knowledge SoT/DAG](../.claude/rules/project/polyagent-channels.md#core-principles).
- Do not add noise.
- Do not add comments at closing braces.
- For commented-out code and comments that explain intent or warn of consequences, see [behavioral rule 6](../AGENTS.md#6-clean-code-craft).
- Use comments to clarify meaning.

#### Source code structure

- For blank lines between concepts, vertical closeness of related, similar and dependent code, variables declared near their use, whitespace grouping and indentation, see [behavioral rule 6](../AGENTS.md#6-clean-code-craft).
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

- Follow [behavioral rule 5](../AGENTS.md#5-lean-falsification-and-mandatory-double-check) when writing or reviewing tests.

#### Code smells

- Rigidity: see [S006](#s006) for changes that spread through the code.
- Fragility: a small change can break the code.
- Immobility: reusing part of the code in another project carries a high risk.
- Needless complexity: see [Occam's razor](../.claude/rules/project/polyagent-channels.md#core-principles).
- Needless repetition: see [S001](#s001).
- Opacity: code is difficult to understand. These are code guidelines.
