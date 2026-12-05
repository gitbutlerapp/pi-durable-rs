# Rust port of pi-durable: plan

Status: investigation, plan and runbook. Nothing is built yet. Written 2026-12-01 against the pi clone at `0b251093e` (main, version 1.7.0 plus unreleased changes) and the agent app at its current main. All numbers come from the files in `evidence/`, which also holds the scripts that produced them.

## Summary

- The agent app needs much less than "pi-durable and everything it depends on". Durable imports 6 small modules of Chord (5,774 lines of Chord's 83,419), and the app's traffic uses two of pi-ai's providers. A port that runs the app is about 75,000 lines of TypeScript source and about 3,400 upstream test cases. Full parity as decided (all pi-ai providers and JSONL storage added, no StoreStorage) is about 90,000 lines. Section 2 marks every upstream package and module in or out; out-of-scope code is never ported, and the sync process ignores commits that touch only it.
- The storage format is plain SQLite with JSON text in it. A Rust implementation can read and write it exactly. The work is in the details: JSON key order, JS number formatting, UTF-16 string lengths, record and document versions, and the three schema migrations. Upstream already has a storage conformance suite (`packages/durable/src/testing/storage-conformance.ts`, 2,045 lines) that a Rust storage can run against.
- The hard part is the Harness: the scheduler, the Session's mutation line and group commit. Their correctness depends on JavaScript's single-threaded event loop. The Rust version runs that core on one thread per Harness and proves equivalence with differential tests against the TypeScript code.
- Codemode can reuse the exact `quickjs.wasm` from `quickjs-wasi` 3.6.2 under wasmtime, which the app already uses. Same engine and prelude means the same VM fingerprint, so codemode journals written by Node replay in Rust. Images reuse `pi-images`, which is already Rust.
- Upstream moves fast. In November the ported paths got 157 commits (12,117 lines added, 4,401 removed in source). pi shipped 15 releases between 2026-10-01 and 2026-11-27, and 8 of durable's 12 changelog versions list breaking changes. Three SQLite schema versions in ten weeks. Keeping a port in sync is a standing job of several agent tasks per day, so the repo layout mirrors upstream file for file to make each port mechanical.
- The app's patch to pi-durable (728 lines, six changes) is not upstream. It should go upstream before the port starts, or both the Node and the Rust side carry it forever.
- `RUNBOOK.md` turns phases 0 to 5 into 117 tasks of about an hour each (`tasks.toml`) that a supervisor chat runs from "go" to "stop", four agents at a time, each in its own git worktree, with nothing waiting on David. Every landing records a score (upstream cases passing, differential tests passing, end-to-end scenarios matching TypeScript). The simulation gives about 53 hours of running time at 4 slots, before audits and usage limits.
- Switching the app over can't be gradual per feature, because one process must own the Harness and the database. It can be gradual per instance: a ported app server runs a secondary instance (dev, the Linux box) on the same database format, then main. Switching back means starting the Node server again.

## 1. Scope

### Package sizes

Source lines exclude tests. Test cases are counted as `it(`/`test(` calls (`evidence/sizes.txt`, `evidence/tests.txt`, `evidence/exports.txt`).

| Package | Src lines | Test files | Test cases | Exported names | Internal deps | External deps |
| --- | ---: | ---: | ---: | ---: | --- | --- |
| pi-durable | 36,529 | 110 | 1,623 | 398 (22 entry points) | chord, pi-ai, pi-codemode, pi-schema, pi-telemetry, pi-images | photon 0.3.3, diff |
| chord | 83,419 | 310 | 4,316 | 814 (26 entry points) | pi-schema, pi-telemetry | |
| pi-ai | 30,127 | 202 | 2,173 | 698 (12 entry points) | pi-schema, pi-telemetry | Anthropic, OpenAI, Google, AWS Bedrock SDKs, partial-json |
| pi-codemode | 3,051 | 6 | 109 | 156 | none | quickjs-wasi 3.6.2 |
| pi-schema | 4,852 | 8 | 329 | 39 | none | none |
| pi-telemetry | 1,630 | 6 | 33 | 65 | none | none |
| pi-mcp | 5,800 | 18 | 177 | 172 | pi-schema | cross-spawn |
| pi-agent-core | 2,549 | 5 | 89 | 44 | pi-ai | |
| pi-coding-agent | 83,206 | 383 | 3,132 | 470 | most others, tui | many |

The app also uses pi-mcp and a few functions of pi-coding-agent. pi-agent-core and pi-tui are not used by durable or the app's server.

### How the tests run

All packages use vitest except tui (`node:test`). `./test.sh` runs them in an empty environment with a temporary HOME. Almost all tests are deterministic and offline:

- pi-ai: 42 of 202 test files have cases gated on credentials (`skipIf(!process.env.OPENAI_API_KEY)`, `!anthropicOAuthToken`, `!openaiCodexToken`, and about 20 other providers). Everything else drives providers with canned SSE responses (`anthropic-sse-parsing.test.ts` builds a `Response` from events) or the faux provider (`src/providers/faux.ts`, 732 lines).
- pi-durable: 51 test files use the faux provider. Two e2e tests need Anthropic or Codex tokens. A separate workerd suite (`test-workers/`) covers Cloudflare. 84 cases cover IndexedDB, JSONL, Cloudflare and StoreStorage, which the app doesn't use.
- chord: 33 files gated, mostly on platform or esbuild. Several suites spawn Node processes and need `npm run build`.
- codemode, mcp, schema, telemetry: deterministic. schema also runs the official JSON-Schema-Test-Suite (passes 2,222 of 2,223).

### What durable really uses

From the import scan of `packages/durable/src` (`evidence/durable-imports.txt`):

- Chord: `context` (6 names), `json` (4), `delta` (15: `Draft`, `Op`, `PendingOps`, `apply`, `applyImmutable`, `track`, ...), `output` (8), `sqlite` and `sqlite/node` (10), `watch` (5). These modules total 5,774 lines and depend only on each other and pi-telemetry. Chord's root (`ChordStore`, `defineTable`, ...) is imported only by `storage/store/*` (StoreStorage, a Harness inside a Chord host's store), which the app doesn't use. StoreStorage would pull in Chord's store, contracts, data, state, documents and registries, about 23,000 lines.
- pi-ai: types, `utils/{transcript,retry,validation,uuid,streaming-json,overflow,identity,estimate}`, `session-resources`, and through the models runtime whatever providers are registered.
- pi-codemode: `declarations`, `portable` (the deterministic sandbox protocol), `source` (Lark grammar and parser).
- pi-schema builders and `compile`, pi-telemetry contracts, pi-images.

### What the app uses

The app's server (`/Users/davidpdrsn/code/agent/server/src`, 39,897 lines, pinned at 1.6.1, 117 test files) imports from 21 module paths (`evidence/app-imports.txt`):

- pi-durable root, 58 names, in 66 files: `Harness`, `defineTool` (31 uses), `defineExtension` (40), `defineDoc` (41), `defineDocFamily` (13), `defineSignal`, `hook` (3: `beforeRequest`, `afterTool`), `section` (17), the built-in docs (`AgentDoc`, `LiveDoc`, `InboxDoc`, `ProviderDoc`). Harness calls: `snapshot` 39, `commit` 38, `conversation` 12, `observeCommits` 5, `abortSubmission` 3, others once. Inside transactions: `tx.doc` 49, `tx.appendEntry` 5, `tx.retireDoc` 4.
- pi-durable subpaths: `/tools` (bash, read, edit, write), `/env` and `/env/node`, `/storage/sqlite/node`, `/images` (`createPhotonImages`), `/codemode`, `/tool-search`.
- pi-ai: `createModels`, credential and OAuth types, cache warming helpers, `clampThinkingLevel`, `/providers/faux` for tests, `/utils/estimate`, `/utils/oauth-page`.
- chord: `context` (`BACKGROUND_CONTEXT`, `Context`), `json`, `delta` (`Draft`).
- pi-mcp: `McpClient`, `StdioTransport`, `StreamableHttpTransport`, config helpers, `/oauth` (`createMcpAuthProvider`, refresh locks).
- pi-codemode: `CodemodeSandbox`.
- pi-coding-agent: `ModelRuntime` (catalog from `models.json` and `models-store.json`), `SettingsManager.getSkillPaths`, `loadSkills`, `formatSkillsForPrompt`, `loadProjectContextFiles`, `CONFIG_DIR_NAME`. `ModelRuntime` also refreshes the remote model catalog (`models.refresh()`, `catalogBaseUrl`) and merges custom models from `models.json`. The pieces the app needs come to about 5,000 lines (section 2). Whole-file import closure is larger (7,399 lines from `model-runtime.ts`, 7,294 from `skills.ts` and `settings-manager.ts`, `evidence/coding-agent-closure.txt`) because those files also import things the app's calls never reach, such as the session manager and the package manager.

Real traffic in the app's database (`evidence/db-stats.txt`, `evidence/tool-usage.txt`): 119,986 assistant messages from `anthropic/anthropic-messages`, 165 from `openai-codex/openai-codex-responses`, 12 from the app's own model. Tool results: bash 94,994, read 17,000, edit 8,631, write 1,704, codemode 701, then the app's own tools. Accounts are Anthropic and OpenAI Codex subscriptions (OAuth).

### App needs versus full port

| Part | App MVP | Full parity (durable and its deps) |
| --- | --- | --- |
| pi-telemetry | all, 1,630 | same |
| pi-schema | all, 4,852 | same |
| chord | 6 modules, 5,774 | same; StoreStorage would add Chord's store and its deps (about 23,000), the rest of Chord is about 54,000 more, both left out |
| pi-codemode | Node sandbox and portable parts, about 2,700, plus a small quickjs host | plus the Cloudflare remote sandbox (out of scope in Rust) |
| pi-ai | types, models runtime, utils, auth with Anthropic and Codex OAuth, Anthropic and Codex providers, faux: about 15,500 | all providers and OAuth flows: about 30,000 |
| pi-durable | everything except IndexedDB, JSONL, StoreStorage, Cloudflare: about 32,700 | plus JSONL (1,037); StoreStorage (1,383) left out; IndexedDB (1,275) is browser-only |
| pi-mcp | all, 5,800 | same |
| pi-coding-agent | model runtime, skills, project context: about 5,000 | same; the CLI itself is out of scope |
| Total | about 75,000 | about 90,000 |

Test cases to port for the MVP: durable 1,539 (1,623 minus 84 for excluded backends), pi-ai about 925 (54 files for core, Anthropic, Codex, OAuth, SSE, utils), chord 310 (delta, json, context, watch, output, sqlite), schema 329, mcp 177, codemode 109, telemetry 33. About 3,400 in total.

### The app's patch

`server/patches/pi-durable.patch` (728 lines) patches durable's `dist/` in postinstall. It came from nine app commits on 2026-11-21 to 2026-11-23. None of it is upstream at HEAD.

1. The codemode section lists only the tools the model isn't offered directly, with a new intro text.
2. A compaction summary continues the conversation's cached request (same messages, tools and cache retention, `toolChoice: "none"`, a continuation prompt with the kept start up to 500 characters). Overflow keeps the transcript form. New settings `compaction.instructions` and `summaryNote`. Records `durationMs` in the compaction entry's data and `startedAt` in its checkpoint.
3. `planSystemEntries` uses pi-ai's `getToolStateChanges`, so only changed tools are declared again and each request is a pure append to the cached prompt.
4. Per-conversation `cacheRetention` in `AgentState` and `AgentChange`, stored in `pi.agent` docs.
5. A scheduler cap `contextRetentionBytes` (an LRU of kept conversation contexts, 128 MiB in the app), and dropping the context of a conversation that sleeps on a signal.
6. `hooks.each(name, invoke, task?)`, and `beforeRequest` hooks get `model` and `streamOptions`.

Stored-data impact: `cacheRetention` in `pi.agent`, `data.durationMs` in `pi.compaction` entries, `startedAt` in compaction checkpoints. `pi.agent` has no schema, so upstream code tolerates the extra field.

These are general improvements (prompt-cache friendliness, memory caps, hook arguments), so they fit upstream. Upstreaming them first matters for the port: compaction.ts, scheduler.ts and generation.ts change often upstream, and a carried patch there means every sync of those files needs a manual rebase, on both the Node and the Rust side. If they don't go upstream, the Rust repo carries them as a separate, documented layer (`patches/` with one commit per change) that the sync process re-applies.

Note: the GitHub user `davidpdrsn` has no commits in pi, and CONTRIBUTING.md auto-closes PRs from new contributors until a maintainer replies `lgtm`.

## 2. Scope of pi-durable-rust

The rule: a piece is in when pi-durable needs it to run on macOS and Linux, or when the agent app's server uses it, plus the two additions David chose for parity (all pi-ai providers and OAuth flows, JSONL storage). Everything else is out. Out means never ported: no Rust files, no ported tests, no porter agents. `sync/paths.toml` records every upstream path as in or out, and the sync process skips commits that touch only out-of-scope paths (section 8).

Costs below are upstream TypeScript source lines and test cases, the work a later port would take. Tests are counted as in section 1.

### Packages and apps

| Upstream | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `packages/durable` | In, except the modules listed below | The thing being ported | |
| `packages/chord` | Partly: 6 modules | Durable imports only `context`, `json`, `delta`, `output`, `watch`, `sqlite`; the app only `context`, `json`, `delta` | See Chord's modules below |
| `packages/ai` | In, except the files listed below | Durable streams through it; parity includes every provider | |
| `packages/codemode` | In, except Cloudflare and remote | Durable's codemode extension and the app's `CodemodeSandbox` | |
| `packages/schema` | In | Tool schemas and validation errors in durable, pi-ai, pi-mcp and the app | |
| `packages/telemetry` | In | Contract used by durable, Chord and pi-ai | |
| `packages/mcp` | In | The app's MCP servers (stdio, HTTP, OAuth) | |
| `pi-images` (separate repo) | In, as a Rust dependency, not ported | Durable's image processor; already Rust | |
| `packages/coding-agent` | Partly: model runtime, skills, context files, settings for skill paths, config names | The app calls `ModelRuntime`, `SettingsManager.getSkillPaths`, `loadSkills`, `formatSkillsForPrompt`, `loadProjectContextFiles`, `CONFIG_DIR_NAME` | The rest is about 78,000 lines and 3,100 cases and needs `tui` and `agent`: a separate project |
| `packages/agent` (pi-agent-core) | Out | Durable doesn't use it. Only coding-agent's `messages.ts` imports a type from it | 2,549 lines, 89 cases; small |
| `packages/tui` | Out | Terminal UI for the coding agent; nothing in scope uses it | 20,423 lines, 1,086 cases; a rewrite on a Rust TUI library rather than a port |
| `packages/env` (pi-env) | Out | Remote execution environments over SSH for durable; the app doesn't use them | 2,593 lines, 68 cases; cheap later, since durable's `ExecutionEnv` interface is in scope |
| `packages/evals` | Out | Behavioral evals for the coding agent | 1,447 lines; not useful without the coding agent |
| `apps/p2`, `apps/p2-mac` | Out | Upstream's Pi Mobile app and its macOS shell | 112,572 and 3,575 lines including UI; never relevant |
| `apps/p3`, `apps/p3-mac`, `apps/p3-windows` | Out | Pi Roam, p2's successor on Chord v2 | 55,313 and 5,068 lines; never relevant |
| `apps/p4` | Out | Upstream's next server on Chord and Durable. Agents may read `apps/p4/docs/target-api.md` to see where durable's API is heading | 25,811 lines; never relevant |
| Repo root (`scripts/`, `nix/`, `test.sh`, config files) | Out | Build and release tooling for the TypeScript repo | |

Package manifests (`packages/*/package.json`) and changelogs of in-scope packages are read by the sync tool as signals (versions, dependency bumps such as `quickjs-wasi`, breaking changes), not ported.

### Modules of pi-durable

| Module | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `harness/` (12,511) | In | The Harness | |
| `session/` (4,716) | In | Commits, transactions, group commit | |
| root files (2,873: types, documents, entries, signals, search, truncate, timers, ids, errors) | In | Core types and helpers | |
| `storage/sqlite/` except `cloudflare.ts` | In | The app's storage | |
| `storage/memory.ts` (895) | In | Tests and in-memory Harnesses | |
| `storage/jsonl/` (1,037) | In | Parity (decided) | |
| `storage/scan.ts` | In | Shared by storages | |
| `storage/store/` (1,383) | Out | StoreStorage runs a Harness inside a Chord host's store; nothing in scope uses it | 1,383 lines plus about 23,000 lines of Chord (store, contracts, data, state, documents, registries) |
| `storage/indexeddb.ts` (1,275) | Out | Browser-only | Only meaningful for a WebAssembly build |
| `storage/sqlite/cloudflare.ts`, `images/cloudflare.ts`, `images/pi-images/cloudflare.ts`, `test-workers/` | Out | Cloudflare Workers runtime | Not applicable to Rust |
| `env/` (2,408) | In | `ExecutionEnv` and the Node environment, ported to tokio | |
| `tools/` (1,618) | In | bash, read, edit, write | |
| `codemode/` (1,740) | In | Codemode extension | |
| `tool-search/` (112) | In | The app uses it | |
| `images/` | In, through pi-images; photon paths out | Durable's unreleased code already moves to pi-images | Photon is a different library with different output; not worth porting |
| `testing/` (3,347) | In | Storage and env conformance suites, used by the ported tests | |
| `test/examples/` (48 runnable examples) | Out | Documentation for TypeScript users | Low; port a few as Rust examples if wanted |
| `docs/spec.md`, `docs/group-commit.md` | Read, not ported | The spec the port follows | |

### Modules of Chord

| Module | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `context/` (187), `json.ts`, `delta/` (4,022), `output.ts`, `watch.ts` | In | Imported by durable | |
| `sqlite/` except `cloudflare.ts` | In | Durable's SQLite driver and migration runner | |
| `store/` (13,585), `contracts/` (3,944), `documents/` (2,585), `state/` (1,579), `registries/` (914), `data/` (784), root (`ChordStore` and others, 1,918) | Out | Needed only by StoreStorage | About 25,000 lines together |
| `host/` (19,789), `node/` (16,877), `remote/` (4,952), `link/` (2,861), `jobs/` (2,553), `surfaces/` (1,995), `sync/` (1,581), `tui/` (769), `telemetry-ingest/` (742), `web/` (562), `telemetry-sqlite/` (479), `react/` (212) | Out | Chord's app framework (hosts, workers, HTTP, UI bindings); neither durable nor the app uses it | About 53,000 lines; a separate project |

### Modules of pi-ai

| Module | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `api/` providers, `auth/` (all OAuth flows), `utils/`, `providers/` definitions, types, models runtime, `models-store.ts`, `cache-warming.ts`, `images*.ts`, `session-resources.ts`, `env-api-keys.ts`, `legacy-api-aliases.ts` | In | Parity (decided); legacy aliases matter for reading stored model references | |
| `api/cloudflare-ai-binding.ts`, `api/cloudflare-workers-ai-system-one.ts` | Out | Work only inside a Cloudflare Worker's AI binding. The HTTPS Cloudflare AI Gateway provider (`api/cloudflare.ts`) is in | Not applicable to Rust |
| `*.lazy.ts`, `lazy-*.ts`, `api/lazy.ts` (302 lines, 18 files) | Out | JavaScript lazy-loading shims; Rust links what it uses | None |
| `bun-oauth.ts` | Out | Bun-specific | None |
| `compat.ts` (302) | Out | Temporary entry point for pi-ai's old global API | 302 lines |
| `cli.ts` (127) | Out | Command-line login helper for pi-ai | 127 lines |
| `catalog/` generator | Out | Fetches upstream catalogs; Rust reads its JSON output instead (section 6) | About 3,000 lines of TypeScript; no reason to port |
| `models.generated.ts`, `providers/*.models.ts` | Data, not code | Refreshed as catalog JSON on sync | |

### Modules of pi-codemode

| Module | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `declarations.ts`, `source.ts`, `identifier.ts`, `types.ts`, `portable.ts`, `runtime/{execution,protocol,vm,prelude-source}.ts` | In | Durable's codemode and the app's sandbox | |
| `runtime/worker.ts`, `runtime/host.ts`, `wasm.ts` | Replaced | Node worker threads and wasm loading become a wasmtime host on a thread per run | |
| `cloudflare.ts`, `runtime/remote.ts`, `runtime/inline.ts` | Out | Cloudflare Durable Objects and runtimes without threads | Not applicable to Rust |

### Modules of pi-coding-agent

| Files | In or out | Reason | Cost if needed later |
| --- | --- | --- | --- |
| `core/model-runtime.ts` (1,084), `provider-composer.ts` (748), `auth-storage.ts` (514), `resolve-config-value.ts` (295), `remote-catalog-provider.ts` (267), `virtual-models.ts` (239), `model-config.ts` (221), `models-store.ts` (148), `runtime-credentials.ts` (71) | In | `ModelRuntime` with remote catalog refresh and `models.json` | |
| `core/skills.ts` (506), `utils/frontmatter.ts`, `core/source-info.ts`, `core/diagnostics.ts` | In | `loadSkills`, `formatSkillsForPrompt` | |
| `loadProjectContextFiles` from `core/resource-loader.ts` | In, that function only | Project context files (`AGENTS.md` and friends) | |
| `core/settings-manager.ts`, `settings-schema.ts` | Partly: reading settings files and `getSkillPaths` | The app only reads skill paths | |
| `config.ts` | Partly: `CONFIG_DIR_NAME`, `getAgentDir` and path helpers | The app uses the config directory name | |
| Everything else (CLI, interactive and RPC modes, sessions, extensions, package manager, its own compaction and tools, export, themes) | Out | The coding agent itself; durable has its own Harness, compaction and tools | About 78,000 lines, 3,100 cases, plus `tui` and `agent` |

The in-scope pieces come to about 5,000 lines. Ported files keep upstream's paths even when only part of a file is in, and the path map says which functions of a partly ported file are in, so a sync agent can tell whether a change to `resource-loader.ts` touches `loadProjectContextFiles` or something out of scope.

## 3. Storage format

### Schema

From `packages/durable/src/storage/sqlite/{schema,migrations,rows,storage,commit}.ts` and the app's database (`evidence/db-schema.sql`):

- `durable_schema (singleton, version)`: schema version. The app's database is at 2.
- `durable_metadata (singleton, next_id TEXT, next_seq)`: ID allocator and commit sequence. App: next_id 561,632, next_seq 1,438,627.
- `record_ids (id, record_type)`: one row per minted ID.
- `conversations`, `entries (head, commit_seq, ...)`, `tasks (kind, status, ...)`, `submissions (request_id, ...)`, `documents (kind, family, key_value, scope_kind, owner_id, created_at, retired_at, ...)`, `document_revisions (document_id, seq, kind base|delta, version, content)`.
- Each row stores its record as JSON text in a `record` or `content` column, plus indexed columns copied out of it.

Migrations, all in one place (`storage/sqlite/migrations.ts`), applied atomically by Chord's `applySqliteMigrations`, which refuses a database newer than it knows:

- v1 (2026-09-22): initial schema.
- v2 (2026-10-17): `sleeping` task status, task table rebuilt. Databases migrated to v2 can't be opened by 1.3.0 or earlier.
- v3 (2026-12-01, unreleased): indexed strings (task kind, submission request ID, document kind and key) stored as plain text instead of JSON literals. Today the app's rows say `kind = '"pi.tool"'`; after v3 they say `kind = 'pi.tool'`.

### Records and documents

The app's database holds 2,795 conversations, 266,636 entries (1.03 GB, mostly `pi.tool-result` and `pi.assistant`), 255,892 tasks, 10,794 submissions, 25,513 documents and 28,288 revisions (24,208 bases averaging 3.2 KB, 4,080 deltas averaging 320 bytes). The largest single task record is 2.5 MB and the largest document base 2.0 MB (`app.factory`).

- Documents have a kind, a version, a scope (conversation or task or global), a history mode (`rewindable` and others), and a fork mode (`asOf`). Spec §3.5 to §3.7.
- A document's value is a base revision followed by delta revisions. A delta's content is a list of Chord ops: `s` (set), `d` (delete), `p` (splice), `a` (append text), `t` (trim text start), `m`, `r` (replace). In the app's data: 9,275 `s`, 428 `p`, 83 `d`, 3 `t`, 2 `a`. `checkpointWhen` decides when a new base is written; `pi.agent` checkpoints on every change.
- Versioned kinds at HEAD: `pi.tool` task v4, `pi.generation` task v3, `pi.compaction` v1, `pi.live` doc v3, `pi.agent` v1, `pi.inbox` v1, `pi.provider` v1, `pi.usage` v1, `pi.tool.nested-call` v1, `pi.codemode.{run,journal,store}` v1, signal `pi.submission-settled` v1. A record whose version is newer than its definition blocks the task (`task_too_old`); older versions run the definition's `migrate`.
- The app defines its own `app.*` documents and tasks with their own versions and `migrate` functions. Those live in the app and move with it.
- Commits: one SQL transaction per `Storage.commit()` call, a `seq` per logical commit (group commit batches several logical commits into one storage call, `docs/group-commit.md`). WAL mode, `synchronous=NORMAL`, `BEGIN IMMEDIATE`, busy timeout.

### What Rust needs for an exact, reversible format

The goal: either implementation can open a database the other wrote, at the same upstream commit, with no migration.

1. The same DDL, the same migrations with the same version numbers, and the same refusal of newer versions. Port `migrations.ts` verbatim as SQL strings.
2. The same row encoding: which columns are copied out of the record and how (JSON literal before v3, plain text from v3).
3. The same record shapes and document versions for every built-in kind. Since the TypeScript types are the spec, the Rust types mirror them field for field with serde, and tagged unions become `#[serde(tag = "kind")]` enums.
4. JSON that round-trips the same: key order preserved (`serde_json` with `preserve_order`), numbers formatted like `JSON.stringify` (shortest round-trip, `1e+21` style exponents, integers without `.0`), unknown fields preserved where TypeScript keeps them. Byte equality isn't needed for interop, but it makes differential tests simple, so aim for it.
5. String lengths in UTF-16 code units wherever TypeScript uses `.length`: the `t` op's count, output limits ("1 Mi characters"), token estimates, truncation points. A Rust port that counts bytes or chars here writes different data.
6. Lone surrogates: JavaScript strings can hold them and Rust `String` can't. The app's 1.03 GB of data has none (`evidence/lone-surrogates.txt`: one row with a `\ud` escape, a valid pair). Rust decodes them lossily on read and reports it, and never writes them.
7. ID and seq allocation identical (`mintId`, `next_id` as TEXT, `record_ids`).
8. One writer per database file. Node and Rust must never both open the app's database for writing. The app's instance supervisor already ensures one server per instance.

Reversibility has a precondition: both sides must be at the same upstream format. The app is on 1.6.1 (schema v2, `pi.tool` v4). If the Rust port targets HEAD (schema v3), Rust migrates the app's database to v3 on first open, and Node 1.6.1 can no longer open it. So the app's Node server has to move to the same upstream version as the Rust port before the first switch. The app's `databaseBackups.ts` already keeps a backup when the pi-durable version changes, which also covers this step.

## 4. Hard parts

| Part | Rust approach | Risk |
| --- | --- | --- |
| Harness concurrency (scheduler 3,401 lines, session 2,129, transaction 1,360, writer 361) | One single-threaded executor per Harness for the Session line, scheduler and publication, mirroring the JS event loop. Provider streams, tools, processes and SQLite run elsewhere and report back over channels. | High |
| Chord delta and drafts (tracker 2,319 lines) | Explicit draft API instead of JS Proxies; persistent JSON values with `Arc` sharing | Medium |
| Providers and subscription auth | Own HTTP and SSE with reqwest, WebSocket with tokio-tungstenite, port of the OAuth flows | Medium, high churn |
| Codemode | The same `quickjs.wasm` under wasmtime, port of the small part of quickjs-wasi's host glue | Low to medium |
| Env and tools (env/node 1,318, node-watch 524, edit-diff 500) | tokio processes with process groups, `notify` for watching, `similar` for diffs | Medium |
| MCP | Port pi-mcp, not rmcp | Low |
| Images | Depend on the `pi-images` Rust crate directly | Low |
| Schema | Port pi-schema for identical errors | Low |
| Telemetry | Port the contract as a trait, adapter to `tracing` | Low |
| JSON numerics and strings | JS-compatible number formatting, UTF-16 lengths | Medium, caught by tests |

### Harness concurrency

The Session has one mutation line. Commit callbacks run on it, group commit lets a callback start while an earlier batch is in flight, and publication happens in line order. The group-commit doc spells out guarantees such as "host observers of commit A run, and the continuations of public waits A resolves start, before commit B is published". Those guarantees fall out of JavaScript's single thread and microtask order. On a multi-threaded tokio runtime they don't hold by default.

The port runs each Harness's core (Session, scheduler, task state, publication, observers) on one thread with a current-thread executor, so ordering is explicit and testable. Everything that waits on I/O runs on the shared runtime and sends results to the core. SQLite gets its own thread with `rusqlite`. Host callbacks (tool `execute`, hooks, sections, doc `migrate`, observers) are async Rust closures, and the core awaits them the way TypeScript awaits promises.

This is the part most likely to have subtle differences. The defence is porting the 1,539 durable test cases as they are, plus the Harness scenarios in the differential suite (section 5), which compare the full commit sequence and stored state, including after a crash at every commit point.

### Chord delta

TypeScript drafts are Proxies that record writes as ops. Rust has no Proxies, so a draft is an explicit API (`set`, `delete`, `splice`, `push`, `append_text`) on a typed path. The README says only the resulting value is contractual, not op shape. Stored deltas don't need to match byte for byte, they need to replay to the same value in both implementations. `PendingOps` folding and `applyImmutable` port directly. Values are persistent trees with `Arc` sharing so snapshots stay cheap: the app calls `snapshot` in 39 places and keeps up to 128 MiB of conversation contexts.

### Providers and authentication

- Anthropic (`api/anthropic-messages.ts`, 1,856 lines): TypeScript uses the SDK only to build the request and call `.asResponse()`, then parses SSE itself (`SseDecoder`). Rust needs no SDK. With OAuth tokens the request must look like Claude Code: `user-agent: claude-cli/<version>`, the Claude Code system prompt as first block, Claude Code tool name casing, specific beta headers. Any drift risks rejected subscription requests, so the request-shape tests in section 5 compare these exactly.
- OpenAI Codex (`api/openai-codex-responses.ts`, 1,726 lines, plus `openai-responses-shared.ts`, 963): SSE over HTTP and a WebSocket transport with session affinity and connection-limit handling.
- OAuth: `auth/oauth/anthropic.ts` (307), `openai-codex.ts` (438), PKCE, a local callback server, token refresh, the credential store. The app stores accounts in its own `accounts.json` and passes them through pi-ai's `CredentialStore`.
- Model catalog: don't port `catalog/generate.ts`, which fetches upstream catalogs. Consume its JSON output (`--json-output`) as data checked into the Rust repo at each synced commit. `models.generated.ts` changes daily and needs no porting.
- Churn: pi-ai's source got 141 commits in November and 92 of its 290 commits since October reference a PR. Provider files change most. The MVP limits exposure to two providers.

### Codemode

Durable's codemode depends on deterministic replay: a script's start data, clock, seed and journal reproduce the same calls on any VM with the same fingerprint. The fingerprint is `quickjs-wasi <version>, quickjs <version>, prelude <hash>, deterministic <version>, stack, heap, budget`.

`quickjs.wasm` (637 KB) imports 6 host functions (`host_call`, `host_interrupt`, `host_promise_rejection`, module hooks, timezone) and 6 WASI functions (clock, random, fd stubs). Codemode uses a small part of quickjs-wasi's 2,786-line JS glue: `create`, `newFunction`, `newString`, `newNumber`, `callFunction`, `evalCode`, `getProp`, `executePendingJobs`, `dispose`, interrupts and the memory limit. Values cross as JSON strings. The deterministic mode controls the clock and randomness at the WASI level.

Running the same wasm under wasmtime (the app's kernel already uses wasmtime 51) keeps the engine, prelude and fingerprint identical, so journals and in-flight runs move between Node and Rust. `rquickjs` would be a different engine build with a different fingerprint, and its clock and randomness hooks don't sit at the WASI level, so deterministic mode would need new work and in-flight runs would fail on switch. Each execution runs on its own thread with epoch interruption for timeouts, in place of Node's worker threads.

### MCP

pi-mcp is its own 5,800-line client with no SDK. It speaks the stateless 2026-07-28 revision and older ones, with a specific fallback (`initialize`, then `server/discover`), OAuth with client metadata documents, and refresh locks shared with pi. `rmcp` behaves differently in these places, so port pi-mcp. rmcp can serve as a test peer.

### Images

`pi-images` (github earendil-works/pi-images, MIT) is a Rust crate with `crate-type = ["cdylib", "rlib"]` on top of `png`, `jpeg-decoder`, `jpeg-encoder`, `gif`, `image-webp`. Use it as a git dependency. Same code, same output bytes. Durable's unreleased changes already move from photon to pi-images. The app still calls photon through `createPhotonImages`; Rust drops photon.

### Schema and telemetry

pi-schema validation errors reach the model as tool errors, and differential tests compare them. Port it (4,852 lines) rather than use the `jsonschema` crate. TypeScript's `Static<>` types become Rust types with serde, with builders or a derive that emit the same JSON Schema. pi-telemetry is a contract with no backend. Port it as a trait with a no-op default and an adapter to `tracing`.

## 5. Testing strategy

Three layers, in this order of priority.

### Upstream tests as the spec

Port each upstream test file to a Rust test file with the same name and the same cases (`test/harness-compaction.test.ts` becomes `tests/upstream/harness_compaction.rs`, a module of the crate's `<crate>_upstream` test target). About 3,400 cases for the MVP. Credential-gated tests stay gated on the same environment variables. Upstream's conformance suites in `packages/durable/src/testing/` (storage 2,045 lines, env 633) are ported as reusable suites, as upstream uses them.

### Differential tests against TypeScript

The upstream source comes from `~/code/pi`, a mirror of upstream that is only ever updated with `git pull` and never edited (section 10). For a test run, the tooling exports the synced commit with `git -C ~/code/pi archive <commit>` into a cache directory outside the mirror (gitignored in the Rust repo), installs and builds it there with `npm ci --ignore-scripts` and `npm run build`, and keeps it per commit. A small Node runner in the repo (dev-only) loads those built packages and answers requests over stdin and stdout as JSON lines, so one Node process serves thousands of cases. Rust tests send the same input to the runner and to the Rust code and compare.

- Pure functions, with property-based inputs from `proptest`: delta apply, `PendingOps` folding, streaming JSON, transcript and tool-state changes, token estimates, message transforms, schema errors, codemode declarations and source parsing, truncation, edit diffs, JSON number formatting.
- Provider streams: recorded SSE and WebSocket streams (a few recorded once from real Anthropic and Codex traffic with the secrets removed, plus synthetic edge cases) parsed by both. Compare the event sequence and the final `AssistantMessage`.
- Provider requests: the same context and options go to both; both send to a recording transport (pi-ai accepts an injected `fetch`). Compare method, URL, headers except auth values, and body.
- Harness scenarios: a scenario file lists conversations, submissions, faux model responses, tool results and timing. Both implementations run it on SQLite with a fixed clock and seeded IDs. Compare the normalized database dump (every row as JSON) and the sequence of published commits and live document values. Crash variants stop the run after commit N and reopen the database with the other implementation: TypeScript writes and Rust resumes, and the reverse. The scenarios are recorded on TypeScript at the start of the port, right after the oracle and before any Rust layer they use exists, and checked at three depths: the provider streams, the storage commits replayed, and the whole run. Each matching check counts toward the port's score, which climbs from 0 as layers land (RUNBOOK.md, "Score").

### Storage compatibility suite

- Golden read: a script reads a copy of the app's database through the TypeScript `Storage` interface (conversations, entries, tasks, submissions, documents at sampled seq points) and writes JSON lines. The Rust storage must produce the same lines. Run it whenever a fresh copy is taken (copied with the SQLite backup API over a `mode=ro` connection, as done for this plan).
- Fixture databases per schema version: v1 written by 1.3.0, v2 by 1.6.1, v3 by HEAD, each from a scenario that covers every record kind. Rust opens and migrates them; the result must equal TypeScript migrating the same file (`sqlite3 .dump` equality).
- Cross-writer: TypeScript writes, Rust appends, TypeScript reads, and the reverse, each followed by the storage conformance checks.

## 6. Crate layout

One Cargo workspace, one crate per upstream package, files mirroring upstream file for file: `packages/durable/src/harness/scheduler.ts` becomes `crates/pi-durable/src/harness/scheduler.rs`. Names stay the same (`Harness`, `defineDoc` as `define_doc`, `pi.tool`), in Rust casing. The mirror makes the path map trivial, which is what the sync agents need most.

```
pi-durable-rust/
  crates/
    pi-telemetry/
    pi-schema/
    chord/                  context, json, delta, output, watch, sqlite only
    pi-codemode/            src/runtime/host.rs is the wasmtime host (replaces quickjs-wasi's glue)
    pi-ai/                  providers added one by one
    pi-durable/
    pi-mcp/
    pi-coding-agent/        only model runtime, skills, project context
    pi-js/                  JSON.stringify number formatting, UTF-16 lengths (no upstream counterpart)
    pi-oracle/              Rust side of the oracle (dev-only)
  oracle/                   Node runner for differential tests (dev-only)
  fixtures/                 recorded streams, scenario files, fixture databases
  sync/                     state.toml, paths.toml, the sync tool
  .cache/upstream/<commit>/ exported and built upstream packages for the oracle (gitignored)
  patches/                  the app's changes if they don't go upstream
```

Only in-scope paths (section 2) get Rust files. Deviations from the mirror, each recorded in `sync/paths.toml` with its reason:

- Node adapters become Rust ones: `sqlite/node.ts` becomes a rusqlite driver, `env/node.ts` a tokio one.
- Vendor SDK use becomes direct HTTP. `diff` becomes `similar`, `quickjs-wasi`'s glue becomes `crates/pi-codemode/src/runtime/host.rs`, photon is dropped for `pi-images`.
- Lazy-loading shims (`*.lazy.ts`, `lazy-*.ts`) and Bun-specific files have no Rust counterpart.
- The model catalog generator stays in TypeScript; Rust reads its JSON output.
- Type-level TypeScript (`Static<>`, builder generics) becomes Rust types and traits, so some type-only files collapse into others. The path map lists such merges.

## 7. Phases

Sizes are TypeScript source lines to port and test cases, the best measure available. As a rough guide, one agent task covers 1,000 to 3,000 lines with their tests.

`RUNBOOK.md` breaks phases 0 to 5 into 117 tasks with exact upstream files, test commands and dependencies (`tasks.toml`), and says how they run. The phase descriptions below stay the reference for what "done" means per phase.

### Phase 0: set-up

Create the repo and workspace, write `sync/paths.toml` with every upstream path marked in or out as in section 2, the upstream export and build step for the oracle, the sync tool's `status` command, the oracle runner, and CI (cargo test plus the differential suites). Pin current upstream main as the target (section 11) and offer the app's patch changes upstream.

Done: `sync status` lists upstream commits after the pin for each crate, and one trivial differential test runs green in CI.

### Phase 1: foundations

pi-telemetry (1,630), pi-schema (4,852), chord's six modules (5,774). About 12,000 lines, 670 cases.

Done: ported tests pass, pi-schema passes the JSON-Schema-Test-Suite as upstream does, and delta, `PendingOps` and schema errors agree with TypeScript on 100,000 generated cases each.

### Phase 2: storage

Durable's types, ids, documents, entries, signals, `storage/sqlite/*`, `storage/memory.ts`, `session/*`, and the testing conformance suites. About 8,000 lines plus the session's 4,700.

Done: the storage conformance suite passes on Rust's SQLite and memory storages; fixture databases v1, v2 and v3 migrate to the same dump as TypeScript; the golden read of a fresh copy of the app's database matches; cross-writer tests pass.

### Phase 3: pi-ai subset

Types, models runtime and catalog loading, utils, faux provider, auth with Anthropic and Codex OAuth, Anthropic and Codex providers. About 15,500 lines, 925 cases.

Done: ported tests pass; recorded streams and request shapes match TypeScript for both providers; a live smoke test with David's subscriptions (manual, gated) streams a turn with tools on each.

### Phase 4: Harness, tools, env, codemode, images

`harness/*` (12,500), tools, env, tool-search, images through pi-images, codemode with the wasmtime host. About 20,000 lines, about 1,200 cases.

Done: all 1,539 durable cases pass; the Harness scenario suite matches TypeScript, including crash-and-reopen across implementations; a codemode run started in TypeScript resumes in Rust from its journal.

### Phase 5: pi-mcp and app helpers

pi-mcp (5,800, 177 cases), the coding-agent helpers (about 5,000).

Done: ported tests pass; the app's configured MCP servers (stdio and HTTP with OAuth) connect and list tools.

At the end of phase 5 the Rust crates can run everything the app's server uses: about 75,000 lines ported.

### Phase 6: app switchover

App-side work, planned in the app repo. See section 9.

### Phase 7: full parity

Remaining pi-ai providers and OAuth flows (about 14,500 lines: OpenAI completions and responses, Google, Bedrock without the AWS SDK, Mistral, Copilot and others) and JSONL storage (1,037). StoreStorage with Chord's store, the rest of Chord, pi-agent-core, the coding-agent CLI and tui stay out (decided).

Done: every in-scope upstream test file has a Rust counterpart and passes, and `sync/paths.toml` covers every upstream file with in or out and a reason.

## 8. Keeping in sync with upstream

### Facts

Commits touching each package (`evidence/activity.txt`, no merges):

| Package | Jul | Aug | Sep | Oct | Nov | Dec 1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| chord | 0 | 21 | 31 | 183 | 623 | 27 |
| durable | 0 | 0 | 70 | 150 | 51 | 14 |
| ai | 181 | 109 | 135 | 140 | 141 | 9 |
| codemode | 0 | 0 | 10 | 33 | 15 | 2 |
| schema | 0 | 0 | 0 | 2 | 20 | 0 |
| telemetry | 0 | 13 | 20 | 24 | 14 | 0 |
| mcp | 0 | 0 | 11 | 31 | 35 | 1 |

- Restricted to the paths a full port covers (Chord's six modules, durable, codemode, schema, telemetry, mcp, ai source without generated catalogs): 113 commits in September, 218 in October, 157 in November, 15 on December 1. November's source churn was 12,117 lines added and 4,401 removed. The MVP paths alone got 121 commits in November, about 4 per day.
- Releases: 1.0.0 on 2026-10-01, then 14 more up to 1.7.0 on 2026-11-27, about one a week. Durable's changelog lists breaking changes in 8 of its 12 versions (34 in 1.5.0 alone). Since 1.6.1 (2026-11-25), durable's source changed by 1,003 lines added and 389 removed in 16 commits.
- Storage format: three SQLite schema versions in ten weeks. Task versions: `pi.tool` went from v1 to v4, `pi.generation` to v3 and `pi.live` to v3 within two months.
- PR flow: durable and Chord are written mostly by Mario Zechner straight on main (885 of their 1,012 commits since October; only 16 of 216 durable commits reference a PR). pi-ai takes outside PRs (92 of 290 commits since October reference one). In November at least 195 PRs merged across the repo, about 60 percent of them touching coding-agent. Open now: 4 PRs touch durable, 2 Chord, 11 pi-ai.

So the sync process follows commits on main, not PRs.

Superseded on 2026-12-04 (docs/decisions-for-david.md, D2): the port follows the upstream release the app runs (v1.8.0 now), not main. Each move to a new release is one sync task; the daily process below applies only if David turns following main back on.

### Process

- Upstream comes only from `~/code/pi`. The daily job runs `git -C ~/code/pi pull --ff-only` and nothing else that writes to it. Agents read it with `git show <commit>:<path>`, `git diff <from> <to> -- <paths>` and `git log`, never by checking out another commit, editing or deleting files there. The oracle builds from an exported copy (section 5).
- `sync/state.toml` records, per crate, the upstream commit it matches. `sync/paths.toml` maps every upstream path to a Rust path or to "out" with a reason (section 2). For partly ported files it names the functions that are in.
- `sync status` lists upstream commits after each crate's pin, in order, classified as source, tests only, docs only, generated catalog, or out of scope. A commit that touches only out-of-scope paths is skipped: no agent, only the pin moves past it. A commit touching both gets an agent for its in-scope part only. A change to a partly ported file is in scope only when its diff touches a listed function. An upstream file the map doesn't know yet (a new file) stops the run until someone marks it in or out. It flags format-sensitive changes: `storage/sqlite/migrations.ts`, a `version:` change in a `defineDoc`/`defineTask`/`defineSignal`, a "Breaking Changes" entry in a changelog.
- A daily watch runs `sync status` and starts one porter agent per upstream commit, or per group of same-day commits touching the same files, chained with `after` so they land in upstream order. The task: port the diff to the mapped Rust files, port the test changes, move `state.toml` to that commit, and run the ported tests and the differential suites against the TypeScript at that commit. Generated catalog changes only refresh the catalog JSON. Docs-only commits only move the pin.
- A format-sensitive change also needs a new fixture database and goes to David for review.
- An optional weekly report lists open upstream PRs touching ported packages, as early warning.
- The app switches at upstream release tags. The Rust repo tags the commit matching each release (`v1.8.0`), so the app can pin Node and Rust to the same release.

Expected load: 4 to 7 porter tasks per working day at November's rate, most of them small.

Tooling to build: the `sync` tool (status, plan, pin), `paths.toml`, the oracle runner, fixture recording scripts, and a CI job that fails when a Rust crate's pin lags upstream by more than a set number of days.

## 9. App switchover

### Constraints

- One process owns a Harness and its database. The Session keeps state in memory (records, contexts, group-commit queue) and assumes it is the only writer. Node and Rust can't share one database at the same time.
- Almost all of the app's server code works through the Harness: 66 files import pi-durable, with 38 `commit` callbacks, 49 `tx.doc` reads and writes, 31 tools, 41 document definitions.
- The app's front (`crates/front`) is already Rust (tokio, hyper) and passes what it doesn't handle to the Node server.

### Options

1. The Rust front owns the Harness, and the remaining Node code calls it through a thin shim. Reads (`snapshot`, `observeCommits`) work fine over a shim. Commit callbacks don't: each `tx.doc` inside a callback becomes a round trip while the Rust Session line waits, publication-order guarantees would have to span two processes, and a Node crash mid-callback stalls the line. Tools defined in Node could run as remote tools. Possible as a short step, poor as a resting state, and the app logic would still need porting afterwards.
2. A napi-rs binding: Rust crates inside Node with the TypeScript API, so the app is unchanged. Callbacks cross into JavaScript through thread-safe functions. Node stays, and the binding (398 exported names in durable alone) is thrown away later. One narrow use is worth considering: only the `Storage` interface (about 15 async methods with JSON records) as a binding, so the TypeScript Harness runs on Rust storage in production for a while. It tests the storage layer with real load, and switching back is trivial.
3. Port the app's server to Rust and switch per instance. The server (39,897 lines; `protocol.generated.ts`, 3,725 lines, is generated and the front already has the Rust version) moves to a Rust crate against the Rust pi-durable API. Since that API mirrors the TypeScript one, the port is file for file, with the app's 117 test files as its spec. The kernel then starts either the Node or the Rust server per instance, both on the same database format. A secondary instance (a dev instance, or the headless Linux server) runs Rust first on its own database, then main. Switching back means starting the Node server again, as long as both are at the same upstream release and the same app data versions.

Decision: option 3, gradual per instance, without a binding. The prerequisite is moving the app's Node server to the upstream release the Rust port targets.

## 10. Where it lives

A separate repository, `~/code/pi-durable-rust` (GitHub `davidpdrsn/pi-durable-rust`, private), outside both the pi clone and the agent app. It isn't created yet. Until it exists, this plan stays at `~/code/pi-rust-plan/PLAN.md`; then it moves into the repo.

`~/code/pi` stays an untouched mirror of upstream: it is only updated with `git pull`, and nothing deletes or edits files in it. Agents read it to port code, and the sync agents diff it. Every tool in the Rust repo that needs upstream code reads the mirror through git or works on an exported copy elsewhere.

It is a separate repository because it has its own CI and sync agents, its own release tags matching upstream's, and the app depends on it as a git dependency pinned to a tag. Crate names follow the npm names (`pi-durable`, `pi-ai`, `chord`), unpublished. If Earendil wants it later, the layout already matches theirs.

## 11. Decisions

David decided these on 2026-12-01:

1. The app's patch: try upstream first. If a change isn't accepted by the time porting reaches its file, the Rust repo carries it as a documented layer in `patches/` instead of waiting.
2. Target: current upstream main (schema v3, after 1.7.0). The app's Node server moves to the matching release before the switch.
3. Full parity: durable and its dependencies, plus all pi-ai providers and OAuth flows, plus JSONL storage. Not StoreStorage, the rest of Chord, or pi-agent-core.
4. Switchover: per instance with a ported app server. No napi binding, no shim.
5. Sync: daily porter agents, one per upstream commit or group of same-day commits on the same files.
6. A dev-only Node dependency for the differential tests is fine.
7. Repo: `~/code/pi-durable-rust`, GitHub `davidpdrsn/pi-durable-rust`, private. Not created yet; this plan moves into it once it exists.
8. `~/code/pi` stays an untouched mirror of upstream, updated only with `git pull`. Agents read it and the sync agents diff it; nothing edits or deletes files in it.
9. Scope: only what pi-durable needs to run and what the agent app uses is ported (section 2). Out-of-scope code is never ported, and the sync process skips commits that touch only it.

## Evidence

All in `evidence/`, next to this file:

- `sizes.txt`, `module-sizes.txt`: source and test lines per package and module.
- `tests.txt`: test files, cases, gated files per package.
- `exports.txt` (from `exports.mjs`): exported names per entry point.
- `durable-imports.txt`, `app-imports.txt` (from `imports.mjs`): every `@earendil-works/*` name imported by durable and by the app's server, per module path.
- `db-schema.sql`, `db-stats.txt`: schema and statistics from a copy of the app's database.
- `tool-usage.txt`: tool results and nested codemode calls by tool.
- `lone-surrogates.txt` (from `lone-surrogates.mjs`): check for strings Rust can't represent.
- `activity.txt` (from `activity.sh`): commits and changed lines per package per month.
- `durable-changelog.txt`: changelog entries and breaking changes per durable release.
- `prs.txt`: PR flow, authors, release tags, churn on the ported paths.
- `coding-agent-closure.txt` (from `closure.mjs`): files reached from the coding-agent functions the app uses.

Next to this file, for the port (in the new repository, `bootstrap.sh` puts the generator in `tools/`, `paths.toml` in `sync/`, and the template's files at the root):

- `RUNBOOK.md`: how the port runs, from go to stop.
- `generate-tasks.mjs`: defines the tasks and the file rules, reads the mirror at the pin through git, and writes `tasks.toml` and `paths.toml`. It fails on any upstream file that no task or rule covers. `--chain` prints the critical path, `--simulate --slots N` estimates the schedule.
- `tasks.toml`: the 117 tasks. `cases.json`: every upstream test case with its describe scope (becomes `sync/cases.json`). `paths.toml`: all 5,989 upstream files mapped to a Rust path and task, or a class with a reason (becomes `sync/paths.toml`).
- `template/`: `bootstrap.sh`, the workspace `Cargo.toml`, `AGENTS.md`, `PORTING.md` and `scripts/` for the new repository. Tested end to end in a scratch directory: bootstrap, scaffold build, claim, two parallel landings, a rebase conflict, a `Cargo.lock` conflict, retry, usage-limit stop and resume, and the report.

The database copy is in `/tmp/pi-rust-plan/agent-copy.sqlite` (1.43 GB, made with the SQLite backup API over a read-only connection). It isn't kept with the evidence because it holds private conversations.
