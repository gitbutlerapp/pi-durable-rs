# Porting conventions

How to turn an upstream TypeScript file into Rust in this repository. Every task follows these rules; a reviewer, the
sync agents and the next task rely on them. PLAN.md sections 3 to 6 give the reasons.

## Files

- One Rust file per upstream file, at the path `sync/paths.toml` and `tasks.toml` give:
  `packages/durable/src/harness/scheduler.ts` is `crates/pi-durable/src/harness/scheduler.rs`, `src/index.ts` is
  `lib.rs`, `foo/index.ts` is `foo/mod.rs`, dashes become underscores, and a Rust keyword gets a trailing underscore.
  Upstream tests go to `crates/<crate>/tests/upstream/<same path>.rs`, one module per file, in the test target
  `<crate>_upstream`.
- The scaffold made every file with its module declarations. Replace the stub text, keep the first line
  (`//! Port of <upstream path> at upstream <pin>.`, minus the stub sentence) and keep the `pub mod`/`mod` lines the
  scaffold wrote in `lib.rs`, `mod.rs` and `main.rs` files. Never add or remove modules: if you think a file is
  missing, it belongs to another task or is out of scope (`sync/paths.toml` says which).
- The `<pin>` of a file's first line is the upstream commit the file follows, as nine hex digits. The port follows the
  upstream release the agent app runs (docs/decisions-for-david.md, D2), whose commit is the `[pin]` of
  `sync/state.toml`; every script and `crates/pi-oracle` read the pin there. A sync to a new release sets the header
  of each file it ports, or whose upstream file changed without a change to port, to the new commit; the other files
  keep theirs, since upstream did not change them. check-task.py checks only that the line starts with
  `//! Port of `, so files at different commits pass.
- Keep upstream's order of declarations and its names in Rust casing (`defineDoc` is `define_doc`, `HarnessOptions`
  stays `HarnessOptions`). The sync agents later port upstream diffs hunk by hunk; a file that follows upstream's
  structure makes that mechanical.
- A file marked partial in `tasks.toml` ports only the named part. Its header lists the upstream items left out and
  why, as `//! Not ported: <item>: <reason>` lines.
- Tool tasks (kind `tool` in tasks.toml) write the files their notes name: scripts, `oracle/`, `fixtures/`,
  `crates/pi-oracle`, `crates/pi-js`, and the test modules the scaffold made for them under `tests/diff/` and
  `tests/compat/`. They add modules only inside files they own.
- Need an item from a file whose task is not done yet? Port only that item into that file, marked
  `// early: needed by <your task id>`, and say so under CHANGED OUTSIDE TASK FILES. Its owner finishes the file.

## Types and values

- Records, documents, messages and every type that is stored or sent over the wire derive `Serialize`/`Deserialize`
  with upstream's field names (`#[serde(rename_all = "camelCase")]`), the same optional fields
  (`#[serde(skip_serializing_if = "Option::is_none")]` where TypeScript omits `undefined`), and tagged unions as
  `#[serde(tag = "kind")]` (or the tag name upstream uses). The stored JSON must equal what TypeScript writes.
- JSON values are `serde_json::Value` (the workspace enables `preserve_order`, so key order follows insertion, as
  JavaScript objects order their non-index keys; `pi_js::stringify` writes array-index keys first, as JavaScript
  does, and Chord's `JsonObject` keeps them first). JSON text that TypeScript makes with `JSON.stringify` comes from `pi_js::stringify`, never
  `serde_json::to_string`, because number formatting differs (`1e21` versus `1e+21`, `1.0` versus `1`).
- JavaScript numbers are `f64`. Use an integer type only where upstream guarantees an integer (ids, counts, seq) and
  serializes it as one.
- String lengths and offsets that upstream computes with `.length`, `.slice` or `.substring` are UTF-16 code units:
  use `pi_js::utf16_len` and the UTF-16 helpers. This matters for output limits, the delta `t` op, token estimates and
  truncation.
- Errors: a `thiserror` enum per module where upstream throws typed errors, with the same codes and message text byte
  for byte. Messages reach models and tests compare them.
- `Promise<T>` is `async fn`. Cancellation is the Chord context (`chord::context::Context`), passed as upstream passes
  it, last among required arguments.
- Callbacks a host passes (tool `execute`, hooks, `migrate`, observers) are boxed async closures or traits with
  `async_trait`.

## Runtime

- The Harness core (Session, scheduler, task state, publication, observers) runs on one thread with a current-thread
  tokio runtime per Session, whatever runtime the caller uses (PLAN section 4, "Harness concurrency";
  `session/core_thread.rs`). I/O runs on the shared runtime and reports back over channels. SQLite's connection is
  owned by a thread of its own (Chord's rusqlite driver), and the calling thread waits for each operation's answer, as
  node:sqlite's synchronous calls block Node's thread: an operation runs at its call, unless a transaction holds the
  connection, and then right after that transaction ends, in call order, whether its future was polled or not.
- What keeps JavaScript's event-loop order there: core tasks run without tokio's budget (`unconstrained`); a call from
  another thread enters through the core's inbox and runs at the call, and the calls of one thread enter in the order it
  makes them; its result is handed over a microtask after it settled; wakeups from other threads enter through the
  inbox, so one event's wakeups join the queue together and in order. A SQLite operation's future settles in the promise
  jobs upstream's does (Chord's `SerialOperationQueue`, sqlite/node.rs): every queued operation or transaction moves
  the queue's tail, and its promise chain is a task of the caller's runtime, started in the job the tail it waited for
  settled in, so it settles and lets the queue go whether its caller polls its future at once, later or never. A
  transaction called while nothing is pending runs its callback up to its first wait in the call, and the rest is a
  task too, so a transaction's callback is `'static`; outside a runtime, a transaction whose caller dropped its future
  releases the connection to the next transaction alone. pi-durable's SQLite storage, reads and
  commits, `GuardedStorage`, the Session line's handoffs and tail, and the scheduler's and the tool task's own async
  functions take a microtask wherever upstream awaits one of its own async functions (`core_thread::returned`, the
  `Returned` trait, `core_thread::adopted` for a promise an async function returns), so a storage call takes as many
  turns of the core's queue as upstream's: 39 to 44 for a commit in the scenarios, which decides which later commits
  join the next storage call, and a commit's caller resumes 5 microtasks after its publication.
  `core_thread::microtask()` is one
  turn of the core's queue, `core_thread::macrotask()` (`yield_now`) waits for the whole queue; never use `yield_now`
  for an upstream `await`.
- Where the caller's code runs decides how much of upstream's order it gets:
  - Code on the core gets all of it: tools, hooks, observers, task handlers, and host code run with
    `Harness::run_on_core` or `SessionImpl::run_on_core` (`CoreHandle::run`). `work` is called on the core and its
    future is a task of the core, so its calls run at once and its continuations are core tasks. This holds whatever
    runtime calls `run_on_core`, and the call takes no hold on the core. The app port drives the Harness through it
    wherever a continuation must come before the core's next step.
  - Every other caller, on a single-threaded or a multi-threaded runtime, gets one promise: it is resumed before the
    core's next step. The core stores a call's result and wakes the caller in the task that settled it
    (`Deliver::send`), so the caller's task is ready to run while the core still sits where upstream's continuation
    would run. When the continuation runs, and the calls it makes after its `await`, race with the core's own work.
    The core never waits for a caller's progress: tokio gives no signal when a task's poll returns, so such a wait
    could end only on the caller's next poll, which never comes while its runtime is idle (a `block_on` that returned,
    a blocked thread), or on a timer, which makes the order depend on timing (David's decision, 2026-12-02, task
    fix-fix-fix-durable-harness-tests-ownership-4-1-1).
  - Upstream tests whose order depends on a continuation running before the core's next step run their bodies through
    `run_on_core`, each saying so in a comment and in its file header. This is the faithful port, not a workaround: a
    TypeScript test body runs on the Harness's own event loop, and `run_on_core` is the Rust equivalent. The header of
    each file that has such cases names them: `harness_tasks`, `harness_continue`, `harness_signals`,
    `harness_structured`, `harness_ownership`, `harness_restart_failure`, `harness_turn_limit`, `harness_view`,
    `session_watches`, `harness_tools_recovery`, `harness_scheduler_retention`, and the Rust-only
    `harness_tool_parks::deep_checkpoints` case. A case joins the list when a stress run (two copies of the
    upstream test binary at once) shows its order depends on it; most cases await each call and check only what the
    awaited call returned, which holds whenever the caller runs. Rust's own tests that compare a counting clock's
    timestamps run on the core for the same reason. `core_thread::flush()` called on a core flushes that core and the
    other cores opened on the same runtime.
- A Session's core thread stops once the Session is dropped and nothing on the core holds it (a pending timer, a
  queued dispatch, an attached observer hold a `KeepAlive`, as upstream's closures keep the Session reachable; work an
  observer's `advance` returned holds it only weakly, as an unsettled promise nothing references is collected), or
  once the runtime it was opened on shuts down. A call into a stopped core blocks no thread: its synchronous part runs
  on the caller's thread, since nothing else runs on the core any more, and what it would run as a task of the core is
  dropped, so an asynchronous result stays pending, as a promise of a stopped event loop never settles.
- Host code on the core (tools, hooks, observers, task handlers) must not block the core thread, as upstream's code
  cannot block its event loop. A call another thread makes into the core (a tool's `output()` from a thread of its
  own, any Session or Harness call) waits until the core runs it, so a tool that blocks the core on such a thread,
  such as a synchronous `join()` of a thread that calls `output()`, deadlocks. Wait for the thread asynchronously
  (`spawn_blocking`, a channel) instead. The core cannot tell this deadlock from a long call without a timer, so
  nothing checks for it.
- Tests wait for the core with `core_thread::flush()` (behind `test-hooks`), upstream's `flush()`: it resolves once
  the cores of the Sessions opened on the test's runtime ran everything they can (no task polled, no message taken,
  no SQLite operation waiting behind a transaction) and the test's runtime ran what they handed it. `session_support::flush` and
  `task_support::eventually`/`settled` use it. Never port an upstream `flush()` or `eventually()` as a sleep or a
  real-time poll; upstream's own `setTimeout(resolve, ms)` and `waitFor()` stay as they are.
- Upstream awaits get a turn of their own only where an ordering test needs it ("Ordering guarantees" below says
  which).
- Node `worker_threads` become threads or `spawn_blocking`. Node streams become tokio streams.
- HTTP is reqwest with rustls; WebSocket is tokio-tungstenite; servers in tests are hyper on `127.0.0.1:0`.

## Dependencies

- Every crate's dependencies are already declared (see its `Cargo.toml`), with their features in the workspace
  `Cargo.toml`. Use them before adding anything.
- A new dependency goes into `[workspace.dependencies]` (with all features it will need) and into your crate's
  `Cargo.toml` as `{ workspace = true }`, each line in alphabetical position. On a rebase conflict in these files,
  keep both sides' lines. Never add features in a crate's `Cargo.toml`.
- No new dependency on Node at runtime. Node is allowed only in `oracle/`, `scripts/` and test fixtures that upstream
  also runs with Node (MCP stdio test servers).

## Tests

- Port every upstream case in your test files as one Rust test, in the same order, inside a module per `describe`
  block where upstream nests them. `async` cases use `#[tokio::test]`. `python3 scripts/check-task.py <id> --names`
  prints the exact path each case must have; check-task fails on a missing one. The name of a case or describe title:
  lower case, every run of characters other than `a-z` and `0-9` becomes one `_`, no `_` at either end, `t_` before a
  leading digit, `_` after a Rust keyword. A second case of the same name in the same module gets `_2`, then `_3`.
  `it("keeps order on retry")` in `describe("Session", ...)` is `session::keeps_order_on_retry`.
- Cases with a computed title (`it.each`, a title built in a loop or a template with `${...}`) and computed describe
  titles have no fixed name: port each case the source produces as its own test, with a name that says which input it
  covers.
- `sync/case-map.toml` maps every upstream case of `sync/cases.json` to one state, one row per case keyed by upstream
  file, describe scope (`<computed>` for a computed describe title), title and line: `passing` with its Rust test
  (crate, test target, and the test's path in the target), `patched` with its Rust test and the patch and reason of its
  `// patched:` line ("Patched cases" below), `ignored` with its Rust test and the class and reason of
  its `#[ignore]`, `skipped` with the class and reason of its `// skip:` line, or `unmapped`. A case with a computed
  title or in a computed describe has one row per Rust test, one for each case its source makes. A task that adds,
  ports, renames, ignores or skips a case updates its row in the same commit: `python3 scripts/case-map.py` prints the
  rows it proposes from the sources (the expected name for a fixed title, the tests that match a computed title's
  template) and `--write` writes them; check the rows it proposes for computed titles, and edit a row by hand where
  the template matches the wrong tests. The workspace test `crates/port-check` (`cargo test -p port-check` after
  `cargo test --workspace` built every test target) fails on a case with no row, two rows for a case with a fixed
  title, a row for a case not in `sync/cases.json`, two rows naming one test, a row whose test does not exist, a
  passing row whose test is ignored, an ignored row whose test is not or whose reason differs, a skipped row with no
  skip line or a skip line with no row, any unmapped row, and the patched rows' rules below. check-task.py and
  score.py count the cases from the table: a case is passing when every Rust test of its rows passed, patched rows
  included.
- Keep the assertions upstream makes. Where upstream checks a JavaScript object with `toEqual`, compare the
  `serde_json::Value` or the struct. Where it checks identity (`toBe` on objects), compare `Arc::ptr_eq`.
- Test helpers from upstream support files (`session-support.ts`) live in their own module
  (`tests/upstream/session_support.rs`), used as `crate::session_support::...`.
- No network except localhost, no real home directory (use `tempfile`), no real time where upstream uses fake timers
  (use `tokio::time::pause`).
- Source-only tasks (no upstream tests) add unit tests in a `#[cfg(test)] mod tests` per file they port, at least one
  per file, so the check command runs something.

### Skips

A case is left out only for one of these reasons, always visibly, so check-task can check it and PROGRESS.md lists
it. There are two forms.

A skip line where the test would be, for a case with no Rust test at all. The title is the upstream title exactly,
character for character:

```rust
// skip: <exact upstream case title>: js-only: <why>
// skip: <exact upstream case title>: out-of-scope: <why>
```

- `js-only`: it tests a JavaScript-only property with no Rust meaning (Proxy traps, prototypes, `instanceof`, module
  loading, V8 garbage collection, `Buffer` availability, TypeScript types). Prefer porting the observable behaviour
  (an `Arc` count instead of a GC check) when there is one.
- `out-of-scope`: only in files tasks.toml marks partial, for the cases the partial note leaves out.

An ignored test, for a case that is ported but can't run now. The reason starts with its class:

- `#[ignore = "credentials: <ENV VAR>"]`: it needs API keys or tokens. It runs once David provides them.
- `#[ignore = "phase 7: <provider or module>"]`: it needs a provider or module that comes in phase 7.
- `#[ignore = "deferred: <reason>"]`: a storage format difference you cannot resolve without changing the format, or
  another behaviour that needs David. List it under DEFERRED in your summary.
- `#[ignore = "upstream-skips: <reason>"]`: upstream skips the case too (`it.skip`).

check-task fails on a skip or ignore of another class, and when `js-only` skips plus `deferred` ignores exceed the
task's `skip_limit` percent of a file's cases (10 unless tasks.toml says more; at least one is always allowed). Never
skip or ignore a case because it fails. A failing case is a bug to fix, or the task is not done.

### Patched cases

The agent app runs pi-durable with a patch of six changes (PLAN.md, "The app's patch"). The port follows them as
TypeScript patches in `patches/ts/`, which `patches/series` applies, in its order, to the oracle's build of the pin
(`patches/README.md`). Each d1-patch-N task ported one change to Rust and added its patch to the series in the same
commit; since d1-patch-2 (`5924adfd`) the series holds all six, and d1-final-check checked the port against the
build with all six and against the dist the app runs. A sync that moves a patch follows `patches/README.md`, "Sync".
A patch can change what an upstream case expects: the summary request of a compaction, the text of the
`codemode` section. Such a case is not skipped and not ignored. Its Rust test keeps upstream's inputs and steps and
asserts what the patched TypeScript does, and its row says which patch changed it:

```toml
state = "patched"
crate = "pi-durable"
target = "pi_durable_upstream"
test = "harness_compaction::manual_compaction::places_the_summary_at_once_when_idle_and_keeps_raw_history"
patch = "02-compaction-continuation"
reason = "the summary request continues the conversation's request"
```

with this line where the test is, the upstream title character for character, as for a skip:

```rust
// patched: <exact upstream case title>: <patch>: <why the expectation changed>
```

`patches/cases.toml` lists, per patch, the upstream cases whose expectation it changes, found by running upstream's
own tests on the patched TypeScript (`patches/README.md` lists them). `crates/port-check` fails on:

- a patched row without a patch or reason, or with a class;
- a patched row whose patch is not in `patches/ts/` or not in `patches/series`, which makes a stale row fail once its
  patch leaves the series;
- a patched row whose case `patches/cases.toml` does not list for its patch;
- a patched row with no `// patched:` line of the same title, patch and reason, or such a line with no row;
- a passing row for a case that a patch of the series changes: its test still asserts upstream's expectation.

A patched case counts as ported, and as passing when its test passes. score.py and check-task.py show the number of
patched cases. When a patch leaves the series, because upstream took the change or the app dropped it, its rows go
back to `passing` with upstream's expectation, or stay patched under the patch that now holds the change.

## Differential and compatibility tests

- `pi_oracle::Oracle::shared()` runs upstream TypeScript built at the pin, with the patches of `patches/series`
  applied, from `<main checkout>/.cache/upstream/<key>/`: the key is the pin while the series is empty, else
  `<pin>-patched-<hash of the series>` (`scripts/oracle-cache.sh`). Build it with `scripts/oracle-build.sh`
  (idempotent, shared by all slots); `--unpatched` builds the pin alone. A slot whose series adds a patch builds its
  own key, so main's build stays as it is.
- Property tests use `proptest` with `PROPTEST_CASES` defaulting to 2000; `scripts/deep-diff.sh` runs 100,000.

## Deviations from upstream

Record each in the file's header and keep this list current.

| Upstream | Rust | Why |
| --- | --- | --- |
| `JSON.stringify`, `.length` | `pi-js` crate | JavaScript number formatting and UTF-16 lengths |
| `AbortController`, `AbortSignal` globals | `pi_js::abort` | One signal type shared by chord, pi-ai and pi-durable; reasons are `AbortReason` |
| `copyJson(unknown)`, `isJsonValue(unknown)` | `chord::json` on any `Serialize` value | `None` is `undefined`; cycles and prototypes don't exist in Rust values |
| Chord drafts as Proxies | Explicit draft API | No Proxies in Rust; ops and values stay the same |
| Chord delta `JsonValue` | `chord::delta::Json`, containers behind `Arc`, strings `pi_js::SharedText`, objects `chord::delta::JsonObject` | Revisions share what they did not change; JS identity is `Json::same` (pointer equality); an append op extends the string in place, see "Streaming partials"; `JsonObject` keeps JavaScript's key order (array-index keys first, ascending, then insertion order), so reads, tracker ops and diffs visit members as upstream does |
| `quickjs-wasi` JS glue, Node workers | wasmtime host in `pi-codemode/src/runtime/host.rs`, threads | Same `quickjs.wasm`, same VM fingerprint |
| `diff` package | Its `diffLines` ported in pi-durable `tools/edit_diff.rs` | Line alignment and patch text identical to diff 8.0.4's |
| photon, image worker threads | `pi-images.wasm` under wasmtime (pi-durable `images/pi_images/processor.rs`), `spawn_blocking` | The same file upstream loads (`crates/pi-durable/wasm/SOURCE.md`): same bytes out, same 512 MiB ceiling, a trap loses only its instance |
| Vendor SDKs (Anthropic, OpenAI) | Direct HTTP and SSE | pi-ai uses the SDKs only to build requests |
| `node:sqlite` | rusqlite (bundled) | |
| Model catalog generator | JSON data in `crates/pi-ai/data/` | The generator stays upstream; Rust reads its output |
| Records whose key order depends on the spreads that built them | `KeyOrder` field on `EntryRecord`, `EntryDraft`, `SubmissionRecord`, `TaskRecord` (pi-durable types.rs) | A struct has one field order; the code that builds a record sets the order upstream's spreads give, and a record read from storage keeps its own |
| Message objects copied as JSON (`copyJson`, spreads) | `MessageJson` field on pi-ai's message and content block structs (pi-ai types.rs) | A message or block read from JSON writes its keys in the order it read them and keeps the keys its struct does not model |
| `TelemetryContext.startSpan<T>`, `WeakMap` context identities | `start_span_dyn` with a boxed callback plus `TelemetryContextExt::start_span`; adapters downcast contexts | Generic trait methods are not object safe; the callback returns `Result<T, E>` with `E: AsSpanError` |
| Events that all hold the provider's one mutable message as `partial` | Each event holds a clone; `SharedText` (pi-js shared_text.rs, re-exported by pi-ai types.rs) for block text, thinking and signatures, `ToolCallArguments` (shared JSON) for tool call arguments (pi-ai types.rs) | A clone shares every string, so streaming costs time and memory linear in its length; see "Streaming partials" |
| Content blocks of types the unions do not name, kept by erased TypeScript types | `Unknown(JsonValue)` variant on pi-ai's `TextOrImageContent` and `AssistantContent` | A stored block of another type, such as the agent app's `file` attachments, reads and writes back unchanged; code that switches on `type` sends it down the branch upstream's code gives it |
| `globalThis.fetch`, `vi.stubGlobal("fetch", ...)` | `pi_ai::types::global_fetch`, `stub_global_fetch` | Code that calls the global (OAuth flows) gets a process-wide fetch that tests replace; stubs are serialized |
| `globalThis.WebSocket`, `vi.stubGlobal("WebSocket", ...)` | `pi_ai::types::global_web_socket`, `stub_global_web_socket` | Without a stub, sockets connect with tokio-tungstenite; a stub hands out the client end of an in-memory duplex, and the handshake and frames run over it; stubs are serialized |
| `vi.setSystemTime` while other test files keep the real clock | `pi_js::globals::set_thread_globals` | Replaces the globals for one thread, the test's current-thread runtime, so tests that run at the same time on other threads keep theirs |
| Credentials built as object literals in a flow's key order, auth.json entries the `Credential` union does not name | `CredentialKeyOrder` on pi-ai's `ApiKeyCredential` and `OAuthCredential`, `Credential::Unknown(Value)`, `CredentialType` (pi-ai auth/types.rs) | auth.json is shared with the TypeScript app: a refreshed credential writes the bytes TypeScript writes, and an entry of another type or with a missing field reads and writes back unchanged |
| Anthropic workload identity federation: the SDK exchanges and caches the OIDC token (`getAnthropicFederation`) | `FEDERATION_NOT_PORTED` (pi-ai api/anthropic_messages.rs) | The config resolves as upstream resolves it, but a request that needs the token exchange fails with this message. David uses Anthropic OAuth subscriptions, not federation |
| `Date.now()`, `performance.now()`, `Math.random()`, `crypto.getRandomValues()` globals, replaced by the scenario runner | `pi_js::globals` (`date_now`, `performance_now`, `math_random`, `get_random_values`, `set_globals`) | Every caller reads the same process-wide source, so the scenarios' virtual clock and seeded mulberry32 reach the faux provider, the stream timing, UUIDv7 and code mode as they reach upstream's; `set_globals` is for tests only |
| Chord delta path segments, path ids and counts: any non-negative integer (`assertSafePath`, `okRef`, the `#` check, splice and trim counts) | `usize` (chord `delta/mod.rs`): a path segment or path id of 2^64 or more is refused with `UnsafePathError`, `bad path id` or the `#` shape error; a count of 2^64 or more saturates at `usize::MAX` and is written back as `18446744073709552000` where upstream writes `1e+21` | Only a broken or hostile client sends such numbers; refusing a segment or id is the safe outcome, and keeping the original count would need another count type in `Op` |
| Tool diagnostics copied with `copyJson` | `KeyOrder` field on `ToolDiagnostic` (pi-durable harness/types.rs) | A diagnostic a tool reports writes its keys in the order the tool gave them |
| Strings that hold a lone surrogate: a `.slice` that cuts a surrogate pair, `"\ud83d"` escapes in JSON or YAML, and the yaml package's error excerpts, which cut lines at 80 UTF-16 units | The lone surrogate becomes U+FFFD (pi-js utf16.rs, pi-yaml errors.rs and compose/resolve_flow_scalar.rs) | A Rust `String` cannot hold one (PLAN.md, section 3, item 6). Printed text is the same, since stdout writes U+FFFD for it too, but `JSON.stringify` writes `\ud83d` where Rust writes U+FFFD. Matching it needs a string type that can carry lone surrogates; that decision is listed for David |
| The `yaml` package's objects, which have identity: every alias of an anchor is the same object, and an alias inside its own anchor makes a cycle | `pi_yaml::Parsed`: the objects in a `Heap`, values refer to them by `ObjectId` (pi-yaml value.rs); pi-coding-agent's `Frontmatter` reads fields from it without converting it | An alias costs one id, so a small document cannot expand into millions of values, cycles need no reference counting, and `SameValueZero` compares ids as JavaScript compares identities |
| `RangeError: Maximum call stack size exceeded` from `JSON.stringify`, `copyJson`, `structuredClone` and recursive walks of values nested deeper than V8's stack | `pi_js::depth`: one limit, `MAX_DEPTH` (1,000 levels), and `StackOverflow` with that message where upstream throws (`try_stringify`, `check_depth`); `grow` adds stack in recursive walks, `drop_deep` drops a value without recursion | A Rust stack overflow aborts the process. pi-schema, pi-codemode, pi-ai's faux provider and tool call arguments, chord's `Json` conversions, the Harness's tool calls, `appendEntry` and the SQLite reads use it. Upstream's own limit depends on the stack in use (6,035 levels for `JSON.stringify` with an empty stack), so between 1,000 and that, Rust fails where upstream may not |
| The relative order of two independent tasks whose order depends on I/O timing: a provider stream, a real timer, a retry backoff against a compaction | Not matched: such results re-enter the core when they arrive; scenarios order such work with gates (fixtures/scenarios/README.md, "Gates"), so both runners take the same path. Tasks that finish without I/O between them (tools that resolve at once, nested calls, handlers that await one promise) run in upstream's order ("Ordering guarantees"). SQLite is not I/O of this kind: it answers at the call, as node:sqlite does ("Runtime") | Upstream's own order there depends on when the I/O answers. Supervisor's decision, 2026-12-02, narrowed for fix-durable-harness-tests-ownership-4 |
| JavaScript `Map` and `Set` deletes, O(1) amortized and order-keeping | `JsMap` and `JsSet` (pi-durable types.rs) for the Session's and the scheduler's indexes | `IndexMap::shift_remove` moves every later entry, which made reserving a 20,000-task chain quadratic; other `IndexMap`s that stay small keep `shift_remove` |
| `bigint` and `undefined` values and schemas in pi-schema (TypeBox `Type.BigInt`, `BigInt(...)` values, `{ x: undefined }`) | not represented: pi-schema works on `serde_json::Value`, so a `bigint` or `undefined` schema accepts no value | Every value Rust coerces or validates comes from JSON, where neither occurs, and upstream's `JSON.stringify` throws on a bigint, so a bigint result could not be stored or sent upstream either. Supervisor's decision, 2026-12-02 |
| Node's `child_process.spawn` and `spawnSync`, safe because Node runs JavaScript on one thread, and `server.listen` on a fixed port (Rust-only) | `pi_spawn::Command` (crates/pi-spawn) for every child the port starts: pi-durable env/node.rs `exec` and the tools' test environment, pi-mcp transports/stdio.rs, pi-coding-agent utils/child_process.rs, and their tests. A crate `clippy.toml` in pi-durable, pi-mcp and pi-coding-agent forbids std's and tokio's `Command`; only the Windows `taskkill` calls allow it. The OAuth callback servers (pi-ai auth/oauth/callback_server.rs, pi-mcp oauth/callback.rs) bind a fixed port with `pi_spawn::bind_tcp_listener` | On macOS a socket or pipe gets close-on-exec only after it is made, so a child std or tokio starts on another thread in that moment inherits it and holds it until it exits; a git child held an OAuth port in the agent app. pi-spawn starts a macOS child with `posix_spawn` and `POSIX_SPAWN_CLOEXEC_DEFAULT`, so it gets only its stdio. It finds the program as libuv's `uv__spawn_resolve_and_spawn` does, calling `posix_spawn` on each candidate, so a spawn fails with libuv's errors (EACCES, ENOEXEC, ELOOP), and changes a child's directory with `posix_spawn_file_actions_addchdir_np`, as libuv does. nix has no wrapper for that function, so pi-spawn calls it through libc in one `unsafe` block (`add_chdir` in posix_spawn.rs; the crate denies `unsafe_code` elsewhere). `/usr/bin/env -C`, the alternative without `unsafe`, read a program path with `=` as a variable, ran a file without `#!` through `sh`, and turned a directory that cannot be entered into exit code 125. `Command::pass_fd` gives a child a descriptor at a fixed number above 2 (Chromium's `--remote-debugging-pipe`, for the agent app): a dup2 file action on macOS, the command-fds crate elsewhere. A child holds a copy of every descriptor while `posix_spawn` runs, so a fixed port is bound under a lock no child starts under, as Go's `ForkLock`. Elsewhere pi-spawn uses std's and tokio's `Command`. pi-durable's `spawn_fds` test checks it |
| `JSON.parse` reads a number beyond f64's range, such as `1e400`, as `Infinity` | `pi_js::json_parse` fails with serde_json's "number out of range at line 1 column 5" | A `serde_json::Value` cannot hold `Infinity`. A tool call with such an argument gets an `argumentsError` in Rust, where upstream's validator sees `Infinity`. David's decision, 2026-12-03: accept it |

## Ordering guarantees

Every statement about order, or about what one step observes of another, in upstream's `docs/spec.md`,
`docs/group-commit.md` and the comments of `src/session/session.ts`, `session/writer.ts` and `harness/scheduler.ts`
(paths under `packages/durable/` at the pin), the orders upstream's tests assert that Rust once relaxed, and the Rust
ports' own (core_thread.rs, "Runtime" above). "ordering" tests are in `cargo test -p pi-durable --test ordering`
(`crates/pi-durable/tests/ordering/`): each runs on a `multi_thread` runtime with 4 workers, with callers on several
threads at once, and repeats 10 to 50 iterations. Where upstream runs a continuation on the Session's event loop, one
test runs it on the core, one in host code that host threads (each with a single-threaded runtime of its own) run
with `run_on_core`, and one in host code that tasks of the 4-worker runtime run with `run_on_core`. "upstream" tests
are in `pi_durable_upstream`.

| Guarantee | Source | Test |
| --- | --- | --- |
| Commits are published in line order, to the Session's own observers and to `observeCommits()` observers. | `docs/spec.md:62-64`, `docs/spec.md:85-86`, `docs/spec.md:1876-1878`, `docs/group-commit.md:27`, `src/session/writer.ts:18`, `src/session/writer.ts:72-75`, `src/session/session.ts:205-207` | `ordering spec::publishes_commits_in_line_order` |
| A deferred commit is published when memory adopts it, once the commits before it are published. | `docs/spec.md:67-70`, `docs/spec.md:2066-2068`, `docs/group-commit.md:210-212`, `src/session/session.ts:209` | `ordering spec::publishes_a_deferred_commit_once_the_commits_before_it_are_published` |
| The line runs one job at a time: a commit's callback and its settlement, or a read on the line. | `docs/spec.md:82`, `docs/spec.md:1872-1874`, `docs/group-commit.md:147`, `src/session/session.ts:204` | `ordering spec::runs_one_commit_callback_at_a_time` |
| A callback never observes what an unpublished commit wrote; at its first touch of such a key it waits until that commit is stored and published. Memory shows a complete prefix of the log. | `docs/spec.md:83-85`, `docs/spec.md:1878-1880`, `docs/spec.md:1883-1892`, `docs/group-commit.md:30`, `docs/group-commit.md:157-158`, `src/session/session.ts:209-211`, `src/session/session.ts:425-428` | `ordering spec::a_callback_never_observes_what_an_unpublished_commit_wrote` |
| Every job's outcome (commits with and without writes, line reads, deferred commits, callback errors) is delivered in line order. | `docs/spec.md:86`, `docs/spec.md:1894-1897`, `docs/group-commit.md:26`, `docs/group-commit.md:200-201`, `src/session/session.ts:211`, `src/session/session.ts:1589-1590` | `ordering spec::delivers_every_outcome_in_line_order` |
| Watch listeners run later, as tasks the line never waits for; commits never wait for a callback to settle. | `docs/spec.md:86-88`, `docs/spec.md:1966-1967`, `docs/spec.md:6307-6308` | `ordering spec::the_line_never_waits_for_a_watch_listener` |
| A watch has one serialized listener: it awaits the listener before its next call, and each call carries the newest committed value. | `docs/spec.md:6143`, `docs/spec.md:6302-6308` | `ordering spec::calls_a_watch_listener_one_call_at_a_time_in_commit_order` |
| Host `observeCommits()` observers of a commit run one task after its publication and before the next commit of the call is published. | `docs/spec.md:1915-1917`, `docs/spec.md:1920-1922`, `docs/group-commit.md:28-29`, `src/session/session.ts:207-208`, `src/session/session.ts:896-899`, `src/session/session.ts:1398-1400`, `session/session.rs` header (`queueMicrotask`) | `ordering spec::host_observers_of_a_commit_run_before_the_next_is_published` |
| As above, with the commits made in host code run with `run_on_core` from tasks of the 4-worker runtime. | as above | `ordering spec::host_observers_of_a_commit_run_on_the_core_from_multi_thread_callers_run_before_the_next_is_published` |
| The continuation of the `commit()` a commit resolves starts before the next commit of the same storage call is published (commit and continuation in host code run with `run_on_core` from host threads with single-threaded runtimes). | `docs/spec.md:1920-1923`, `docs/group-commit.md:28-29`, `docs/group-commit.md:217-220`, `src/session/writer.ts:74-75`, `src/session/writer.ts:239`, `src/session/writer.ts:347-350`, `writer::Writer` | `ordering spec::a_commit_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published` |
| As above, continuation spawned on the Session's core (upstream's event loop form). | as above | `ordering spec::a_commit_continuation_on_the_core_starts_before_the_next_commit_is_published` |
| As above, commit and continuation in host code run with `run_on_core` from tasks of the 4-worker runtime. | as above | `ordering spec::a_commit_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published` |
| The continuation of a `waitForTask()` a commit resolves starts after the host observers got the commit and before the next commit of the call is published (wait and continuation in host code run with `run_on_core` from host threads with single-threaded runtimes). | `docs/spec.md:1915-1917`, `docs/spec.md:1920-1923`, `docs/group-commit.md:217-220`, `src/session/session.ts:913-917` | `ordering spec_tasks::a_wait_for_task_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published` |
| As above, wait made and continued on the Session's core. | as above | `ordering spec_tasks::a_wait_for_task_continuation_on_the_core_starts_before_the_next_commit_is_published` |
| As above, wait and continuation in host code run with `Harness::run_on_core` from tasks of the 4-worker runtime. | as above | `ordering spec_tasks::a_wait_for_task_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published` |
| The continuation of a `Submission.wait()` a commit resolves starts after the host observers got the settling commit and before the next commit is published; conversations answer with the faux provider while load callers commit (core form, and `run_on_core` from host threads and from tasks of the 4-worker runtime). | `docs/spec.md:1922-1923`, `docs/group-commit.md:219-220` | `ordering spec_tasks::a_submission_wait_continuation_run_on_the_core_from_a_host_thread_starts_before_the_next_commit_is_published`, `ordering spec_tasks::a_submission_wait_continuation_on_the_core_starts_before_the_next_commit_is_published`, `ordering spec_tasks::a_submission_wait_continuation_run_on_the_core_from_a_multi_thread_caller_starts_before_the_next_commit_is_published` |
| An observer detached before the dispatch of a commit does not get it; nothing reaches it once `detach()` returned. | `docs/spec.md:1953-1957`, `CoreHandle::enter` | `ordering spec::a_detached_host_observer_gets_no_commit_once_detach_returned` |
| A host observer's `end` comes once, when the Session has closed, after its last publication. | `docs/spec.md:1957-1958`, `src/session/session.ts:898-899` | `ordering spec::a_host_observer_ends_after_its_last_publication` |
| A host commit observer's `advance` may return work (upstream: a promise). Nothing waits for it and the observer keeps getting commits; a failure of the work is reported once it happens, with the context of the publication whose `advance` returned it, then detaches the observer and ends it `listener_error`. The work runs as a task of the core. | `src/session/session.ts:1789-1810` (`guardObserver`), `test/harness-telemetry.test.ts` ("preserves async listener error containment and report counting") | `upstream harness_telemetry::durable_telemetry::preserves_async_listener_error_containment_and_report_counting`, pi-durable lib `session::session::tests::a_commit_observer_whose_work_fails_is_reported_then_and_gets_commits_until_then` |
| Close listeners run when close begins, after admission is sealed. | `docs/spec.md:1960-1961`, `docs/spec.md:1980-1981`, `docs/group-commit.md:224` | `ordering spec::close_listeners_run_after_admission_is_sealed` |
| The Harness signals task invocations after every close listener ran. | `docs/spec.md:1962-1965`, `docs/group-commit.md:224` | `ordering spec_tasks::task_invocations_are_signalled_after_every_close_listener_ran` |
| Close lets admitted callbacks finish, settles and publishes every pending and in-flight storage call, and closes Storage last. | `docs/spec.md:1981-1984`, `docs/group-commit.md:224-226` | `ordering spec::close_stores_and_publishes_every_admitted_commit_before_storage_closes` |
| `unloadDocuments()` waits until every commit admitted before it is published. | `docs/spec.md:1986-1989`, `docs/group-commit.md:227-228` | `ordering spec::unload_waits_until_every_admitted_commit_is_published` |
| Holds leave their queue at logical admission, so a commit never stores a hold adopted after it in line order; every stored document is a state memory had. | `docs/spec.md:75-76`, `docs/spec.md:2063-2066`, `docs/group-commit.md:212-213`, `src/session/session.ts:1145-1146` | `ordering spec::a_commit_never_stores_a_hold_adopted_after_it` |
| Each commit of a storage call gets its own outcome in line order: before a refusal they resolve, the refused one rejects with the refusal, every later job gets `SessionFailed` even when its callback ran first; nothing after the failure is published. | `docs/spec.md:64-66`, `docs/spec.md:6927-6935`, `docs/spec.md:6952-6953`, `docs/group-commit.md:136-137`, `docs/group-commit.md:201-202`, `src/session/session.ts:1592-1593` | `ordering spec::outcomes_after_a_refused_commit_are_session_failed_in_line_order` |
| A refusal fails the Session only once the commits before it are published and the host observers got the last of them. | `docs/spec.md:6933-6935`, `docs/spec.md:6963-6965`, `src/session/writer.ts:195-199`, `src/session/writer.ts:284-286` | `ordering spec::the_session_fails_after_host_observers_got_every_published_commit` |
| A storage call that rejects after storing some of its commits: the stored ones are published and the host observers get them, then every commit of the call rejects with the storage error; the unstored ones are not published; the Session fails with that error. | `docs/spec.md:62-64`, `docs/spec.md:6936-6940`, `docs/group-commit.md:138-139` | `ordering spec::a_call_that_rejects_after_storing_publishes_what_it_stored_then_rejects_every_commit` |
| A commit whose adoption throws rejects with that error; the commits after it in the call are durable, unpublished and get `SessionFailed`; the ones before resolve. | `docs/spec.md:6941-6945`, `docs/group-commit.md:140-141` | `ordering spec::the_commits_after_one_whose_adoption_throws_are_durable_unpublished_and_session_failed` |
| A commit whose own observer (`followCommits`) throws stands; the commits after it in the call are durable, unpublished and get `SessionFailed`. | `docs/spec.md:6941-6945`, `docs/group-commit.md:140-141` | `ordering spec::the_commits_after_one_whose_own_observer_throws_are_durable_unpublished_and_session_failed` |
| A scheduler commit (`commit_internal`) that writes nothing and waited at no gate delivers at once, ahead of an unpublished commit before it; one that writes waits for its own publication. | `docs/spec.md:1896-1897`, `docs/group-commit.md:203-206`, `src/session/session.ts:481-486` | `ordering spec::an_internal_commit_without_writes_delivers_at_once_and_one_with_writes_after_its_publication` |
| `onReport` gets the error that fails the Session once, after the Session is sealed: a commit the handler makes is rejected with `SessionFailed`. | `docs/spec.md:6903-6905` | `ordering spec_tasks::on_report_gets_the_failure_once_after_the_session_is_sealed` |
| A commit resolves only once it is durable and published. | `docs/spec.md:1894-1895`, `docs/group-commit.md:26`, `docs/group-commit.md:135` | `ordering group_commit::a_commit_resolves_only_once_it_is_durable_and_published` |
| The writer sends the pending batch only when no call is in flight and the previous call's parts are published. | `docs/spec.md:1875-1877`, `docs/group-commit.md:150-151`, `src/session/writer.ts:72-74`, `src/session/writer.ts:160` | `ordering group_commit::the_writer_sends_one_call_at_a_time_once_the_previous_one_is_published` |
| The abort signal of a run invocation whose task a commit newly marks follows the publication, after the host commit observers got it. | `docs/spec.md:1913-1917`, `src/harness/scheduler.ts:855-858`, `src/session/session.ts:913-917` | `ordering scheduler::the_abort_signal_follows_the_host_observers_of_the_mark` |
| A run invocation never commits after its durable abort mark; a runtime commit it queued lands before the end decision or is rejected. | `docs/spec.md:2509`, `src/harness/scheduler.ts:306-310` | `ordering scheduler::a_run_invocation_never_commits_after_its_abort_mark` |
| The scheduler's memory mirrors every committed non-terminal task record and changes only at publication; its decisions never act on a write before its publication (a waiter resumes only once the end of the task it waits for is published). | `docs/spec.md:2487-2493`, `src/harness/scheduler.ts:292-294`, `src/harness/scheduler.ts:311-317` | `ordering scheduler::the_scheduler_memory_mirrors_published_task_records_and_its_decisions_wait_for_them` |
| The calls of one thread enter the core in the order it makes them; a job takes its line position at the call. | `session/core_thread.rs` header, `session/session.rs` header (the line) | `ordering rust_port::the_calls_of_one_thread_take_their_places_on_the_line_in_call_order` |
| A job runs in line order whether or not its caller polls the returned future; dropping it does not withdraw it. | `session/session.rs` header (the line), `session::spawn_job`, `Session::commit` (types.rs) | `ordering rust_port::a_commit_runs_in_line_order_whether_or_not_its_caller_polls_it` |
| A caller outside the core, on a single-threaded or a multi-threaded runtime, is resumed before the core's next step: its result is ready and its task woken while the commit it waited for is the newest publication. | `session/core_thread.rs` header, `Deliver::send` | `ordering rust_port::a_plain_caller_is_resumed_before_the_cores_next_step` |
| The core never waits for a caller's progress: a caller whose single-threaded runtime is alive and idle (its `block_on` returned, a polled result kept, its thread blocked) stalls no other call, and a runtime's next driver thread reaches the core. | `session/core_thread.rs` header | `ordering rust_port::a_caller_that_keeps_its_current_thread_runtime_idle_stalls_no_other_call` |
| A call from a `spawn_blocking` thread of a single-threaded runtime settles beside the calls of the thread that drives the runtime. | `session/core_thread.rs` header | `ordering rust_port::a_call_from_a_blocking_thread_of_a_current_thread_runtime_settles` |
| A watch the Session or the Harness hands to a caller (a document, the task graph, a conversation's view) delivers on the core, whatever thread starts it: one started from a current-thread runtime that then idles, from one that shuts down right after, or from a thread with no runtime gets every later commit. | chord `watch.rs` header (`Spawn`), `session/core_thread.rs` header | `ordering rust_port::watches::a_document_watch_started_off_the_core_delivers_on_the_core`, `ordering rust_port::watches::a_task_graph_watch_started_off_the_core_delivers_on_the_core`, `ordering rust_port::watches::a_view_watch_started_off_the_core_delivers_on_the_core` |
| A commit on SQLite made on the core is published in the 44th microtask after the call, as upstream's on `openNodeSqliteStorage`, whatever the speed of the connection thread. | `session/core_thread.rs` header, chord's `sqlite/node.rs` header (`SerialOperationQueue`), `core_thread::returned` | `ordering rust_port::a_commit_on_sqlite_is_published_after_upstream_s_microtasks_whatever_the_connection_thread_s_speed` |
| A commit's caller resumes 5 microtasks after its publication: in the 49th after the call on SQLite and the 15th on MemoryStorage, as upstream's (measured on the oracle). | `SessionImpl::enqueue` | `ordering rust_port::a_commit_resumes_its_caller_five_microtasks_after_its_publication` |
| Operations queued on SQLite behind a transaction (two plain operations, a second transaction and one more operation) settle in the microtasks upstream's `SerialOperationQueue` settles them in, measured on the oracle. | chord's `sqlite/node.rs` header (`SerialOperationQueue`) | `ordering rust_port::operations_queued_behind_a_transaction_settle_in_upstream_s_microtasks` |
| Each read of the SQLite storage resumes its caller in the microtask upstream's does, measured on the oracle for 14 reads. | `storage/sqlite/storage.rs` header | `ordering rust_port::a_read_of_sqlite_storage_resumes_its_caller_in_upstream_s_microtask` |
| An operation queued behind another settles in the microtask upstream's promise chain settles it, also when its caller awaits it only after the one before it resumed (B2 behind T1 and B1 resumes in lap 13 either way), measured on the oracle. | chord's `sqlite/node.rs` header (`SerialOperationQueue`) | `ordering rust_port::an_operation_awaited_after_the_one_before_it_settles_in_upstream_s_microtask` |
| An operation queued behind a transaction whose future nobody polls still settles and lets the queue go in upstream's microtasks: a call made after the transaction let the queue go but before that operation settled waits for its tail, and the calls after it run at the call, measured on the oracle. | chord's `sqlite/node.rs` header (`SerialOperationQueue`) | `ordering rust_port::an_operation_whose_future_is_held_unpolled_lets_later_calls_run_at_the_call` |
| A transaction runs whether or not anyone awaits it, as upstream's promise chain does: one queued behind another starts its callback in upstream's microtask while a caller awaits a read queued after it first (T2's callback in lap 4, the read in lap 16 with T2's row), and one called while nothing is pending starts its callback in the call and lets a later read settle in lap 8 with its row, measured on the oracle. A transaction whose future is dropped still commits. | chord's `sqlite/node.rs` header (`SerialOperationQueue`), `SqliteDatabase::transaction_dyn` (`'static` callback) | `ordering rust_port::a_queued_transaction_runs_while_an_operation_after_it_is_awaited_first`, `ordering rust_port::an_immediate_transaction_runs_while_an_operation_after_it_is_awaited_first`, `chord_upstream sqlite::node::rust_port::a_transaction_whose_future_is_dropped_still_runs_and_commits` |
| Outside a tokio runtime, where the caller's future runs a transaction's chain, a transaction whose future was dropped while it waited for the connection lets the next transaction hold the connection alone. | chord's `sqlite/node.rs` header (`SerialOperationQueue`) | `chord_upstream sqlite::node::rust_port::a_dropped_waiting_transaction_lets_the_next_transaction_hold_the_connection_alone` |
| A call into a stopped core blocks no thread: a synchronous call returns, an asynchronous result stays pending. | `session/core_thread.rs` header, `CoreHandle::enter` | `ordering rust_port::a_call_into_a_stopped_core_blocks_no_thread` |
| A dropped Session's core thread ends and leaves no task on the runtime it was opened on (1,000 Sessions). | `session/core_thread.rs` header | `ordering rust_port::dropping_sessions_ends_their_core_threads` |
| Of a commit's two parts stored together, the reservation pass that a publication asks for plans while the next part waits at `publishing`; the writer starts a flush at the admission, as `#pump` runs `#flush` at once. | `src/session/writer.ts:138-157`, `test/harness-tasks.test.ts:787-853` | `upstream harness_tasks::task_scheduling::runs_a_waiter_whose_last_dependency_is_published_while_a_reservation_pass_plans` |
| Handlers that await one promise a host resolves continue together, in order, before what they start runs (the wakeups of one event on another thread join the core's queue at once). | `test/harness-tasks.test.ts:731-785` | `upstream harness_tasks::task_scheduling::finalizes_a_holder_whose_last_child_is_published_while_a_finalize_pass_plans_other_holders` |
| After `await abortTask(id); await close()` the seal comes before the drain starts the abort handler: the caller's continuation runs before the core's next step. | `src/harness/scheduler.ts:1957-1962`, `test/harness-tasks.test.ts` ("signals and joins the run before returning, then runs the abort handler") | `upstream harness_tasks::task_abort::signals_and_joins_the_run_before_returning_then_runs_the_abort_handler`, `upstream harness_ownership::ownership::applies_marks_found_through_an_edge_loaded_after_reopen_once_a_failed_cascade_commit_is_reopened`, `ordering spec_tasks::close_after_an_awaited_abort_task_run_on_the_core_from_a_host_thread_seals_before_the_abort_handler_starts`, `ordering spec_tasks::close_after_an_awaited_abort_task_on_the_core_seals_before_the_abort_handler_starts`, `ordering spec_tasks::close_after_an_awaited_abort_task_run_on_the_core_from_a_multi_thread_caller_seals_before_the_abort_handler_starts` |
| An awaited commit outcome resumes after the host dispatch its publication queued, also when the writer published at the admission. | `src/session/session.ts:127-130`, `test/harness-telemetry.test.ts` | `upstream harness_telemetry::durable_telemetry::attaches_synchronous_commit_listener_reports_to_the_active_submission_span` |
| A tool round's results are appended in the order upstream's turns give: `await tool.execute()`, `await attempt.end()` and `await finalResult()` each resume a microtask later. | `src/harness/tool.ts:572-592` | `upstream harness_structured::tool_rounds::aborts_a_parallel_round_with_its_generation_tools_first_then_the_generation_with_every_result_written`, `upstream harness_tools::*` (positional results), `upstream harness_park_children::nested_calls_without_waiting::park_on_their_handles_with_policy_any_and_collect_the_results_by_key_across_wakes`, scenario `nested-tools-parallel::harness` and `::harness-mt` |
| A queued document sweep runs before the continuation of the call whose end queued it. | `src/session/session.ts:1031-1033` | `upstream session_document_retention::document_cache_retention::migrates_a_document_again_after_its_eviction` |
| Many held siblings that end together finalize in one pass, also with the caller on a 4-thread runtime: no job reads the scheduler between a writer unregistering a part's keys and publishing it. | `src/session/writer.ts:72-75`, `test/harness-ownership.test.ts` | `upstream harness_ownership::ownership::finalizes_many_held_siblings_that_end_together_in_one_pass` (multi_thread), `upstream harness_ownership::rust_port::finalizes_many_held_siblings_that_end_together_in_one_pass_50_times_on_a_multi_thread_runtime` |
| Every scenario publishes the same commit sequence as TypeScript's recorded run with the Rust caller on a 4-thread runtime. | `fixtures/scenarios/README.md` | scenario checks `<scenario>::harness-mt` (`cargo test -p pi-durable --test pi_durable_scenarios`) |

Not tested:

| Guarantee | Source | Why |
| --- | --- | --- |
| An observer attached between a publication and its dispatch gets the commit only when one was attached at the publication. | `docs/spec.md:1953-1956` | none: the window is one core task, which a host thread cannot target |
| No order between host listeners, watch listeners and `onWake`. | `docs/spec.md:1917-1920`, `src/session/session.ts:208-209`, `src/harness/scheduler.ts:1830-1831` | none: states that there is no order |

### Microtask offsets no test observes

David's rule, 2026-12-02: Rust copies upstream's microtask counts only where an upstream test, an ordering test or a
differential scenario observes them, and names that test above. The offsets below are known differences that no test
observes. They are not fixed and have no oracle test. With upstream's counts in place of Rust's at once (`wait()`
resuming 2 after a pending waiter and 3 after the line read for a settled record, 1 more through a bound handle, and
the line's handoffs and tail, which fix-sqlite-answer-order-1 has since made upstream's), every pi-durable suite
passed as before: lib 441, ordering 53, compat 76, diff 46, scenarios 220 (with `harness-mt`) and upstream 1781, with
the settings count of 35 per round (lib, ordering, scenarios and upstream in three runs). So none of them decides an
outcome a test checks. The suites do see `wait()`'s count:
with no yields in `wait()` at all, `harness_restart_failure::the_restart_limit_on_the_normal_path_11139::resolves_the_settings_no_more_often_than_before_only_a_task_that_was_cut_off_reads_the_limit`
fails.

| Upstream | Rust | Where |
| --- | --- | --- |
| `Submissions.wait()` returns `found.promise` from an async function (`src/harness/submissions.ts:134-145`): a caller resumes 2 microtasks after a pending waiter settles and 3 after the line read for a record already settled; a bound handle's async wrapper (`src/harness/harness.ts:571-576`) adds 1 to each. | 2 yields after either: a caller resumes 3 microtasks after a waiter settles and 2 after the line read, through a root or a bound handle. | `Submissions::wait`, the bound handle's `wait` (harness.rs) |

## Streaming partials

Upstream's providers mutate one `AssistantMessage` and put that same object in every event as `partial`. Rust events
are values: a provider pushes `partial: output.clone()`. The clone must not copy what the stream grew, or streaming a
long text or tool input costs time and memory quadratic in its length (each queued event would hold its own copy).
Every provider follows these rules:

- Grow text with `SharedText::push_str` on the block's `text` or `thinking`. The block's text is the tip of an
  append-only buffer, so the append is in place and every earlier partial keeps showing its own prefix of the same
  buffer. Assigning a whole new string (`block.text = text.into()`) is fine once, at a block's end.
- Set streamed tool call arguments from the parser's shared snapshot: `block.arguments =
  ToolCallArguments::from(arguments_stream.append(delta))` (`ToolCallArgumentsStream`, utils/streaming_json.rs). Never
  convert the snapshot to a `serde_json::Value` per delta. A provider that streams a raw string argument (OpenAI's
  custom tool input) keeps a `SharedText` that grows by each delta and puts it into a one-member `SharedObject`
  (openai_responses_shared.rs, `set_custom_input_arguments`).
- Code that needs the arguments as JSON calls `arguments.to_object()` or `to_value()` once, outside the per-delta path.
- A partial clone still copies the content `Vec` and the short strings of each block (ids, names), so it costs the
  number of blocks.

Chord's JSON strings are `SharedText` too (`chord::delta::Json::String`), for the same reason: a tracker keeps the
previous revision while the next one appends to its string, and every append op (`appendText()`, `apply`,
`applyImmutable`, the trusted apply and the pending queue's merge) calls `push_str` on a clone of the old string.
The tracker's draft appends in place, and when `prepare()` then applies the same append op to the base revision,
`push_str` finds the appended bytes already in the buffer after the base's text and shares them instead of copying.
So streaming text into a document costs time and memory linear in its length
(`delta_append_text::appendtext_cost`). A string keeps its whole buffer alive, up to twice the length of the longest
text appended to it; retention tests count `SharedText::capacity()`.

`constrained_sampling::constrained_tool_sampling::streams_custom_tool_input_in_time_and_memory_linear_in_its_length`
measures the allocated bytes as upstream does, and `api::openai_responses_shared::tests::partials_share_the_text_and_tool_input_they_stream`
checks that partials share their buffers. New providers (Anthropic, Codex) add such a check for their deltas.
