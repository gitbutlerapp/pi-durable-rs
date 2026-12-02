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
  tokio runtime per Harness, mirroring JavaScript's event loop (PLAN section 4, "Harness concurrency"). I/O runs on
  the shared runtime and reports back over channels. SQLite runs on its own thread (Chord's rusqlite driver).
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
  covers. check-task counts them: the tests that match no name must be at least as many as such cases in the source.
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

## Differential and compatibility tests

- `pi_oracle::Oracle::shared()` runs upstream TypeScript built at the pin from `<main checkout>/.cache/upstream/<pin>/`.
  Build it once with `scripts/oracle-build.sh` (idempotent, shared by all slots).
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
| The relative order of two independent tasks that run at once (parallel tool calls, nested calls, a compaction and a generation, a recovered task and new input), which upstream's microtask counts decide | Not matched: Rust's tasks interleave in another order; scenarios order such work with gates (fixtures/scenarios/README.md, "Gates"), so both runners take the same path | The order is not part of upstream's contract and changes with any upstream refactor; SQLite answers from a thread of its own in Rust. Supervisor's decision, 2026-12-02 |
| `bigint` and `undefined` values and schemas in pi-schema (TypeBox `Type.BigInt`, `BigInt(...)` values, `{ x: undefined }`) | not represented: pi-schema works on `serde_json::Value`, so a `bigint` or `undefined` schema accepts no value | Every value Rust coerces or validates comes from JSON, where neither occurs, and upstream's `JSON.stringify` throws on a bigint, so a bigint result could not be stored or sent upstream either. Supervisor's decision, 2026-12-02 |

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
