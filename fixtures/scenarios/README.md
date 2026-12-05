# Scenarios

Whole conversations run on upstream TypeScript at the pin through the faux provider, and checked against Rust by the
test target `pi_durable_scenarios` (`crates/pi-durable/tests/scenarios/`). RUNBOOK.md, "Score", says how they count.

- `<name>.json`: the scenario, in the format below.
- `expected/<name>/`: TypeScript's recorded run, written by `scripts/record-scenarios.sh` with
  `oracle/run-scenario.mjs`. Never edit these to match Rust; change the scenario and record it again.
- `protected.txt`: checks that matched at a landing, one `<scenario>::<check>` per line. `scripts/score.py protect`
  adds to it; the target fails when one of them stops matching. The `harness-mt` check runs the `harness` check with
  the Rust runner on a multi-threaded tokio runtime, and is protected and required whenever its scenario's `harness`
  check is; the score does not count it.

## Recorded files

- `requests.jsonl`: one line per faux provider request, in order: `index`, `incarnation` (0, or 1 after a crash),
  `responded` (how many of its incarnation's `respond` steps had run when the request was made), `released` (the
  gates opened when the request was made, in the order they opened; left out while none is), `model` (the model ID), `context` (the transcript context: system prompt, messages, tools), `options` (the request
  options without callbacks and the abort signal) and `events` (every event the faux provider streamed).
- `commits.jsonl`: one line per batch that `Storage.commit()` stored, in order: `call` (the index of the `commit()`
  call; one call stores several batches under group commit), `seq` and `writes` (its `StorageWrite` list).
- `dump.json`: the SQLite file after the run: `userVersion`, `schema` (the rows of `sqlite_master` other than
  SQLite's own) and `tables` (per table its `columns` and `rows`). JSON columns hold their parsed value as
  `{"$json": value}`, blobs are `{"$blob": base64}`. Schema rows and table rows are sorted by the bytes of their JSON
  text; the file is that value as `JSON.stringify(dump, null, 1)` with a final newline.
- `mcp.jsonl`, for a scenario with `mcp` servers: one line per JSON-RPC message an MCP server received, in order,
  `{"server", "message"}`. The harness check compares it too.
- `events.jsonl`: in order, `{"type": "commit", "seq", "changes"}` per commit publication (`Session.observeCommits`),
  `{"type": "live", "value"}` per change of the root conversation's `pi.live` document (`observeDoc`),
  `{"type": "report", "kind", "message"}` per `onReport`, `{"type": "signal", "callId", "result"}` per signal step,
  and `{"type": "crash", "afterCommit"}` and `{"type": "reopen"}` around a crash.

## What the runner fixes

- The clock: `Date.now()`, `performance.now()` (as time since the start) and `HarnessOptions.now` read one virtual
  clock. It starts at `clock.start` (default 1767225600000, 2026-01-01T00:00:00Z) and moves only when a timer fires.
- Timers: the Harness gets a fake `setTimer`. Whenever the run waits for something and the event loop has had nothing
  to do for 20 turns, the earliest timer fires and the clock jumps to its deadline; equal deadlines fire in the order
  they were armed.
- Randomness: `Math.random()` and `crypto.getRandomValues()` draw from mulberry32 seeded with `seed` (default 1), so
  the provider session IDs (UUIDv7) are fixed. Chunk sizes of the faux stream are fixed by `faux.tokenSize` (default
  `{"min": 3, "max": 3}`, 12 characters per delta).
- IDs: the storage mints them in order from 1 on a fresh file.
- Code mode runs its QuickJS VM on the calling thread (`InlineCodemodeSandbox`), so a script is event loop work.

## Format

```json
{
  "description": "What the scenario covers.",
  "seed": 1,
  "clock": { "start": 1767225600000 },
  "faux": { "tokenSize": { "min": 3, "max": 3 }, "models": [{ "id": "faux-1", "contextWindow": 400 }] },
  "settings": { "toolExecution": "sequential" },
  "agent": { "model": { "provider": "faux", "modelId": "faux-1" } },
  "signals": [{ "name": "scenario.approval", "version": 1, "schema": { "type": "object" } }],
  "codemode": true,
  "toolSearch": true,
  "mcp": [{ "name": "docs", "exposure": "codemode", "instructions": "Search first.", "tools": [] }],
  "extensions": [{ "name": "files", "sections": [], "tools": [] }],
  "responses": [],
  "steps": [],
  "crash": { "afterCommit": 5, "responses": [], "steps": [] }
}
```

Only `description` is required. `faux` passes `tokenSize` and `models` to `createFauxCore` (with `api: "faux"`);
`settings` is `HarnessSettings`; `agent` is the root's `AgentChange` (default the faux model); `signals` are
`defineSignal` definitions; `codemode` installs `createCodemodeExtension` (`true`, or its options; `models` defaults
to false); `toolSearch: true` installs `createToolSearchExtension()` after it.

`mcp` lists MCP servers, as the app (~/code/agent, server/src/mcp/) connects them. Before each Harness opens, the
first and the one reopened after a crash, the runner connects a new `McpClient` (client info `agent-app` 1.0.0 and a
request timeout of 60000 ms, as the app's defaults) to each server over a new pi-mcp in-memory transport, as a new
process would, and the crash closes the crashed process's clients. It lists its tools and installs the server's
extension as the app's `serverExtension` builds it, after the scenario's `extensions` and before code mode: the extension and its namespace are named `mcpNamespace(name)`, each
tool `createMcpToolName(name, tool)` with `normalizeMcpInputSchema(inputSchema)` as its parameters, replay `safe` for
a tool with `annotations.readOnlyHint` and `unsafe` otherwise, and a call goes to `client.callTool()` with the call's
abort signal and returns `toLlmContent(result)` with `isError: result.isError === true`. A server has:

- `name`, and `description`: the configured description, the namespace's summary with `mcpServerSummary`.
- `exposure`: `direct` (default), or `codemode` and `deferred`, which make every tool `deferred`, as the app's
  exposures of the same names do. The app's `mcp_servers` section is not built; a scenario adds it as an extension
  section.
- `instructions`: what `initialize` answers with.
- `tools`: what `tools/list` answers with, each an MCP `Tool` plus three fields the server keeps to itself: `result`,
  the `CallToolResult` of a call (default one text block `<tool name> <arguments JSON>`), `error`, a JSON-RPC error
  `{"code", "message", "data"}` to answer instead, and `gate`, a gate (below) the answer waits for.

The server answers `initialize` with the tools capability, other methods with error -32601, and an unknown tool with
-32602.

An extension has a `name`, `sections` (`{"name", "text", "tag"}`, a section that renders `text`) and `tools`. A tool
has the `ToolRegistration` fields that are JSON (`name`, `description`, `parameters` as JSON Schema, `replay`,
`executionMode`, `callers`, `structuredOutputSchema`, `outputLimits`) and `run`, a list of actions done in order:

- `{"output": text}`: `api.output(text)`.
- `{"details": value}`: `api.details(value)`.
- `{"diagnostic": {"severity", "message", "code"}}`: `api.diagnostic(...)`.
- `{"call": {"name", "args", "key"}}` or a list of them: nested calls (`api.executeTool`), a list at once.
- `{"sleep": ms}`: park until `now() + ms`; the rerun after the wake goes on with the next action.
- `{"waitSignal": {"name", "key", "timeoutMs"}}`: read the signal; when it has no state, park on it (and the
  deadline) and read it again after the wake.
- `{"throw": message}`: throw an `Error`.
- `{"return": result}`: return this `ToolExecutionResult`.

Without a `return`, the result is one text block: `<tool name> <arguments JSON>`, then a line
`nested <structuredOutput JSON> <isError>` per nested result and `signal <state JSON>` per signal read. A park's
checkpoint is `{"next": <action index>, "lines": [...]}`.

A response is a string (one text block) or `{"content", "stopReason", "errorMessage", "responseId", "gate"}`, where `content`
is a string or a list of `{"type": "text", "text"}`, `{"type": "thinking", "thinking"}` and
`{"type": "toolCall", "id", "name", "arguments"}` blocks. `stopReason` defaults to `toolUse` when there is a tool call
and `stop` otherwise. Each is built with `fauxAssistantMessage` when its request is made, so its timestamp is the
clock then. With `gate`, the response waits for that gate before it is built and streamed.

## Gates

Two independent tasks that run at once without I/O between them, such as nested calls that resolve at once, run in
upstream's order in Rust too (PORTING.md, "Ordering guarantees"). Their order is not matched where it depends on I/O
timing: a SQLite answer, a provider stream, a timer, such as a compaction racing a generation (PORTING.md,
"Deviations from upstream"). A scenario that runs such tasks at once orders their work with named gates, so only one
of them can go on between two steps:

- A tool action `{"gate": name}` and a response's `"gate": name` wait until the gate opens. The wait ends early when
  the call is aborted, as when the Harness closes.
- A `{"release": name}` step lets the run go on until nothing can happen without a timer, then opens the gate. If
  nothing waits at the gate yet, timers fire first, until something waits there or no timer is armed: work a reopened
  Harness recovers may reach the gate only after one, such as a retry's backoff.
- `"released": [name, ...]` at the top level opens those gates from the start.

A gate is open for the rest of the process once released.

Steps run in order against the root conversation, or the one `conversation` names:

- `{"submit": SubmissionDraft, "as": name, "wait": false}`: submit, and wait for it to settle unless `wait` is false.
- `{"wait": name}`: wait for a named submission.
- `{"idle": true}`: `harness.waitForIdle()`.
- `{"advance": ms}`: let the event loop run, firing timers due within `ms`, then move the clock to `now + ms`.
- `{"signal": {"callId", "name", "key", "value"}}`: `harness.signal()` to the live tool task of that call. Without
  one, the run goes on until nothing can happen without a timer, and timers fire until the task is live or no timer
  is armed: a tool that a reopened Harness recovers may start only after one, such as a retry's backoff before the
  model request that calls it.
- `{"compact": {"instructions"}}`: `compact()`, and wait for its task.
- `{"reset": {"handoff"}}`, `{"configure": AgentChange}`, `{"abort": true}`.
- `{"fork": {"at", "ownership", "agent", "submit"}}`: fork at entry `at` (ownership default ownerless), then submit
  to the fork and wait.
- `{"respond": [response, ...]}`: queue more responses. A request made before the step doesn't see them.
- `{"release": name}`: open a gate (below).
- `{"resume": true}`: `harness.resume()`, as a host does when it wakes a Harness it opened on a file with live tasks.

After the steps the runner waits for idle and closes the Harness. With `crash`, the storage stops once `afterCommit`
batches are stored: the batch that reaches the count is stored, then that `commit()` and every later Storage call of
that Harness throw. The runner opens a new Harness on the same file with a new faux provider queued with
`crash.responses`, runs `crash.steps`, waits for idle and closes.

Three more fields let another process, or the other implementation, continue a run. The differential tests
(`crates/pi-durable/tests/diff/`) write such scenarios on the fly; none in this directory uses them. Rust's runner
(`stage_harness.rs`) reads all three.

- `"crash": {"afterCommit": N, "stop": true}`: the run ends at the crash, without a reopen. The output directory also
  gets the SQLite file as `durable.sqlite` (with its `-wal` file, if it has one) and `stopped.json`,
  `{"now": <the clock at the crash>, "step": <the index of the step that ran when the crash happened, or null>,
  "released": <the gates opened by then, in the order they opened>}`.
- `"database": path`: the run starts from a copy of that SQLite file instead of a fresh one, as a new process would
  reopen it. A relative path is relative to the scenario file.
- `"summaryResponses": [response, ...]`: the first Harness's faux provider answers a compaction's summary requests
  (those whose system prompt is upstream's `SUMMARIZATION_SYSTEM_PROMPT`) from these, on a faux core of their own,
  and every other request from `responses`. A reopened Harness's summary requests may come before or after a turn's
  repeated request, unlike in the run it continues.
