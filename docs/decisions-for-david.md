# Decisions for David

The open items of PROGRESS.md "For David" (the standing items and "Found during the port"), checked against main at
230ef406 on 2026-12-03. Items under "Decided" are left out. Items that are the same issue are merged into one entry.
Each entry has an id; answer by id, for example "D3: b".

The entries are ordered by how much they matter for the app's switch to Rust (PLAN.md section 9): first what changes
stored data or the app's behaviour, then what the switch needs checked, then gaps the app does not reach.

## Answers so far

Sent on 2026-12-04 as defaults: the recommendations, not confirmed by David. He can override any of them.

- Keep as is, documented as deviations: D5 a, D6 a, D8 a, D10 a, D11 a, D12 a.
- Being done now, as audited tasks: D1 a (d1-patch-layer and d1-patch-1 to 6, no upstream PRs), D7 a
  (d7-mcp-scenarios), D9 b (d9-copy-mappings).
- Waiting for David: D3 a (d3-live-tests-prep only prepares the session), D4 a (a change in the agent app).
- Resolved: D13 a. David created the repository on 2026-12-05; the supervisor pushes main after each landing.
- Open: D14 and D15 (2026-12-05, from the audit of fix-durable-env-node-tests-2). Rust keeps a for both until David
  answers.
- Open: D16 (2026-12-05, from the audit of env-watch-compare). land.sh and check-task.py keep a until David answers.
- Open: D17 (2026-12-05, from the audit of fix-fix-fix-sqlite-answer-order-1-1-1). SQLite commit keeps the copy (a) until David answers.
- D1 is done (2026-12-05): all six changes are ported and in `patches/series`, checked by d1-final-check.
- D2 is decided (2026-12-05): the port follows the release the app runs (v1.8.0 now), not main.
- Superseded on 2026-12-05 by David's instructions through chat 857220: D3 is skipped (David tested against real
  services himself), and D4 is now a byte-for-byte check of the port's pi-images against Node's
  createNodePiImages at 1.8.0 (task d4-pi-images-diff), since the app moves from Photon to pi-images.

## D1. The app's pi-durable patch is not in the port (done)

Done on 2026-12-05, as option a without upstream PRs. The port carries the six changes as TypeScript patches in
`patches/ts/` and as Rust changes, one commit each: 01 `d27c71f3`, 02 `5924adfd`, 03 `ba52a84f`, 04 `b1fcf437` (fix
`77a931eb`), 05 `ffc152c5` (fix `d1148f55`), 06 `d17adb45`. The oracle applies all six (`patches/series`), and every
upstream case, differential test, compatibility test and scenario of the workspace passes against that build, with the
78 rows of 71 upstream cases whose expectation a patch changes marked patched (`patches/cases.toml`). d1-final-check
checked it against the app: the TypeScript patches change 1.8.0's dist in the lines the app's patch changes, apart from
formatting and types (`patches/README.md`, "What the patches reproduce"), and the golden read and write of a copy of
the app's database pass, with `cacheRetention`, `durationMs` and `startedAt` now written by Rust as the app writes them.
What follows is the entry as it was before.

From: standing item (PLAN.md section 1, "The app's patch"), compat-golden-read, guard.

The app's server runs durable with `server/patches/pi-durable.patch` (728 lines, 6 changes). The port follows upstream
at the pin without it. The app's database already holds what the patch writes: 545 `pi.agent` values with a top-level
`cacheRetention` and 314 `pi.compaction` entries with `data.durationMs`. Upstream at the pin has `cacheRetention` only in
`streamOptions` (packages/durable/src/harness/types.ts:663), so these come from the patch, not from a newer pi as the
compat-golden-read note guessed.

Example: a conversation whose `pi.agent` has `"cacheRetention": "long"`. Node with the patch sends its requests with
long retention. Rust reads and keeps the field but sends the default. Compaction, the codemode section text and the
declared tools also differ (patch items 1 to 3), so the cached prompt prefix differs.

David decided this on 2026-12-01 (PLAN.md section 11, decision 1): try upstream first, and carry a change in `patches/`
if upstream hasn't accepted it by the time porting reaches its file. Porting has reached every file the patch changes.
The patch has 11 file diffs over 10 source files in packages/durable/src: `types.ts`, `entries.ts`,
`codemode/codemode.ts`, `codemode/describe.ts`, and in `harness/` `agent.ts`, `compaction.ts` (its `.js` and
`.d.ts`), `generation.ts`, `prompt.ts`, `scheduler.ts` and `types.ts`. `sync/paths.toml` maps all 10 to ported Rust
files. The repository has no `patches/` directory. So the port has not yet done what the decision asks.

Options:
- a. Follow the decision now. Carry the six changes in `patches/`, one commit per change, re-applied by the sync. Offer
  them upstream at the same time; each patch goes once upstream accepts its change. Work: port about 728 lines once,
  then a manual rebase whenever compaction.ts, scheduler.ts or generation.ts change upstream. PRs need David, since
  agents never push, and pi auto-closes PRs from new contributors until a maintainer replies `lgtm`.
- b. Change the decision. Wait for upstream until the switch starts, and carry only what is still not accepted then.
  Work: the same PRs. Risk: the first switch waits on the patches if upstream is slow or refuses.

Recommendation: a, because it is the decision as written and porting has already reached the files.

## D2. Which upstream the port follows (decided)

David decided on 2026-12-05 (through chat 857220): the port follows the upstream release the agent app runs, not main. The app runs pi 1.8.0, so the pin moves from 0b251093e (main of 2026-12-01) to the tag v1.8.0 (867444aa6), and from then on it moves only when the app moves to a new release. This replaces the earlier decision of 2026-12-03 to keep the daily sync of main off: there is no daily sync of main. Each move to a new release is one sync task, which also carries the app's patch (patches/, D1) to that release.

## D3. Live checks with real accounts

From: standing items (credentials, live smoke tests, real OAuth logins, recorded traffic, the app's MCP servers),
ai-oauth-providers, ai-anthropic-tests-1, ai-anthropic-tests-2, diff-ai-streams.

Nothing in the port has talked to a real provider, OAuth server or MCP server. 7 tests are ignored for credentials: 4
`anthropic_tool_name_normalization` cases need `ANTHROPIC_OAUTH_TOKEN` (upstream reads `~/.pi/agent/auth.json`), and
the `anthropic_thinking_disable` E2E case and two `cache_retention` cases need `ANTHROPIC_API_KEY`. Every stream
fixture is synthetic. Phase 5's done check, "the app's configured MCP servers (stdio and HTTP with OAuth) connect and
list tools", was not run.

Besides those 7, `sync/paths.toml` marks 27 upstream test files as class "deferred" because they need credentials,
and none of them is ported: provider-session-cache-e2e and system-order-cache-e2e in packages/durable/test, and 25
pi-ai live, e2e and smoke files such as stream.test.ts and anthropic-long-cache-retention-e2e.test.ts. Together they
have about 9,500 lines, and many cover providers the app doesn't use.

Example: `cargo test -p pi-ai --test pi_ai_upstream -- --ignored anthropic_tool_name_normalization` with
`ANTHROPIC_OAUTH_TOKEN` set runs 4 cases against the live API. Without it they are skipped.

Options:
- a. One supervised session before the first instance switches. First a task ports the Anthropic and Codex cases of
  the 27 deferred files, ignored for credentials, since a live run cannot run files that aren't ported. Then David
  sets the credential variables for one run, logs in to Anthropic and Codex once through the Rust OAuth flows, connects the
  app's MCP servers, and records a few real streams as fixtures. Work: one or two porting tasks, then about an hour
  of David's time. Risk: tokens in a shell environment for that run.
- b. Skip it and let the first switched instance (a dev instance, PLAN.md section 9) be the live check. Work: none now.
  Risk: the first real request fails on that instance.
- c. Keep the tests ignored for good. Work: none. Risk: provider and OAuth changes are seen only in the app.

Recommendation: a, because Anthropic carries 119,986 of the app's assistant messages and none of its traffic has been
seen by the Rust client yet.

## D4. Images: the app uses Photon, Rust has only pi-images

From: durable-images.

The app calls `createPhotonImages`. Upstream at the pin has both Photon (`images/index.ts`) and pi-images processors.
The port has only pi-images, as PLAN.md section 4 "Images" decided (`sync/paths.toml` marks Photon out). The pi-images
tests that say "the same sizes as Photon's processor" compare against the shared policy's `fitted_size` and the format
Photon returned, not against Photon's output.

Example: a 3000x2000 PNG screenshot read by the `read` tool. Node with Photon and Rust with pi-images give it the same
size, but the encoded bytes differ, so the stored tool result and the image the model sees differ between the runtimes.

Options:
- a. Switch the app's Node server to `createPiImages` before the switch. Work: a small app change. Node and Rust then
  write the same bytes for new images; old stored images stay as they are.
- b. Port Photon's processor too, running Photon's wasm under wasmtime as pi-images does. Work: about 300 upstream
  lines plus the wasm. Keeps today's bytes.
- c. Accept that images differ after the switch. Work: none.

Recommendation: a, because upstream's own unreleased code moves to pi-images and it keeps both runtimes identical.

## D5. Order of independent concurrent Harness tasks

From: fix-durable-sqlite-storage-2 (two items). The supervisor decided "not matched"; PORTING.md "Deviations" lists it.

In TypeScript, the order of two independent tasks comes from microtask counts, because `node:sqlite` answers inside
the call. In Rust, SQLite answers from a thread of its own, so a task can get a turn while another's commit is in flight.

Example: scenario `nested-tools-park`, two parallel nested calls where one completes while the other parks. TypeScript
and Rust store the commits, and live publications against commits, in a different order. The scenario now orders the
two with a gate, so both runtimes take the same path.

Options:
- a. Keep the deviation (current). Work: none. Risk: races between parallel tools, or a compaction and a generation,
  store in another order than Node would. Each order is valid.
- b. Synchronous SQLite on the calling thread with upstream's await counts. Measured cost: 7 times as much per commit,
  and it did not fix the order alone.
- c. A single-thread executor with a FIFO microtask queue and a port of every upstream await in Session and Harness.
  Work: a large task of its own, redone at each upstream change of those files.

Recommendation: a, because upstream's own order in these cases depends on I/O timing and both orders are valid.

## D6. One depth limit of 1,000 for nested values

From: fix-durable-harness-tool-3. The supervisor chose one shared limit; PORTING.md "Deviations" lists it.

Rust refuses values nested more than 1,000 levels (`pi_js::depth::MAX_DEPTH`) with "Maximum call stack size exceeded",
where upstream throws only when V8's stack runs out: 6,035 levels for `JSON.stringify` with an empty stack, 3,192 for
`structuredClone`, less inside the Harness. `JSON.parse` now reads any depth in both.

Example: a tool returns `details` nested 2,000 levels deep. Node stores it. Rust fails the call with "Maximum call
stack size exceeded".

Options:
- a. Keep 1,000 (current). Work: none. Every value Rust accepts also works upstream.
- b. Raise it to about 3,000, under `structuredClone`'s limit. Work: small, plus a check that every walk grows its
  stack. Risk: a value Rust accepts may fail upstream inside the Harness, where the stack is already in use.

Recommendation: a, because no app document or tool result comes close to 1,000 levels and a lower limit is the safe
side.

## D7. No scenario covers MCP

From: scenarios-record audit finding.

The 44 end-to-end scenarios cover tools, codemode, structured output, signals, sleep and crash-and-resume, but no MCP
tool call. The task asked for MCP through the in-memory transport "if it fits", and neither the README nor the commit
says why it was left out. pi-mcp's 177 upstream cases pass on their own.

Example: a conversation whose tool call goes to an MCP server's tool has no recorded TypeScript run to compare the
stored entries and requests against.

Options:
- a. Add one or two MCP scenarios through the in-memory transport, recorded with the oracle. Work: one task.
- b. Leave it to the live check in D3. Work: none.

Recommendation: a, because the app uses MCP tools and the scenarios are the only check of the whole path against
TypeScript.

## D8. An incomplete `oauth` entry in auth.json resolves no auth

From: fix-ca-config-auth-1.

An auth.json entry of type `oauth` with a missing or mistyped field, or an `api_key` entry with a malformed `env`, is
read, listed and written back unchanged, as upstream does. But Rust's resolve treats it as a credential of another
type, where upstream goes on with `undefined` fields.

Example: `{"anthropic": {"type": "oauth", "access": "A", "refresh": "R"}}` with no `expires`. Upstream:
`Date.now() + 5 min >= undefined` is false, so no refresh, and `toAuth` returns `{ apiKey: "A" }`. Rust: no stored
credential for anthropic, so the request has no auth.

Options:
- a. Keep it (current). Work: none. Only a hand-edited or broken entry hits it.
- b. Make every `OAuthCredential` field optional across all OAuth flows. Work: medium, touching every flow in pi-ai.

Recommendation: a, because the app's pi always writes complete entries and upstream's behaviour here never refreshes
the token.

## D9. Copies of upstream code that no task owns (done: b)

From: chord-context-json, durable-harness-skeleton, ai-anthropic-src, ca-model-runtime-src, ai-models-tests,
ca-model-runtime-tests-2.

Done on 2026-12-04 by d9-copy-mappings, with the default answer b, and completed on 2026-12-05 by
fix-d9-copy-mappings-1. `sync/paths.toml` has a partial row for each copy (20 rows, after the other [[file]] rows): a
[[file]] row whose `functions` names the copied declarations, such as `stripJsonComments` of coding-agent
utils/json.ts in pi-coding-agent `model_config.rs`. The file's [[rule]] still classifies the rest of it. A
[[package]] row does the same for the declarations of an npm package, which no upstream path holds. `scripts/upstream.sh
status` (scripts/sync-status.py) lists the upstream commits after the pin with their changed paths and marks a commit
to port when its diff touches a copied declaration, and skips it when it changes only the rest of an "out" file.
`scripts/upstream.sh copies` checks that every listed declaration exists upstream at the commit its crate follows,
and that its Rust file marks it: a `///` doc comment on the item that holds the copy names the declaration in
backticks and its upstream file, such as "`registerApiProvider` of compat.ts". Removing the item removes the marker,
so the check fails. `cargo test -p port-check` runs both the check and a self-test of the classification and the
check.

Where a task needed an upstream file that no task ports, it wrote the minimum into its own files with a comment naming
the source. The copies on main, with the class of their source file:

Class "later" (phase 7 ports the file, and the copy goes then):
- source: `inferCopilotInitiator`, `hasCopilotVisionInput` and `buildCopilotDynamicHeaders` (ai
  api/github-copilot-headers.ts) in pi-ai `api/anthropic_messages.rs`; the extension OAuth types (ai
  compat/extension-oauth-types.ts) in pi-coding-agent `provider_composer.rs`. `isOpenRouterModel` and
  `applyOpenRouterReportedCost` are no copy any more: fix-verify-skips-providers-1 ported utils/openrouter-cost.ts.
- tests: `perMillion` and `openRouterCost` (ai providers/openrouter-api.ts) in pi-ai `model_cost_tiers.rs`.
- not ported: `radiusProvider` (ai providers/radius.ts) and `personalizeOpenRouterCatalog` (ai providers/openrouter.ts),
  so a models.json provider with `oauth: "radius"` keeps the provider models.json defines, and every builtin provider
  gets the pi.dev catalog overlay. These are gaps, not copies, so they have no row.

Class "out" (never ported, PLAN.md section 11 decision 9, so the copy stays for good unless David widens the scope):
- source: `stripJsonComments` (coding-agent utils/json.ts) in `model_config.rs`; `getPiUserAgent` (coding-agent
  utils/pi-user-agent.ts) in `remote_catalog_provider.rs`; the API provider registry of ai compat.ts
  (`registerApiProvider`, `getApiProvider`, `unregisterApiProviders` and what they use) in `provider_composer.rs`;
  `SessionEntry` and the three entry types it reads (coding-agent session-manager.ts) in `virtual_models.rs`; Chord's
  `RegistryValue` and native source observer (chord registries/registry.ts, state/native-source.ts) in pi-durable
  `harness/registry_reader.rs`.
- tests: `withLinkedAbortSignal` (chord host/ctx.ts) in chord `context/abort_origin.rs`; `buildOpenRouterCatalog` and
  `getAiGatewayCost` (ai catalog/sources/, the catalog generator) in pi-ai `model_cost_tiers.rs`; the `SessionManager`,
  `createAgentSession` and `AgentSession` stand-ins (coding-agent session-manager.ts, sdk.ts, agent-session.ts) in
  pi-coding-agent `virtual_models.rs`, mapped by the methods they model. `AgentSession.navigateTree` (194 lines) is
  left out: the stand-in only moves the leaf.
- source: `lazyStream`, `LazyStreamObserver` and the helpers they use (ai api/lazy.ts, a lazy-loading shim) in pi-ai
  `utils/event_stream.rs`; `findGitPaths` and `GitPaths` (coding-agent footer-data-provider.ts) in pi-coding-agent
  `resource_loader.rs`, without `headPath`, which only the footer reads.
- tests: Chord's `defineRegistry` (chord registries/registry.ts) as the `ExtensionsRegistry` stand-in in pi-durable
  `tests/upstream/harness_registry_reader.rs`; `THINKING_LEVELS` and `getEffortThinkingLevelMap` (ai
  catalog/reasoning.ts) and `ModelsDevReasoningOption` (ai catalog/sources/models-dev.ts) in pi-ai
  `tests/upstream/reasoning_options.rs`.
- tests without a copy: `ModelRegistry` (coding-agent model-registry.ts). `model_runtime_modify_models_compat.rs` and
  `model_runtime_test_utils.rs` call the `ModelRuntime` methods that `ModelRegistry` forwards to. The app calls
  `ModelRuntime`, not `ModelRegistry` (PLAN.md section 2).

Not a copy, so no partial row: the runtime part of pi-ai `tests/upstream/identity.rs` follows the documented "rust"
deviation of `runtimeDescription` in ai utils/identity.ts, which has a row that maps the whole file to
`utils/identity.rs`.

An npm package, with a [[package]] row: the job types and functions of `@earendil-works/pi-images` 0.1.1 (`ImageJob`,
`FittedImage`, `compileImages`, `openImageJob`) in pi-durable `images/pi_images/processor.rs`. The package is on npm,
not in the mirror. The check fails once durable's package.json at the crate's commit pins another version, and where
the oracle build at that commit has the package installed, it checks the installed version and that its
`dist/index.d.ts` declares each name.

Each copy was checked against upstream at the pin. One differed: provider_composer.rs had a minimal registry
(`register_api_provider(api, streams)`, no source id, no check of the model's API). It is now compat.ts's registry,
with `wrapStream`'s "Mismatched api" error, `getApiProviders` and `unregisterApiProviders(sourceId)`, and a test.
The audit of d9-copy-mappings found that the registry started empty, where compat.ts runs
`registerBuiltInApiProviders()` when it loads, so a models.json provider of a built-in API without a built-in base
failed with "No API provider registered". fix-d9-copy-mappings-1 registers the two built-in APIs the port has
(anthropic-messages and openai-codex-responses, in `BUILTIN_APIS`'s order) when the registry is first used.

Example: upstream changes `stripJsonComments` in `utils/json.ts`. `scripts/upstream.sh status` marks the commit
"port" with "copied: stripJsonComments -> crates/pi-coding-agent/src/core/model_config.rs", so the sync ports the
change to the copy. A commit that only adds another function to `utils/json.ts` is skipped.

Options (for the record):
- a. Keep the copies as they are. The sync would skip upstream changes to the "out" copies for good, and to the
  "later" copies until phase 7.
- b. List each copy in `sync/paths.toml` as a partial mapping to its Rust file, so the sync ports upstream changes to
  the copied functions. Chosen.

## D10. Anthropic features that need the SDK

From: ai-anthropic-src (three items), fix-ai-anthropic-src-1. The supervisor kept the gap; PORTING.md "Deviations"
lists it.

Rust resolves workload identity federation config as upstream does, but does not port the SDK's OIDC token exchange.
`options.client` (a prebuilt SDK client such as `AnthropicVertex`) does not exist, since the port has no SDK.

Example: with `ANTHROPIC_FEDERATION_RULE_ID` and the related variables set and no other key, upstream exchanges and
caches a token and sends the request. Rust fails it with "Anthropic workload identity federation is not supported by
the Rust port".

Options:
- a. Keep the gap. Work: none. David uses Anthropic OAuth subscriptions.
- b. Port the token exchange. Work: one task, tested only against fakes without a federation setup.

Recommendation: a, because neither the app nor David uses federation or a custom client.

## D11. Namespace order in the codemode section for non-ASCII names

From: durable-codemode-src.

`declaredNamespaces` sorts with `localeCompare` upstream. Rust follows ICU's root order for ASCII and compares other
characters by code point, because `icu_collator` is not in the offline cache.

Example: namespaces `émail` and `files`. Upstream sorts `émail` first (é sorts as e). Rust sorts `files` first (é is
U+00E9, after every ASCII letter). The codemode section text differs.

Options:
- a. Keep the approximation. Work: none. The app's namespace names are ASCII.
- b. Add `icu_collator` to the flake and use it. Work: small, plus a larger build.

Recommendation: a, because every namespace the app declares is ASCII, where the order matches.

## D12. Chord delta numbers of 2^64 or more

From: diff-chord-delta (three items). PORTING.md "Deviations" lists it.

Upstream takes any non-negative integer as a path segment, path id or count. Rust stores them as `usize`.

Example: the op `["s", ["a", 1e21], 1]` on an object writes the key `"1e+21"` upstream; Rust refuses it with
`UnsafePathError`. A splice count of `1e21` is written back as `1e+21` upstream and as `18446744073709552000` in Rust.

Options:
- a. Keep it. Work: none. Only a broken or hostile client sends such numbers.
- b. Change `Seg::Index` and the count type in `Op` to keep the original number. Work: medium, across chord's delta.

Recommendation: a, because refusing such a path is the safe outcome and no real client sends one.

## D13. GitHub remote (resolved 2026-12-05)

Resolved: David created https://github.com/davidpdrsn/pi-durable-rust and pushed main (357c3ee8). The agent app
depends on it pinned by rev, and the supervisor's `scripts/tasks.py` pushes main after every landing, fast-forward
only.

From: standing item (PLAN.md section 10).

The repository is local only. PLAN.md section 10 names a private `davidpdrsn/pi-durable-rust`, not created yet.

Example: a disk failure on this Mac loses the port, its 1,587 commits and every `task/*` branch.

Options:
- a. Create the private repository and push `main` (and the `task/*` branches if wanted). Work: minutes, done by
  David, since agents never push.
- b. Keep it local.

Recommendation: a, because the repository has no other copy.

## D14. When a failed native watch switches to polling

From: audit of fix-durable-env-node-tests-2 (`crates/pi-durable/src/env/node_watch.rs`, `on_native_outcome`).

Upstream's `fs.watch` returns at once or throws, so a watch that runs out of watches switches to polling inside the
reconcile (node-watch.ts lines 462 and 463). `notify` starts an FSEvents stream synchronously, about a second per path
when fseventsd is busy, so Rust applies watches on a thread of its own and `open` does not wait for it. A failure
switches to polling when the thread reports it, after the reconcile.

Example: the process is out of watches and a watcher opens. Upstream's `open` resolves in mode `polling`, and the
OVERFLOW comes first. Rust's `open` returns in mode `native`, and the OVERFLOW and the switch to polling follow a
moment later. In a flush that adds a watch, upstream delivers the OVERFLOW before that flush's paths, Rust after them.

Options:
- a. Keep the deviation (current). Work: none. Every change is still reported: an OVERFLOW tells the caller to reread
  everything, wherever it comes in the order.
- b. Wait for the native watcher in `open` and in each reconcile, as before fix-durable-env-node-tests-2. Work: small.
  Cost: `open` and every flush that adds a watch wait for fseventsd, seconds per path when it is busy, which made the
  conformance cases time out under load.
- c. Wait in `open` only, up to a fixed time such as 100 ms, then go on as now. Work: small. Matches upstream when
  fseventsd answers fast, and a later failure still behaves as in a.

Recommendation: a, because the order of an OVERFLOW and paths changes nothing for a caller that rereads on OVERFLOW,
and waiting is what made the cases fail.

## D15. FSEvents rescan notices report a target

From: audit of fix-durable-env-node-tests-2 (`crates/pi-durable/src/env/node_watch.rs`, `on_native_event`, code from
durable-env-node).

libuv's fsevents.c drops events FSEvents flags as UserDropped or KernelDropped, and events outside a handle's path,
so Node's `fs.watch` never sees them. This comes from the auditor's memory of libuv; its source is not on this Mac.
Rust rescans on every rescan notice (MustScanSubDirs, UserDropped, KernelDropped) and also adds the notice's path to
the reported paths. A notice for an ancestor of a target, such as `/`, is in scope, and `reported` maps it to the first
target below it.

Example: a watcher on `/tmp/project`. fseventsd drops events and sends a rescan notice for `/`. Rust reports
`/tmp/project` even when nothing in it changed. Node reports nothing, and misses whatever changed in the dropped
events.

Options:
- a. Keep it (current). Work: none. Cost: a rare extra report of a target, so the caller rereads it.
- b. Drop the notices as libuv does. Work: small. Cost: changes in the dropped events are lost, as in Node.
- c. Rescan on a notice but report only what the rescan finds, without the notice's path. Work: small. Cost: in native
  mode snapshots do not hash files, so a rewrite that keeps size and modification time is missed.

Recommendation: a, because an extra report costs a reread, while b and c can leave the caller with stale content.

## D16. Keep land.sh's retry of the native watch cases (open)

From: audit of env-watch-compare (`evidence/env-watch-compare.txt`, `scripts/land.sh`, `scripts/check-task.py`).

When the only failures of a landing's `cargo test --workspace` are native watch cases
(`env_node_conformance::nodeexecutionenv_conformance::watch_*`), land.sh runs them again alone, up to 3 times, and
lands once a run passes. check-task.py does the same. The retry went in on 2026-12-04 at 06:45, when fseventsd ran at
100% CPU and delivered FSEvents 1 to 9 s late, and upstream's TypeScript suite failed the same cases. The polling watch
cases are not retried.

What the retry can hide: a Rust-only native watch failure that shows up only under workspace load passes when the case
reruns alone.

The data:
- 2026-12-04, 07:35 to 07:41, FSEvents 1 to 9 s late: upstream failed 0 of 9 runs, Rust before fe8bfae2 4 of 9.
  fe8bfae2 then moved the native watcher off the runtime thread.
- 2026-12-05, 160 pairs with FSEvents 1 to 53 ms late, fseventsd up to 131% CPU: upstream failed 1 run, Rust 0.
- No comparison ran with FSEvents seconds late after fe8bfae2, and none under workspace load. File churn did not
  reproduce the delays.
- land.sh's logs show reruns only between 07:01 and 08:41 on 2026-12-04. None of the 12 landings since needed one.

Example: a change makes a native watch case fail one time in two while 1,800 other tests run, and never alone. With the
retry it lands. Without it, the landing fails and the task's agent has to find the cause.

Options:
- a. Keep the retry (current). Work: none. Cost: a Rust-only failure under load can land unseen.
- b. Drop it, so any watch failure fails the landing. Work: small. Cost: when fseventsd is slow again, landings fail
  on cases upstream also fails, as on 2026-12-04, until fseventsd recovers or the machine reboots.
- c. Keep it, but have land.sh log every retry to `.port/` so a run of retries is visible. Work: small.

Recommendation: a, because the slow-FSEvents condition cannot be reproduced on demand, so b would block landings on
a machine state nobody controls, and nothing has needed a rerun since 08:41 on 2026-12-04. When the delays come back,
`python3 scripts/env-watch-compare.py --pairs 40 --min-delay-ms 1000` measures whether Rust fails more often than
upstream then.

## D17. SQLite commit copies its batches once per call (open)

From: audit of fix-fix-fix-sqlite-answer-order-1-1-1 (`crates/pi-durable/src/storage/sqlite/storage.rs:946`).

To match upstream, a SQLite transaction now runs whether or not anyone awaits it, so its callback must own what it
uses (a `'static` closure). Upstream's `commit` hands its `batches` array to the transaction callback by reference.
Rust's `commit` now clones every batch (`batches.to_vec()`) on each call so the callback can own them: one deep copy of
every `StorageWrite` per storage call. Behaviour and stored bytes are the same; only time and memory differ. The cost
is not measured.

Example: a turn's commit with a 40 KB tool result copies the 40 KB once more before it is written.

Options:
- a. Keep the copy (current). Work: none. Cost: one copy of each commit's writes.
- b. Pass the batches as `Arc<[Vec<StorageWrite>]>`. The writer (`session/writer.rs`) already wraps them in an `Arc`
  after the commit for `publish`; it would build it before the call, and SQLite storage would clone only the `Arc`.
  Work: medium, since every `Storage` implementation and wrapper changes its `commit` signature (memory, cached
  storage, keys, the session wrappers, test doubles). No behaviour change.

Recommendation: a for now, then b if a benchmark of the app's commit sizes shows the copy matters. Commit latency is
dominated by SQLite's write, and the earlier measurement of the answer-order change put median commit latency at
163 to 180 microseconds in a debug build.

## Already resolved

Fixed on main by a later task, so no entry. The 25 bullets cover 33 PROGRESS.md items. A bullet that covers more than
one item says how many:

- schema-core audit: the tuple test added `maxItems` that TypeBox does not emit. Fixed in 0e3d32f4 (fix-schema-core-1).
- schema-core audit: `Drop for SharedRegex` could deadlock. Fixed in 0e3d32f4.
- schema-core audit: one dynamic scope shared by every thread. Now per thread, 0e3d32f4.
- scenarios-record audit (two items): unknown `PI_SCENARIOS_REQUIRE` kinds and stale `protected.txt` entries passed
  silently. Both fail the target since b4d916e2 (fix-scenarios-record-1).
- ai-transcript: 6 Anthropic cases ignored as phase 7. Un-ignored in 170495dc (ai-anthropic-src).
- ai-events-validation: telemetry stand-ins for createModels, createProvider and buildBaseOptions. Replaced by the real
  APIs in e55a2b16 (ai-api-shared).
- durable-harness-skeleton: members that needed the Session core. Added in d9ace963 (durable-session-core) and
  11566703 (durable-harness-context).
- durable-harness-context: `SystemMessage` key order. `toolsRemoved` comes first since b5e0d159 (fix-ai-types-2).
- durable-harness-generation and durable-harness-tasks (three items): provider sessions in a scratch set, in generation
  and in compaction, and the `ended_by_crashes` mark. The scheduler attaches `ProviderSessions` and compaction reads
  them, 43f57eb4 (durable-harness-scheduler-2).
- durable-session-tests-1 (two items): two ignores waiting for chord-delta-tracker. Removed in 2e50ebf5
  (chord-delta-tracker).
- durable-harness-tool (two items): park error branches and no real TaskRuntime. The scheduler landed in 43f57eb4, and
  `harness_tool_parks.rs` runs parks, aborts and wakes through it.
- ai-responses-shared: quadratic streaming partials. Linear with shared strings since a62d9922
  (fix-ai-responses-shared-1); the test runs.
- durable-codemode-src: nested calls with non-object arguments created no nested task. They do since 59c02a18
  (fix-durable-codemode-src-1).
- durable-images (two items): no memory ceiling, and a panic aborted the process. The library now runs as
  `pi-images.wasm` under wasmtime with its 512 MiB maximum, and a trap loses only its instance, 0a0d606e
  (fix-durable-images-1).
- ca-model-runtime-src audit: composed `getModels` errors became empty lists. `get_models` is fallible since 6a2458c3
  (fix-durable-api-1).
- diff-harness-scenarios audit: real tools resumed one turn earlier than TypeScript. The Harness takes that turn for
  every tool since 2b92895f (fix-diff-harness-scenarios-1).
- mcp-client audit: `McpHttpErrorKind` not exported. Exported in 4f7c1290 (fix-mcp-client-1).
- schema-coerce-typebox: raise `skip_limit` to 16. Done in e8ac627d, landed in 9498697e.
- fix-ca-skills-1 audit: YAML nesting failed at 1,001 levels. The composer models Node 24's stack depths since
  76841275 (fix-fix-ca-skills-1-1).
- diff-schema: a `{"$ref": "#"}` cycle overflowed the stack. It fails with "Maximum call stack size exceeded" since
  ff1f8176 (fix-schema-compiler-2).
- durable-session-tests-2 audit: spy hooks compiled into release builds. Behind the `test-hooks` feature since e4740394
  (fix-durable-session-tests-2-1).
- fix-durable-session-tests-3-1 audit (two items): weak wake and expiry timers, and lost reports with the Harness
  dropped. Pending references keep the Session and its Harness (`KeepAlive`) since 93510775
  (fix-fix-durable-session-tests-3-1-1).
- durable-harness-tests-context audit (two items): `toBe` on view entries compared by value. `entries` is
  `Arc<[Arc<EntryRecord>]>` and the tests use `Arc::ptr_eq` since 569ae97e (fix-durable-harness-tests-context-1).
- fix-durable-harness-tool-3: `json_parse` stopped at 128 levels. It reads any depth since 9b1e31c2
  (fix-setup-js-compat-2).
- fix-fix-durable-harness-tests-signals-1-1 audit: a nested tool result stamped 189 where the oracle gives 170. The
  test asserts 170 since 97309601 (fix-fix-fix-durable-harness-tests-signals-1-1-1).

## Nothing to decide

- Standing item "Storage format surprises and unmapped upstream files, listed under 'Found during the port' when
  they happen": a pointer to that list, not a decision. Its instances so far are D1 (the stored `cacheRetention` and
  `durationMs` that compat-golden-read found) and D9 (copies of upstream files that no task ports).
- durable-harness-scheduler-2, durable-session-tests-4, ai-provider-tests: notes that said "none".
- verify-skips-rest, decided by David on 2026-12-03: the sqlite-storage case "scans of another limit compile nothing
  once their statements are prepared" stays ignored as deferred. Under SQLite 3.54 it counts [1, 4] compiles where it
  expects [1, 0], and upstream's own test fails the same way under the dev shell's Node 24.22.3. Only the compile
  cost differs, not the results. David: leave it, because upstream fails the same way.
- verify-skips-rest, decided by David on 2026-12-03: `pi_js::json_parse` rejects a number such as `1e400` with
  "number out of range", where `JSON.parse` returns `Infinity`. A tool call with such an argument gets an
  `argumentsError` in Rust, while upstream's validator sees `Infinity`. David: accept it. PORTING.md "Deviations"
  lists it.
- Phase 7 ignores (JSONL storage, the other providers and OAuth flows, the 4 identity cases that need
  openai-completions): planned work in PLAN.md section 7, not a decision.
- guard, 2026-12-03: the golden read reports that Rust's typed `pi.agent` writes `cwd` after `tools` and `modelTools`,
  and `pi.live` tool entries write `status` before `taskId`, where stored values have the other order. Rust never
  writes these documents back typed, so stored bytes stay the same. Task verify-golden-write checks the bytes Rust
  writes.
