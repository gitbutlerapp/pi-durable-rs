// Generates tasks.toml (the task list) and paths.toml (every upstream file at the pin, mapped to a task or a
// class with a reason) from the task definitions below, and checks that every upstream file is covered exactly once.
// Usage: node generate-tasks.mjs [--pin <commit>] [--mirror ~/code/pi]. Reads the mirror only through git.
import { execFileSync } from "node:child_process";
import { writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
const option = (name, fallback) => (args.includes(name) ? args[args.indexOf(name) + 1] : fallback);
const mirror = option("--mirror", join(homedir(), "code/pi"));
const git = (...a) => execFileSync("git", ["-C", mirror, ...a], { encoding: "utf8", maxBuffer: 1 << 28 });
const pin = git("rev-parse", option("--pin", "0b251093e152f0c5c2f022c1df5d287b3ad156d8")).trim();
const allFiles = git("ls-tree", "-r", "--name-only", pin).trim().split("\n");
const fileSet = new Set(allFiles);
const contentCache = new Map();
const content = (path) => {
	if (!contentCache.has(path)) contentCache.set(path, git("show", `${pin}:${path}`));
	return contentCache.get(path);
};
const lines = (path) => content(path).split("\n").length;

// Upstream test cases, parsed with the TypeScript compiler (node-tools/, generation time only). A case is a call of
// it/test (with modifiers such as .skip, .skipIf(x), .each(table)); describe/suite calls give its scope, null for a
// computed describe title. A case is dynamic when its title is computed (template with substitutions, an expression,
// .each) or it sits in a loop or a helper callback, so one source line makes several cases; check-task matches static
// cases by name and dynamic ones by count. it.todo is not a case.
const ts = createRequire(import.meta.url)(join(here, "node-tools/node_modules/typescript"));
const TEST_ROOTS = new Set(["it", "test", "describe", "suite"]);
const TEST_MODIFIERS = new Set(["each", "skip", "skipIf", "runIf", "only", "concurrent", "sequential", "todo", "fails"]);
function testCall(call) {
	const mods = [];
	let e = call.expression;
	for (;;) {
		if (ts.isIdentifier(e)) return TEST_ROOTS.has(e.text) ? { root: e.text, mods } : null;
		if (ts.isPropertyAccessExpression(e)) {
			if (!TEST_MODIFIERS.has(e.name.text)) return null;
			mods.push(e.name.text);
			e = e.expression;
		} else if (ts.isCallExpression(e)) e = e.expression;
		else return null;
	}
}
const casesCache = new Map();
function testCases(path) {
	if (casesCache.has(path)) return casesCache.get(path);
	const sf = ts.createSourceFile(path, content(path), ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
	const out = [];
	const visit = (node, scope, repeated) => {
		if (ts.isForStatement(node) || ts.isForOfStatement(node) || ts.isForInStatement(node) || ts.isWhileStatement(node)) repeated = true;
		if (ts.isCallExpression(node)) {
			const info = testCall(node);
			if (info) {
				const titleNode = node.arguments[0];
				const literal = titleNode && (ts.isStringLiteral(titleNode) || ts.isNoSubstitutionTemplateLiteral(titleNode));
				const dynamic = repeated || !literal || info.mods.includes("each");
				const title = literal ? titleNode.text : (titleNode?.getText(sf) ?? "");
				if (info.root === "describe" || info.root === "suite") {
					// A computed describe (describe.each over backends) is a scope of any name: Rust ports its cases once.
					for (const arg of node.arguments.slice(1)) visit(arg, [...scope, dynamic ? null : title], repeated);
					return;
				}
				if (info.mods.includes("todo")) return;
				const line = sf.getLineAndCharacterOfPosition(node.getStart(sf)).line + 1;
				out.push({ scope, title, dynamic, line, upstream_skip: info.mods.includes("skip") });
				return;
			}
			// A callback passed to a non-test call (forEach, a helper) may run several times.
			for (const arg of node.arguments) visit(arg, scope, repeated || ts.isArrowFunction(arg) || ts.isFunctionExpression(arg));
			visit(node.expression, scope, repeated);
			return;
		}
		ts.forEachChild(node, (child) => visit(child, scope, repeated));
	};
	visit(sf, [], false);
	casesCache.set(path, out);
	return out;
}
const caseCount = (path) => testCases(path).length;

const CRATE = {
	telemetry: "pi-telemetry",
	schema: "pi-schema",
	chord: "chord",
	codemode: "pi-codemode",
	ai: "pi-ai",
	durable: "pi-durable",
	mcp: "pi-mcp",
	"coding-agent": "pi-coding-agent",
};
const snakeCrate = (pkg) => CRATE[pkg].replaceAll("-", "_");
const RUST_KEYWORDS = new Set(
	"as break const continue crate else enum extern false fn for if impl in let loop match mod move mut pub ref return self static struct super trait true type unsafe use where while async await dyn abstract become box do final macro override priv typeof unsized virtual yield try gen".split(
		" ",
	),
);
const rustName = (name) => {
	const snake = name.replace(/\.test$/, "").replace(/[-.]/g, "_");
	return RUST_KEYWORDS.has(snake) ? `${snake}_` : snake;
};

// packages/durable/src/harness/scheduler.ts -> crates/pi-durable/src/harness/scheduler.rs; src/index.ts -> lib.rs;
// foo/index.ts -> foo/mod.rs; test/x-y.test.ts -> tests/upstream/x_y.rs.
function rustPath(upstream) {
	const m = upstream.match(/^packages\/([^/]+)\/(src|test)\/(.+)\.ts$/);
	if (!m) throw new Error(`no Rust path rule for ${upstream}`);
	const [, pkg, kind, rest] = m;
	const parts = rest.split("/");
	const file = parts.pop();
	const dirs = parts.map(rustName);
	if (kind === "src") {
		if (file === "index") return `crates/${CRATE[pkg]}/src/${dirs.length ? `${dirs.join("/")}/mod.rs` : "lib.rs"}`;
		return `crates/${CRATE[pkg]}/src/${[...dirs, `${rustName(file)}.rs`].join("/")}`;
	}
	return `crates/${CRATE[pkg]}/tests/upstream/${[...dirs, `${rustName(file)}.rs`].join("/")}`;
}
const rustModule = (rust) =>
	rust
		.replace(/^crates\/[^/]+\/(src|tests\/upstream)\//, "")
		.replace(/(\/mod|^lib)\.rs$/, "")
		.replace(/\.rs$/, "")
		.replaceAll("/", "::");

// ---------------------------------------------------------------------------------------------------------------
// Task definitions. Paths are relative to packages/<pkg>/src or packages/<pkg>/test.

const tasks = [];
function task(def) {
	tasks.push({ kind: "port", src: [], tests: [], data: [], parts: {}, deps: [], notes: "", skipLimit: 10, ...def });
}
const S = (pkg, ...rel) => rel.map((r) => `packages/${pkg}/src/${r}`);
const T = (pkg, ...rel) => rel.map((r) => `packages/${pkg}/test/${r}`);

// Phase 0: tooling. The bootstrap script already made the repo, workspace, crates, module stubs and slots.
task({
	id: "setup-oracle",
	title: "Oracle: build upstream at the pin and a Node runner the Rust tests call",
	phase: 0,
	kind: "tool",
	pkg: null,
	deps: [],
	check: "cargo test -p pi-oracle",
	notes: `Write scripts/oracle-build.sh: export the pin with \`git -C ~/code/pi archive <pin> | tar -x -C <main>/.cache/upstream/<pin>\` (never touch ~/code/pi otherwise), run \`npm ci --ignore-scripts\`, \`npm --prefix packages/ai run hydrate-model-data\` (public catalogs, no credentials), then build only telemetry, schema, chord, codemode, mcp, ai (build:offline), durable in that order with \`npm run build\` per package. It is idempotent: a finished build leaves .cache/upstream/<pin>/.built and is skipped next time.
Write oracle/runner.mjs: a long-lived Node process reading JSON lines {id, module, export, args} on stdin, importing the module from the built cache (packages/<pkg>/dist/...), calling the export, and writing {id, ok, value | error} lines. Values cross as JSON; add a small codec for undefined, NaN, Infinity, -0 and bigint.
Write crates/pi-oracle (dev-only crate, add it to no runtime deps): \`Oracle::shared()\` starts one runner per test process, \`call(module, export, args) -> Result<serde_json::Value>\`; it fails with a clear message when the cache is missing ("run scripts/oracle-build.sh").
Done: \`cargo test -p pi-oracle\` calls JSON.stringify-equivalent and a pi-schema export through the runner and passes.`,
});
task({
	id: "scenarios-record",
	title: "Scenarios: whole conversations recorded on TypeScript, and the Rust scoreboard target",
	phase: 1,
	first: true,
	kind: "tool",
	pkg: null,
	deps: ["setup-oracle"],
	check: "cargo test -p pi-durable --test pi_durable_scenarios",
	notes: `The end-to-end target the port climbs towards from its first day (RUNBOOK.md, "Score").
fixtures/scenarios/<name>.json: 30 to 40 whole conversations driven through the faux provider: plain turns, tool calls, parallel tools, nested tools, compaction, signals and sleep, codemode, structured output, a crash after commit N and resume, and MCP through the in-memory transport if it fits. Each fixes the clock and seeds the ids; the oracle runner injects both.
oracle/run-scenario.mjs runs one on TypeScript at the pin on a fresh SQLite file and writes fixtures/scenarios/expected/<name>/: requests.jsonl (each faux provider request and the events it streamed), commits.jsonl (each storage commit's writes, in order), dump.json (the normalized database dump: rows sorted per table, JSON columns parsed) and events.jsonl (the published commits and live document values, in order). scripts/record-scenarios.sh records them all (needs the oracle build). The expected files are committed; the gate never runs Node.
crates/pi-durable/tests/scenarios/ is the test target pi_durable_scenarios, with harness = false (the scaffold set it up). main.rs loads every scenario and runs four checks each: fixture (the expected files parse and normalize to themselves), provider (stage_provider.rs: the Rust faux provider streams the recorded events for each recorded request), storage (stage_storage.rs: Rust storage applies the recorded commits to a fresh file and its dump equals dump.json), harness (stage_harness.rs: Rust runs the whole scenario; dump and events equal). Write the three stage files as functions that return "not yet: <task that fills it>"; scenarios-provider, scenarios-storage and diff-harness-scenarios fill them in. Print one libtest-style line per check: \`test <scenario>::<check> ... ok\`, \`... ignored, not yet: <what is missing>\`, \`... ignored, differs: <first difference>\` or \`... FAILED\`, then \`test result: ok. <ok> passed; <failed> failed; <ignored> ignored; 0 measured; 0 filtered out\`, so scripts/score.py and check-task read it like any test target. Accept libtest's arguments: a plain argument filters scenarios by substring, \`--list\` lists \`<scenario>::<check>: test\` lines, other flags are ignored.
It passes while checks are not yet or differ, so the gate stays green and the score reads 0 of N at first. Two things fail it (exit 1): a check listed in fixtures/scenarios/protected.txt (one \`<scenario>::<check>\` per line; scripts/score.py adds every check that matches at a landing, so a match can't regress) that is not ok, and, when the environment variable PI_SCENARIOS_REQUIRE names a check kind (comma-separated, or all), any check of that kind that is not ok. Task check commands use PI_SCENARIOS_REQUIRE; the land gate doesn't. Create protected.txt empty.
Done: the target runs, every fixture check passes, the other checks report not yet.`,
});
task({
	id: "setup-js-compat",
	title: "pi-js crate: JSON text and string lengths exactly as JavaScript computes them",
	phase: 0,
	kind: "tool",
	pkg: null,
	deps: [],
	check: "cargo test -p pi-js",
	notes: `A small crate every port uses (a deviation from the upstream mirror, listed in PORTING.md): \`stringify(&Value) -> String\` matching JSON.stringify (insertion key order with serde_json preserve_order, numbers formatted like JS through the ryu-js crate: integers without .0, exponents as 1e+21, -0 as 0; JS string escaping), \`number_to_string(f64)\`, \`utf16_len(&str)\`, and UTF-16 index helpers for slicing at code unit offsets (with the surrogate pair rule JS uses when a cut splits a pair). Unit tests with known JavaScript outputs (generate them with node -e and paste them as literals; no oracle needed).`,
});
task({
	id: "setup-catalog-data",
	title: "pi-ai model catalog data from the pin, checked into the Rust repo",
	phase: 0,
	kind: "tool",
	pkg: null,
	deps: ["setup-oracle"],
	check: "cargo test -p pi-ai --test catalog_data",
	notes: `Copy .cache/upstream/<pin>/packages/ai/src/providers/data/*.json (made by oracle-build.sh) to crates/pi-ai/data/ and write crates/pi-ai/data/SOURCE.md with the pin and the hydrate date. Add crates/pi-ai/tests/catalog_data.rs: every JSON file parses and the anthropic and openai-codex files have models. The data changes daily upstream; the sync process refreshes it later, not this task.`,
});

// Phase 1: telemetry, schema, Chord subset, codemode core.
task({
	id: "telemetry-core",
	title: "pi-telemetry contract, noop, render, metrics",
	phase: 1,
	pkg: "telemetry",
	src: S("telemetry", "index.ts", "noop.ts", "render.ts", "metrics.ts"),
	tests: T("telemetry", "telemetry.test.ts", "render.test.ts", "metrics.test.ts", "propagation.test.ts", "propagation-worker.ts"),
	notes: "propagation.test.ts spawns a worker process to check carrier propagation; in Rust use a child process of the test binary or a thread, keeping the cases.",
});
task({
	id: "telemetry-memory",
	title: "pi-telemetry memory store and conformance suite",
	phase: 1,
	pkg: "telemetry",
	src: S("telemetry", "memory.ts", "testing/conformance.ts", "testing/index.ts", "testing/types.ts"),
	tests: T("telemetry", "conformance.test.ts", "store.test.ts", "store-conformance.ts"),
	deps: ["telemetry-core"],
});
task({
	id: "schema-core",
	skipLimit: 50,
	title: "pi-schema types, builders, shared helpers, static types",
	phase: 1,
	pkg: "schema",
	src: S("schema", "types.ts", "shared.ts", "annotations.ts", "builders.ts", "typebox-static.ts", "index.ts"),
	tests: T("schema", "builders.test.ts", "shared.test.ts", "typebox-static.test.ts", "equal.test.ts"),
	deps: ["setup-js-compat"],
	notes: "TypeBox's Static<> becomes Rust types: builders emit the same JSON Schema values; typebox-static.test.ts cases that only check TypeScript types become checks of the emitted schema, or are skipped with a reason.",
});
task({
	id: "schema-formats",
	title: "pi-schema string formats (dates, emails, hostnames, IDNA, URIs, ...)",
	phase: 1,
	kind: "src",
	pkg: "schema",
	src: S(
		"schema",
		...[
			"formats/index.ts",
			...allFiles
				.filter((f) => f.startsWith("packages/schema/src/formats/typebox/"))
				.map((f) => f.replace("packages/schema/src/", "")),
		],
	),
	deps: ["schema-core"],
	notes: "Unit tests in each format module, taken from test/fixtures/json-schema-test-suite/**/optional/format/*.json for that format. The conformance task runs the whole suite later.",
});
task({
	id: "schema-compiler",
	title: "pi-schema checks, compiler, resolver, validator",
	phase: 1,
	pkg: "schema",
	src: S("schema", "checks.ts", "compiler.ts", "resolver.ts", "validator.ts"),
	tests: T("schema", "validator.test.ts"),
	deps: ["schema-formats"],
	notes: "Regex patterns are ECMAScript: use fancy-regex or regress (workspace dependency) and document which. Error messages and paths must equal upstream byte for byte; they reach models as tool errors.",
});
task({
	id: "schema-coerce",
	title: "pi-schema coercion and error explanations",
	phase: 1,
	pkg: "schema",
	src: S("schema", "coerce.ts", "explain.ts"),
	tests: T("schema", "coerce.test.ts"),
	deps: ["schema-compiler"],
});
task({
	id: "schema-coerce-typebox",
	title: "pi-schema TypeBox coercion tests",
	phase: 1,
	kind: "tests",
	pkg: "schema",
	tests: T("schema", "coerce-typebox.test.ts"),
	deps: ["schema-coerce"],
});
task({
	id: "schema-conformance",
	title: "pi-schema JSON-Schema-Test-Suite conformance",
	phase: 1,
	pkg: "schema",
	tests: T("schema", "conformance.test.ts", "suite.ts"),
	data: allFiles.filter((f) => f.startsWith("packages/schema/test/fixtures/")),
	kind: "tests",
	deps: ["schema-coerce"],
	notes: "Copy packages/schema/test/fixtures/ to crates/pi-schema/tests/fixtures/ with `git -C ~/code/pi archive <pin> packages/schema/test/fixtures | tar -x --strip-components=3 -C crates/pi-schema/tests`. Upstream passes 2,222 of 2,223; the Rust port must pass the same set and skip the same case.",
});
task({
	id: "diff-schema",
	title: "Differential tests: pi-schema validation errors and coercion against TypeScript",
	phase: 1,
	kind: "tool",
	pkg: null,
	deps: ["schema-conformance", "setup-oracle"],
	check: "cargo test -p pi-schema --test pi_schema_diff",
	notes: "crates/pi-schema/tests/diff/main.rs (test target pi_schema_diff): proptest-generated schemas and values (start from the suite's schemas, mutate values), compiled and validated by both; compare valid/invalid, error lists (paths, messages) and coerced values. PROPTEST_CASES defaults to 2000 in the gate. Also write scripts/deep-diff.sh: runs every *_diff test target with PROPTEST_CASES=100000 (later diff tasks need no change to it).",
});
task({
	id: "chord-context-json",
	title: "Chord context, abort origin, JSON helpers (JS number formatting, UTF-16 lengths)",
	phase: 1,
	pkg: "chord",
	src: S("chord", "context/index.ts", "context/abort-origin.ts", "json.ts"),
	tests: T("chord", "context.test.ts", "context/abort-origin.test.ts", "json.test.ts", "support.ts"),
	parts: { "packages/chord/test/support.ts": "only expectCollected and what it uses; the rest serves out-of-scope Chord tests" },
	deps: ["telemetry-core", "setup-js-compat"],
	notes: "JSON text and UTF-16 lengths come from the pi-js crate; json.rs ports Chord's own helpers on top of it.",
});
task({
	id: "chord-delta-core",
	title: "Chord delta ops, apply, drafts, immutable apply",
	phase: 1,
	pkg: "chord",
	src: S("chord", "delta/index.ts", "delta/draft.ts", "delta/apply-immutable-trusted.ts", "delta/revision-validator.ts"),
	tests: T(
		"chord",
		"delta.test.ts",
		"delta-apply-immutable.test.ts",
		"delta-clone.test.ts",
		"delta-append-text.test.ts",
		"delta-op-text-retention.test.ts",
	),
	deps: ["chord-context-json"],
	notes: "Values are persistent JSON trees with Arc sharing (PLAN section 4, Chord delta). Op shapes on the wire (s, d, p, a, t, m, r) must equal upstream's; tests that observe JS identity (===) check Arc::ptr_eq.",
});
task({
	id: "chord-delta-pending",
	skipLimit: 50,
	title: "Chord PendingOps folding",
	phase: 1,
	pkg: "chord",
	src: S("chord", "delta/pending.ts"),
	tests: T("chord", "delta-pending.test.ts"),
	deps: ["chord-delta-core"],
	notes: "Cases that force V8 GC (setFlagsFromString, runInNewContext) test JS memory retention: port them as Arc strong-count checks where meaningful, otherwise skip with the reason.",
});
task({
	id: "chord-delta-diff",
	title: "Chord delta diff",
	phase: 1,
	pkg: "chord",
	src: S("chord", "delta/diff.ts"),
	tests: T("chord", "delta-diff.test.ts"),
	deps: ["chord-delta-core"],
});
task({
	id: "chord-delta-tracker",
	title: "Chord draft tracker (Proxy drafts become an explicit draft API)",
	phase: 1,
	kind: "src",
	pkg: "chord",
	src: S("chord", "delta/tracker.ts"),
	deps: ["chord-delta-core"],
	notes: "2,319 lines. TypeScript records writes through Proxies; Rust exposes set/delete/splice/push/append_text on typed paths and records the same ops. Write unit tests for the recorded ops of each mutation kind; the next task ports the upstream tests.",
});
task({
	id: "chord-delta-tracker-tests",
	skipLimit: 50,
	title: "Chord draft tracker tests",
	phase: 1,
	kind: "tests",
	pkg: "chord",
	tests: T("chord", "delta-tracker/tracker.test.ts", "delta-tracker/retention.test.ts", "delta-tracker/retention.worker.ts"),
	deps: ["chord-delta-tracker"],
	notes: "Proxy-specific cases (property enumeration traps, instanceof) have no Rust meaning: skip each with the reason. Keep every case about recorded ops and resulting values.",
});
task({
	id: "chord-output",
	title: "Chord output limits and skipping",
	phase: 1,
	pkg: "chord",
	src: S("chord", "output.ts"),
	tests: T("chord", "output.test.ts", "output-skip.test.ts"),
	deps: ["chord-context-json"],
	notes: "Limits count UTF-16 code units, as upstream (`utf16_len`).",
});
task({
	id: "chord-watch",
	title: "Chord watch",
	phase: 1,
	pkg: "chord",
	src: S("chord", "watch.ts"),
	tests: T("chord", "watch.test.ts"),
	deps: ["chord-context-json", "telemetry-core"],
});
task({
	id: "chord-sqlite",
	title: "Chord SQLite driver (rusqlite) and migration runner",
	phase: 1,
	pkg: "chord",
	src: S("chord", "sqlite/database.ts", "sqlite/index.ts", "sqlite/migrations.ts", "sqlite/node.ts", "sqlite/schema.ts"),
	tests: T("chord", "sqlite/database.test.ts", "sqlite/migrations.test.ts", "sqlite/node.test.ts", "sqlite/helpers.ts"),
	deps: ["chord-context-json", "telemetry-core"],
	notes: "node.ts becomes a rusqlite driver on its own thread (PLAN section 4). WAL, synchronous=NORMAL, BEGIN IMMEDIATE and the busy timeout as upstream.",
});
task({
	id: "diff-chord-delta",
	title: "Differential tests: delta apply, PendingOps, immutable apply, diff against TypeScript",
	phase: 1,
	kind: "tool",
	pkg: null,
	deps: ["chord-delta-pending", "chord-delta-diff", "setup-oracle"],
	check: "cargo test -p chord --test chord_diff",
	notes: "crates/chord/tests/diff/main.rs (test target chord_diff): proptest JSON values and op lists, applied by both; compare results, folded PendingOps, diff outputs, and JSON text (stringify) of each. PROPTEST_CASES 2000 in the gate, 100000 in scripts/deep-diff.sh.",
});
task({
	id: "codemode-declarations",
	title: "pi-codemode declarations, source parser, portable protocol, types",
	phase: 1,
	pkg: "codemode",
	src: S("codemode", "declarations.ts", "source.ts", "identifier.ts", "types.ts", "portable.ts", "index.ts"),
	tests: T("codemode", "declarations.test.ts", "source.test.ts", "portable.test.ts"),
	deps: ["schema-core"],
});
task({
	id: "codemode-quickjs-host",
	title: "pi-codemode wasmtime host for quickjs-wasi's quickjs.wasm",
	phase: 1,
	kind: "src",
	pkg: "codemode",
	src: S("codemode", "runtime/host.ts", "runtime/worker.ts", "wasm.ts"),
	deps: ["setup-oracle"],
	notes: "Replaces quickjs-wasi's JS glue (read it in .cache/upstream/<pin>/node_modules/quickjs-wasi/, 3.6.2) and the Node worker host. Copy quickjs.wasm from there to crates/pi-codemode/wasm/quickjs.wasm with its sha256 in wasm/SOURCE.md. Implement the 6 host imports and 6 WASI imports under wasmtime (workspace dependency), with the deterministic clock and random hooks at the WASI level, a memory limit, and epoch interruption, one thread per execution. Unit tests: eval, host call round trip, interrupt, memory limit, deterministic Date and Math.random.",
});
task({
	id: "codemode-vm",
	title: "pi-codemode VM, protocol and prelude",
	phase: 1,
	pkg: "codemode",
	src: S("codemode", "runtime/vm.ts", "runtime/protocol.ts", "runtime/prelude-source.ts"),
	tests: T("codemode", "deterministic.test.ts"),
	deps: ["codemode-quickjs-host", "codemode-declarations"],
	notes: "The prelude source text must be byte-identical to upstream's, so the VM fingerprint (prelude hash) matches TypeScript's.",
});
task({
	id: "codemode-execution",
	title: "pi-codemode execution and sandbox",
	phase: 1,
	pkg: "codemode",
	src: S("codemode", "runtime/execution.ts"),
	tests: T("codemode", "sandbox.test.ts", "worker-lifetime.test.ts"),
	deps: ["codemode-vm"],
	notes: "worker-lifetime.test.ts checks that Node workers end; port its cases to the execution threads' lifetime.",
});

// Phase 3 (can start in parallel with phase 2): pi-ai MVP.
task({
	id: "ai-types",
	title: "pi-ai types and small utils",
	phase: 3,
	pkg: "ai",
	src: S(
		"ai",
		"types.ts",
		"session-resources.ts",
		"oauth.ts",
		"utils/string-enum.ts",
		"utils/text.ts",
		"utils/json-parse.ts",
		"utils/uuid.ts",
		"utils/hash.ts",
		"utils/headers.ts",
		"utils/sleep.ts",
		"utils/abort.ts",
		"utils/abort-signals.ts",
		"utils/version.ts",
		"utils/sanitize-unicode.ts",
		"utils/models-error.ts",
		"utils/diagnostics.ts",
		"utils/provider-env.ts",
		"utils/oauth-page.ts",
	),
	tests: T("ai", "text.test.ts", "json-parse.test.ts", "uuid.test.ts", "message-types.test.ts", "lax-message-content.test.ts"),
	deps: ["schema-core", "telemetry-core", "setup-js-compat"],
	notes: "Message, AssistantMessage, content blocks and their JSON shapes are stored in durable's database: serde field names, optional fields and tag values must equal upstream exactly.",
});
task({
	id: "ai-events-validation",
	title: "pi-ai telemetry, validation, event streams, SSE, error bodies",
	phase: 3,
	pkg: "ai",
	src: S("ai", "telemetry.ts", "utils/validation.ts", "utils/event-stream.ts", "utils/sse.ts", "utils/error-body.ts"),
	tests: T(
		"ai",
		"telemetry.test.ts",
		"telemetry-options.test.ts",
		"validation.test.ts",
		"event-stream.test.ts",
		"sse.test.ts",
		"error-body.test.ts",
	),
	deps: ["ai-types", "schema-compiler"],
});
task({
	id: "ai-streaming-json",
	title: "pi-ai streaming JSON parser and token estimates",
	phase: 3,
	pkg: "ai",
	src: S("ai", "utils/streaming-json.ts", "utils/estimate.ts"),
	tests: T("ai", "streaming-json.test.ts", "context-estimate.test.ts"),
	deps: ["ai-types"],
	notes: "Estimates count UTF-16 code units like upstream.",
});
task({
	id: "ai-transcript",
	title: "pi-ai transcript tool-state changes, overflow",
	phase: 3,
	pkg: "ai",
	src: S("ai", "utils/transcript.ts", "utils/overflow.ts"),
	tests: T("ai", "transcript-tool-changes.test.ts", "overflow.test.ts"),
	deps: ["ai-types"],
});
task({
	id: "ai-retry-http",
	title: "pi-ai retry, provider retry, HTTP proxy, validation probes",
	phase: 3,
	pkg: "ai",
	src: S(
		"ai",
		"utils/retry.ts",
		"utils/provider-retry.ts",
		"utils/node-http-proxy.ts",
	),
	tests: T("ai", "retry.test.ts", "provider-retry.test.ts", "node-http-proxy.test.ts", "validation-probes.test.ts"),
	deps: ["ai-types", "ai-events-validation"],
	notes: "HTTP is reqwest with rustls (workspace dependency); node-http-proxy maps to reqwest proxy settings with the same NO_PROXY rules.",
});
task({
	id: "ai-auth",
	title: "pi-ai credentials, auth resolution, OAuth plumbing (PKCE, callback server, device code)",
	phase: 3,
	pkg: "ai",
	src: S(
		"ai",
		"auth/context.ts",
		"auth/credential-store.ts",
		"auth/helpers.ts",
		"auth/resolve.ts",
		"auth/types.ts",
		"auth/oauth/pkce.ts",
		"auth/oauth/callback-server.ts",
		"auth/oauth/load.ts",
		"auth/oauth/trusted-url.ts",
		"auth/oauth/meta.ts",
		"auth/oauth/device-code.ts",
	),
	tests: T("ai", "oauth-auth.test.ts", "oauth-callback-server.test.ts", "oauth-device-code.test.ts", "oauth.ts"),
	deps: ["ai-types"],
	notes: "Never open a browser: the authorization URL goes to a caller-supplied callback, and tests pass a fake that records it. The callback server binds 127.0.0.1 on an ephemeral port in tests.",
});
task({
	id: "ai-oauth-providers",
	title: "pi-ai Anthropic and OpenAI Codex OAuth flows",
	phase: 3,
	pkg: "ai",
	src: S("ai", "auth/oauth/anthropic.ts", "auth/oauth/openai-codex.ts"),
	tests: T("ai", "anthropic-oauth.test.ts", "openai-codex-oauth.test.ts"),
	deps: ["ai-auth"],
	notes: "Tests use local fake token endpoints. Real logins are deferred to David (PROGRESS.md).",
});
task({
	id: "ai-models-schema",
	title: "pi-ai model schema, compat schema, catalog types, models store, env API keys, legacy aliases",
	phase: 3,
	pkg: "ai",
	src: S(
		"ai",
		"providers/model-schema.ts",
		"providers/compat-schema.ts",
		"providers/schema-builders.ts",
		"model-catalog.ts",
		"models-store.ts",
		"image-models.ts",
		"images.ts",
		"images-api-registry.ts",
		"legacy-api-aliases.ts",
		"env-api-keys.ts",
		"utils/model-operations.ts",
	),
	tests: T("ai", "compat-schema.test.ts", "env-api-keys.test.ts"),
	parts: { "packages/ai/src/legacy-api-aliases.ts": "aliases of every API (they are data); the lazy imports become plain references, phase-7 APIs as names only" },
	deps: ["ai-types", "schema-compiler"],
});
task({
	id: "ai-models-src",
	title: "pi-ai models runtime and provider registry (anthropic, openai-codex, faux)",
	phase: 3,
	kind: "src",
	pkg: "ai",
	src: S(
		"ai",
		"models.ts",
		"cache-warming.ts",
		"index.ts",
		"utils/identity.ts",
		"providers/all.ts",
		"providers/anthropic.ts",
		"providers/anthropic.models.ts",
		"providers/openai-codex.ts",
		"providers/openai-codex.models.ts",
	),
	parts: {
		"packages/ai/src/providers/all.ts": "register anthropic, openai-codex and faux now; the other providers come in phase 7",
		"packages/ai/src/providers/anthropic.models.ts": "loads crates/pi-ai/data/anthropic.json",
		"packages/ai/src/providers/openai-codex.models.ts": "loads crates/pi-ai/data/openai-codex.json",
	},
	deps: ["ai-auth", "ai-models-schema", "ai-events-validation", "ai-transcript", "setup-catalog-data"],
	notes: "Unit tests: create a Models runtime from the checked-in data, look up anthropic and openai-codex models, refresh from a local fake catalog server.",
});
task({
	id: "ai-models-tests",
	title: "pi-ai models runtime tests",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: T(
		"ai",
		"models-runtime.test.ts",
		"models-entry.test.ts",
		"model-types.test.ts",
		"model-cost-tiers.test.ts",
		"identity.test.ts",
	),
	deps: ["ai-models-src", "ai-faux"],
	notes: "Cases that need a phase-7 provider are #[ignore = \"phase 7: <provider>\"].",
});
task({
	id: "ai-faux",
	title: "pi-ai faux provider",
	phase: 3,
	pkg: "ai",
	src: S("ai", "providers/faux.ts"),
	tests: T("ai", "faux-provider.test.ts"),
	deps: ["ai-models-src", "ai-events-validation", "ai-streaming-json"],
});
task({
	id: "ai-api-shared",
	title: "pi-ai shared request building: message transforms, options, constrained sampling",
	phase: 3,
	pkg: "ai",
	src: S(
		"ai",
		"api/transform-messages.ts",
		"api/simple-options.ts",
		"api/strict-tool-limits.ts",
		"api/constrained-sampling.ts",
		"api/json-request.ts",
		"api/openai-prompt-cache.ts",
	),
	tests: T(
		"ai",
		"constrained-sampling.test.ts",
		"strict-tool-limits.test.ts",
		"sampling-options.test.ts",
		"reasoning-options.test.ts",
		"max-thinking.test.ts",
		"clamp-max-tokens.test.ts",
		"transform-messages-cross-model-thinking.test.ts",
		"supports-xhigh.test.ts",
	),
	deps: ["ai-models-src"],
	notes: "supports-xhigh.test.ts has credential-gated cases: port them with #[ignore = \"credentials: <VAR>\"].",
});
task({
	id: "ai-anthropic-src",
	title: "pi-ai Anthropic Messages provider",
	phase: 3,
	kind: "src",
	pkg: "ai",
	src: S("ai", "api/anthropic-messages.ts"),
	deps: ["ai-api-shared", "ai-faux", "ai-transcript", "ai-oauth-providers"],
	notes: "No SDK: build the request JSON exactly as the SDK would send it (read node_modules/@anthropic-ai/sdk in the oracle cache for headers and defaults), parse SSE with utils/sse. OAuth requests must look like Claude Code (PLAN section 4). Unit tests from a canned SSE stream.",
});
task({
	id: "ai-anthropic-tests-1",
	title: "pi-ai Anthropic tests: SSE parsing, threads, strict tools, tool names",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: T(
		"ai",
		"anthropic-sse-parsing.test.ts",
		"anthropic-message-threads.test.ts",
		"anthropic-strict-tool-fallback.test.ts",
		"anthropic-strict-tool-schema.test.ts",
		"anthropic-tool-name-normalization.test.ts",
	),
	deps: ["ai-anthropic-src"],
});
task({
	id: "ai-anthropic-tests-2",
	title: "pi-ai Anthropic tests: auth token, caching, compat, thinking, federation",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: T(
		"ai",
		"anthropic-auth-token.test.ts",
		"anthropic-cache-write-1h-cost.test.ts",
		"anthropic-eager-tool-input-compat.test.ts",
		"anthropic-empty-thinking-signature-compat.test.ts",
		"anthropic-error-tool-result-images.test.ts",
		"anthropic-federation.test.ts",
		"anthropic-force-adaptive-thinking.test.ts",
		"anthropic-mid-conversation-effort.test.ts",
		"anthropic-temperature-compat.test.ts",
		"anthropic-thinking-disable.test.ts",
		"cache-retention.test.ts",
	),
	deps: ["ai-anthropic-src"],
	notes: "Credential-gated cases get #[ignore = \"credentials: <VAR>\"]; cases for phase-7 providers in cache-retention.test.ts get #[ignore = \"phase 7: <provider>\"].",
});
task({
	id: "ai-responses-shared",
	title: "pi-ai OpenAI Responses shared conversion",
	phase: 3,
	kind: "src",
	pkg: "ai",
	src: S("ai", "api/openai-responses-shared.ts"),
	deps: ["ai-api-shared", "ai-faux", "ai-transcript"],
	notes: "Unit tests for message conversion and stream event mapping from canned events.",
});
task({
	id: "ai-codex-src",
	title: "pi-ai OpenAI Codex Responses provider (SSE and WebSocket)",
	phase: 3,
	kind: "src",
	pkg: "ai",
	src: S("ai", "api/openai-codex-responses.ts"),
	deps: ["ai-responses-shared", "ai-oauth-providers"],
	notes: "WebSocket transport with tokio-tungstenite (workspace dependency); session affinity and connection limits as upstream.",
});
task({
	id: "ai-codex-tests-1",
	title: "pi-ai Codex stream tests, first half",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: T("ai", "openai-codex-stream.test.ts"),
	parts: { "packages/ai/test/openai-codex-stream.test.ts": "the cases up to the middle of the file (by describe block); ai-codex-tests-2 does the rest" },
	deps: ["ai-codex-src"],
});
task({
	id: "ai-codex-tests-2",
	title: "pi-ai Codex stream tests, second half",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: [],
	parts: { "packages/ai/test/openai-codex-stream.test.ts": "the remaining cases, appended to the same Rust file" },
	deps: ["ai-codex-tests-1"],
	check: "cargo test -p pi-ai --test pi_ai_upstream -- openai_codex_stream::",
	notes: "Continue crates/pi-ai/tests/upstream/openai_codex_stream.rs from where ai-codex-tests-1 stopped (its header says where). Done when every upstream case is ported or skipped with a reason.",
});
task({
	id: "ai-provider-tests",
	title: "pi-ai provider error, fetch, streaming tool argument and replay tests",
	phase: 3,
	kind: "tests",
	pkg: "ai",
	tests: T(
		"ai",
		"fetch-option.test.ts",
		"pre-generation-error.test.ts",
		"provider-error-body-passthrough.test.ts",
		"provider-error-body-regression.test.ts",
		"provider-error-response.test.ts",
		"streaming-tool-arguments.test.ts",
		"system-message-replay.test.ts",
	),
	deps: ["ai-anthropic-src", "ai-codex-src", "ai-retry-http"],
	notes: "fetch-option.test.ts injects fetch into the SDK; in Rust the injection point is the HTTP client trait. Cases for phase-7 providers: #[ignore = \"phase 7: <provider>\"].",
});
task({
	id: "diff-ai-streams",
	title: "Differential tests: Anthropic and Codex stream parsing and request shapes against TypeScript",
	phase: 3,
	kind: "tool",
	pkg: null,
	deps: ["ai-anthropic-tests-1", "ai-codex-tests-1", "setup-oracle"],
	check: "cargo test -p pi-ai --test pi_ai_diff",
	notes: "fixtures/streams/: synthetic SSE and WebSocket streams built from the upstream tests' canned events plus generated edge cases (split chunks, unicode across chunk borders, early close). Both sides parse each; compare event sequences and final AssistantMessage JSON. Request shapes: the same context and options through both with a recording transport; compare method, URL, headers (auth values masked) and body. Recording real traffic needs credentials: defer it.",
});

task({
	id: "scenarios-provider",
	title: "Scenarios: the provider check (Rust faux provider against the recorded streams)",
	phase: 3,
	kind: "tool",
	pkg: null,
	deps: ["ai-faux", "scenarios-record"],
	check: "PI_SCENARIOS_REQUIRE=provider cargo test -p pi-durable --test pi_durable_scenarios",
	notes: "Fill crates/pi-durable/tests/scenarios/stage_provider.rs: for each request in a scenario's expected requests.jsonl, give the Rust faux provider the same scenario responses and request, and compare the streamed events with the recorded ones (event kinds, order, partial and final AssistantMessage JSON). A difference is a pi-ai bug: fix it in pi-ai (CHANGED OUTSIDE TASK FILES). Done when every provider check is ok.",
});

// Phase 2: durable core types, storage, session.
task({
	id: "durable-env-core",
	title: "pi-durable ExecutionEnv interface, decoding, line scanning",
	phase: 2,
	pkg: "durable",
	src: S("durable", "env/index.ts", "env/decode.ts", "env/line-scan.ts"),
	tests: T("durable", "env-line-scan.test.ts"),
	deps: ["chord-context-json"],
});
task({
	id: "durable-types",
	title: "pi-durable core types, ids, errors, documents, entries, signals, timers",
	phase: 2,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"types.ts",
		"ids.ts",
		"errors.ts",
		"documents.ts",
		"entries.ts",
		"signals.ts",
		"timers.ts",
		"tasks.ts",
		"truncate.ts",
	),
	deps: ["chord-delta-core", "chord-watch", "ai-types", "durable-env-core", "telemetry-core"],
	notes: "types.ts imports a few types from harness/types.ts: declare them in harness/types.rs as plain data now (records only); durable-harness-skeleton completes that file. Record types derive serde with upstream field names; unit tests round-trip one JSON sample of each record kind taken from upstream tests.",
});
task({
	id: "durable-session-helpers",
	title: "pi-durable session cached storage, conversation tails, writer, keys, forks",
	phase: 2,
	pkg: "durable",
	src: S(
		"durable",
		"session/cached-storage.ts",
		"session/conversation-tails.ts",
		"session/writer.ts",
		"session/keys.ts",
		"session/forks.ts",
	),
	tests: T("durable", "session-conversation-tails.test.ts"),
	deps: ["durable-types"],
});
task({
	id: "durable-storage-memory",
	title: "pi-durable memory storage and test runner helpers",
	phase: 2,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"storage/memory.ts",
		"storage/scan.ts",
		"testing/assertions.ts",
		"testing/commit-writes.ts",
		"testing/index.ts",
		"testing/runner.ts",
		"testing/types.ts",
	),
	deps: ["durable-types"],
});
task({
	id: "durable-storage-conformance",
	title: "pi-durable storage conformance suite on memory storage",
	phase: 2,
	pkg: "durable",
	src: S("durable", "testing/storage-conformance.ts"),
	tests: T("durable", "memory-storage.test.ts", "storage-memory.ts"),
	deps: ["durable-storage-memory"],
	notes: "The suite is reusable: a function taking a storage factory, as upstream. Memory storage must pass all of it.",
});
task({
	id: "durable-sqlite-schema",
	title: "pi-durable SQLite schema, migrations v1 to v3, rows, statements",
	phase: 2,
	pkg: "durable",
	src: S(
		"durable",
		"storage/sqlite/schema.ts",
		"storage/sqlite/migrations.ts",
		"storage/sqlite/rows.ts",
		"storage/sqlite/statements.ts",
		"storage/sqlite/database.ts",
		"storage/sqlite/index.ts",
		"storage/sqlite/node.ts",
	),
	tests: T("durable", "sqlite-migrations.test.ts"),
	deps: ["durable-types", "chord-sqlite"],
	notes: "Copy the DDL and migration SQL verbatim. Format rules: PLAN section 3. Never change the format to make a test pass; a mismatch you cannot resolve is a storage format surprise: #[ignore = \"deferred: <short reason>\"] and report it.",
});
task({
	id: "durable-sqlite-storage",
	title: "pi-durable SQLite storage and commit",
	phase: 2,
	pkg: "durable",
	src: S("durable", "storage/sqlite/commit.ts", "storage/sqlite/storage.ts"),
	tests: T("durable", "sqlite-commit.test.ts", "sqlite-storage.test.ts", "sqlite-facade.test.ts"),
	deps: ["durable-sqlite-schema", "durable-storage-conformance"],
	notes: "sqlite-storage.test.ts runs the conformance suite on SQLite; it must pass all of it.",
});
task({
	id: "durable-harness-skeleton",
	title: "pi-durable harness types and definitions, plus signatures of every harness module",
	phase: 2,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"harness/types.ts",
		"harness/define.ts",
		"harness/json.ts",
		"harness/util.ts",
		"harness/registry.ts",
		"harness/registry-reader.ts",
	),
	deps: ["durable-types", "ai-models-src", "schema-compiler"],
	notes: "Port these files in full. Then, in each other harness/*.rs stub, declare every item the TypeScript file exports (types in full, functions and methods with their signatures and todo!() bodies) so later tasks can work on the harness modules in parallel. Mark that block `// skeleton: filled by <task id>` per file, using the task ids in tasks.toml, and keep each such file's first line (the stub line) unchanged so its owner task still counts as not done. This is the one task allowed to leave todo!() in files it does not own; durable-harness-scheduler-2 checks that none is left.",
});
task({
	id: "durable-session-transaction",
	title: "pi-durable session transaction",
	phase: 2,
	kind: "src",
	pkg: "durable",
	src: S("durable", "session/transaction.ts"),
	deps: ["durable-session-helpers", "durable-harness-skeleton"],
});
task({
	id: "durable-session-core",
	title: "pi-durable Session: mutation line, group commit, publication",
	phase: 2,
	kind: "src",
	pkg: "durable",
	src: S("durable", "session/session.ts"),
	deps: ["durable-session-transaction"],
	notes: "Runs on the Harness core's single-threaded executor (PLAN section 4, Harness concurrency). Read packages/durable/docs/group-commit.md first.",
});
task({
	id: "durable-session-tests-1",
	title: "pi-durable session tests: cached storage, documents, definitions, tables",
	phase: 2,
	kind: "tests",
	pkg: "durable",
	tests: T(
		"durable",
		"session-support.ts",
		"setup-document-retention.ts",
		"session-cached-storage.test.ts",
		"session-documents.test.ts",
		"session-definitions.test.ts",
		"session-tables.test.ts",
	),
	deps: ["durable-session-core", "durable-storage-conformance"],
	notes: "setup-document-retention.ts becomes a helper reading PI_DURABLE_DOCUMENT_RETENTION_MS, called from session-support.",
});
task({
	id: "durable-session-tests-2",
	title: "pi-durable session tests: group commit, deferred commits",
	phase: 2,
	kind: "tests",
	pkg: "durable",
	tests: T("durable", "session-group-commit.test.ts", "session-deferred-commits.test.ts"),
	deps: ["durable-session-tests-1"],
});
task({
	id: "durable-session-tests-3",
	title: "pi-durable session tests: forks, watches",
	phase: 2,
	kind: "tests",
	pkg: "durable",
	tests: T("durable", "session-forks.test.ts", "session-watches.test.ts"),
	deps: ["durable-session-tests-1"],
});
task({
	id: "durable-session-tests-4",
	title: "pi-durable session tests: observers, adoption, checkpoints and migrations",
	phase: 2,
	kind: "tests",
	pkg: "durable",
	tests: T("durable", "session-observers.test.ts", "session-adoption.test.ts", "session-checkpoints-migrations.test.ts"),
	deps: ["durable-session-tests-1"],
});
task({
	id: "compat-fixture-dbs",
	title: "Storage compatibility: fixture databases v1, v2, v3 migrate like TypeScript",
	phase: 2,
	kind: "tool",
	pkg: null,
	deps: ["durable-sqlite-storage", "setup-oracle"],
	check: "cargo test -p pi-durable --test pi_durable_compat -- fixture_dbs::",
	notes: "Extend scripts/oracle-build.sh to build tags v1.3.0 (schema v1) and v1.6.1 (schema v2) into .cache/upstream/<tag>/ the same way (git archive of the tag; never check out in the mirror). oracle/make-fixture-db.mjs writes a database with every built-in record kind using the faux provider. Write fixtures/db/v1.sqlite, v2.sqlite, v3.sqlite (small, committed). Test: copy each, let TypeScript at the pin migrate one copy and Rust the other; `sqlite3 .dump` outputs equal; then Rust reads every record.",
});
task({
	id: "scenarios-storage",
	title: "Scenarios: the storage check (Rust storage replays the recorded commits)",
	phase: 2,
	kind: "tool",
	pkg: null,
	deps: ["durable-sqlite-storage", "scenarios-record"],
	check: "PI_SCENARIOS_REQUIRE=storage cargo test -p pi-durable --test pi_durable_scenarios",
	notes: "Fill crates/pi-durable/tests/scenarios/stage_storage.rs: apply each scenario's expected commits.jsonl through Rust SQLite storage to a fresh file, in order, and compare the normalized dump with dump.json. A difference is a storage bug: fix it in pi-durable's storage (CHANGED OUTSIDE TASK FILES); a difference that needs a format change is deferred with the scenario named. Done when every storage check is ok.",
});
task({
	id: "compat-golden-read",
	title: "Storage compatibility: golden read of a copy of the app database",
	phase: 2,
	kind: "tool",
	pkg: null,
	deps: ["durable-sqlite-storage", "setup-oracle"],
	check: "scripts/golden-read.sh",
	notes: "scripts/golden-read.sh: copy the app database ONLY with `sqlite3 \"file:$HOME/Library/Application Support/Agent/instances/main/server/agent.sqlite?mode=ro\" \".backup <main>/.cache/agent-copy.sqlite\"` (skip the copy if one from today exists), then make two copies of the copy. TypeScript at the pin opens one (migrating it to v3) and dumps conversations, entries, tasks, submissions and documents at 50 sampled seq points as JSON lines; Rust opens the other and dumps the same. The script diffs them and exits non-zero on a difference. Not part of the land gate (too slow, needs the app database). Never open the original file any other way. Unexpected data (unknown kinds, lone surrogates) is a storage format surprise: report it.",
});
task({
	id: "compat-cross-writer",
	title: "Storage compatibility: TypeScript writes, Rust appends, TypeScript reads, and the reverse",
	phase: 2,
	kind: "tool",
	pkg: null,
	deps: ["compat-fixture-dbs"],
	check: "cargo test -p pi-durable --test pi_durable_compat -- cross_writer::",
	notes: "Through the oracle runner: TypeScript storage commits a scenario, Rust storage opens the file and commits more, TypeScript reopens and reads everything, then the storage conformance checks run on the result; and the reverse order.",
});

// Phase 4: harness, env, tools, images, codemode, tool search.
task({
	id: "durable-harness-docs",
	title: "pi-durable harness built-in docs: agent, live, inbox, provider, usage, telemetry",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"harness/agent.ts",
		"harness/live.ts",
		"harness/inbox.ts",
		"harness/provider.ts",
		"harness/usage.ts",
		"harness/telemetry.ts",
	),
	deps: ["durable-harness-skeleton", "durable-session-core"],
});
task({
	id: "durable-harness-context",
	title: "pi-durable harness context, view, transcript, prompt, partial changes, parks",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"harness/context.ts",
		"harness/view.ts",
		"harness/transcript.ts",
		"harness/prompt.ts",
		"harness/partial-changes.ts",
		"harness/parks.ts",
	),
	deps: ["durable-harness-skeleton", "durable-session-core", "ai-transcript"],
});
task({
	id: "durable-harness-tasks",
	title: "pi-durable harness task graph, submissions, compaction",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "harness/task-graph.ts", "harness/submissions.ts", "harness/compaction.ts"),
	deps: ["durable-harness-skeleton", "durable-session-core"],
});
task({
	id: "durable-harness-generation",
	title: "pi-durable harness generation",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "harness/generation.ts"),
	deps: ["durable-harness-skeleton", "durable-session-core", "ai-streaming-json", "ai-retry-http"],
});
task({
	id: "durable-harness-tool",
	title: "pi-durable harness tool task",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "harness/tool.ts"),
	deps: ["durable-harness-skeleton", "durable-session-core"],
});
task({
	id: "durable-harness-scheduler-1",
	title: "pi-durable scheduler, first half",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "harness/scheduler.ts"),
	parts: { "packages/durable/src/harness/scheduler.ts": "lines 1 to 1700 (to the nearest top-level declaration); durable-harness-scheduler-2 does the rest" },
	deps: ["durable-harness-skeleton", "durable-session-core"],
	notes: "Single-threaded executor per Harness (PLAN section 4). Leave todo!() only in the scheduler items of the second half; say in the file header where you stopped.",
});
task({
	id: "durable-harness-scheduler-2",
	title: "pi-durable scheduler, second half, and the Harness class",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "harness/harness.ts"),
	parts: { "packages/durable/src/harness/scheduler.ts": "from where durable-harness-scheduler-1 stopped to the end" },
	deps: ["durable-harness-scheduler-1", "durable-harness-docs", "durable-harness-context", "durable-harness-tasks", "durable-harness-generation", "durable-harness-tool"],
	notes: "Done means no todo!() left anywhere in harness/ and `cargo test -p pi-durable --lib` passes.",
});
task({
	id: "durable-harness-support",
	title: "pi-durable harness test helpers",
	phase: 4,
	kind: "tests",
	pkg: "durable",
	tests: T("durable", "chat-support.ts", "task-support.ts", "harness-support.ts", "live-support.ts"),
	deps: ["durable-harness-scheduler-2", "durable-session-tests-1", "ai-faux"],
	check: "cargo test -p pi-durable --test pi_durable_upstream --no-run",
	notes: "Helpers only; done when they compile and the next tasks can use them.",
});
const harnessTests = [
	["lifecycle", "first harness tests: lifecycle, conversations, registry, read-only, inspect, callers", ["harness-lifecycle", "harness-conversations", "harness-registry", "harness-registry-reader", "harness-read-only", "harness-inspect", "harness-callers"]],
	["tasks", "tasks and task graph", ["harness-tasks", "harness-task-graph"]],
	["tools", "tools, tool gates, tool parks", ["harness-tools", "harness-tool-gates", "harness-tool-parks"]],
	["hooks", "tool hooks, tools recovery, hook reads and tasks, host inputs, turn limit", ["harness-tool-hooks", "harness-tools-recovery", "harness-hook-reads", "harness-hook-tasks", "harness-host-inputs", "harness-turn-limit"]],
	["nested", "nested tools and restart", ["harness-nested-tools", "harness-nested-tools-restart"]],
	["generation", "generation, recovery, structured output, prompt, context range, partial changes", ["harness-generation", "harness-generation-recovery", "harness-structured-output", "harness-prompt", "harness-context-range", "harness-partial-changes"]],
	["structured", "structured runs and reports", ["harness-structured", "harness-reports"]],
	["compaction", "compaction", ["harness-compaction"]],
	["context", "context and views", ["harness-context", "harness-view", "harness-view-run"]],
	["inbox", "inbox, input entries, submissions", ["harness-inbox", "harness-input-entries", "harness-failed-run-inbox", "harness-submissions"]],
	["ownership", "ownership and submit in commit", ["harness-ownership", "harness-submit-in-commit"]],
	["runs", "after run, continue, run failure, cancellation barrier", ["harness-after-run", "harness-continue", "harness-run-failure", "harness-cancellation-barrier"]],
	["signals", "signals, sleep, idle scopes, park children", ["harness-signals", "harness-sleep", "harness-idle-scopes", "harness-park-children"]],
	["recovery", "task recovery, restart failure, storage failure", ["harness-tasks-recovery", "harness-restart-failure", "harness-storage-failure"]],
	["scheduler", "group commit, observers, scheduler indexes and retention", ["harness-group-commit", "harness-observers", "harness-scheduler-indexes", "harness-scheduler-retention"]],
	["telemetry", "telemetry, live deltas, deferred progress, blocked", ["harness-telemetry", "harness-live-deltas", "harness-deferred-progress", "harness-blocked"]],
];
for (const [suffix, what, files] of harnessTests) {
	task({
		id: `durable-harness-tests-${suffix}`,
		title: `pi-durable harness tests: ${what}`,
		phase: 4,
		kind: "tests",
		pkg: "durable",
		tests: T("durable", ...files.map((f) => `${f}.test.ts`)),
		deps: suffix === "lifecycle" ? ["durable-harness-support"] : ["durable-harness-tests-lifecycle"],
		notes:
			suffix === "lifecycle"
				? "The first harness tests: expect to fix bugs in harness/ and session/ here. Other harness test tasks wait for this one."
				: "Fixes to harness/ and session/ are expected; keep them minimal and rebase often, since other harness test tasks touch the same files.",
	});
}
task({
	id: "durable-env-node",
	title: "pi-durable Node execution environment on tokio",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "env/node.ts", "env/node-watch.ts"),
	deps: ["durable-env-core"],
	notes: "Processes in their own process group (killpg on abort), file watching with notify (workspace dependency), spill to temp files as upstream.",
});
task({
	id: "durable-env-node-tests",
	skipLimit: 50,
	title: "pi-durable env conformance suite and Node environment tests",
	phase: 4,
	kind: "port",
	pkg: "durable",
	src: S("durable", "testing/env-conformance.ts"),
	tests: T(
		"durable",
		"env-node.test.ts",
		"env-node-conformance.test.ts",
		"env-node-list-race.test.ts",
		"env-node-spill.test.ts",
		"env-truncate.test.ts",
	),
	deps: ["durable-env-node", "durable-types"],
	notes: "env-truncate.test.ts cases that use fixtures/delete-buffer.ts or utf8-byte-length-without-buffer.ts test JS Buffer availability: skip them with that reason.",
});
task({
	id: "durable-tools-1",
	title: "pi-durable tools: bash, write, edit, edit diff, path utils, mutation queue",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S(
		"durable",
		"tools/bash.ts",
		"tools/write.ts",
		"tools/edit.ts",
		"tools/edit-diff.ts",
		"tools/path-utils.ts",
		"tools/file-mutation-queue.ts",
		"tools/env.ts",
	),
	deps: ["durable-env-core", "durable-harness-skeleton"],
	notes: "edit-diff uses the `similar` crate where upstream uses `diff`; the resulting diff text must equal upstream's for the cases in tools.test.ts.",
});
task({
	id: "durable-tools-2",
	title: "pi-durable tools: read, image detection, image processor interface; tool tests",
	phase: 4,
	pkg: "durable",
	src: S("durable", "tools/read.ts", "tools/image.ts", "tools/image-processor.ts", "tools/index.ts"),
	tests: T("durable", "tools.test.ts", "tools-read-differential.test.ts"),
	deps: ["durable-tools-1", "durable-env-node"],
});
task({
	id: "durable-images",
	title: "pi-durable images through the pi-images crate",
	phase: 4,
	pkg: "durable",
	src: S(
		"durable",
		"images/encode.ts",
		"images/exif.ts",
		"images/fit.ts",
		"images/pi-images/processor.ts",
		"images/pi-images/index.ts",
		"images/pi-images/node.ts",
	),
	tests: T(
		"durable",
		"images-encode.test.ts",
		"images-fit.test.ts",
		"images-pi-images.test.ts",
		"tools-images.test.ts",
		"image-fixtures.ts",
		"image-processors.ts",
	),
	deps: ["durable-tools-2", "durable-harness-tests-lifecycle"],
	notes: "Add `pi-images = { git = \"https://github.com/earendil-works/pi-images\", tag = \"v0.1.1\" }` to [workspace.dependencies] (this task's one edit of the workspace Cargo.toml). pi-images/node.ts's worker thread becomes spawn_blocking. Output bytes must equal upstream's for the fixtures.",
});
task({
	id: "durable-search",
	title: "pi-durable search",
	phase: 2,
	pkg: "durable",
	src: S("durable", "search.ts"),
	tests: T("durable", "search.test.ts"),
	deps: ["durable-types"],
});
task({
	id: "durable-tool-search",
	title: "pi-durable tool search",
	phase: 4,
	pkg: "durable",
	src: S("durable", "tool-search/tool-search.ts", "tool-search/index.ts"),
	tests: T("durable", "tool-search.test.ts"),
	deps: ["durable-harness-tests-lifecycle", "durable-search"],
});
task({
	id: "durable-codemode-src",
	title: "pi-durable codemode extension",
	phase: 4,
	kind: "src",
	pkg: "durable",
	src: S("durable", "codemode/codemode.ts", "codemode/describe.ts", "codemode/index.ts", "codemode/models.ts", "codemode/output.ts"),
	deps: ["codemode-execution", "durable-search", "durable-tools-2", "durable-harness-scheduler-2"],
});
task({
	id: "durable-codemode-tests",
	title: "pi-durable codemode tests",
	phase: 4,
	kind: "tests",
	pkg: "durable",
	tests: T("durable", "codemode.test.ts", "codemode-checkpoints.test.ts", "codemode-describe.test.ts", "codemode-models.test.ts"),
	deps: ["durable-codemode-src", "durable-harness-tests-lifecycle"],
});
task({
	id: "durable-api",
	title: "pi-durable public API, spec usage, transcript and retention tests",
	phase: 4,
	pkg: "durable",
	src: S("durable", "index.ts"),
	tests: T("durable", "spec-usage.test.ts", "conversation-transcript.test.ts", "session-document-retention.test.ts"),
	deps: ["durable-harness-tests-lifecycle", "durable-codemode-src", "durable-images", "durable-sqlite-storage", "durable-tool-search"],
	notes: "lib.rs gets the pub use list matching src/index.ts's exports, below the module declarations the scaffold wrote.",
});
task({
	id: "diff-harness-scenarios",
	title: "Scenarios: every recorded conversation matches TypeScript end to end",
	phase: 4,
	kind: "tool",
	pkg: null,
	deps: ["durable-api", "compat-cross-writer", "scenarios-provider", "scenarios-storage"],
	check: "PI_SCENARIOS_REQUIRE=all cargo test -p pi-durable --test pi_durable_scenarios",
	notes: "Fill crates/pi-durable/tests/scenarios/stage_harness.rs: run each scenario of fixtures/scenarios/ through the Rust Harness on a fresh SQLite file with the scenario's clock and ids, then compare the normalized dump with dump.json and the published commits and live document values with events.jsonl (scenarios-record wrote the loading, normalizing and comparing). Then make every check of every scenario match: a difference is a bug in the layer it shows, fixed there (list it under CHANGED OUTSIDE TASK FILES). Never change an expected file to match Rust; a difference that needs a storage format change is deferred with the scenario named. Add scenarios for any of tools, nested tools, compaction, signals, sleep and crash-and-resume the set lacks, recorded with scripts/record-scenarios.sh.",
});
task({
	id: "diff-harness-crash",
	title: "Differential tests: crash after commit N and resume in the other implementation",
	phase: 4,
	kind: "tool",
	pkg: null,
	deps: ["diff-harness-scenarios"],
	check: "cargo test -p pi-durable --test pi_durable_diff -- crash::",
	notes: "For each scenario and each commit N: stop after N, reopen the file with the other implementation, finish, compare with the uninterrupted run.",
});
task({
	id: "diff-codemode-journal",
	title: "Differential tests: codemode run started in TypeScript resumes in Rust",
	phase: 4,
	kind: "tool",
	pkg: null,
	deps: ["durable-codemode-tests", "diff-harness-scenarios"],
	check: "cargo test -p pi-durable --test pi_durable_diff -- codemode_journal::",
	notes: "Same VM fingerprint on both sides is the precondition; assert it first.",
});

// Phase 5: pi-mcp and the coding-agent pieces.
task({
	id: "mcp-protocol",
	title: "pi-mcp protocol, config, naming, schemas, content",
	phase: 5,
	pkg: "mcp",
	src: S(
		"mcp",
		"protocol/content.ts",
		"protocol/http-headers.ts",
		"protocol/jsonrpc.ts",
		"protocol/stateless.ts",
		"protocol/types.ts",
		"naming.ts",
		"input-schema.ts",
		"result-schema.ts",
		"model-content.ts",
		"output-limit.ts",
		"config-schema.ts",
		"config.ts",
	),
	tests: T(
		"mcp",
		"content.test.ts",
		"http-headers.test.ts",
		"naming.test.ts",
		"input-schema.test.ts",
		"result-schema.test.ts",
		"model-content.test.ts",
		"output-limit.test.ts",
		"config-schema.test.ts",
		"config.test.ts",
	),
	deps: ["schema-compiler", "ai-types"],
});
task({
	id: "mcp-transports",
	title: "pi-mcp transports: lines, pipe, stdio, in-memory",
	phase: 5,
	pkg: "mcp",
	src: S("mcp", "transports/transport.ts", "transports/in-memory.ts", "transports/lines.ts", "transports/pipe.ts", "transports/stdio.ts"),
	tests: T("mcp", "lines.test.ts", "pipe.test.ts", "stdio.test.ts", "helpers.ts"),
	data: allFiles.filter((f) => f.startsWith("packages/mcp/test/fixtures/")),
	deps: ["mcp-protocol"],
	notes: "test/fixtures/ holds small MCP servers in JS used over stdio; keep them as fixtures run with node (dev-only Node is allowed), copied with git archive.",
});
task({
	id: "mcp-streamable-http",
	title: "pi-mcp Streamable HTTP transport",
	phase: 5,
	pkg: "mcp",
	src: S("mcp", "transports/streamable-http.ts"),
	tests: T("mcp", "streamable-http.test.ts"),
	deps: ["mcp-transports", "ai-retry-http"],
});
task({
	id: "mcp-client",
	title: "pi-mcp client",
	phase: 5,
	pkg: "mcp",
	src: S("mcp", "client.ts", "index.ts", "auth-provider.ts", "testing/index.ts"),
	tests: T("mcp", "client.test.ts"),
	deps: ["mcp-streamable-http"],
});
task({
	id: "mcp-oauth-1",
	title: "pi-mcp OAuth types, discovery, client settings, providers",
	phase: 5,
	pkg: "mcp",
	src: S(
		"mcp",
		"oauth/types.ts",
		"oauth/errors.ts",
		"oauth/discovery.ts",
		"oauth/client-settings.ts",
		"oauth/provider.ts",
		"oauth/auth-provider.ts",
		"oauth/index.ts",
	),
	tests: T("mcp", "auth-provider.test.ts", "oauth.test.ts", "authorization-server.ts"),
	deps: ["mcp-protocol", "ai-retry-http"],
});
task({
	id: "mcp-oauth-2",
	title: "pi-mcp OAuth flow, sign-in, callback and loopback",
	phase: 5,
	pkg: "mcp",
	src: S("mcp", "oauth/flow.ts", "oauth/sign-in.ts", "oauth/callback.ts", "oauth/loopback.ts"),
	tests: T("mcp", "sign-in.test.ts", "loopback.test.ts"),
	deps: ["mcp-oauth-1", "mcp-client"],
	notes: "Never open a browser: sign-in hands the URL to a caller-supplied callback; tests use a fake.",
});
task({
	id: "ca-config",
	title: "pi-coding-agent config names and paths",
	phase: 5,
	kind: "src",
	pkg: "coding-agent",
	src: S("coding-agent", "config.ts", "utils/paths.ts", "utils/child-process.ts", "utils/shell.ts", "utils/text.ts"),
	parts: {
		"packages/coding-agent/src/config.ts": "CONFIG_DIR_NAME, APP_NAME, getAgentDir and the path helpers they use",
		"packages/coding-agent/src/utils/child-process.ts": "spawnProcessSync only",
		"packages/coding-agent/src/utils/shell.ts": "getShellConfig and SHELL_COMMAND_ENV_VAR only",
	},
	deps: ["ai-types"],
});
task({
	id: "ca-config-auth",
	title: "pi-coding-agent auth storage, config values, runtime credentials",
	phase: 5,
	pkg: "coding-agent",
	src: S("coding-agent", "core/auth-storage.ts", "core/resolve-config-value.ts", "core/runtime-credentials.ts"),
	tests: T("coding-agent", "auth-storage.test.ts", "resolve-config-value.test.ts", "runtime-credentials.test.ts"),
	deps: ["ca-config", "ai-auth"],
	notes: "Tests use temporary directories only; never read the real ~/.pi or the agent app's accounts.",
});
task({
	id: "ca-model-runtime-src",
	title: "pi-coding-agent ModelRuntime, provider composer, model config, models store, remote catalog, virtual models",
	phase: 5,
	kind: "src",
	pkg: "coding-agent",
	src: S(
		"coding-agent",
		"core/model-runtime.ts",
		"core/provider-composer.ts",
		"core/model-config.ts",
		"core/models-store.ts",
		"core/remote-catalog-provider.ts",
		"core/virtual-models.ts",
		"core/pi-ai-schemas.ts",
		"utils/management-http.ts",
		"utils/abort.ts",
	),
	parts: { "packages/coding-agent/src/core/virtual-models.ts": "imports only the SessionEntry type from session-manager.ts: define the fields it reads locally" },
	deps: ["ca-config-auth", "ai-models-src"],
});
task({
	id: "ca-model-runtime-tests-1",
	title: "pi-coding-agent ModelRuntime tests: auth options, classifiers, credential sync, images",
	phase: 5,
	kind: "tests",
	pkg: "coding-agent",
	tests: T(
		"coding-agent",
		"model-runtime-test-utils.ts",
		"model-runtime-auth-options.test.ts",
		"model-runtime-classifiers.test.ts",
		"model-runtime-credential-sync.test.ts",
		"model-runtime-images.test.ts",
	),
	deps: ["ca-model-runtime-src", "ai-faux"],
});
task({
	id: "ca-model-runtime-tests-2",
	title: "pi-coding-agent ModelRuntime tests: models.json compat, models store, remote catalog, virtual models",
	phase: 5,
	kind: "tests",
	pkg: "coding-agent",
	tests: T(
		"coding-agent",
		"model-runtime-modify-models-compat.test.ts",
		"models-store.test.ts",
		"remote-catalog-provider.test.ts",
		"virtual-models.test.ts",
	),
	deps: ["ca-model-runtime-tests-1"],
});
task({
	id: "ca-skills",
	title: "pi-coding-agent skills and frontmatter",
	phase: 5,
	pkg: "coding-agent",
	src: S("coding-agent", "core/skills.ts", "utils/frontmatter.ts", "core/source-info.ts", "core/diagnostics.ts"),
	tests: T("coding-agent", "skills.test.ts", "frontmatter.test.ts"),
	deps: ["ca-config"],
});
task({
	id: "ca-skills-context",
	title: "pi-coding-agent project context files and skill path settings",
	phase: 5,
	pkg: "coding-agent",
	src: S(
		"coding-agent",
		"core/resource-loader.ts",
		"core/settings-manager.ts",
		"core/settings-schema.ts",
		"core/settings-defaults.ts",
	),
	tests: T("coding-agent", "resource-loader.test.ts", "settings-manager.test.ts"),
	parts: {
		"packages/coding-agent/src/core/resource-loader.ts": "loadProjectContextFiles and what it calls only",
		"packages/coding-agent/src/core/settings-manager.ts": "loading and merging settings files, getSkillPaths; no writing, locking or other getters",
		"packages/coding-agent/src/core/settings-schema.ts": "the fields settings-manager's in-scope part reads",
		"packages/coding-agent/src/core/settings-defaults.ts": "the defaults of those fields",
		"packages/coding-agent/test/resource-loader.test.ts": "the loadProjectContextFiles cases only",
		"packages/coding-agent/test/settings-manager.test.ts": "the cases about reading settings and skill paths only",
	},
	deps: ["ca-skills"],
	notes: "For partly ported test files, the Rust file header lists the upstream cases left out as out of scope; check-task counts only ported cases there.",
});

// ---------------------------------------------------------------------------------------------------------------
// Classes for every upstream file not in a task. First matching rule wins.

const rules = [
	["^(apps/|packages/(tui|agent|env|evals)/)", "out", "out of scope (PLAN section 2)"],
	["^(\\.github|\\.husky|\\.pi|nix|scripts)/", "out", "upstream repo tooling"],
	["^packages/[^/]+/THIRD_PARTY_NOTICES/", "reference", "license notice: the crate that ports the code carries a copy"],
	["^packages/[^/]+/examples/", "out", "TypeScript usage examples"],
	["^[^/]+$", "out", "upstream repo root files"],
	["^packages/coding-agent/", "out", "rest of the coding agent (PLAN section 2)"],
	["^packages/chord/src/sqlite/cloudflare\\.ts$", "out", "Cloudflare Workers runtime"],
	["^packages/chord/test/sqlite/cloudflare\\.test\\.ts$", "out", "Cloudflare Workers runtime"],
	["^packages/chord/test/delta-benchmark/|^packages/chord/test/delta-traversal\\.bench\\.ts$", "out", "benchmark"],
	["^packages/chord/(src|test)/", "out", "Chord module durable doesn't use (PLAN section 2)"],
	["^packages/[^/]+/(docs/|README\\.md$)", "reference", "documentation: read when porting, not ported"],
	["^packages/[^/]+/(CHANGELOG\\.md|package\\.json)$", "signal", "read by the sync tool for versions, dependency bumps and breaking changes"],
	["^packages/[^/]+/[^/]+\\.(json|ts|mjs|js)$", "out", "TypeScript build and test configuration"],
	["^packages/[^/]+/scripts/", "out", "TypeScript package scripts"],
	["^packages/durable/test-workers/", "out", "Cloudflare Workers test suite"],
	["^packages/durable/src/storage/store/", "out", "StoreStorage (PLAN section 2)"],
	["^packages/durable/src/storage/indexeddb\\.ts$", "out", "browser-only storage"],
	["^packages/durable/src/storage/jsonl/", "later", "phase 7: JSONL storage"],
	["^packages/durable/src/storage/sqlite/cloudflare\\.ts$|^packages/durable/src/images/(cloudflare|pi-images/cloudflare)\\.ts$", "out", "Cloudflare Workers runtime"],
	["^packages/durable/src/images/(index|node|node-worker|thread)\\.ts$|^packages/durable/src/images/photon-wasm\\.d\\.ts$", "out", "photon and Node worker threads; Rust uses pi-images directly"],
	["^packages/durable/src/images/pi-images/(installed|node-worker)\\.ts$|\\.d\\.ts$", "out", "JS module loading and type declarations"],
	["^packages/durable/src/testing/storage-benchmark\\.ts$", "out", "benchmark"],
	["^packages/durable/test/examples/", "out", "TypeScript usage examples"],
	["^packages/durable/test/.*(-bench\\.ts|\\.bench\\.ts)$|^packages/durable/test/heap-retained\\.ts$", "out", "benchmark"],
	["^packages/durable/test/(indexeddb-storage|store-storage|store-storage-commit|sqlite-cloudflare)\\.test\\.ts$|^packages/durable/test/store-storage-(node|support)\\.ts$", "out", "excluded storage backend"],
	["^packages/durable/test/jsonl-storage\\.test\\.ts$", "later", "phase 7: JSONL storage"],
	["^packages/durable/test/(provider-session-cache-e2e|system-order-cache-e2e)\\.test\\.ts$", "deferred", "needs Anthropic or Codex credentials"],
	["^packages/durable/test/(codemode-imports|storage-runtime-boundary|images-wasm-module|images-thread|tool-args-typebox|types|harness-json|harness-telemetry-options)\\.test\\.ts$", "out", "tests a JavaScript-specific property (module graph, prototypes, wasm modules, TypeScript types)"],
	["^packages/durable/test/(image-counting-worker|image-thread-id-worker)\\.ts$|^packages/durable/test/fixtures/", "out", "JavaScript worker and Buffer fixtures"],
	["^packages/codemode/src/(cloudflare|cloudflare-modules\\.d)\\.ts$|^packages/codemode/src/runtime/(remote|inline)\\.ts$", "out", "Cloudflare and thread-less runtimes"],
	["^packages/codemode/test/fixtures/", "out", "Node worker fixtures"],
	["^packages/ai/catalog/", "out", "catalog generator; Rust reads its JSON output"],
	["^packages/ai/src/(api/cloudflare-ai-binding|api/cloudflare-workers-ai-system-one)\\.ts$", "out", "Cloudflare Worker binding only"],
	["\\.lazy\\.ts$|^packages/ai/src/(lazy-[^/]+|api/lazy)\\.ts$", "out", "JavaScript lazy-loading shims"],
	["^packages/ai/src/(bun-oauth|compat|cli)\\.ts$", "out", "Bun shim, legacy global API, login CLI"],
	["^packages/ai/test/(lazy-module-load|compat-env|model-catalog-types|model-data-validation|anthropic-federation-sdk|catalog-generation-utils)\\.test\\.ts$|^packages/ai/test/(scratch|catalog-generation-utils)\\.ts$", "out", "tests a JavaScript-specific property, the SDK or the catalog generator"],
	["^packages/ai/test/(abort|empty|context-overflow|cross-provider-handoff|tokens|image-tool-result|interleaved-thinking|responseid|tool-call-id-normalization|tool-call-without-result|total-tokens|unicode-surrogate|xhigh|stream)\\.test\\.ts$|^packages/ai/test/.*(-e2e|-smoke|-live)\\.test\\.ts$", "deferred", "live provider test, needs credentials"],
	["^packages/ai/(src|test)/", "later", "phase 7: other providers and OAuth flows"],
	["^packages/schema/test/bench/", "out", "benchmark"],
];

// ---------------------------------------------------------------------------------------------------------------
// Expand, check, write.

const errors = [];
const owner = new Map();
for (const t of tasks) {
	t.crate = t.pkg ? CRATE[t.pkg] : null;
	for (const path of [...t.src, ...t.tests, ...t.data]) {
		if (!fileSet.has(path)) errors.push(`${t.id}: ${path} is not in upstream at ${pin}`);
		if (owner.has(path)) errors.push(`${path} is in both ${owner.get(path)} and ${t.id}`);
		owner.set(path, t.id);
	}
	for (const path of Object.keys(t.parts)) if (!fileSet.has(path)) errors.push(`${t.id}: part ${path} not found`);
	t.rustSrc = t.src.map(rustPath);
	t.rustTests = t.tests.map(rustPath);
	t.testModules = t.tests.filter((p) => p.endsWith(".test.ts")).map((p) => rustModule(rustPath(p)));
	t.cases = t.tests.filter((p) => p.endsWith(".test.ts")).reduce((n, p) => n + caseCount(p), 0);
	t.srcLines = t.src.reduce((n, p) => n + lines(p), 0);
	t.testLines = t.tests.reduce((n, p) => n + lines(p), 0);
	if (!t.check) {
		const c = t.crate;
		if (t.testModules.length) t.check = `cargo test -p ${c} --test ${snakeCrate(t.pkg)}_upstream -- ${t.testModules.map((m) => `${m}::`).join(" ")}`;
		else t.check = `cargo test -p ${c} --lib -- ${t.rustSrc.map(rustModule).map((m) => `${m || "tests"}::`).join(" ")}`;
	}
}
const ids = new Set(tasks.map((t) => t.id));
for (const t of tasks) for (const d of t.deps) if (!ids.has(d)) errors.push(`${t.id}: unknown dependency ${d}`);
// Cycle check and critical path (hours, counting each task as 1).
const byId = new Map(tasks.map((t) => [t.id, t]));
const depth = new Map();
const visiting = new Set();
function chain(id) {
	if (depth.has(id)) return depth.get(id);
	if (visiting.has(id)) throw new Error(`dependency cycle through ${id}`);
	visiting.add(id);
	const d = 1 + Math.max(0, ...byId.get(id).deps.map(chain));
	visiting.delete(id);
	depth.set(id, d);
	return d;
}
tasks.forEach((t) => chain(t.id));
// Priority: length of the longest chain of tasks that depend on this one (critical path first).
const dependents = new Map(tasks.map((t) => [t.id, []]));
for (const t of tasks) for (const d of t.deps) dependents.get(d).push(t.id);
const tail = new Map();
function after(id) {
	if (!tail.has(id)) tail.set(id, 1 + Math.max(0, ...dependents.get(id).map(after)));
	return tail.get(id);
}
tasks.forEach((t) => {
	t.priority = after(t.id);
});
// scenarios-record starts at the first chance: the score it sets up is how progress is judged (RUNBOOK.md, "Score").
const topPriority = Math.max(...tasks.map((t) => t.priority));
for (const t of tasks) if (t.first) t.priority = topPriority + 1;
// Audited after landing (RUNBOOK.md, "Audits"): the critical path, storage, the Harness and session tests, and the
// differential, compatibility and scenario tests, where a weakened test or a format difference costs the most.
const longest = Math.max(...depth.values());
for (const t of tasks)
	t.audit =
		depth.get(t.id) + t.priority - 1 === longest ||
		(t.phase === 2 && t.kind !== "tool") ||
		/^(durable-harness-tests|durable-session-tests|diff-|compat-|scenarios-)/.test(t.id);
// Rust path collisions.
const rustOwner = new Map();
for (const t of tasks)
	for (const r of [...t.rustSrc, ...t.rustTests]) {
		if (rustOwner.has(r) && rustOwner.get(r) !== t.id) errors.push(`Rust path ${r} from ${rustOwner.get(r)} and ${t.id}`);
		rustOwner.set(r, t.id);
	}

const compiled = rules.map(([re, cls, reason]) => ({ re: new RegExp(re), match: re, cls, reason, count: 0 }));
const classCounts = {};
for (const f of allFiles) {
	if (owner.has(f)) {
		classCounts.port = (classCounts.port ?? 0) + 1;
		continue;
	}
	const rule = compiled.find((r) => r.re.test(f));
	if (!rule) {
		errors.push(`unmapped upstream file: ${f}`);
		continue;
	}
	rule.count++;
	classCounts[rule.cls] = (classCounts[rule.cls] ?? 0) + 1;
}
for (const r of compiled) if (r.count === 0) errors.push(`rule matches nothing: ${r.match}`);
// In-scope sources that no task covers must be classified on purpose, not swallowed by a broad rule.
const inScopeSrc = allFiles.filter(
	(f) => /^packages\/(telemetry|schema|codemode|durable|mcp)\/src\/.*\.ts$/.test(f) && !owner.has(f),
);
for (const f of inScopeSrc) {
	const rule = compiled.find((r) => r.re.test(f));
	if (rule && rule.cls === "later" && !/jsonl/.test(f)) errors.push(`in-scope source left to a broad rule: ${f}`);
}

if (errors.length) {
	console.error(errors.join("\n"));
	process.exit(1);
}

const q = (s) => JSON.stringify(s);
const arr = (a) => (a.length ? `[\n${a.map((x) => `  ${q(x)},`).join("\n")}\n]` : "[]");
let out = `# The task list for the Rust port of pi-durable. Generated by generate-tasks.mjs from ~/code/pi at the pin;
# do not edit by hand except the status fields, which only the supervisor changes, through scripts/tasks.py.
# Status: todo, running, done, failed, deferred. RUNBOOK.md explains every field.

pin = ${q(pin)}
slots = 4

`;
const order = [...tasks].sort((a, b) => a.phase - b.phase || b.priority - a.priority || a.id.localeCompare(b.id));
for (const t of order) {
	out += `[[task]]
id = ${q(t.id)}
title = ${q(t.title)}
phase = ${t.phase}
kind = ${q(t.kind)}
crate = ${q(t.crate ?? "")}
depends_on = ${arr(t.deps)}
upstream_src = ${arr(t.src)}
upstream_tests = ${arr(t.tests)}
upstream_data = ${arr(t.data.length > 6 ? [`${t.data[0].split("/").slice(0, 4).join("/")}/ (${t.data.length} files)`] : t.data)}
partial = ${arr(Object.entries(t.parts).map(([p, n]) => `${p}: ${n}`))}
rust_src = ${arr(t.rustSrc)}
rust_tests = ${arr(t.rustTests)}
test_modules = ${arr(t.testModules)}
upstream_cases = ${t.cases}
src_lines = ${t.srcLines}
test_lines = ${t.testLines}
priority = ${t.priority}
audit = ${t.audit}
skip_limit = ${t.skipLimit}
check = ${q(t.check)}
done = ${q(`python3 scripts/check-task.py ${t.id}`)}
notes = ${q(t.notes)}
status = "todo"
attempts = 0
agent = 0
slot = 0
reason = ""

`;
}
writeFileSync(join(here, "tasks.toml"), out);

// Upstream cases per test file, read by scripts/check-task.py (becomes sync/cases.json in the repository).
const casesOut = {};
for (const t of order) for (const p of t.tests) if (p.endsWith(".test.ts")) casesOut[p] = testCases(p);
writeFileSync(join(here, "cases.json"), `${JSON.stringify({ pin, files: casesOut }, null, 1)}\n`);

let paths = `# Every upstream file at the pin: ported files map to a Rust path and a task; the rest match a rule with a class and
# a reason. Classes: out (never ported), later (phase 7), deferred (needs David, such as credentials), reference (docs),
# signal (read by the sync tool). Generated by generate-tasks.mjs.

pin = ${q(pin)}

`;
for (const t of order)
	for (const [i, p] of t.src.concat(t.tests).entries()) {
		const rust = i < t.src.length ? t.rustSrc[i] : t.rustTests[i - t.src.length];
		paths += `[[file]]\nupstream = ${q(p)}\nrust = ${q(rust)}\ntask = ${q(t.id)}\n${t.parts[p] ? `part = ${q(t.parts[p])}\n` : ""}\n`;
	}
for (const r of compiled) paths += `[[rule]]\nmatch = ${q(r.match)}\nclass = ${q(r.cls)}\nreason = ${q(r.reason)}\nfiles = ${r.count}\n\n`;
writeFileSync(join(here, "paths.toml"), paths);

// Summary.
const sum = (f) => tasks.reduce((n, t) => n + f(t), 0);
console.log(`pin ${pin}: ${tasks.length} tasks, ${sum((t) => t.srcLines)} src lines, ${sum((t) => t.testLines)} test lines, ${sum((t) => t.cases)} upstream cases`);
console.log(`files: ${Object.entries(classCounts).map(([k, v]) => `${k} ${v}`).join(", ")}`);
console.log(`longest dependency chain: ${Math.max(...depth.values())} tasks`);
for (let p = 0; p <= 5; p++) {
	const ts = tasks.filter((t) => t.phase === p);
	console.log(`phase ${p}: ${ts.length} tasks, ${ts.reduce((n, t) => n + t.srcLines, 0)} src, ${ts.reduce((n, t) => n + t.testLines, 0)} test lines, ${ts.reduce((n, t) => n + t.cases, 0)} cases`);
}
if (args.includes("--sizes"))
	for (const t of order) console.log(`${String(t.srcLines + t.testLines).padStart(6)} ${String(t.cases).padStart(4)} p${t.priority} d${depth.get(t.id)} ${t.id}`);
if (args.includes("--chain")) {
	let id = [...depth].sort((a, b) => b[1] - a[1])[0][0];
	const path = [];
	while (id) {
		path.unshift(id);
		const deps = byId.get(id).deps;
		id = deps.length ? deps.reduce((a, b) => (depth.get(a) >= depth.get(b) ? a : b)) : null;
	}
	console.log(`critical path: ${path.join(" -> ")}`);
}
// Rough schedule: list scheduling on `slots` agents, critical path first. Hours per task grow with its lines; tool tasks
// and the first harness tests take longer; `retry` adds a second attempt to that share of tasks.
if (args.includes("--simulate")) {
	const slots = Number(option("--slots", "4"));
	const retry = Number(option("--retry", "0.2"));
	const scale = Number(option("--scale", "1"));
	const hours = (t) => {
		let h = t.kind === "tool" ? 1.5 : Math.min(2.5, Math.max(0.75, 0.5 + (t.srcLines + t.testLines) / 2500));
		if (t.id.startsWith("durable-harness-tests") || t.id.startsWith("durable-session-tests")) h += 0.5;
		return h * (1 + retry) * scale;
	};
	const finish = new Map();
	const free = Array(slots).fill(0);
	const pending = new Set(tasks.map((t) => t.id));
	let total = 0;
	while (pending.size) {
		const ready = [...pending]
			.filter((id) => byId.get(id).deps.every((d) => finish.has(d)))
			.sort((a, b) => byId.get(b).priority - byId.get(a).priority);
		const id = ready[0];
		const t = byId.get(id);
		const slot = free.indexOf(Math.min(...free));
		const start = Math.max(free[slot], ...t.deps.map((d) => finish.get(d)));
		finish.set(id, start + hours(t));
		free[slot] = finish.get(id);
		total += hours(t);
		pending.delete(id);
	}
	const end = Math.max(...finish.values());
	console.log(`simulated: ${slots} slots, ${total.toFixed(0)} agent-hours, done after ${end.toFixed(1)} hours of running time`);
	console.log(`  that is ${(end / 24).toFixed(1)} days running around the clock`);
	const finishedBy = (h) => tasks.filter((t) => finish.get(t.id) <= h).length;
	console.log(`  tasks finished after 8h: ${finishedBy(8)}, 16h: ${finishedBy(16)}, 24h: ${finishedBy(24)}`);
	for (const [from, to] of [[0, 8], [8, 16], [16, 24]])
		console.log(`  hours ${from} to ${to}: ${tasks.filter((t) => finish.get(t.id) > from && finish.get(t.id) <= to).map((t) => t.id).join(", ")}`);
	const phaseDone = (p) => Math.max(...tasks.filter((t) => t.phase === p).map((t) => finish.get(t.id)));
	console.log(`  phase done after hours: ${[0, 1, 2, 3, 4, 5].map((p) => `${p}: ${phaseDone(p).toFixed(0)}`).join(", ")}`);
}
