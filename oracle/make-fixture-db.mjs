// Writes a fixture database (fixtures/db/v<N>.sqlite) with upstream TypeScript at one release, for the storage
// compatibility test crates/pi-durable/tests/compat/fixture_dbs.rs. scripts/make-fixture-dbs.sh runs it on v1.3.0
// (schema v1), v1.6.1 (schema v2) and the pin (schema v3), each built by scripts/oracle-build.sh.
//
// Usage: node oracle/make-fixture-db.mjs <cache dir> <out.sqlite>
//
// The run uses the faux provider and a small extension, so the database holds every built-in record kind the release
// writes: conversations (root, fork, ownerless), entries (pi.user, pi.assistant, pi.tool-result, pi.compaction,
// pi.reset, a host entry written by a write submission, and one whose user message holds a "file" content block, as
// the agent app writes for an attachment, which pi-ai has no type for), tasks (pi.generation, pi.tool with nested calls,
// pi.compaction), submissions (with and without a requestId, a follow-up queued while busy), and the documents those
// write (pi.agent, pi.live, pi.inbox, pi.provider, pi.usage, pi.tool.nested-call). From schema v2 on it also leaves a
// tool task sleeping at the end; schema v1 has no sleeping status, so there the last task is left running instead.
// Either way the database ends with live work, as a real database closed in the middle of a turn does.
//
// The clock is virtual: Date.now() and the Harness's `now` start at 1767225600000 (2026-01-01T00:00:00Z), move one
// second per step, and move to a Harness timer's deadline when it fires. Math.random() and crypto.getRandomValues() draw from mulberry32(1). Ids follow from the order of
// the run, so a rerun at the same release writes the same rows.

import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { existsSync, rmSync } from "node:fs";
import { join, resolve } from "node:path";
import { DatabaseSync } from "node:sqlite";

const CLOCK_START = 1767225600000;

function mulberry32(seed) {
	let state = seed >>> 0;
	return () => {
		state = (state + 0x6d2b79f5) >>> 0;
		let t = state;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

function isBareSpecifier(specifier) {
	return !/^(\.{0,2}\/|[a-zA-Z][a-zA-Z0-9+.-]*:)/.test(specifier);
}

// Bare imports of this file resolve from the cache's node_modules, as oracle/runner.mjs does.
function installResolver(cacheDir) {
	const cacheParent = pathToFileURL(join(cacheDir, "package.json")).href;
	registerHooks({
		resolve(specifier, context, nextResolve) {
			if (isBareSpecifier(specifier) && !specifier.startsWith("node:")) {
				const parent = context.parentURL;
				if (!parent || !parent.startsWith(pathToFileURL(cacheDir).href)) {
					return nextResolve(specifier, { ...context, parentURL: cacheParent });
				}
			}
			return nextResolve(specifier, context);
		},
	});
}

async function main() {
	const [cacheArg, outArg] = process.argv.slice(2);
	if (!cacheArg || !outArg) throw new Error("usage: node oracle/make-fixture-db.mjs <cache dir> <out.sqlite>");
	const cacheDir = resolve(cacheArg);
	if (!existsSync(join(cacheDir, ".built"))) {
		throw new Error(`upstream build missing at ${cacheDir}: run scripts/oracle-build.sh`);
	}
	installResolver(cacheDir);
	const out = resolve(outArg);
	for (const suffix of ["", "-wal", "-shm"]) rmSync(`${out}${suffix}`, { force: true });

	let now = CLOCK_START;
	const tick = () => {
		now += 1000;
	};
	const random = mulberry32(1);
	Date.now = () => now;
	Math.random = random;
	Object.defineProperty(globalThis.crypto, "getRandomValues", {
		value: (array) => {
			const bytes = new Uint8Array(array.buffer, array.byteOffset, array.byteLength);
			for (let index = 0; index < bytes.length; index++) bytes[index] = Math.floor(random() * 256);
			return array;
		},
		configurable: true,
	});

	const { BACKGROUND_CONTEXT: context } = await import("@earendil-works/chord/context");
	const { createModels } = await import("@earendil-works/pi-ai/models");
	const faux = await import("@earendil-works/pi-ai/providers/faux");
	const durable = await import("@earendil-works/pi-durable");
	const { openNodeSqliteStorage } = await import("@earendil-works/pi-durable/storage/sqlite/node");
	const { CURRENT_SQLITE_SCHEMA_VERSION } = await import("@earendil-works/pi-durable/storage/sqlite");
	const sleeps = CURRENT_SQLITE_SCHEMA_VERSION >= 2;

	const parameters = { type: "object", properties: {}, additionalProperties: true };
	// The last tool call of the run: it sleeps (schema v2 and later) or never returns (schema v1), so the database
	// is left with a live tool task, generation and submission.
	let parked;
	const parkedStarted = new Promise((resolve) => {
		parked = resolve;
	});
	const extension = durable.defineExtension({
		name: "fixture",
		sections: [durable.section("fixture", () => "You write fixture databases.")],
		tools: [
			durable.defineTool({
				name: "echo",
				description: "Echoes its arguments",
				parameters,
				replay: "safe",
				async execute(args, api, callContext) {
					api.output(`echo ${JSON.stringify(args)}\n`);
					await api.details({ echoed: args }, callContext);
					return {};
				},
			}),
			durable.defineTool({
				name: "nest",
				description: "Calls echo twice as nested calls",
				parameters,
				replay: "safe",
				async execute(args, api, callContext) {
					const first = await api.executeTool("echo", { n: 1 }, callContext);
					const second = await api.executeTool("echo", { n: 2 }, callContext, { key: "second" });
					return {
						output: [
							{
								type: "text",
								text: `nested ${JSON.stringify(first.structuredOutput)} ${JSON.stringify(second.structuredOutput)}`,
							},
						],
					};
				},
			}),
			durable.defineTool({
				name: "fail",
				description: "Always throws",
				parameters,
				async execute() {
					throw new Error("fail always fails");
				},
			}),
			durable.defineTool({
				name: "park",
				description: "Waits for an hour",
				parameters,
				async execute(args, api) {
					api.output("parking\n");
					parked();
					if (sleeps) return { kind: "sleep", until: api.now() + 3_600_000, checkpoint: { parked: true } };
					return await new Promise(() => {});
				},
			}),
		],
	});
	const registry = durable.createRegistry();
	registry.install(extension);

	const provider = faux.fauxProvider({ api: "faux", tokenSize: { min: 3, max: 3 } });
	const models = createModels();
	models.setProvider(provider.provider);
	const call = (id, name, args) => ({ type: "toolCall", id, name, arguments: args });
	const message = (content, stopReason) => () => faux.fauxAssistantMessage(content, { stopReason });
	provider.setResponses([
		// Turn 1: thinking and text.
		message([{ type: "thinking", thinking: "A greeting." }, { type: "text", text: "Hello there." }], "stop"),
		// Turn 2: two tool calls in one round, one with nested calls, then an answer.
		message([call("call-1", "echo", { word: "hi" }), call("call-2", "nest", {})], "toolUse"),
		message("Both tools ran.", "stop"),
		// Turn 3: a tool that throws, then an answer.
		message([call("call-3", "fail", {})], "toolUse"),
		message("The tool failed.", "stop"),
		// Turn 4 and its follow-up, queued while turn 4 runs its tool.
		message([call("call-4", "echo", { word: "busy" })], "toolUse"),
		message("Fourth done.", "stop"),
		message("Follow-up done.", "stop"),
		// The compaction's summary.
		message("Summary: greetings and tools.", "stop"),
		// The fork's turn.
		message("Forked answer.", "stop"),
		// After the reset: a tool that parks.
		message([call("call-5", "park", {})], "toolUse"),
	]);

	// HarnessOptions.setTimer (from v1.6.1; v1.3.0 has none and ignores it). Progress pacing waits for the Harness
	// clock, so a timer moves the virtual clock to its deadline when it fires. Background timers are declined, and
	// timers past a minute (the parked tool's sleep) never fire: the run ends before them.
	const setTimer = (callback, delayMs, options) => {
		if (options?.background) return undefined;
		if (delayMs > 60_000) return () => {};
		const deadline = now + Math.max(0, delayMs);
		const timer = setTimeout(() => {
			if (deadline > now) now = deadline;
			callback();
		}, Math.max(0, delayMs));
		return () => clearTimeout(timer);
	};

	const path = out;
	const storage = await openNodeSqliteStorage(path);
	const harness = await durable.Harness.open(
		storage,
		{
			models,
			registry,
			// Keep almost nothing verbatim, so the compaction has something to summarize.
			settings: { compaction: { keepRecentTokens: 1 } },
			now: () => now,
			setTimer,
			onReport: (report) => {
				const error = report?.error ?? report;
				process.stderr.write(`make-fixture-db: report ${error?.stack ?? error}\n`);
			},
		},
		context,
	);
	const root = await harness.root(context, { agent: { model: { provider: "faux", modelId: "faux-1" } } });

	const submit = async (conversation, draft) => {
		tick();
		const submission = await conversation.submit(draft, context);
		await submission.wait(context);
		return submission;
	};
	await submit(root, { type: "input", content: "Hello", requestId: "request-1" });
	await submit(root, { type: "input", content: "Run echo and nest" });
	await submit(root, { type: "input", content: [{ type: "text", text: "Run fail" }], requestId: "request-3" });

	tick();
	const fourth = await root.submit({ type: "input", content: "Fourth" }, context);
	const followUp = await root.submit({ type: "input", content: "Follow up", whenBusy: "followUp" }, context);
	await fourth.wait(context);
	await followUp.wait(context);

	tick();
	await root.configure({ thinkingLevel: "low", instructions: "Be brief." }, context);
	await submit(root, { type: "write", entry: { kind: "fixture.note", data: { note: "a host entry" } } });

	tick();
	const compaction = await root.compact("Keep the tool names", context);
	await harness.waitForTask(compaction, context);

	// Entries scan newest first by default: fork at the newest.
	const at = (await root.entries({}, 1, undefined, context)).items[0]?.id;
	if (at === undefined) throw new Error("no entry to fork at");
	tick();
	const forked = await root.fork(at, { ownership: { kind: "ownerless" } }, context);
	await submit(forked, { type: "input", content: "In the fork" });

	// A user message with a content block of a type pi-ai does not model, as the agent app writes for attachments.
	// Written just before the reset, so no faux request reads it: the faux usage estimate throws on a block without
	// `data`.
	tick();
	await submit(root, {
		type: "write",
		entry: {
			kind: "fixture.attachment",
			model: [
				{
					role: "user",
					content: [
						{ type: "text", text: "An attachment" },
						{
							type: "file",
							file: "594f5228.csv",
							name: "Visa.csv",
							mimeType: "text/csv",
							size: 83080,
							number: 1,
						},
					],
					timestamp: now,
				},
			],
		},
	});

	tick();
	await root.reset("We talked about tools.", context);

	tick();
	await root.submit({ type: "input", content: "Park", requestId: "request-park" }, context);
	await parkedStarted;
	// Let the tool's return (the sleep) or its progress commit reach storage before the Harness closes.
	for (let index = 0; index < 50; index++) await new Promise((resolve) => setImmediate(resolve));
	await harness.close(context);

	// node:sqlite leaves the WAL beside the file: fold it in so the fixture is one file.
	const db = new DatabaseSync(path);
	db.exec("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE; VACUUM;");
	db.close();
}

main().then(
	() => process.exit(0),
	(error) => {
		process.stderr.write(`make-fixture-db: ${error?.stack ?? error}\n`);
		process.exit(1);
	},
);
