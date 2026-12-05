// Runs one scenario (fixtures/scenarios/<name>.json) on upstream TypeScript at the pin, on a fresh SQLite file, and
// writes what the Rust scenario checks compare against (crates/pi-durable/tests/scenarios):
//
// - requests.jsonl: one line per faux provider request, {"index", "incarnation", "responded", "released"?, "model",
//   "context", "options", "events"}: the number of `respond` steps its incarnation had run when the request was made
//   (the faux core takes the request's response from its queue then), the gates opened by then in the order they
//   opened (left out while none is; a gated response is built when its gate opens, which orders its usage estimate
//   among the other requests'), the request's model ID, its transcript context and options as JSON, and every event
//   the faux provider streamed for it.
// - commits.jsonl: one line per batch Storage.commit() stored, in order, {"call", "seq", "writes"}: the index of the
//   commit() call that carried it (group commit), the seq the storage gave it, and its StorageWrite list.
// - dump.json: the normalized database dump after the run (normalizeDump below).
// - mcp.jsonl, for a scenario with `mcp` servers: one line per JSON-RPC message an MCP server received, in order,
//   {"server", "message"}.
// - events.jsonl: what the Session published, in order: {"type": "commit", "seq", "changes"} per CommitPublication,
//   {"type": "live", "value"} per call of an observer of the root conversation's pi.live document, {"type": "report",
//   "kind", "message"} per onReport, {"type": "crash", "afterCommit"} and {"type": "reopen"} around a crash.
// - With crash.stop, the run ends at the crash: durable.sqlite, the SQLite file as the crash left it, and
//   stopped.json, {"now", "step", "released"}: the clock at the crash, where a process that reopens the file starts
//   its own, the index of the step that ran when the crash happened (null before the first step), and the gates
//   opened by then, in the order they opened.
//
// Usage: node oracle/run-scenario.mjs <cache dir> <scenario.json> <out dir>
//
// Determinism. The runner fixes everything a run could vary by:
// - The clock: Date.now(), performance.now() and the Harness's `now` read one virtual clock that starts at
//   scenario.clock.start (default 1767225600000, 2026-01-01T00:00:00Z) and moves only when a timer fires.
// - Timers: every Harness timer goes through a fake `setTimer`. Whenever the run waits for something and nothing else
//   can happen (no work for SCENARIO_IDLE_TURNS event loop turns), the earliest timer fires and the clock jumps to its
//   deadline. Timers with the same deadline fire in the order they were armed.
// - Randomness: Math.random() and crypto.getRandomValues() draw from mulberry32(scenario.seed, default 1), the
//   generator below. The faux provider uses it only for chunk sizes, and scenarios fix the chunk size
//   (faux.tokenSize, default {min: 3, max: 3}), so the streamed events do not depend on it.
// - Concurrent tasks: the order of two independent tasks that run at once is not part of upstream's contract, so a
//   scenario that runs two at once orders their work with gates (Gates below): a tool action or a faux response waits
//   for its gate, and a `release` step opens one once nothing else can happen.
//
// The scenario format is documented in fixtures/scenarios/README.md.

import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { copyFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { DatabaseSync } from "node:sqlite";

const SCENARIO_IDLE_TURNS = 20;
// How many times settle() waits 10 ms of real time for work that runs outside the event loop before it gives up.
const SCENARIO_STALL_POLLS = 1000;
const DEFAULT_CLOCK_START = 1767225600000;
// The app's MCP request timeout: `DEFAULT_TIMEOUT_SECONDS` (60) of ~/code/agent server/src/mcp/config.ts, in ms.
const MCP_REQUEST_TIMEOUT_MS = 60_000;

// mulberry32: a 32-bit state, returns floats in [0, 1). The Rust harness stage uses the same generator.
export function mulberry32(seed) {
	let state = seed >>> 0;
	return () => {
		state = (state + 0x6d2b79f5) >>> 0;
		let t = state;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

// JSON copy of a value as JSON.stringify sees it: drops functions and undefined, keeps key order.
function json(value) {
	return value === undefined ? null : JSON.parse(JSON.stringify(value));
}

// Byte order of the UTF-8 JSON text: the order Rust gets by comparing pi_js::stringify output as bytes.
function compareJson(a, b) {
	return Buffer.compare(Buffer.from(JSON.stringify(a)), Buffer.from(JSON.stringify(b)));
}

// Columns that hold JSON text, per table. The dump holds their parsed value as {"$json": value}.
export const JSON_COLUMNS = {
	conversations: ["record"],
	document_revisions: ["content"],
	documents: ["record"],
	entries: ["record"],
	submissions: ["record"],
	tasks: ["record"],
};

// The normalized dump of a SQLite file: every table's columns and rows, rows in byte order of their JSON text, JSON
// columns parsed, blobs as {"$blob": base64}; the schema rows of sqlite_master sorted the same way; user_version.
export function dumpDatabase(path) {
	const db = new DatabaseSync(path, { readOnly: true });
	try {
		const schema = db
			.prepare("SELECT type, name, tbl_name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")
			.all()
			.map((row) => ({ type: row.type, name: row.name, tbl_name: row.tbl_name, sql: row.sql }));
		const tables = {};
		const names = schema.filter((row) => row.type === "table").map((row) => row.name);
		for (const name of names.sort()) {
			const columns = db.prepare(`PRAGMA table_info("${name}")`).all().map((column) => column.name);
			const jsonColumns = new Set(JSON_COLUMNS[name] ?? []);
			const rows = db
				.prepare(`SELECT * FROM "${name}"`)
				.all()
				.map((row) => {
					const out = {};
					for (const column of columns) {
						let value = row[column];
						if (value instanceof Uint8Array) value = { $blob: Buffer.from(value).toString("base64") };
						else if (typeof value === "bigint") value = Number(value);
						else if (typeof value === "string" && jsonColumns.has(column)) value = { $json: JSON.parse(value) };
						out[column] = value;
					}
					return out;
				});
			tables[name] = { columns, rows };
		}
		const userVersion = db.prepare("PRAGMA user_version").get().user_version;
		return normalizeDump({ userVersion, schema, tables });
	} finally {
		db.close();
	}
}

// Sorts what has no order of its own: schema rows and table rows, by their JSON text's bytes. Idempotent; the Rust
// fixture check applies the same function to dump.json and expects it unchanged.
export function normalizeDump(dump) {
	const tables = {};
	for (const name of Object.keys(dump.tables).sort()) {
		const table = dump.tables[name];
		tables[name] = { columns: table.columns, rows: [...table.rows].sort(compareJson) };
	}
	return { userVersion: dump.userVersion, schema: [...dump.schema].sort(compareJson), tables };
}

function isBareSpecifier(specifier) {
	return !/^(\.{0,2}\/|[a-zA-Z][a-zA-Z0-9+.-]*:)/.test(specifier);
}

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

// The virtual clock and the fake timers behind HarnessOptions.setTimer.
class FakeTime {
	constructor(start) {
		this.start = start;
		this.now = start;
		this.timers = [];
		this.armed = 0;
	}
	setTimer = (callback, delayMs) => {
		const timer = { at: this.now + Math.max(0, delayMs), order: this.armed++, callback, cancelled: false };
		this.timers.push(timer);
		return () => {
			timer.cancelled = true;
		};
	};
	// The timer that fires next, or undefined when none is armed.
	next() {
		this.timers = this.timers.filter((timer) => !timer.cancelled);
		this.timers.sort((a, b) => a.at - b.at || a.order - b.order);
		return this.timers[0];
	}
	// Fires the earliest timer and moves the clock to it; false when none is armed.
	fireNext() {
		if (this.next() === undefined) return false;
		const timer = this.timers.shift();
		if (timer.at > this.now) this.now = timer.at;
		timer.callback();
		return true;
	}
	clear() {
		this.timers = [];
	}
}

const turn = () => new Promise((resolve) => setImmediate(resolve));

async function main() {
	const [cacheArg, scenarioArg, outArg] = process.argv.slice(2);
	if (!cacheArg || !scenarioArg || !outArg) {
		throw new Error("usage: node oracle/run-scenario.mjs <cache dir> <scenario.json> <out dir>");
	}
	const cacheDir = resolve(cacheArg);
	if (!existsSync(join(cacheDir, ".built"))) {
		throw new Error(`upstream build missing at ${cacheDir}: run scripts/oracle-build.sh`);
	}
	installResolver(cacheDir);
	const scenario = JSON.parse(readFileSync(scenarioArg, "utf8"));
	const out = resolve(outArg);

	// Fix the clock and the random generator before upstream code loads.
	const time = new FakeTime(scenario.clock?.start ?? DEFAULT_CLOCK_START);
	const random = mulberry32(scenario.seed ?? 1);
	Date.now = () => time.now;
	Object.defineProperty(performance, "now", { value: () => time.now - time.start, configurable: true });
	Math.random = random;
	Object.defineProperty(globalThis.crypto, "getRandomValues", {
		value: (array) => {
			const bytes = new Uint8Array(array.buffer, array.byteOffset, array.byteLength);
			for (let index = 0; index < bytes.length; index++) bytes[index] = Math.floor(random() * 256);
			return array;
		},
		configurable: true,
	});

	const { BACKGROUND_CONTEXT: context, awaitWithContext } = await import("@earendil-works/chord/context");
	const { createModels, createProvider } = await import("@earendil-works/pi-ai/models");
	const faux = await import("@earendil-works/pi-ai/providers/faux");
	const durable = await import("@earendil-works/pi-durable");
	const { openNodeSqliteStorage } = await import("@earendil-works/pi-durable/storage/sqlite/node");
	const codemode = scenario.codemode ? await import("@earendil-works/pi-durable/codemode") : undefined;
	const codemodeRuntime = scenario.codemode ? await import("@earendil-works/pi-codemode") : undefined;
	const toolSearch = scenario.toolSearch ? await import("@earendil-works/pi-durable/tool-search") : undefined;
	const mcp = scenario.mcp === undefined ? undefined : await import("@earendil-works/pi-mcp");
	const mcpTesting = scenario.mcp === undefined ? undefined : await import("@earendil-works/pi-mcp/testing");

	const requests = [];
	const commits = [];
	const events = [];
	const mcpMessages = [];
	let incarnation = 0;
	let commitCalls = 0;
	// The index of the first incarnation's step that runs now, and the one that ran when the crash happened.
	let currentStep = null;
	let crashStep = null;
	// The gates opened when the crash happened.
	let crashReleased = [];

	// Crash: once `afterCommit` batches are stored, every Storage call of that incarnation throws.
	const crashAt = scenario.crash?.afterCommit;
	let crashed = false;
	let crashResolve;
	const crash = new Promise((resolve) => {
		crashResolve = resolve;
	});
	const crashError = () => new Error("scenario crash");

	function recordingStorage(inner, own) {
		return new Proxy(inner, {
			get(target, property) {
				if (property === "commit") {
					return async (batches, receive, callContext) => {
						if (own.dead) throw crashError();
						const call = commitCalls++;
						let allowed = batches;
						const limit = own.crashes ? crashAt - commits.length : Number.POSITIVE_INFINITY;
						if (batches.length > limit) allowed = batches.slice(0, Math.max(0, limit));
						const writes = allowed.map((batch) => json(batch));
						let result = { kind: "stored", stored: 0 };
						if (allowed.length > 0) {
							result = await target.commit(
								allowed,
								(index, seq) => {
									commits.push({ call, seq, writes: writes[index] });
									receive(index, seq);
								},
								callContext,
							);
						}
						if (own.crashes && commits.length >= crashAt) {
							own.dead = true;
							crashed = true;
							crashStep = currentStep;
							crashReleased = [...gates.released];
							events.push({ type: "crash", afterCommit: crashAt });
							crashResolve();
							throw crashError();
						}
						return result;
					};
				}
				const value = target[property];
				if (typeof value !== "function") return value;
				if (property === "close") return value.bind(target);
				return (...args) => {
					if (own.dead) throw crashError();
					return value.apply(target, args);
				};
			},
		});
	}

	// With `summaryResponses`, a second faux core answers a compaction's summary requests from them, and the first
	// core every other request.
	function fauxSetup(responses, summaryResponses) {
		const createCore = () =>
			faux.createFauxCore({
				api: "faux",
				tokenSize: scenario.faux?.tokenSize ?? { min: 3, max: 3 },
				...(scenario.faux?.models === undefined ? {} : { models: scenario.faux.models }),
			});
		const core = createCore();
		const summaryCore = summaryResponses === undefined ? undefined : createCore();
		const own = incarnation;
		// The `respond` steps run on this core so far.
		let responded = 0;
		// `pick` returns the stream function of a core.
		const wrap = (pick) => (model, transcript, options) => {
			const request = {
				index: requests.length,
				incarnation: own,
				responded,
				...(gates.released.length === 0 ? {} : { released: [...gates.released] }),
				model: model.id,
				context: json(transcript),
				options: requestOptions(options),
				events: [],
			};
			requests.push(request);
			const result = pick(summaryCore !== undefined && isSummaryRequest(transcript) ? summaryCore : core)(
				model,
				transcript,
				options,
			);
			const push = result.push.bind(result);
			result.push = (event) => {
				request.events.push(json(event));
				push(event);
			};
			return result;
		};
		const provider = createProvider({
			id: core.provider,
			auth: { apiKey: { name: "Faux", resolve: async () => ({ auth: {} }) } },
			models: core.models,
			api: {
				stream: wrap((core) => core.stream),
				streamSimple: wrap((core) => core.streamSimple),
				fetchDeferred: core.fetchDeferred,
				cancelDeferred: core.cancelDeferred,
			},
		});
		const models = createModels();
		models.setProvider(provider);
		core.setResponses(responses.map((response) => fauxResponse(faux, response, gates)));
		summaryCore?.setResponses(summaryResponses.map((response) => fauxResponse(faux, response, gates)));
		const respond = (more) => {
			core.appendResponses(more.map((response) => fauxResponse(faux, response, gates)));
			responded++;
		};
		return { core, models, respond };
	}

	const gates = new Gates(scenario.released ?? [], awaitWithContext);

	const signals = new Map();
	for (const definition of scenario.signals ?? []) {
		signals.set(definition.name, durable.defineSignal(definition));
	}

	const extensions = (scenario.extensions ?? []).map((extension) => buildExtension(durable, extension, signals, gates));
	let codemodeExtension;
	if (scenario.codemode) {
		// The VM runs on this thread (InlineCodemodeSandbox), not in a worker, so a script's run is ordinary event loop
		// work and its clock is the virtual one. `models: false` unless the scenario sets it.
		const options = scenario.codemode === true ? {} : scenario.codemode;
		const wasm = await codemodeRuntime.loadQuickJSWasm();
		codemodeExtension = codemode.createCodemodeExtension({
			models: false,
			...options,
			sandbox: new codemodeRuntime.InlineCodemodeSandbox({ memoryLimitBytes: 64 * 1024 * 1024, wasm }),
		});
	}
	const toolSearchExtension = scenario.toolSearch ? toolSearch.createToolSearchExtension() : undefined;
	// The MCP clients of the current incarnation.
	let mcpClients = [];

	// The registry of an incarnation: the scenario's extensions, then the MCP servers, each on an in-memory transport,
	// connected and listed before the Harness opens, as the app's McpServers installs each server's extension once it
	// is connected, then code mode and tool search. Every incarnation is a new process, so it connects anew and the
	// server sees a new `initialize`.
	async function createIncarnationRegistry() {
		const registry = durable.createRegistry();
		for (const extension of extensions) registry.install(extension);
		mcpClients = [];
		for (const server of scenario.mcp ?? []) {
			const client = await connectMcpServer(mcp, mcpTesting, server, mcpMessages, gates);
			mcpClients.push(client);
			registry.install(mcpServerExtension(durable, mcp, server, client, await mcpServerTools(client)));
		}
		if (codemodeExtension !== undefined) registry.install(codemodeExtension);
		if (toolSearchExtension !== undefined) registry.install(toolSearchExtension);
		return registry;
	}

	const dir = join(tmpdir(), `pi-scenario-${process.pid}`);
	rmSync(dir, { recursive: true, force: true });
	mkdirSync(dir, { recursive: true });
	const path = join(dir, "durable.sqlite");
	// Start from a copy of another run's file, such as one a stopped crash left (crash.stop), as a new process would.
	if (scenario.database !== undefined) copyDatabase(resolve(dirname(scenarioArg), scenario.database), path);

	// The Harness of the current incarnation, also while open() is still creating the root.
	let opened;

	async function open(responses, summaryResponses, crashes) {
		const own = { dead: false, crashes };
		const registry = await createIncarnationRegistry();
		const storage = recordingStorage(await openNodeSqliteStorage(path), own);
		const { models, respond } = fauxSetup(responses, summaryResponses);
		const harness = await durable.Harness.open(
			storage,
			{
				models,
				registry,
				settings: scenario.settings ?? {},
				now: () => time.now,
				setTimer: time.setTimer,
				onReport: ({ error, ...info }) => {
					if (own.dead) return;
					events.push({ type: "report", kind: info.kind, message: error instanceof Error ? error.message : String(error) });
				},
			},
			context,
		);
		opened = harness;
		harness.observeCommits({
			advance(publication) {
				if (own.dead) return;
				events.push({ type: "commit", seq: publication.seq, changes: json(publication.changes) });
			},
			end() {},
		});
		const root = await harness.root(context, {
			agent: scenario.agent ?? { model: { provider: "faux", modelId: "faux-1" } },
		});
		await harness.observeDoc(
			durable.LiveDoc,
			root.id,
			{
				advance(call) {
					if (own.dead || call.kind !== "value") return;
					events.push({ type: "live", value: json(call.value) });
				},
				end() {},
			},
			context,
		);
		return { harness, root, own, respond };
	}

	// Waits for `promise`, firing timers whenever nothing else can happen. Rejects when nothing can happen and no timer
	// is armed, or once the scenario crashed.
	async function settle(promise) {
		let done = false;
		let value;
		let error;
		let failed = false;
		let stalls = 0;
		promise.then(
			(result) => {
				done = true;
				value = result;
			},
			(reason) => {
				done = true;
				failed = true;
				error = reason;
			},
		);
		for (;;) {
			for (let index = 0; index < SCENARIO_IDLE_TURNS && !done && !crashed; index++) await turn();
			if (done) {
				if (failed) throw error;
				return value;
			}
			if (crashed) throw crashError();
			if (time.fireNext()) continue;
			// Nothing is armed: work outside the event loop's own queues, such as file I/O, may still end in real time.
			if (++stalls > SCENARIO_STALL_POLLS) throw new Error("scenario stalled: nothing can happen and no timer is armed");
			await new Promise((resolve) => setTimeout(resolve, 10));
		}
	}

	async function runSteps(state, steps) {
		const named = new Map();
		for (const [index, step] of steps.entries()) {
			if (incarnation === 0) currentStep = index;
			await runStep(state, step, named);
		}
	}


	async function runStep(state, step, named) {
		const { harness, root } = state;
		const conversation = async () =>
			step.conversation === undefined ? root : await settle(harness.conversation(step.conversation, context));
		if (step.submit !== undefined) {
			const target = await conversation();
			const submission = await settle(target.submit(step.submit, context));
			if (step.as !== undefined) named.set(step.as, submission);
			if (step.wait !== false) await settle(submission.wait(context));
		} else if (step.wait !== undefined) {
			await settle(named.get(step.wait).wait(context));
		} else if (step.idle !== undefined) {
			await settle(harness.waitForIdle(context));
		} else if (step.advance !== undefined) {
			const until = time.now + step.advance;
			for (;;) {
				for (let index = 0; index < SCENARIO_IDLE_TURNS; index++) await turn();
				const next = time.next();
				if (next === undefined || next.at > until) break;
				time.fireNext();
			}
			time.now = until;
		} else if (step.signal !== undefined) {
			const { callId, name, key, value } = step.signal;
			// A tool that a new process recovers may start only after a timer, such as a retry's backoff before the
			// model request that calls it, so without a live tool task the run goes on and timers fire until there is
			// one or none is armed.
			let taskId = await settle(findToolTask(harness, callId, context));
			while (taskId === undefined) {
				for (let index = 0; index < SCENARIO_IDLE_TURNS && !crashed; index++) await turn();
				if (crashed) throw crashError();
				taskId = await settle(findToolTask(harness, callId, context));
				if (taskId === undefined && !time.fireNext()) throw new Error(`no live tool task for call ${callId}`);
			}
			const result = await settle(harness.signal(taskId, signals.get(name), key, value, context));
			events.push({ type: "signal", callId, result });
		} else if (step.compact !== undefined) {
			const target = await conversation();
			const id = await settle(target.compact(step.compact.instructions, context));
			await settle(harness.waitForTask(id, context));
		} else if (step.reset !== undefined) {
			const target = await conversation();
			await settle(target.reset(step.reset.handoff, context));
		} else if (step.configure !== undefined) {
			const target = await conversation();
			await settle(target.configure(step.configure, context));
		} else if (step.abort !== undefined) {
			const target = await conversation();
			await settle(target.abort(context, step.abort === true ? undefined : step.abort));
		} else if (step.fork !== undefined) {
			const target = await conversation();
			const options = {
				ownership: step.fork.ownership ?? { kind: "ownerless" },
				...(step.fork.agent === undefined ? {} : { agent: step.fork.agent }),
			};
			const forked = await settle(target.fork(step.fork.at, options, context));
			if (step.fork.submit !== undefined) {
				const submission = await settle(forked.submit(step.fork.submit, context));
				await settle(submission.wait(context));
			}
		} else if (step.respond !== undefined) {
			state.respond(step.respond);
		} else if (step.resume !== undefined) {
			harness.resume();
		} else if (step.release !== undefined) {
			// Only the work the gate holds back can go on once it opens: everything else runs first. Work that a new
			// process recovers may reach the gate only after a timer, so timers fire until something waits at the gate
			// or none is armed.
			const gate = gates.gate(step.release);
			for (;;) {
				for (let index = 0; index < SCENARIO_IDLE_TURNS && !crashed; index++) await turn();
				if (crashed) throw crashError();
				if (gate.released || gate.waiting > 0 || !time.fireNext()) break;
			}
			gates.release(step.release);
		} else {
			throw new Error(`unknown step ${JSON.stringify(step)}`);
		}
	}

	let state;
	try {
		state = await open(scenario.responses ?? [], scenario.summaryResponses, crashAt !== undefined);
		await runSteps(state, scenario.steps ?? []);
		await settle(state.harness.waitForIdle(context));
	} catch (error) {
		if (!crashed) throw error;
	}
	// With crash.stop the run ends at the crash and leaves its file for another process to reopen.
	const stop = crashAt !== undefined && scenario.crash.stop === true;
	if (crashAt !== undefined) {
		if (!crashed) throw new Error(`scenario ${scenarioArg}: the run made only ${commits.length} commits, fewer than crash.afterCommit`);
		// The crashed process is gone: drop its timers and wait for its Session to finish failing.
		await opened?.close(context).catch(() => {});
		for (let index = 0; index < SCENARIO_IDLE_TURNS; index++) await turn();
		time.clear();
		// Its MCP connections end with it.
		for (const client of mcpClients) await client.close();
		mcpClients = [];
	}
	if (crashAt !== undefined && !stop) {
		crashed = false;
		incarnation++;
		events.push({ type: "reopen" });
		state = await open(scenario.crash.responses ?? [], undefined, false);
		await runSteps(state, scenario.crash.steps ?? []);
		await settle(state.harness.waitForIdle(context));
	}
	if (!stop) await settle(state.harness.close(context));
	for (const client of mcpClients) await client.close();

	mkdirSync(out, { recursive: true });
	const lines = (items) => items.map((item) => `${JSON.stringify(item)}\n`).join("");
	writeFileSync(join(out, "requests.jsonl"), lines(requests));
	writeFileSync(join(out, "commits.jsonl"), lines(commits));
	writeFileSync(join(out, "events.jsonl"), lines(events));
	if (scenario.mcp !== undefined) writeFileSync(join(out, "mcp.jsonl"), lines(mcpMessages));
	writeFileSync(join(out, "dump.json"), `${JSON.stringify(dumpDatabase(path), null, 1)}\n`);
	if (stop) {
		copyDatabase(path, join(out, "durable.sqlite"));
		writeFileSync(
			join(out, "stopped.json"),
			`${JSON.stringify({ now: time.now, step: crashStep, released: crashReleased })}\n`,
		);
	}
	rmSync(dir, { recursive: true, force: true });
}

// Copies a SQLite file with its write-ahead log, if it has one; no connection writes to it meanwhile.
function copyDatabase(from, to) {
	copyFileSync(from, to);
	if (existsSync(`${from}-wal`)) copyFileSync(`${from}-wal`, `${to}-wal`);
}

// Request options as JSON: callbacks, the abort signal and options set to undefined left out, as JSON.stringify
// leaves out undefined keys.
function requestOptions(options) {
	const out = {};
	for (const [key, value] of Object.entries(options ?? {})) {
		if (key === "signal" || value === undefined || typeof value === "function") continue;
		out[key] = json(value);
	}
	return out;
}

// Named gates: closed until a `release` step opens them, or open from the start when the scenario's `released` names
// them. A tool's `gate` action and a faux response's `gate` wait for one; the wait ends early when the call is
// aborted, as when the Harness closes.
class Gates {
	constructor(released, awaitWithContext) {
		this.gates = new Map();
		this.released = [];
		this.awaitWithContext = awaitWithContext;
		for (const name of released) this.release(name);
	}
	gate(name) {
		let gate = this.gates.get(name);
		if (gate === undefined) {
			let open;
			const promise = new Promise((resolve) => {
				open = resolve;
			});
			gate = { open, promise, released: false, waiting: 0 };
			this.gates.set(name, gate);
		}
		return gate;
	}
	release(name) {
		const gate = this.gate(name);
		if (gate.released) return;
		gate.released = true;
		this.released.push(name);
		gate.open();
	}
	// Counts the waiters of a gate while they wait.
	waiting(gate, promise) {
		gate.waiting++;
		return promise.finally(() => {
			gate.waiting--;
		});
	}
	wait(name, callContext) {
		const gate = this.gate(name);
		return this.waiting(gate, this.awaitWithContext(gate.promise, callContext));
	}
	waitSignal(name, signal) {
		const gate = this.gate(name);
		const { promise } = gate;
		if (signal === undefined) return this.waiting(gate, promise);
		signal.throwIfAborted();
		return this.waiting(gate, new Promise((resolve, reject) => {
			const onAbort = () => reject(signal.reason);
			signal.addEventListener("abort", onAbort, { once: true });
			promise.then(() => {
				signal.removeEventListener("abort", onAbort);
				resolve();
			});
		}));
	}
}

// A faux response from the scenario: a string (one text block) or {"content", "stopReason", "errorMessage", "gate"},
// where content is a string or a list of {"type": "text" | "thinking" | "toolCall", ...} blocks. With `gate`, the
// response waits for that gate before its message is built and streamed.
function fauxResponse(faux, response, gates) {
	if (typeof response === "string") return () => faux.fauxAssistantMessage(response);
	const content = typeof response.content === "string" ? response.content : response.content.map((block) => ({ ...block }));
	const stopReason =
		response.stopReason ??
		(Array.isArray(content) && content.some((block) => block.type === "toolCall") ? "toolUse" : "stop");
	// A step built at request time, so its timestamp is the clock at the request.
	const build = () =>
		faux.fauxAssistantMessage(content, {
			stopReason,
			...(response.errorMessage === undefined ? {} : { errorMessage: response.errorMessage }),
			...(response.responseId === undefined ? {} : { responseId: response.responseId }),
		});
	if (response.gate === undefined) return build;
	return async (_context, options) => {
		await gates.waitSignal(response.gate, options?.signal);
		return build();
	};
}

// Whether a request is a compaction's summary request: its system prompt is SUMMARIZATION_SYSTEM_PROMPT of
// compaction.ts (a summary from a transcript), or its last message is a user message starting with
// CONTINUATION_PROMPT (a summary that continues the conversation, patches/ts/02-compaction-continuation.patch).
function isSummaryRequest(transcript) {
	const messages = transcript.messages ?? [];
	const last = messages.at(-1);
	return (
		messages.some((message) => message.role === "system" && startsWith(message.content, SUMMARY_PROMPT)) ||
		(last?.role === "user" && startsWith(last.content, CONTINUATION_PROMPT))
	);
}

// Whether message content, a string or blocks, starts with `prompt` in one of its texts.
function startsWith(content, prompt) {
	return typeof content === "string"
		? content.startsWith(prompt)
		: Array.isArray(content) &&
				content.some((block) => typeof block.text === "string" && block.text.startsWith(prompt));
}

const SUMMARY_PROMPT = "You are a context summarization assistant.";
const CONTINUATION_PROMPT = "This message is not from the user";

// The live pi.tool task of a model call or a nested call with this call ID, or undefined.
async function findToolTask(harness, callId, context) {
	const inspection = await harness.inspect(context);
	for (const { record } of inspection.tasks) {
		const input = record.input;
		if (record.kind !== "pi.tool" || input === null || typeof input !== "object") continue;
		if (input.callId === callId || input.call?.id === callId) return record.id;
	}
	return undefined;
}

function buildExtension(durable, spec, signals, gates) {
	return durable.defineExtension({
		name: spec.name,
		...(spec.sections === undefined
			? {}
			: {
					sections: spec.sections.map((section) =>
						durable.section(section.name, () => section.text, section.tag === undefined ? {} : { tag: section.tag }),
					),
				}),
		...(spec.tools === undefined ? {} : { tools: spec.tools.map((tool) => buildTool(durable, tool, signals, gates)) }),
	});
}

// A tool from the scenario. `run` is a list of actions done in order; a park (sleep, waitSignal) records the next
// action's index as its checkpoint, and the rerun after the wake goes on from there. Without a `return` action the
// result is one text block, `<name> <arguments JSON>`, followed by a line per nested result and signal value.
function buildTool(durable, spec, signals, gates) {
	const {
		run = [],
		name,
		description = `The ${name} tool`,
		parameters = { type: "object", properties: {}, additionalProperties: true },
		...rest
	} = spec;
	return durable.defineTool({
		...rest,
		name,
		description,
		parameters,
		async execute(args, api, callContext) {
			const lines = [`${name} ${JSON.stringify(args)}`];
			const start = api.checkpoint?.next ?? 0;
			if (api.checkpoint?.lines !== undefined) lines.splice(0, lines.length, ...api.checkpoint.lines);
			for (let index = start; index < run.length; index++) {
				const action = run[index];
				if (action.output !== undefined) {
					api.output(action.output);
				} else if (action.details !== undefined) {
					await api.details(action.details, callContext);
				} else if (action.diagnostic !== undefined) {
					api.diagnostic(action.diagnostic);
				} else if (action.call !== undefined) {
					const calls = Array.isArray(action.call) ? action.call : [action.call];
					const results = await Promise.all(
						calls.map((call) =>
							api.executeTool(call.name, call.args ?? {}, callContext, call.key === undefined ? undefined : { key: call.key }),
						),
					);
					for (const result of results) lines.push(`nested ${JSON.stringify(result.structuredOutput ?? null)} ${result.isError}`);
				} else if (action.sleep !== undefined) {
					return { kind: "sleep", until: api.now() + action.sleep, checkpoint: { next: index + 1, lines } };
				} else if (action.waitSignal !== undefined) {
					const token = signals.get(action.waitSignal.name);
					const state = await api.readSignal(token, action.waitSignal.key, callContext);
					if (state === undefined) {
						return {
							kind: "sleep",
							signals: [token.key(action.waitSignal.key)],
							...(action.waitSignal.timeoutMs === undefined ? {} : { until: api.now() + action.waitSignal.timeoutMs }),
							checkpoint: { next: index, lines },
						};
					}
					lines.push(`signal ${JSON.stringify(state)}`);
				} else if (action.gate !== undefined) {
					await gates.wait(action.gate, callContext);
				} else if (action.throw !== undefined) {
					throw new Error(action.throw);
				} else if (action.return !== undefined) {
					return action.return;
				} else {
					throw new Error(`unknown tool action ${JSON.stringify(action)}`);
				}
			}
			return { output: [{ type: "text", text: lines.join("\n") }] };
		},
	});
}

// MCP servers. A scenario's server answers on an in-memory transport (pi-mcp's testing export), as the in-memory test
// server of upstream's client tests does: `initialize` with its `instructions` and the tools capability, `tools/list`
// with its tools, `tools/call` with the tool's `result`, its `error` as a JSON-RPC error, or else one text block
// `<tool name> <arguments JSON>`. A tool with a `gate` answers a call only once that gate is open. Every message the
// server receives goes to mcp.jsonl.
async function connectMcpServer(mcp, mcpTesting, spec, messages, gates) {
	const pair = mcpTesting.createInMemoryTransportPair();
	const tools = spec.tools ?? [];
	const answer = (request) => {
		switch (request.method) {
			case "initialize":
				return {
					protocolVersion: mcp.LATEST_PROTOCOL_VERSION,
					capabilities: { tools: {} },
					serverInfo: { name: spec.name, version: "1.0.0" },
					...(spec.instructions === undefined ? {} : { instructions: spec.instructions }),
				};
			case "tools/list":
				return { tools: tools.map(({ result: _result, error: _error, gate: _gate, ...tool }) => tool) };
			case "tools/call": {
				const { name, arguments: args } = request.params;
				const tool = tools.find((candidate) => candidate.name === name);
				if (tool === undefined) throw new mcp.McpError(-32602, `Unknown tool: ${name}`);
				if (tool.error !== undefined) throw new mcp.McpError(tool.error.code, tool.error.message, tool.error.data);
				return tool.result ?? { content: [{ type: "text", text: `${name} ${JSON.stringify(args ?? {})}` }] };
			}
			default:
				throw new mcp.McpError(-32601, `Method not found: ${request.method}`);
		}
	};
	pair.server.onMessage((message) => {
		messages.push({ server: spec.name, message: json(message) });
		if (!("id" in message) || !("method" in message)) return;
		queueMicrotask(async () => {
			const gate = message.method === "tools/call" ? tools.find((tool) => tool.name === message.params?.name)?.gate : undefined;
			if (gate !== undefined) await gates.waitSignal(gate);
			let reply;
			try {
				reply = { jsonrpc: "2.0", id: message.id, result: answer(message) };
			} catch (error) {
				const mcpError = error instanceof mcp.McpError ? error : new mcp.McpError(-32603, String(error));
				reply = { jsonrpc: "2.0", id: message.id, error: { code: mcpError.code, message: mcpError.message, data: mcpError.data } };
			}
			// After a crash the connection is closed and the answer is lost.
			await pair.server.send(reply).catch(() => {});
		});
	});
	await pair.server.start();
	// The client options of the app's McpServer (~/code/agent server/src/mcp/server.ts): its request timeout is the
	// server entry's `timeoutMs`, 60 s unless the config sets `timeout` (server/src/mcp/config.ts).
	const client = new mcp.McpClient({ name: "agent-app", version: "1.0.0", requestTimeoutMs: MCP_REQUEST_TIMEOUT_MS });
	await client.connect(pair.client);
	return client;
}

// `#open` of the app's McpServer: the tools, when the server has the tools capability.
async function mcpServerTools(client) {
	return client.serverCapabilities?.tools === undefined ? [] : await client.listTools();
}

// `serverExtension` of the app's McpServers (~/code/agent server/src/mcp/servers.ts), with one `exposure` for the
// whole server ("direct", "codemode" or "deferred"; default "direct"), the server's `description` as its configured
// description, and the server's `call` as the client's `callTool`.
function mcpServerExtension(durable, mcp, spec, client, tools) {
	const namespace = mcp.mcpNamespace(spec.name);
	const exposure = spec.exposure ?? "direct";
	const deferred = exposure === "codemode" || exposure === "deferred";
	const instructions = client.instructions?.trim() || undefined;
	const summary = mcp.mcpServerSummary(spec.description, instructions);
	const taken = new Set();
	const registrations = [];
	for (const tool of tools) {
		const name = mcp.createMcpToolName(spec.name, tool.name, (candidate) => taken.has(candidate));
		taken.add(name);
		const readOnly = tool.annotations?.readOnlyHint === true;
		registrations.push(
			durable.defineTool({
				name,
				description: tool.description ?? tool.title ?? tool.name,
				parameters: mcp.normalizeMcpInputSchema(tool.inputSchema),
				replay: readOnly ? "safe" : "unsafe",
				...(deferred ? { deferred: true } : {}),
				execute: async (args, _api, callContext) => {
					const signal = callContext.abortSignal;
					const result = await client.callTool(tool.name, args, signal === undefined ? {} : { signal });
					return { output: mcp.toLlmContent(result), isError: result.isError === true };
				},
			}),
		);
	}
	return durable.defineExtension({
		name: namespace,
		namespace: {
			name: namespace,
			description: summary || `The MCP server ${spec.name}`,
			...(instructions === undefined ? {} : { instructions }),
		},
		tools: registrations,
	});
}

if (import.meta.main ?? process.argv[1] === import.meta.filename) {
	main().then(
		() => process.exit(0),
		(error) => {
			process.stderr.write(`run-scenario: ${error?.stack ?? error}\n`);
			process.exit(1);
		},
	);
}
