// The TypeScript side of scripts/golden-read.sh: opens a copy of the agent app's database with the pin's storage,
// which migrates it to schema v3, and reads it through the Storage interface into JSON lines.
// crates/pi-durable/examples/golden_read.rs makes the same reads through Rust's storage and writes the same lines:
// change both together.
//
// Usage: node oracle/golden-read.mjs <cache dir> <database> <plan.json> <out.jsonl>
//
// The plan (written by scripts/golden-read.sh from the copy before either side opens it) lists the reads at earlier
// points: `seqs`, 50 commit seqs spread over the database's history; `taskScopes`, each task that owns a document
// with the seqs where its documents were created, last alive and retired; `revisions`, each document with the seqs of
// its stored revisions, bases and deltas, so delta replay is read at every point a revision changes the value.
//
// Lines, in this order:
// - `conversation`: each conversation of the scan, then by ID ("same" when it reads as the scan's item) and its
//   latest head marker;
// - `entry`: each visible entry of each conversation in ascending order, the commit seq of its read by ID within the
//   conversation, and that read ("same" when equal), then an `entries` line with the count;
// - `task`, then `tasksByKind` per kind with the IDs of a scan by kind ("same" when they are the full scan's IDs of
//   that kind, in order);
// - `submission`, with the reads by ID and by request ID;
// - `documents` per scope with documents now (session, each conversation, each task), and a `document` line per
//   item: its materialized value and the read by address;
// - `documents` per scope at each earlier point where its items change: the plan's seqs for the session and each
//   conversation, the task's own points for a task scope;
// - `document` per incarnation those scans saw, at each plan seq while it was alive, where it was created, where it
//   was last alive and where it was retired, when the read changes; a current-only document's first refusal ends
//   it. Then `documentByAddress` where it was created and where it was last alive;
// - `revision` per document of the plan at each of its revision seqs, "same" when the read equals the one before.
//
// Equality is JSON.stringify text, which Rust's side reproduces with pi_js::stringify.
//
// It also prints to stderr what the port would not expect: strings with lone surrogates, which Rust strings cannot
// hold, and record kinds outside pi-durable's built-ins and the agent app's `app.` namespace.

import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { closeSync, openSync, readFileSync, writeSync } from "node:fs";
import { join, resolve } from "node:path";

const PAGE = 100;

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

// Buffered JSON lines.
class Lines {
	constructor(path) {
		this.fd = openSync(path, "w");
		this.buffer = [];
		this.size = 0;
	}
	write(value) {
		const line = `${JSON.stringify(value)}\n`;
		this.buffer.push(line);
		this.size += line.length;
		if (this.size > 1 << 20) this.flush();
	}
	flush() {
		if (this.buffer.length > 0) writeSync(this.fd, this.buffer.join(""));
		this.buffer = [];
		this.size = 0;
	}
	close() {
		this.flush();
		closeSync(this.fd);
	}
}

// "same" when `read` has the JSON text of `expected`, else the read (null when absent).
function same(read, expected) {
	if (read === undefined) return null;
	return JSON.stringify(read) === JSON.stringify(expected) ? "same" : read;
}

// What the port does not expect, counted by where it was found.
const surprises = new Map();
function surprise(what) {
	surprises.set(what, (surprises.get(what) ?? 0) + 1);
}
function hasLoneSurrogate(value) {
	if (typeof value === "string") return !value.isWellFormed();
	if (Array.isArray(value)) return value.some(hasLoneSurrogate);
	if (value !== null && typeof value === "object") {
		return Object.entries(value).some(([key, item]) => !key.isWellFormed() || hasLoneSurrogate(item));
	}
	return false;
}
function checkRecord(type, kind, record) {
	if (kind !== undefined && !kind.startsWith("app.") && !BUILT_IN[type].has(kind)) {
		surprise(`${type} of unknown kind ${kind}`);
	}
	if (hasLoneSurrogate(record)) surprise(`${type} ${kind ?? ""} with a lone surrogate`);
}
const BUILT_IN = {
	entry: new Set(["pi.user", "pi.assistant", "pi.system", "pi.tool-result", "pi.reset", "pi.compaction"]),
	task: new Set(["pi.generation", "pi.tool", "pi.compaction"]),
	document: new Set([
		"pi.agent",
		"pi.inbox",
		"pi.live",
		"pi.provider",
		"pi.usage",
		"pi.tool.nested-call",
		"pi.codemode.run",
		"pi.codemode.journal",
		"pi.codemode.store",
	]),
	conversation: new Set(),
	submission: new Set(),
};

async function main() {
	const [cacheArg, databaseArg, planArg, outArg] = process.argv.slice(2);
	if (!outArg) throw new Error("usage: node oracle/golden-read.mjs <cache dir> <database> <plan.json> <out.jsonl>");
	const cacheDir = resolve(cacheArg);
	installResolver(cacheDir);
	const { BACKGROUND_CONTEXT: context } = await import("@earendil-works/chord/context");
	const { openNodeSqliteStorage } = await import("@earendil-works/pi-durable/storage/sqlite/node");
	const plan = JSON.parse(readFileSync(planArg, "utf8"));
	const out = new Lines(outArg);
	const storage = await openNodeSqliteStorage(resolve(databaseArg));
	try {
		await readAll(storage, context, plan, out);
	} finally {
		await storage.close(context);
		out.close();
	}
	for (const [what, count] of surprises) console.error(`golden-read: surprise: ${count} ${what}`);
}

// Each page of a scan, `PAGE` items at a time.
async function* pages(scan) {
	let cursor;
	do {
		const page = await scan(PAGE, cursor);
		yield page.items;
		cursor = page.next;
	} while (cursor !== undefined);
}

async function scanAll(scan) {
	const items = [];
	for await (const page of pages(scan)) items.push(...page);
	return items;
}

async function readAll(storage, context, plan, out) {
	const conversations = await scanAll((n, c) => storage.scanConversations({}, n, c, context));
	for (const record of conversations) {
		checkRecord("conversation", undefined, record);
		out.write({
			read: "conversation",
			record,
			byId: same(await storage.conversation(record.id, context), record),
			headMarker: (await storage.findLatestHeadMarker(record.id, undefined, context)) ?? null,
		});
	}
	for (const { id } of conversations) {
		let visible = 0;
		for await (const page of pages((n, c) =>
			storage.scanEntries({ conversationId: id, order: "ascending" }, n, c, context),
		)) {
			for (const record of page) {
				visible++;
				checkRecord("entry", record.kind, record);
				const stored = await storage.entry(id, record.id, context);
				out.write({
					read: "entry",
					record,
					commitSeq: stored?.commitSeq ?? null,
					byId: same(stored?.entry, record),
				});
			}
		}
		out.write({ read: "entries", conversationId: id, visible });
	}

	const tasks = [];
	const idsByKind = new Map();
	for await (const page of pages((n, c) => storage.scanTasks({}, n, c, context))) {
		for (const record of page) {
			checkRecord("task", record.kind, record);
			tasks.push(record.id);
			if (!idsByKind.has(record.kind)) idsByKind.set(record.kind, []);
			idsByKind.get(record.kind).push(record.id);
			out.write({ read: "task", record, byId: same(await storage.task(record.id, context), record) });
		}
	}
	for (const [kind, expected] of idsByKind) {
		const ids = [];
		for await (const page of pages((n, c) => storage.scanTasks({ kind }, n, c, context))) {
			for (const record of page) ids.push(record.id);
		}
		out.write({ read: "tasksByKind", kind, count: ids.length, ids: same(ids, expected) });
	}

	for await (const page of pages((n, c) => storage.scanSubmissions({}, n, c, context))) {
		for (const record of page) {
			checkRecord("submission", undefined, record);
			const line = {
				read: "submission",
				record,
				byId: same(await storage.submission(record.id, context), record),
			};
			if (record.requestId !== undefined) {
				const found = await storage.submissionByRequest(record.conversationId, record.requestId, context);
				line.byRequest = same(found, record);
			}
			out.write(line);
		}
	}

	const addressOf = (record) => ({
		kind: record.kind,
		scope: record.scope,
		...(record.key === undefined ? {} : { key: record.key }),
	});
	const conversationScopes = [
		{ kind: "session" },
		...conversations.map(({ id }) => ({ kind: "conversation", conversationId: id })),
	];
	for (const scope of [...conversationScopes, ...tasks.map((taskId) => ({ kind: "task", taskId }))]) {
		const items = await scanAll((n, c) => storage.scanDocuments({ scope, at: "current" }, n, c, context));
		if (items.length === 0) continue;
		out.write({ read: "documents", scope, at: "current", items });
		for (const record of items) {
			const stored = (await storage.document(record.id, "current", context)) ?? null;
			if (stored !== null) checkRecord("document", record.kind, stored);
			out.write({
				read: "document",
				id: record.id,
				at: "current",
				stored,
				byAddress: same(await storage.findDocument(addressOf(record), "current", context), record),
			});
		}
	}

	const incarnations = [];
	const seen = new Set();
	const scopePoints = [
		...conversationScopes.map((scope) => [scope, plan.seqs]),
		...plan.taskScopes.map(([taskId, points]) => [{ kind: "task", taskId }, points]),
	];
	for (const [scope, points] of scopePoints) {
		let previous = "[]";
		for (const at of points) {
			const items = await scanAll((n, c) => storage.scanDocuments({ scope, at }, n, c, context));
			const text = JSON.stringify(items);
			if (text === previous) continue;
			previous = text;
			out.write({ read: "documents", scope, at, items });
			for (const record of items) {
				if (seen.has(record.id)) continue;
				seen.add(record.id);
				incarnations.push(record);
			}
		}
	}
	for (const record of incarnations) {
		const end = record.retiredAt ?? plan.nextSeq;
		const ats = new Set([record.createdAt, end - 1]);
		for (const at of plan.seqs) if (at >= record.createdAt && at < end) ats.add(at);
		if (record.retiredAt !== undefined) ats.add(record.retiredAt);
		let previous = "null";
		for (const at of [...ats].sort((a, b) => a - b)) {
			let stored;
			try {
				stored = (await storage.document(record.id, at, context)) ?? null;
			} catch (error) {
				// A current-only document refuses every historical read.
				out.write({ read: "document", id: record.id, at, error: { name: error.name, message: error.message } });
				break;
			}
			const text = JSON.stringify(stored);
			if (text === previous && at !== record.retiredAt) continue;
			previous = text;
			out.write({ read: "document", id: record.id, at, stored });
		}
		for (const at of [record.createdAt, end - 1]) {
			const found = (await storage.findDocument(addressOf(record), at, context)) ?? null;
			out.write({ read: "documentByAddress", id: record.id, at, found });
		}
	}

	for (const [id, seqs] of plan.revisions) {
		let previous;
		for (const at of seqs) {
			let stored;
			try {
				stored = (await storage.document(id, at, context)) ?? null;
			} catch (error) {
				out.write({ read: "revision", id, at, error: { name: error.name, message: error.message } });
				break;
			}
			const text = JSON.stringify(stored);
			out.write({ read: "revision", id, at, stored: text === previous ? "same" : stored });
			previous = text;
		}
	}
}

await main();
