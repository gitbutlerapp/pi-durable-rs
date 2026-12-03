// The TypeScript side of the golden write: runs write programs through the pin's Session and the Harness functions
// that write pi-durable's built-in documents and entries, on a fresh SQLite file per program, and returns the JSON
// text SQLite stored. crates/pi-durable/tests/compat/golden_write.rs runs the same programs through Rust and must
// get the same bytes; change both together.
//
// Used by the compat test through the oracle runner (`run`) and by scripts/golden-read.sh through
// oracle/golden-write.mjs, with programs built from a copy of the app database.
//
// A program is `{ "name", "steps" }`. Each step is one commit that runs its operations in order: a list of
// operations is a `Session.commit()`; `{ "taskId", "operations" }` is a commit of a task's runtime
// (`Session.commitWith()` with the task as its scope), which stamps `byTaskId` on the entries it appends. An
// operation names its conversation by `c`, the index of the conversation in the order the program created them:
// - `{ "conversation": {} }`: `tx.createConversation({ ownership: { kind: "ownerless" } })`.
// - `{ "configure": change, "c" }`: `configure()` (harness/agent.ts), as `Harness.configure()` and
//   `Conversation.configure()` call it. In `change`, `extensions`, `tools` and `modelTools` hold names where
//   `AgentChange` holds extensions and tool registrations: `["a"]`, `{ "add": ["a"], "remove": ["b"] }`.
// - `{ "addTools": [name, ...], "c" }`: `addTools()` (harness/agent.ts), as a tool round's `control.addTools` does.
// - `{ "createAgent": { "owner" }, "c" }`: `createAgent()` (harness/agent.ts) for conversation `c` as if a task of
//   conversation `owner` owned it, as the Harness does when it creates a task-owned conversation.
// - `{ "recordUsage": { "bucket", "key", "usage" }, "c" }`: `recordUsage()` (harness/usage.ts), as a generation, a
//   compaction attempt or a tool result records its usage.
// - `{ "appendEntry": draft, "c" }`: `tx.appendEntry(conversationId, draft)`.
//
// The result is one line per stored row, in table order: `documents` by ID, `document_revisions` by document and
// seq, then `entries` by ID. JSON columns are kept as the text SQLite holds, so a difference in key order or number
// formatting shows.

import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { configure, createSession } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { rmSync } from "node:fs";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";

// The runner and oracle/golden-write.mjs both pass the cache directory as the first argument.
const cache = process.argv[2];
const { addTools, createAgent } = await import(pathToFileURL(join(cache, "packages/durable/dist/harness/agent.js")).href);
const { recordUsage } = await import(pathToFileURL(join(cache, "packages/durable/dist/harness/usage.js")).href);

/** Runs `programs` (JSON text of an array of programs), each on a fresh file at `path`; returns the lines' JSON text. */
export async function run(path, programs) {
	const lines = [];
	for (const program of JSON.parse(programs)) lines.push(...(await runProgram(path, program)));
	return JSON.stringify(lines);
}

export async function runProgram(path, program) {
	for (const suffix of ["", "-wal", "-shm"]) rmSync(path + suffix, { force: true });
	const storage = await openNodeSqliteStorage(path);
	const session = createSession(storage);
	const conversations = [];
	try {
		for (const step of program.steps) {
			const { operations, scope } = Array.isArray(step)
				? { operations: step, scope: undefined }
				: { operations: step.operations, scope: { taskId: step.taskId } };
			await session.commitWith(
				async (tx) => {
					for (const operation of operations) await apply(tx, operation, conversations);
				},
				context,
				scope,
			);
		}
	} finally {
		await session.close(context);
	}
	return rows(path, program.name);
}

async function apply(tx, operation, conversations) {
	const id = () => {
		const found = conversations[operation.c];
		if (found === undefined) throw new Error(`no conversation ${operation.c}`);
		return found.id;
	};
	if (operation.conversation !== undefined) {
		conversations.push(await tx.createConversation({ ownership: { kind: "ownerless" } }));
	} else if (operation.configure !== undefined) {
		await configure(tx, id(), agentChange(operation.configure));
	} else if (operation.addTools !== undefined) {
		await addTools(tx, id(), operation.addTools);
	} else if (operation.createAgent !== undefined) {
		const record = conversations[operation.c];
		const owner = conversations[operation.createAgent.owner];
		await createAgent(tx, { ...record, owner: { conversationId: owner.id, taskId: 1_000_000 } });
	} else if (operation.recordUsage !== undefined) {
		const { bucket, key, usage } = operation.recordUsage;
		await recordUsage(tx, id(), bucket, key, usage);
	} else if (operation.appendEntry !== undefined) {
		await tx.appendEntry(id(), operation.appendEntry);
	} else {
		throw new Error(`unknown operation ${JSON.stringify(operation)}`);
	}
}

/** An `AgentChange` from a change whose extensions and tools are names. */
function agentChange(change) {
	const named = (names) => names.map((name) => ({ name }));
	const list = (value, ...keys) => {
		if (value === undefined || value === null) return value;
		if (Array.isArray(value)) return named(value);
		const out = {};
		for (const key of keys) if (value[key] !== undefined) out[key] = named(value[key]);
		return out;
	};
	const out = { ...change };
	if ("extensions" in change) out.extensions = list(change.extensions, "add", "remove");
	if ("tools" in change) out.tools = list(change.tools, "remove");
	if ("modelTools" in change) out.modelTools = list(change.modelTools, "remove", "add");
	return out;
}

function rows(path, program) {
	const db = new DatabaseSync(path, { readOnly: true });
	try {
		const lines = [];
		for (const row of db.prepare("SELECT id, record FROM documents ORDER BY id").all()) {
			lines.push(JSON.stringify({ program, table: "documents", id: row.id, record: row.record }));
		}
		const revisions = db.prepare(
			"SELECT document_id, seq, kind, version, content FROM document_revisions ORDER BY document_id, seq",
		);
		for (const row of revisions.all()) {
			lines.push(
				JSON.stringify({
					program,
					table: "document_revisions",
					documentId: row.document_id,
					seq: row.seq,
					kind: row.kind,
					version: row.version,
					content: row.content,
				}),
			);
		}
		for (const row of db.prepare("SELECT id, record FROM entries ORDER BY id").all()) {
			lines.push(JSON.stringify({ program, table: "entries", id: row.id, record: row.record }));
		}
		return lines;
	} finally {
		db.close();
	}
}
