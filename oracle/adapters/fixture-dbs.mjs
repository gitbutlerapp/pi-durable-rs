// Oracle adapter for crates/pi-durable/tests/compat/fixture_dbs.rs: TypeScript at the pin migrates a copy of a
// fixture database (fixtures/db/v<N>.sqlite) and reads every record of it through the Storage interface.
//
// readAll's result is what the Rust test builds from its own storage, key for key: change both together.

import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";

/** Opens the database with the pin's storage, which applies the pending schema migrations, and closes it. */
export async function migrate(path) {
	const storage = await openNodeSqliteStorage(path);
	await storage.close(context);
}

// Every item of a scan, a page of `limit` at a time.
async function scanAll(scan, limit) {
	const items = [];
	let cursor;
	do {
		const page = await scan(limit, cursor);
		items.push(...page.items);
		cursor = page.next;
	} while (cursor !== undefined);
	return items;
}

/**
 * Reads every record of the database: each scan in pages of `limit`, then each record by its ID, submissions by
 * request ID, tasks by kind, and documents by address, which read the indexed columns schema v3 rewrote.
 */
export async function readAll(path, limit) {
	const storage = await openNodeSqliteStorage(path);
	try {
		const conversations = await scanAll((n, c) => storage.scanConversations({}, n, c, context), limit);
		const conversationsById = [];
		const entries = [];
		const entriesById = [];
		const headMarkers = [];
		for (const { id } of conversations) {
			conversationsById.push((await storage.conversation(id, context)) ?? null);
			const visible = await scanAll(
				(n, c) => storage.scanEntries({ conversationId: id, order: "ascending" }, n, c, context),
				limit,
			);
			entries.push({ conversationId: id, items: visible });
			for (const entry of visible) {
				entriesById.push((await storage.entry(id, entry.id, context)) ?? null);
			}
			headMarkers.push((await storage.findLatestHeadMarker(id, undefined, context)) ?? null);
		}
		const tasks = await scanAll((n, c) => storage.scanTasks({}, n, c, context), limit);
		const tasksById = [];
		for (const { id } of tasks) tasksById.push((await storage.task(id, context)) ?? null);
		const tasksByKind = [];
		for (const kind of [...new Set(tasks.map((task) => task.kind))]) {
			const items = await scanAll((n, c) => storage.scanTasks({ kind }, n, c, context), limit);
			tasksByKind.push({ kind, ids: items.map((task) => task.id) });
		}
		const submissions = await scanAll((n, c) => storage.scanSubmissions({}, n, c, context), limit);
		const submissionsById = [];
		const submissionsByRequest = [];
		for (const submission of submissions) {
			submissionsById.push((await storage.submission(submission.id, context)) ?? null);
			if (submission.requestId !== undefined) {
				const found = await storage.submissionByRequest(submission.conversationId, submission.requestId, context);
				submissionsByRequest.push(found ?? null);
			}
		}
		const scopes = [
			{ kind: "session" },
			...conversations.map(({ id }) => ({ kind: "conversation", conversationId: id })),
			...tasks.map(({ id }) => ({ kind: "task", taskId: id })),
		];
		const documents = [];
		const documentsById = [];
		const documentsByAddress = [];
		for (const scope of scopes) {
			const items = await scanAll((n, c) => storage.scanDocuments({ scope, at: "current" }, n, c, context), limit);
			if (items.length === 0) continue;
			documents.push({ scope, items });
			for (const record of items) {
				documentsById.push((await storage.document(record.id, "current", context)) ?? null);
				const address = { kind: record.kind, scope: record.scope, ...(record.key === undefined ? {} : { key: record.key }) };
				documentsByAddress.push((await storage.findDocument(address, "current", context)) ?? null);
			}
		}
		return {
			conversations,
			conversationsById,
			entries,
			entriesById,
			headMarkers,
			tasks,
			tasksById,
			tasksByKind,
			submissions,
			submissionsById,
			submissionsByRequest,
			documents,
			documentsById,
			documentsByAddress,
		};
	} finally {
		await storage.close(context);
	}
}
