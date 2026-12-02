// Oracle adapter for crates/pi-durable/tests/compat/cross_writer.rs: TypeScript at the pin commits to a SQLite file
// that Rust also writes, and reads everything in it.
//
// Writes and reads cross as JSON text rather than as the runner's codec values: the codec builds objects by
// assignment, which turns a "__proto__" key into a prototype, and the storage conformance suite stores such keys.

import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { readAll as readAllRecords } from "./fixture-dbs.mjs";

/** Opens the database with the pin's storage, which creates it or applies pending migrations, and closes it. */
export async function create(path) {
	const storage = await openNodeSqliteStorage(path);
	await storage.close(context);
}

/**
 * Opens the database, runs one `Storage.commit()` of `batches` (JSON text of an array of write arrays), and closes
 * it. Returns the receipts in the order `receive` got them and the result, with a refusal as its name and message.
 * A rejected commit rejects.
 */
export async function commit(path, batches) {
	const storage = await openNodeSqliteStorage(path);
	try {
		const receipts = [];
		const result = await storage.commit(
			JSON.parse(batches),
			(index, seq) => {
				receipts.push([index, seq]);
			},
			context,
		);
		return {
			receipts,
			result:
				result.kind === "refused"
					? {
							kind: "refused",
							stored: result.stored,
							refused: { name: result.refused.name, message: result.refused.message },
						}
					: { kind: "stored", stored: result.stored },
		};
	} finally {
		await storage.close(context);
	}
}

/**
 * Commits each batch of `commits` (JSON text of an array of commits, each an array of write arrays) in its own
 * `Storage.commit()` on one opened storage, as a scenario writes, and returns each commit's seqs. A refusal throws it.
 */
export async function commitAll(path, commits) {
	const storage = await openNodeSqliteStorage(path);
	try {
		const seqs = [];
		for (const batches of JSON.parse(commits)) {
			const received = [];
			const result = await storage.commit(batches, (_index, seq) => received.push(seq), context);
			if (result.kind === "refused") throw result.refused;
			seqs.push(received);
		}
		return seqs;
	} finally {
		await storage.close(context);
	}
}

/** `readAll` of fixture-dbs.mjs as `JSON.stringify` writes it. */
export async function readAll(path, limit) {
	return JSON.stringify(await readAllRecords(path, limit));
}
