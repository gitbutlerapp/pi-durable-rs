// Oracle adapter for crates/chord/tests/diff/key_order.rs: TypeScript at the pin runs a sequence of tracker changes
// whose writes use integer-like and string keys, and reports every key order a recipe or a client sees.
//
// Input and output cross as JSON text, so the key order of each object is the order JSON.parse and JSON.stringify
// give it in JavaScript, not the order the runner's codec builds.

import { applyImmutable, diffRevisions, track } from "@earendil-works/chord/delta";

/**
 * Tracks JSON.parse(initial), then runs each change of JSON.parse(changes): a list of writes
 * [target, key, value] that set `key` on the root ("root") or on its member "object" ("object"), or delete it when
 * the write has no value. After each write it reads Object.keys of the written object. Returns JSON text of
 * {results: [{reads, ops, value, diff, replayed}], value}: per change the reads, the prepared ops and value,
 * diffRevisions from the change's base to that value, and applyImmutable of the ops on the base; then the tracker's
 * final value.
 */
export function trackWrites(initial, changes) {
	const tracker = track(JSON.parse(initial));
	const results = [];
	for (const writes of JSON.parse(changes)) {
		const base = tracker.value;
		const change = tracker.beginChange();
		const reads = [];
		for (const [target, key, ...value] of writes) {
			const object = target === "root" ? change.state : change.state.object;
			if (value.length === 0) delete object[key];
			else object[key] = value[0];
			reads.push(Object.keys(object));
		}
		const prepared = change.prepare();
		results.push({
			reads,
			ops: prepared.ops,
			value: prepared.value,
			diff: diffRevisions(base, prepared.value),
			replayed: applyImmutable(base, prepared.ops),
		});
		tracker.adopt(prepared);
	}
	return JSON.stringify({ results, value: tracker.value });
}
