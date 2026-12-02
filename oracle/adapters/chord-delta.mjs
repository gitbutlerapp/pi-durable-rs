// Oracle adapter for the chord differential tests (crates/chord/tests/diff/main.rs): delta apply, immutable apply,
// PendingOps folding, diffRevisions and the wire encoder and decoder at the pin.
//
// Values and ops cross as JSON text, not as the runner's codec values: JSON.parse keeps a "__proto__" key as an own
// property, where the codec's assignment would turn it into a prototype. Results come back as JSON.stringify text, so
// the Rust side compares the exact text JavaScript writes.
//
// Every function returns {ok: true, ...} or, when the delta code threw, {ok: false, name, message}.

import * as delta from "@earendil-works/chord/delta";

// apply-immutable-trusted.js is not in the package's exports; it sits next to the delta entry point in dist/.
const { applyImmutableTrusted } = await import(
	new URL("./apply-immutable-trusted.js", import.meta.resolve("@earendil-works/chord/delta")).href
);

function outcome(run) {
	try {
		return { ok: true, ...run() };
	} catch (error) {
		if (!(error instanceof Error)) throw error;
		return { ok: false, name: error.name, message: error.message };
	}
}

const isContainer = (value) => value !== null && typeof value === "object";

/** Paths of the containers in `result` that are the same object as the container at that path in `target`. */
function sharedPaths(target, result) {
	const shared = [];
	const walk = (before, after, path) => {
		if (!isContainer(after)) return;
		if (before === after) {
			shared.push(path);
			return;
		}
		if (!isContainer(before) || Array.isArray(before) !== Array.isArray(after)) return;
		for (const key of Object.keys(after)) {
			const segment = Array.isArray(after) ? Number(key) : key;
			const next = Object.hasOwn(before, key) ? before[key] : undefined;
			walk(next, after[key], [...path, segment]);
		}
	};
	walk(target, result, []);
	return shared;
}

/** `apply(target, ops)` on parsed copies; `ops` may hold raw, unchecked tuples. */
export function apply(target, ops) {
	return outcome(() => ({ text: JSON.stringify(delta.apply(JSON.parse(target), JSON.parse(ops))) }));
}

/**
 * Applies `batches` (JSON text of an array of op arrays) to `target` without changing it: with `applyImmutable` per
 * batch when `mode` is "each", `applyImmutableBatches` when "batches", `applyImmutableTrusted` per batch when
 * "trusted". Returns the result's text, whether the target kept its text, and the shared container paths.
 */
export function applyImmutable(target, batches, mode) {
	return outcome(() => {
		const before = JSON.parse(target);
		const parsed = JSON.parse(batches);
		const opsText = JSON.stringify(parsed);
		let result = before;
		if (mode === "batches") result = delta.applyImmutableBatches(before, parsed);
		else {
			for (const ops of parsed) {
				result = mode === "trusted" ? applyImmutableTrusted(result, ops) : delta.applyImmutable(result, ops);
			}
		}
		return {
			text: JSON.stringify(result),
			unchanged: JSON.stringify(before) === target && JSON.stringify(parsed) === opsText,
			shared: sharedPaths(before, result),
		};
	});
}

/**
 * Runs `steps` (JSON text of an array of op arrays to push, or null to take) on one PendingOps. Returns per step the
 * size after a push, or the take: "replace" or the JSON text of the ops. `unchanged` says whether every pushed batch
 * kept its text.
 */
export function pending(steps) {
	return outcome(() => {
		const parsed = JSON.parse(steps);
		const queue = new delta.PendingOps();
		const results = parsed.map((step) => {
			if (step === null) {
				const taken = queue.take();
				return taken.kind === "replace" ? "replace" : JSON.stringify(taken.ops);
			}
			queue.push(step);
			return queue.size;
		});
		return { results, unchanged: JSON.stringify(parsed) === steps };
	});
}

/**
 * `diffRevisions(before, after)`, with `after` the JSON text of the next value when `mode` is "value", or
 * `applyImmutable(before, ops)` when "ops", so it shares what the ops left alone. Returns the diff's text and the text
 * of `applyImmutable(before, diff)`.
 */
export function diff(before, next, mode) {
	return outcome(() => {
		const value = JSON.parse(before);
		const after = mode === "ops" ? delta.applyImmutable(value, JSON.parse(next)) : JSON.parse(next);
		const ops = delta.diffRevisions(value, after);
		return {
			after: JSON.stringify(after),
			ops: JSON.stringify(ops),
			replayed: JSON.stringify(delta.applyImmutable(value, ops)),
		};
	});
}

/** One encoder over `batches` (JSON text of an array of op arrays): the wire text per batch, and its decode. */
export function wire(batches) {
	return outcome(() => {
		const encode = delta.encoder();
		const decode = delta.decoder();
		const wires = [];
		const decoded = [];
		for (const ops of JSON.parse(batches)) {
			const encoded = encode.encode(ops);
			wires.push(JSON.stringify(encoded));
			decoded.push(JSON.stringify(decode.decode(JSON.parse(JSON.stringify(encoded)))));
		}
		return { wires, decoded };
	});
}

/** One decoder over `batches` (JSON text of an array of wire op arrays, unchecked): the decoded text per batch. */
export function decode(batches) {
	return outcome(() => {
		const decode = delta.decoder();
		return { decoded: JSON.parse(batches).map((wire) => JSON.stringify(decode.decode(wire))) };
	});
}
