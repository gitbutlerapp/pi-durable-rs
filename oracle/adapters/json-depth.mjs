// Oracle adapter for the deep JSON tests of crates/pi-js and crates/pi-mcp: what JSON.parse at the pin does with a
// text nested thousands of levels deep, and what upstream code that parses one does next.
//
// The runner's codec writes a value recursively, so a value nested 100,000 levels deep can't come back as is. Each
// export reports a summary instead: the nesting depth of what was parsed, found without recursion, and what
// JSON.stringify of it gives (its text or the error it throws), since that is where upstream fails on deep values.

import { join } from "node:path";
import { pathToFileURL } from "node:url";

const cache = process.argv[2];

/** How many arrays and objects `value` nests inside one another, found without recursion. */
function depth(value) {
	let deepest = 0;
	const stack = [[value, 1]];
	while (stack.length > 0) {
		const [item, level] = stack.pop();
		if (item === null || typeof item !== "object") continue;
		if (level > deepest) deepest = level;
		for (const child of Object.values(item)) stack.push([child, level + 1]);
	}
	return deepest;
}

function error(e) {
	return { name: e.name, message: e.message };
}

/** JSON.stringify(value), or the error it throws. */
function stringify(value) {
	try {
		return { text: JSON.stringify(value) };
	} catch (e) {
		return { error: error(e) };
	}
}

/** JSON.parse(text): {depth, stringify} of the value, or the error it throws. */
export function parse(text) {
	let value;
	try {
		value = JSON.parse(text);
	} catch (e) {
		return { error: error(e) };
	}
	return { depth: depth(value), stringify: stringify(value) };
}

/**
 * Feeds `text` to packages/mcp's JsonRpcLineReader (transports/lines.ts) as stdout and reports each message it
 * delivers as {kind, id, method, depth of params or result}, and each error as {error: message}.
 */
export async function readLines(text) {
	const { JsonRpcLineReader } = await import(pathToFileURL(join(cache, "packages/mcp/dist/transports/lines.js")).href);
	const reports = [];
	const reader = new JsonRpcLineReader({
		onMessage(message) {
			const kind = "method" in message ? ("id" in message ? "request" : "notification") : "response";
			const payload = message.params ?? message.result ?? message.error;
			reports.push({ kind, id: message.id ?? null, method: message.method ?? null, depth: depth(payload) });
		},
		onError(e) {
			reports.push({ error: e.message });
		},
	});
	reader.readStdout(Buffer.from(text, "utf8"));
	return reports;
}

/**
 * packages/coding-agent's readStoredCredential(providerId, authPath) (core/auth-storage.ts) on an auth.json file:
 * null for undefined, else {type, key, depth of its `deep` member}.
 */
export async function readStoredCredential(providerId, authPath) {
	const { readStoredCredential } = await import(
		pathToFileURL(join(cache, "packages/coding-agent/src/core/auth-storage.ts")).href
	);
	const credential = readStoredCredential(providerId, authPath);
	if (credential === undefined) return null;
	return { type: credential.type ?? null, key: credential.key ?? null, depth: depth(credential.deep) };
}
