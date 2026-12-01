// The oracle runner: a long-lived Node process that calls upstream TypeScript, built at the pin by
// scripts/oracle-build.sh, for the Rust differential tests (crates/pi-oracle starts it).
//
// Usage: node oracle/runner.mjs <cache dir>, where <cache dir> is <main checkout>/.cache/upstream/<pin>.
//
// Protocol: one JSON request per line on stdin, {"id", "module", "export", "args"}; one reply per line on stdout,
// prefixed with REPLY_PREFIX, {"id", "ok": true, "value"} or {"id", "ok": false, "error"}. Requests run concurrently
// and replies come in completion order. Everything else upstream code prints goes to stderr, so stdout carries only
// replies.
//
// module is one of:
// - "" or null: globalThis, so export "JSON.stringify" calls the global.
// - a bare specifier such as "@earendil-works/pi-schema" or "@earendil-works/chord/delta": resolved from the cache's
//   node_modules through the package's exports, as upstream's own imports resolve.
// - a path relative to the cache, such as "packages/schema/dist/checks.js", for internals the exports leave out.
// - a path relative to this directory starting with "./", such as "./adapters/schema.mjs": adapter modules the
//   differential tests add to compose upstream calls. Their bare imports resolve from the cache too.
//
// export is a dotted path into the module ("compile", "Validator.prototype.validate", "default"). A function is
// called with args, with `this` bound to the object holding it, and a returned promise is awaited. Anything else is
// returned as it is, and then args must be empty.
//
// Values cross as JSON with the codec below for what JSON can't hold.

import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { existsSync } from "node:fs";
import { join, resolve } from "node:path";
import { inspect } from "node:util";

export const REPLY_PREFIX = "@@oracle ";

// Codec. A JSON value encodes itself, except:
// - undefined: {"$oracle": "undefined"}
// - NaN, Infinity, -Infinity, -0: {"$oracle": "NaN" | "Infinity" | "-Infinity" | "-0"}
// - bigint: {"$oracle": "bigint", "value": "<decimal digits>"}
// - an object with an own "$oracle" key: {"$oracle": "object", "entries": [[key, value], ...]}
// Object properties keep their order. Values JSON can't describe at all (functions, symbols, class instances other
// than plain objects and arrays) are encoded by what JSON.stringify keeps of them after toJSON, with Map and Set as
// {"$oracle": "Map", "entries": [[k, v], ...]} and {"$oracle": "Set", "values": [...]}, Uint8Array as
// {"$oracle": "Uint8Array", "base64": "..."}, and Error as {"$oracle": "Error", "name", "message", "props"}.
const TAG = "$oracle";

export function encode(value, seen = new Set()) {
	if (value === undefined) return { [TAG]: "undefined" };
	if (value === null) return null;
	switch (typeof value) {
		case "boolean":
		case "string":
			return value;
		case "number":
			if (Number.isNaN(value)) return { [TAG]: "NaN" };
			if (value === Number.POSITIVE_INFINITY) return { [TAG]: "Infinity" };
			if (value === Number.NEGATIVE_INFINITY) return { [TAG]: "-Infinity" };
			if (Object.is(value, -0)) return { [TAG]: "-0" };
			return value;
		case "bigint":
			return { [TAG]: "bigint", value: value.toString() };
		case "function":
			return { [TAG]: "function", name: value.name };
		case "symbol":
			return { [TAG]: "symbol", description: value.description ?? null };
	}
	if (seen.has(value)) throw new TypeError("oracle: cannot encode a cyclic value");
	seen.add(value);
	try {
		if (Array.isArray(value)) return value.map((item) => encode(item, seen));
		if (value instanceof Error) return encodeError(value, seen);
		if (value instanceof Map) {
			return { [TAG]: "Map", entries: [...value].map(([k, v]) => [encode(k, seen), encode(v, seen)]) };
		}
		if (value instanceof Set) return { [TAG]: "Set", values: [...value].map((v) => encode(v, seen)) };
		if (value instanceof Uint8Array) return { [TAG]: "Uint8Array", base64: Buffer.from(value).toString("base64") };
		if (typeof value.toJSON === "function") return encode(value.toJSON(), seen);
		const keys = Object.keys(value);
		if (Object.hasOwn(value, TAG)) {
			return { [TAG]: "object", entries: keys.map((k) => [k, encode(value[k], seen)]) };
		}
		const out = {};
		for (const k of keys) out[k] = encode(value[k], seen);
		return out;
	} finally {
		seen.delete(value);
	}
}

function encodeError(error, seen = new Set()) {
	const props = {};
	for (const k of Object.keys(error)) {
		if (k === "stack") continue;
		props[k] = encode(error[k], seen);
	}
	const out = { [TAG]: "Error", name: error.name, message: error.message, props };
	if (error.cause !== undefined) out.cause = encode(error.cause, seen);
	return out;
}

export function decode(value) {
	if (Array.isArray(value)) return value.map(decode);
	if (value === null || typeof value !== "object") return value;
	if (!Object.hasOwn(value, TAG)) {
		const out = {};
		for (const k of Object.keys(value)) out[k] = decode(value[k]);
		return out;
	}
	const tag = value[TAG];
	switch (tag) {
		case "undefined":
			return undefined;
		case "NaN":
			return Number.NaN;
		case "Infinity":
			return Number.POSITIVE_INFINITY;
		case "-Infinity":
			return Number.NEGATIVE_INFINITY;
		case "-0":
			return -0;
		case "bigint":
			return BigInt(value.value);
		case "object":
			return Object.fromEntries(value.entries.map(([k, v]) => [k, decode(v)]));
		case "Map":
			return new Map(value.entries.map(([k, v]) => [decode(k), decode(v)]));
		case "Set":
			return new Set(value.values.map(decode));
		case "Uint8Array":
			return new Uint8Array(Buffer.from(value.base64, "base64"));
		default:
			throw new TypeError(`oracle: cannot decode tag ${JSON.stringify(tag)}`);
	}
}

// Splits on "\n" only. node:readline also ends lines at U+2028 and U+2029, which JSON strings may hold unescaped.
async function* readLines(stream) {
	stream.setEncoding("utf8");
	let buffer = "";
	for await (const chunk of stream) {
		const lines = (buffer + chunk).split("\n");
		buffer = lines.pop();
		yield* lines;
	}
	if (buffer !== "") yield buffer;
}

function isBareSpecifier(specifier) {
	return !/^(\.{0,2}\/|[a-zA-Z][a-zA-Z0-9+.-]*:)/.test(specifier);
}

async function main() {
	const cache = process.argv[2];
	if (!cache) throw new Error("usage: node oracle/runner.mjs <cache dir>");
	const cacheDir = resolve(cache);
	if (!existsSync(join(cacheDir, ".built"))) {
		throw new Error(`upstream build missing at ${cacheDir}: run scripts/oracle-build.sh`);
	}
	const cacheParent = pathToFileURL(join(cacheDir, "package.json")).href;
	const oracleDir = import.meta.dirname;

	// Bare specifiers from outside the cache (this runner, adapters) resolve as if imported from the cache's root.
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

	// stdout carries only replies; upstream's console output goes to stderr.
	const toStderr = (...args) => process.stderr.write(`${args.map((a) => (typeof a === "string" ? a : inspect(a))).join(" ")}\n`);
	console.log = toStderr;
	console.info = toStderr;
	console.debug = toStderr;
	const writeReply = (reply) => process.stdout.write(`${REPLY_PREFIX}${JSON.stringify(reply)}\n`);

	const modules = new Map();
	const loadModule = (module) => {
		if (module === "" || module === null || module === undefined) return Promise.resolve(globalThis);
		let promise = modules.get(module);
		if (!promise) {
			let url;
			if (module.startsWith("./") || module.startsWith("../")) url = pathToFileURL(join(oracleDir, module)).href;
			else if (isBareSpecifier(module) && !module.startsWith("packages/")) url = module;
			else url = pathToFileURL(join(cacheDir, module)).href;
			promise = import(url);
			modules.set(module, promise);
		}
		return promise;
	};

	const handle = async (request) => {
		const { module, export: path, args = [] } = request;
		const namespace = await loadModule(module);
		let holder;
		let target = namespace;
		for (const part of String(path).split(".")) {
			if (target === null || target === undefined || !(part in Object(target))) {
				throw new Error(`oracle: ${module || "globalThis"} has no export ${path}`);
			}
			holder = target;
			target = target[part];
		}
		if (typeof target !== "function") {
			if (args.length > 0) throw new Error(`oracle: ${path} is not a function`);
			return target;
		}
		return await target.apply(holder, args.map(decode));
	};

	const pending = new Set();
	for await (const line of readLines(process.stdin)) {
		if (line.trim() === "") continue;
		const task = (async () => {
			let id = null;
			try {
				const request = JSON.parse(line);
				id = request.id ?? null;
				const value = await handle(request);
				let encoded;
				try {
					encoded = encode(value);
				} catch (error) {
					writeReply({ id, ok: false, error: encodeError(error) });
					return;
				}
				writeReply({ id, ok: true, value: encoded });
			} catch (error) {
				writeReply({
					id,
					ok: false,
					error: error instanceof Error ? encodeError(error) : { [TAG]: "thrown", value: encode(error) },
				});
			}
		})();
		pending.add(task);
		task.finally(() => pending.delete(task));
	}
	await Promise.all(pending);
}

if (import.meta.main ?? process.argv[1] === import.meta.filename) {
	main().catch((error) => {
		process.stderr.write(`oracle runner: ${error?.stack ?? error}\n`);
		process.exit(1);
	});
}
