// Oracle adapter for crates/pi-yaml/tests/diff/parse.rs: YAML.parse of yaml 2.9.0 at the pin, with the value it
// returns encoded so that cycles compare too.
//
// The runner's codec throws on a cyclic value (`&a [*a]` gives an array that holds itself). This one writes an
// object that is already on the path from the root as {"$oracle": "cycle", "depth": d}, where d is that object's
// depth on the path (0 for the root). Everything else is encoded as the runner encodes it.
//
// The process runs in UTC, so a Date collection key, which yaml writes with Date.prototype.toString, reads
// "... GMT+0000 (Coordinated Universal Time)" as the port writes it.

import { parse as yamlParse } from "yaml";

process.env.TZ = "UTC";

const TAG = "$oracle";

function encode(value, path) {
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
		case "symbol":
			return { [TAG]: "symbol", description: value.description ?? null };
		case "function":
			return { [TAG]: "function", name: value.name };
	}
	const depth = path.indexOf(value);
	if (depth !== -1) return { [TAG]: "cycle", depth };
	path.push(value);
	try {
		if (Array.isArray(value)) return value.map((item) => encode(item, path));
		if (value instanceof Map) {
			return { [TAG]: "Map", entries: [...value].map(([k, v]) => [encode(k, path), encode(v, path)]) };
		}
		if (value instanceof Set) return { [TAG]: "Set", values: [...value].map((v) => encode(v, path)) };
		if (value instanceof Uint8Array) return { [TAG]: "Uint8Array", base64: Buffer.from(value).toString("base64") };
		if (typeof value.toJSON === "function") return encode(value.toJSON(), path);
		const keys = Object.keys(value);
		if (Object.hasOwn(value, TAG)) {
			return { [TAG]: "object", entries: keys.map((k) => [k, encode(value[k], path)]) };
		}
		const out = {};
		for (const k of keys) {
			Object.defineProperty(out, k, { value: encode(value[k], path), enumerable: true, writable: true, configurable: true });
		}
		return out;
	} finally {
		path.pop();
	}
}

/** YAML.parse(src), encoded as above, as JSON text. Errors are thrown as YAML.parse throws them. */
export function parse(src) {
	return JSON.stringify(encode(yamlParse(src), []));
}
