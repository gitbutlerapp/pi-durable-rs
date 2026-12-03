// The TypeScript side of the golden write in scripts/golden-read.sh: runs the write programs of <programs.json>
// through oracle/adapters/golden-write.mjs, each on a fresh SQLite file at <database>, and writes the stored rows as
// JSON lines to <out.jsonl>. That adapter says what programs and lines hold; crates/pi-durable/examples/golden_read.rs
// (`write`) runs the same programs through Rust.
//
// Usage: node oracle/golden-write.mjs <cache dir> <programs.json> <database> <out.jsonl>

import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";

function isBareSpecifier(specifier) {
	return !/^(\.{0,2}\/|[a-zA-Z][a-zA-Z0-9+.-]*:)/.test(specifier);
}

// Bare imports resolve from the cache's node_modules, as oracle/runner.mjs does.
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

const [cacheArg, programsArg, databaseArg, outArg] = process.argv.slice(2);
if (!outArg) throw new Error("usage: node oracle/golden-write.mjs <cache dir> <programs.json> <database> <out.jsonl>");
installResolver(resolve(cacheArg));
const { runProgram } = await import("./adapters/golden-write.mjs");
const lines = [];
for (const program of JSON.parse(readFileSync(programsArg, "utf8"))) {
	lines.push(...(await runProgram(resolve(databaseArg), program)));
}
writeFileSync(outArg, lines.map((line) => `${line}\n`).join(""));
