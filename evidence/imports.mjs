// Lists every named import from @earendil-works/* packages under a source directory, per module specifier.
// Usage: node imports.mjs <dir> [--files]
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

const root = process.argv[2];
const showFiles = process.argv.includes("--files");
const bySpecifier = new Map();

function walk(dir) {
	for (const name of readdirSync(dir)) {
		const path = join(dir, name);
		if (name === "node_modules") continue;
		if (statSync(path).isDirectory()) walk(path);
		else if (/\.(ts|tsx|mts)$/.test(name) && !/\.test\./.test(name)) scan(path);
	}
}

function scan(path) {
	const source = readFileSync(path, "utf8");
	const re = /(?:import|export)\s+(type\s+)?(\{[^}]*\}|\*\s+as\s+\w+|\w+)\s+from\s+"(@earendil-works\/[^"]+)"/g;
	for (const match of source.matchAll(re)) {
		const specifier = match[3];
		let entry = bySpecifier.get(specifier);
		if (!entry) {
			entry = { names: new Set(), files: new Set() };
			bySpecifier.set(specifier, entry);
		}
		entry.files.add(path.slice(root.length + 1));
		const clause = match[2];
		if (clause.startsWith("{")) {
			for (const part of clause.slice(1, -1).split(",")) {
				const name = part.trim().replace(/^type\s+/, "").split(/\s+as\s+/)[0];
				if (name) entry.names.add(name);
			}
		} else entry.names.add(clause.replace(/\s+/g, " "));
	}
}

walk(root);
for (const [specifier, { names, files }] of [...bySpecifier].sort()) {
	console.log(`== ${specifier} (${files.size} files, ${names.size} names)`);
	console.log([...names].sort().join(" "));
	if (showFiles) console.log("  files:", [...files].sort().join(" "));
}
