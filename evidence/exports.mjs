// Counts the public names each package exports: every entry point in package.json `exports`, following `export *`
// and `export { ... } from` through relative files. Usage: node exports.mjs <packages dir> <package>...
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";

const [packagesDir, ...packages] = process.argv.slice(2);

function namesOf(file, seen = new Set()) {
	if (seen.has(file) || !existsSync(file)) return new Set();
	seen.add(file);
	const source = readFileSync(file, "utf8").replace(/\/\*[\s\S]*?\*\//g, "").replace(/\/\/.*$/gm, "");
	const names = new Set();
	for (const m of source.matchAll(/export\s+\*\s+from\s+"(\.[^"]+)"/g)) {
		for (const n of namesOf(resolve(dirname(file), m[1]), seen)) names.add(n);
	}
	for (const m of source.matchAll(/export\s+(?:type\s+)?\{([^}]*)\}/g)) {
		for (const part of m[1].split(",")) {
			const name = part.trim().replace(/^type\s+/, "").split(/\s+as\s+/).pop();
			if (name) names.add(name);
		}
	}
	for (const m of source.matchAll(
		/export\s+(?:declare\s+)?(?:abstract\s+)?(?:async\s+)?(?:const|let|function\*?|class|type|interface|enum)\s+([A-Za-z_$][\w$]*)/g,
	)) {
		names.add(m[1]);
	}
	return names;
}

for (const name of packages) {
	const pkg = JSON.parse(readFileSync(join(packagesDir, name, "package.json"), "utf8"));
	const entries = Object.entries(pkg.exports ?? {}).filter(([key]) => key !== "./package.json");
	let total = 0;
	const lines = [];
	for (const [key, value] of entries) {
		let source = typeof value === "string" ? value : (value.source ?? value.import ?? value.default);
		if (typeof source !== "string" || key.includes("*")) continue;
		// Packages without a `source` condition point at dist/: their sources mirror it under src/.
		source = source.replace(/^\.\/dist\//, "./src/").replace(/\.js$/, ".ts");
		if (!source.endsWith(".ts")) continue;
		const names = namesOf(resolve(join(packagesDir, name), source));
		total += names.size;
		lines.push(`  ${key}: ${names.size}`);
	}
	console.log(`${pkg.name}: ${entries.length} entry points, ${total} exported names`);
	console.log(lines.join("\n"));
}
