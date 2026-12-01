// Lists the files a set of entry files reach through relative imports (an upper bound: whole files, not single names),
// with their line counts, and the package imports they make. Usage: node closure.mjs <entry.ts>...
import { existsSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";

const seen = new Map();
const packages = new Set();

function visit(file) {
	if (seen.has(file) || !existsSync(file)) return;
	const source = readFileSync(file, "utf8");
	seen.set(file, source.split("\n").length);
	for (const m of source.matchAll(/(?:import|export)\s[^;]*?from\s+"([^"]+)"/g)) {
		const specifier = m[1];
		if (specifier.startsWith(".")) {
			const target = resolve(dirname(file), specifier.replace(/\.js$/, ".ts"));
			visit(existsSync(target) ? target : `${target}.ts`);
		} else packages.add(specifier);
	}
}

for (const entry of process.argv.slice(2)) visit(resolve(entry));
const files = [...seen].sort((a, b) => b[1] - a[1]);
console.log(`${files.length} files, ${files.reduce((sum, [, lines]) => sum + lines, 0)} lines`);
for (const [file, lines] of files) console.log(`${String(lines).padStart(6)} ${file.replace(`${process.cwd()}/`, "")}`);
console.log(`package imports: ${[...packages].sort().join(" ")}`);
