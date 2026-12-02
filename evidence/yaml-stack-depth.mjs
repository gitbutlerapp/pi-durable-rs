// How deep a SKILL.md's frontmatter can nest before upstream's YAML composer runs out of call stack, on the real
// call path: a fresh Node process that calls the skills loader from a module's top level. pi-yaml's STACK_SIZE
// (crates/pi-yaml/src/lib.rs) uses these numbers; the output is yaml-stack-depth.txt.
//
// Usage: node evidence/yaml-stack-depth.mjs <upstream build>, such as .cache/upstream/<pin>. Each depth runs in its
// own process five times, because V8's frames, and so the depth, change with how warm its compiled code is.
//
// With a fourth argument the script is that child: node yaml-stack-depth.mjs <build> <kind> <depth>.

import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const kinds = {
	flowSeq: (n) => "[".repeat(n) + "]".repeat(n),
	flowMap: (n) => "{a: ".repeat(n) + "x" + "}".repeat(n),
	blockSeq: (n) => "- ".repeat(n) + "x",
	blockMap: (n) => Array.from({ length: n }, (_, i) => " ".repeat(i) + "a:").join("\n") + " x",
	alternatingFlow: (n) => {
		let open = "";
		let close = "";
		for (let i = 0; i < n; i++) {
			if (i % 2) {
				open += "{a: ";
				close = "}" + close;
			} else {
				open += "[";
				close = "]" + close;
			}
		}
		return open + "x" + close;
	},
};

const [build, kind, depth] = process.argv.slice(2);
const cache = resolve(build);

if (kind) {
	const { loadSkillsFromDir } = await import(join(cache, "packages/coding-agent/src/core/skills.ts"));
	const root = mkdtempSync(join(tmpdir(), "yaml-depth-"));
	mkdirSync(join(root, "skill"));
	writeFileSync(join(root, "skill", "SKILL.md"), `---\n${kinds[kind](Number(depth))}\n---\nbody`);
	const result = loadSkillsFromDir({ dir: root, source: "user" });
	rmSync(root, { recursive: true });
	const first = result.diagnostics[0]?.message ?? "";
	console.log(first.startsWith("description is required") ? "parsed" : JSON.stringify(first.split("\n\n")[0]));
} else {
	console.log(`node ${process.version}`);
	const table = { flowSeq: 728, flowMap: 744, blockSeq: 855, blockMap: 835, alternatingFlow: 727 };
	for (const [name, deepest] of Object.entries(table)) {
		for (const d of [deepest - 1, deepest, deepest + 1, deepest + 2, deepest + 50, deepest + 1000]) {
			const runs = [];
			for (let i = 0; i < 5; i++) {
				runs.push(execFileSync(process.execPath, [import.meta.filename, cache, name, String(d)]).toString().trim());
			}
			console.log(`${name} ${d}: ${runs.join(" | ")}`);
		}
	}
}
