// Writes sync/cases.json again at the pin of sync/state.toml: the upstream test cases of every `*.test.ts` file that
// sync/paths.toml maps to a Rust file, in the order sync/cases.json lists them, then any file it does not list yet.
// The cases are found as tools/generate-tasks.mjs found them at the first pin (its `testCases()`, copied here), with
// the TypeScript compiler of the oracle's build. A sync to a new release runs it after moving the pin, then
// `python3 scripts/case-map.py --write` (RUNBOOK.md, "After the port").
// Usage: node scripts/sync-cases.mjs [--typescript <dir of the typescript package>] [--check]
//   --check  print the files whose cases differ from sync/cases.json and write nothing
import { execFileSync } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const args = process.argv.slice(2);
const option = (name) => (args.includes(name) ? args[args.indexOf(name) + 1] : undefined);
const mirror = process.env.PI_MIRROR ?? join(homedir(), "code/pi");
const git = (...a) => execFileSync("git", ["-C", mirror, ...a], { encoding: "utf8", maxBuffer: 1 << 28 });

const state = readFileSync(join(root, "sync/state.toml"), "utf8");
const pin = state.match(/^\[pin\]\ncommit = "([0-9a-f]+)"/m)?.[1];
if (!pin) throw new Error("no [pin] commit in sync/state.toml");

// The oracle's build at the pin holds TypeScript 5 under apps/p2; its root node_modules has TypeScript 7, which has
// no JavaScript API.
const cache = execFileSync(join(root, "scripts/oracle-cache.sh"), ["--unpatched"], { encoding: "utf8" }).trim();
const typescript = option("--typescript") ?? join(cache, "apps/p2/node_modules/typescript");
if (!existsSync(join(typescript, "lib/typescript.js"))) {
	throw new Error(`no TypeScript compiler API at ${typescript}; run scripts/oracle-build.sh --unpatched or pass --typescript`);
}
const ts = createRequire(import.meta.url)(typescript);

// From tools/generate-tasks.mjs: a case is a call of it/test (with modifiers such as .skip, .skipIf(x), .each(table));
// describe/suite calls give its scope, null for a computed describe title. A case is dynamic when its title is
// computed (template with substitutions, an expression, .each) or it sits in a loop or a helper callback, so one
// source line makes several cases. it.todo is not a case.
const TEST_ROOTS = new Set(["it", "test", "describe", "suite"]);
const TEST_MODIFIERS = new Set(["each", "skip", "skipIf", "runIf", "only", "concurrent", "sequential", "todo", "fails"]);
function testCall(call) {
	const mods = [];
	let e = call.expression;
	for (;;) {
		if (ts.isIdentifier(e)) return TEST_ROOTS.has(e.text) ? { root: e.text, mods } : null;
		if (ts.isPropertyAccessExpression(e)) {
			if (!TEST_MODIFIERS.has(e.name.text)) return null;
			mods.push(e.name.text);
			e = e.expression;
		} else if (ts.isCallExpression(e)) e = e.expression;
		else return null;
	}
}
function testCases(path) {
	const sf = ts.createSourceFile(path, git("show", `${pin}:${path}`), ts.ScriptTarget.Latest, true, ts.ScriptKind.TS);
	const out = [];
	const visit = (node, scope, repeated) => {
		if (ts.isForStatement(node) || ts.isForOfStatement(node) || ts.isForInStatement(node) || ts.isWhileStatement(node)) repeated = true;
		if (ts.isCallExpression(node)) {
			const info = testCall(node);
			if (info) {
				const titleNode = node.arguments[0];
				const literal = titleNode && (ts.isStringLiteral(titleNode) || ts.isNoSubstitutionTemplateLiteral(titleNode));
				const dynamic = repeated || !literal || info.mods.includes("each");
				const title = literal ? titleNode.text : (titleNode?.getText(sf) ?? "");
				if (info.root === "describe" || info.root === "suite") {
					for (const arg of node.arguments.slice(1)) visit(arg, [...scope, dynamic ? null : title], repeated);
					return;
				}
				if (info.mods.includes("todo")) return;
				const line = sf.getLineAndCharacterOfPosition(node.getStart(sf)).line + 1;
				out.push({ scope, title, dynamic, line, upstream_skip: info.mods.includes("skip") });
				return;
			}
			for (const arg of node.arguments) visit(arg, scope, repeated || ts.isArrowFunction(arg) || ts.isFunctionExpression(arg));
			visit(node.expression, scope, repeated);
			return;
		}
		ts.forEachChild(node, (child) => visit(child, scope, repeated));
	};
	visit(sf, [], false);
	return out;
}

const casesPath = join(root, "sync/cases.json");
const old = JSON.parse(readFileSync(casesPath, "utf8"));
const mapped = [...readFileSync(join(root, "sync/paths.toml"), "utf8").matchAll(/^upstream = "([^"]+\.test\.ts)"$/gm)].map(
	(match) => match[1],
);
const order = [...Object.keys(old.files).filter((path) => mapped.includes(path)), ...mapped.filter((path) => !(path in old.files))];
const files = {};
for (const path of order) files[path] = testCases(path);

if (args.includes("--check")) {
	for (const path of new Set([...Object.keys(old.files), ...order])) {
		if (JSON.stringify(old.files[path]) !== JSON.stringify(files[path])) console.log(path);
	}
} else {
	writeFileSync(casesPath, `${JSON.stringify({ pin, files }, null, 1)}\n`);
	console.log(`sync-cases: wrote sync/cases.json at ${pin}, ${order.length} files`);
}
