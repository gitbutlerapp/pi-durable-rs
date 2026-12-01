// Counts stored JSON records whose strings hold a lone UTF-16 surrogate, which a Rust `String` cannot represent.
// Usage: node lone-surrogates.mjs <copy of agent.sqlite>
import { DatabaseSync } from "node:sqlite";

const db = new DatabaseSync(process.argv[2], { readOnly: true });
const lone = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
const sources = [
	["entries", "SELECT id, record AS json FROM entries WHERE instr(lower(record), '\\ud') > 0"],
	["tasks", "SELECT id, record AS json FROM tasks WHERE instr(lower(record), '\\ud') > 0"],
	["documents", "SELECT id, record AS json FROM documents WHERE instr(lower(record), '\\ud') > 0"],
	["document_revisions", "SELECT document_id AS id, content AS json FROM document_revisions WHERE instr(lower(content), '\\ud') > 0"],
	["submissions", "SELECT id, record AS json FROM submissions WHERE instr(lower(record), '\\ud') > 0"],
];
function hasLone(value) {
	if (typeof value === "string") return lone.test(value);
	if (Array.isArray(value)) return value.some(hasLone);
	if (value !== null && typeof value === "object") return Object.entries(value).some(([k, v]) => lone.test(k) || hasLone(v));
	return false;
}
for (const [table, sql] of sources) {
	let candidates = 0;
	const ids = [];
	for (const row of db.prepare(sql).iterate()) {
		candidates++;
		if (hasLone(JSON.parse(row.json))) ids.push(row.id);
	}
	console.log(`${table}: ${candidates} rows with a \\ud escape, ${ids.length} with a lone surrogate${ids.length ? ` (e.g. ${ids.slice(0, 5).join(", ")})` : ""}`);
}
