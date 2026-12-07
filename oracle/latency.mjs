// The scenario of crates/pi-durable/tests/latency on upstream TypeScript at the pin: 200 tool rounds on file-backed
// SQLite with the faux provider and a tool that returns 4 KiB. Prints the gaps per round in ms (a tool task's end to
// its generation's end, that end to the next generation's start, the tool's end to the next model request) and how
// often the Harness called the host settings function.
//
// Usage: node oracle/latency.mjs <cache dir>, such as .cache/upstream/<pin> after scripts/oracle-build.sh.
// LATENCY_SETTINGS_US=<n> makes each settings call spin n microseconds; STACKS=1 counts the calls by caller.
import { registerHooks } from "node:module";
import { pathToFileURL } from "node:url";
import { join } from "node:path";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";

const cacheDir = process.argv[2];
const ROUNDS = 200;
const SPIN_US = Number(process.env.LATENCY_SETTINGS_US ?? 0);
const cacheParent = pathToFileURL(join(cacheDir, "package.json")).href;
registerHooks({
	resolve(specifier, context, nextResolve) {
		if (!/^(\.{0,2}\/|[a-zA-Z][a-zA-Z0-9+.-]*:)/.test(specifier) && !specifier.startsWith("node:")) {
			const parent = context.parentURL;
			if (!parent || !parent.startsWith(pathToFileURL(cacheDir).href)) {
				return nextResolve(specifier, { ...context, parentURL: cacheParent });
			}
		}
		return nextResolve(specifier, context);
	},
});
const { BACKGROUND_CONTEXT: context } = await import("@earendil-works/chord/context");
const { createModels } = await import("@earendil-works/pi-ai/models");
const faux = await import("@earendil-works/pi-ai/providers/faux");
const durable = await import("@earendil-works/pi-durable");
const { openNodeSqliteStorage } = await import("@earendil-works/pi-durable/storage/sqlite/node");

const now = () => performance.timeOrigin + performance.now();
const OUTPUT = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcde\n".repeat(64);
const registry = durable.createRegistry();
registry.install(
	durable.defineExtension({
		name: "latency",
		tools: [
			durable.defineTool({
				name: "noop",
				description: "noop",
				parameters: { type: "object", properties: {} },
				async execute() {
					return { output: [{ type: "text", text: OUTPUT }] };
				},
			}),
		],
	}),
);
const reg = faux.fauxProvider({ models: [{ id: "faux-1", contextWindow: 100_000_000 }] });
const models = createModels();
models.setProvider(reg.provider);
const requests = [];
const timed = (message) => () => {
	requests.push(now());
	return message;
};
const responses = [];
for (let round = 0; round < ROUNDS; round++) {
	responses.push(
		timed(faux.fauxAssistantMessage([faux.fauxToolCall("noop", {}, { id: `c${round}` })], { stopReason: "toolUse" })),
	);
}
responses.push(timed(faux.fauxAssistantMessage("done")));
reg.setResponses(responses);

let settingsCalls = 0;
const stacks = new Map();
const dir = mkdtempSync(join(tmpdir(), "pdr-latency-"));
const storage = await openNodeSqliteStorage(join(dir, "durable.sqlite"));
const harness = await durable.Harness.open(
	storage,
	{
		models,
		registry,
		settings: () => {
			settingsCalls++;
			if (process.env.STACKS) {
				const frames = new Error().stack.split("\n").slice(2, 5).map((line) => line.trim().replace(/^at /, "").replace(/\(.*\/(packages\/[^)]*)\)/, "($1)").replace(/:\d+\)$/, ")"));
				const key = frames.join(" <- ");
				stacks.set(key, (stacks.get(key) ?? 0) + 1);
			}
			if (SPIN_US) {
				const until = performance.now() + SPIN_US / 1000;
				while (performance.now() < until) {}
			}
			return {};
		},
		now,
	},
	context,
);
const root = await harness.root(context, { agent: { model: { provider: "faux", modelId: "faux-1" } } });
await root.submit({ type: "input", content: "go" }, context);
await harness.waitForIdle(context);
const tasks = [];
let cursor;
do {
	const page = await storage.scanTasks({}, 1000, cursor, context);
	tasks.push(...page.items);
	cursor = page.next;
} while (cursor);
await harness.close(context);

const generations = tasks.filter((task) => task.kind === "pi.generation");
const tools = tasks.filter((task) => task.kind === "pi.tool");
const gaps = { toolToGeneration: [], generationToNext: [], toolToRequest: [] };
for (const tool of tools) {
	const index = generations.findIndex((generation) => generation.id === tool.owner);
	gaps.toolToGeneration.push(generations[index].endedAt - tool.endedAt);
	gaps.generationToNext.push(generations[index + 1].startedAt - generations[index].endedAt);
	gaps.toolToRequest.push(requests[index + 1] - tool.endedAt);
}
const spread = (values) => {
	const sorted = [...values].sort((a, b) => a - b);
	const at = (q) => sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))].toFixed(2);
	return { p50: at(0.5), p90: at(0.9), p99: at(0.99) };
};
if (process.env.STACKS) for (const [key, count] of [...stacks].sort((a, b) => b[1] - a[1])) console.log(count, key);
console.log(JSON.stringify({ generations: generations.length, tools: tools.length, settingsCalls, ...Object.fromEntries(Object.entries(gaps).map(([k, v]) => [k, spread(v)])) }));
