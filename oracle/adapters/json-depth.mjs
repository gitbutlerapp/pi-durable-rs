// Oracle adapter for the deep JSON tests of crates/pi-js and crates/pi-mcp: what JSON.parse at the pin does with a
// text nested thousands of levels deep, and what upstream code that parses one does next.
//
// The runner's codec writes a value recursively, so a value nested 100,000 levels deep can't come back as is. Each
// export reports a summary instead: the nesting depth of what was parsed, found without recursion, and what
// JSON.stringify of it gives (its text or the error it throws), since that is where upstream fails on deep values.

import { join } from "node:path";
import { pathToFileURL } from "node:url";

const cache = process.argv[2];

/** How many arrays and objects `value` nests inside one another, found without recursion. */
function depth(value) {
	let deepest = 0;
	const stack = [[value, 1]];
	while (stack.length > 0) {
		const [item, level] = stack.pop();
		if (item === null || typeof item !== "object") continue;
		if (level > deepest) deepest = level;
		for (const child of Object.values(item)) stack.push([child, level + 1]);
	}
	return deepest;
}

function error(e) {
	return { name: e.name, message: e.message };
}

/** JSON.stringify(value), or the error it throws. */
function stringify(value) {
	try {
		return { text: JSON.stringify(value) };
	} catch (e) {
		return { error: error(e) };
	}
}

/** JSON.parse(text): {depth, stringify} of the value, or the error it throws. */
export function parse(text) {
	let value;
	try {
		value = JSON.parse(text);
	} catch (e) {
		return { error: error(e) };
	}
	return { depth: depth(value), stringify: stringify(value) };
}

/**
 * Feeds `text` to packages/mcp's JsonRpcLineReader (transports/lines.ts) as stdout and reports each message it
 * delivers as {kind, id, method, depth of params or result}, and each error as {error: message}.
 */
export async function readLines(text) {
	const { JsonRpcLineReader } = await import(pathToFileURL(join(cache, "packages/mcp/dist/transports/lines.js")).href);
	const reports = [];
	const reader = new JsonRpcLineReader({
		onMessage(message) {
			const kind = "method" in message ? ("id" in message ? "request" : "notification") : "response";
			const payload = message.params ?? message.result ?? message.error;
			reports.push({ kind, id: message.id ?? null, method: message.method ?? null, depth: depth(payload) });
		},
		onError(e) {
			reports.push({ error: e.message });
		},
	});
	reader.readStdout(Buffer.from(text, "utf8"));
	return reports;
}

/**
 * packages/coding-agent's readStoredCredential(providerId, authPath) (core/auth-storage.ts) on an auth.json file:
 * null for undefined, else {type, key, depth of its `deep` member}.
 */
export async function readStoredCredential(providerId, authPath) {
	const { readStoredCredential } = await import(
		pathToFileURL(join(cache, "packages/coding-agent/src/core/auth-storage.ts")).href
	);
	const credential = readStoredCredential(providerId, authPath);
	if (credential === undefined) return null;
	return { type: credential.type ?? null, key: credential.key ?? null, depth: depth(credential.deep) };
}

/**
 * packages/mcp's McpClient over a PipeTransport whose program answers each request with the JSON text `results`
 * holds for its method (a JSON-RPC error for other methods): connects, lists the tools and calls the first one.
 * Reports {server: {depth of capabilities, depth of serverInfo, instructions}, tools: [{name, depth of inputSchema}],
 * call: {content, depth of structuredContent}}, or {error} for a step that throws.
 */
export async function mcpClient(results) {
	const { McpClient } = await import(pathToFileURL(join(cache, "packages/mcp/dist/client.js")).href);
	const { PipeTransport } = await import(pathToFileURL(join(cache, "packages/mcp/dist/transports/pipe.js")).href);
	let exit;
	const exited = new Promise((resolve) => {
		exit = resolve;
	});
	const transport = new PipeTransport({
		async open(handlers) {
			return {
				write(data) {
					const message = JSON.parse(String(data));
					if (message.id === undefined || message.method === undefined) return;
					const id = JSON.stringify(message.id);
					const line =
						message.method in results
							? `{"jsonrpc":"2.0","id":${id},"result":${results[message.method]}}\n`
							: `{"jsonrpc":"2.0","id":${id},"error":{"code":-32601,"message":"Method not found"}}\n`;
					setTimeout(() => handlers.onStdout(Buffer.from(line, "utf8")), 0);
				},
				closeStdin() {
					exit();
				},
				close() {
					exit();
				},
				exited,
			};
		},
	});
	const client = new McpClient({ name: "client", version: "1.0.0" });
	const report = {};
	try {
		await client.connect(transport);
		report.server = {
			capabilities: depth(client.serverCapabilities),
			info: depth(client.serverInfo),
			instructions: client.instructions ?? null,
		};
		const tools = await client.listTools();
		report.tools = tools.map((tool) => ({ name: tool.name, depth: depth(tool.inputSchema) }));
		const result = await client.callTool(tools[0].name, {});
		report.call = { content: result.content.length, depth: depth(result.structuredContent) };
	} catch (e) {
		report.error = error(e);
	}
	await client.close();
	return report;
}

/** {type, key, depth of its `deep` member} of a credential, or null for undefined. */
function credentialReport(credential) {
	if (credential === undefined) return null;
	return { type: credential.type ?? null, key: credential.key ?? null, depth: depth(credential.deep) };
}

/**
 * packages/coding-agent's AuthStorage (core/auth-storage.ts) on the auth.json file at `authPath`, run through
 * `steps`: ["read", provider], ["list"], ["modify", provider, key] (sets the key of the current credential or
 * writes a new api_key one), ["delete", provider] and ["file"] (the file's text). Reports {ok} or {error} per step.
 */
export async function authStorage(authPath, steps) {
	const { AuthStorage } = await import(pathToFileURL(join(cache, "packages/coding-agent/src/core/auth-storage.ts")).href);
	const { readFileSync } = await import("node:fs");
	const storage = AuthStorage.create(authPath);
	const reports = [];
	for (const [step, provider, key] of steps) {
		try {
			if (step === "read") reports.push({ ok: credentialReport(await storage.read(provider)) });
			else if (step === "list")
				reports.push({ ok: (await storage.list()).map((info) => [info.providerId, info.type ?? null]) });
			else if (step === "modify")
				reports.push({
					ok: credentialReport(
						await storage.modify(provider, async (current) =>
							current === undefined ? { type: "api_key", key } : { ...current, key },
						),
					),
				});
			else if (step === "delete") {
				await storage.delete(provider);
				reports.push({ ok: null });
			} else if (step === "file") reports.push({ ok: readFileSync(authPath, "utf8") });
		} catch (e) {
			reports.push({ error: error(e) });
		}
	}
	return reports;
}

/**
 * packages/mcp's in-memory transport pair sending each JSON-RPC message text of `texts` from the client to the
 * server: {ok: depth of the delivered payload} or {error} per message.
 */
export async function inMemorySend(texts) {
	const { createInMemoryTransportPair } = await import(
		pathToFileURL(join(cache, "packages/mcp/dist/transports/in-memory.js")).href
	);
	const { client, server } = createInMemoryTransportPair();
	const delivered = [];
	server.onMessage((message) => delivered.push(message));
	await client.start();
	await server.start();
	const reports = [];
	for (const text of texts) {
		try {
			await client.send(JSON.parse(text));
			await new Promise((resolve) => setTimeout(resolve, 0));
			const message = delivered.shift();
			reports.push({ ok: depth(message.params ?? message.result ?? message.error?.data) });
		} catch (e) {
			reports.push({ error: error(e) });
		}
	}
	await client.close();
	return reports;
}
