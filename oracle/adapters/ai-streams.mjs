// Oracle adapter for crates/pi-ai/tests/diff/main.rs: runs pi-ai's Anthropic Messages and OpenAI Codex Responses
// providers at the pin against canned responses and reports what they did.
//
// The test sends the same request to this adapter and to the Rust providers. Each run gets a fetch that records the
// requests and answers them with the given SSE chunks, and, for Codex WebSocket runs, a WebSocket stub that records
// the connections and answers each sent request with the given frames. The result is JSON text of
// {requests, providerEvents, events, result, websocket}, where each event is a JSON snapshot taken when the provider
// pushed it, since upstream's events all share the one message the provider mutates.
//
// Date.now() and performance.now() are fixed for the whole process, so timestamps and durationMs are the same on both
// sides; the Rust test fixes pi_js::globals the same way.

import { zstdDecompressSync } from "node:zlib";
import * as anthropic from "@earendil-works/pi-ai/api/anthropic-messages";
import * as codex from "@earendil-works/pi-ai/api/openai-codex-responses";
import { getModel } from "@earendil-works/pi-ai/compat";
import { AssistantMessageEventStream } from "@earendil-works/pi-ai/utils/event-stream";
import { normalizeContext } from "@earendil-works/pi-ai/utils/transcript";

/** The fixed `Date.now()`; FIXED_NOW in the Rust test. */
export const FIXED_NOW = 1_767_225_600_000;
Date.now = () => FIXED_NOW;
performance.now = () => 0;

const originalPush = AssistantMessageEventStream.prototype.push;
AssistantMessageEventStream.prototype.push = function (event) {
	originalPush.call(this, event);
	this.__diffEvents ??= [];
	this.__diffEvents.push(snapshot(event));
};

function snapshot(value) {
	return value === undefined ? null : JSON.parse(JSON.stringify(value));
}

const PROVIDERS = {
	"anthropic-messages": anthropic,
	"openai-codex-responses": codex,
};

/** WebSocket runs replace globalThis.WebSocket, so they run one at a time. */
let webSocketTurn = Promise.resolve();

/**
 * Runs JSON.parse(text): {api, entry: "stream" | "streamSimple", model: {provider, id, patch?} or a whole model, context,
 * options, responses: [{status, headers, chunks: [base64], close?}], frames?: [[text]]}. The n-th fetch gets the n-th
 * response (the last one again past the end); the n-th WebSocket send gets the n-th list of frames. `patch` is spread
 * over the catalog model.
 */
export async function run(text) {
	const request = JSON.parse(text);
	if (!request.frames) return runOnce(request);
	const turn = webSocketTurn.then(() => runOnce(request));
	webSocketTurn = turn.catch(() => {});
	return turn;
}

async function runOnce(request) {
	const provider = PROVIDERS[request.api];
	if (!provider) throw new Error(`unknown api ${request.api}`);
	const base = request.model.api ? request.model : getModel(request.model.provider, request.model.id);
	if (!base) throw new Error(`no model ${request.model.provider}/${request.model.id}`);
	const model = request.model.patch ? { ...base, ...request.model.patch } : base;
	const context = normalizeContext(request.context);

	const requests = [];
	const fetch = async (input, init) => {
		const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
		const headers = new Headers(init?.headers);
		requests.push({
			method: init?.method ?? "GET",
			url,
			headers: [...headers.entries()],
			body: decodeBody(init?.body, headers.get("content-encoding")),
		});
		const responses = request.responses ?? [];
		const response = responses[Math.min(requests.length - 1, responses.length - 1)];
		if (!response) return new Response("not found", { status: 404 });
		const chunks = response.chunks.map((chunk) => new Uint8Array(Buffer.from(chunk, "base64")));
		let next = 0;
		const body = new ReadableStream({
			pull(controller) {
				if (next < chunks.length) {
					controller.enqueue(chunks[next++]);
				} else if (response.close !== false) {
					controller.close();
				}
			},
		});
		return new Response(body, { status: response.status ?? 200, headers: response.headers ?? {} });
	};

	const providerEvents = [];
	const options = {
		...request.options,
		fetch,
		onProviderStreamEvent: (event) => {
			providerEvents.push(snapshot(event));
		},
	};

	const websocket = request.frames ? stubWebSocket(request.frames) : undefined;
	try {
		const entry = request.entry === "streamSimple" ? provider.streamSimple : provider.stream;
		const stream = entry(model, context, options);
		for await (const _event of stream) {
			// Drains the stream; the events are recorded when pushed.
		}
		const result = await stream.result();
		return JSON.stringify({
			requests,
			providerEvents,
			events: stream.__diffEvents ?? [],
			result: snapshot(result),
			websocket: websocket?.record,
		});
	} finally {
		if (websocket) {
			codex.closeOpenAICodexWebSocketSessions();
			codex.resetOpenAICodexWebSocketDebugStats();
			websocket.restore();
		}
	}
}

/** A request body as {json, text}, or {text} when it is not JSON. */
function decodeBody(body, encoding) {
	if (body === undefined || body === null) return null;
	let text;
	if (typeof body === "string") text = body;
	else {
		let bytes = body instanceof ArrayBuffer ? new Uint8Array(body) : body;
		if (encoding === "zstd") bytes = zstdDecompressSync(bytes);
		text = Buffer.from(bytes).toString("utf8");
	}
	try {
		return { json: JSON.parse(text), text };
	} catch {
		return { text };
	}
}

/** Replaces globalThis.WebSocket with a mock that answers the n-th sent request with frames[n]. */
function stubWebSocket(frames) {
	const record = { urls: [], headers: [], sent: [] };
	const previous = globalThis.WebSocket;

	class MockWebSocket {
		static CONNECTING = 0;
		static OPEN = 1;
		static CLOSING = 2;
		static CLOSED = 3;
		readyState = MockWebSocket.CONNECTING;
		#listeners = new Map();

		constructor(url, protocols) {
			record.urls.push(String(url));
			const headers =
				protocols && typeof protocols === "object" && !Array.isArray(protocols) ? (protocols.headers ?? {}) : {};
			record.headers.push(
				Object.entries(headers)
					.map(([name, value]) => [name.toLowerCase(), String(value)])
					.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)),
			);
			queueMicrotask(() => {
				this.readyState = MockWebSocket.OPEN;
				this.#dispatch("open", {});
			});
		}

		addEventListener(type, listener) {
			let listeners = this.#listeners.get(type);
			if (!listeners) {
				listeners = new Set();
				this.#listeners.set(type, listeners);
			}
			listeners.add(listener);
		}

		removeEventListener(type, listener) {
			this.#listeners.get(type)?.delete(listener);
		}

		send(data) {
			record.sent.push(JSON.parse(data));
			const reply = frames[record.sent.length - 1] ?? [];
			queueMicrotask(() => {
				for (const frame of reply) this.#dispatch("message", { data: frame });
			});
		}

		close(code, reason) {
			if (this.readyState === MockWebSocket.CLOSED) return;
			this.readyState = MockWebSocket.CLOSED;
			queueMicrotask(() => this.#dispatch("close", { code: code ?? 1000, reason: reason ?? "", wasClean: true }));
		}

		#dispatch(type, event) {
			for (const listener of [...(this.#listeners.get(type) ?? [])]) listener(event);
		}
	}

	globalThis.WebSocket = MockWebSocket;
	return {
		record,
		restore() {
			globalThis.WebSocket = previous;
		},
	};
}
