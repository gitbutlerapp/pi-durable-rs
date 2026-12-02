# Audit of ai-codex-src at 6cc4a3286

I found four differences from upstream and two races in the WebSocket session cache. I made no changes. Line numbers refer to the copy of the file in `.port/audit/ai-codex-src`.

The rest matches upstream:
- **Request body:** the key order, the `max_output_tokens` clamp, the reasoning effort rules (including `thinkingLevelMap` null vs missing), the default text verbosity and tool choice.
- **Headers:** both SSE and WebSocket headers.
- **Error texts and codes:** the Codex error names and codes reported in diagnostics.
- **Transport fallback and continuation:** the transport-failure diagnostic details and their order, the SSE fallback and retry rules, and the `previous_response_id` continuation.
- **Debug stats.**
- **`max_thinking.rs`:** the tests had their `#[ignore]` removed, and they keep upstream's assertions.

There are no `// skip:` comments. The Codex-specific upstream tests (`openai-codex-stream.test.ts`) are not part of this task.

AUDIT: findings
FINDINGS:
- [error-text] crates/pi-ai/src/api/openai_codex_responses.rs:935: when the body breaks off while `response.text()` reads an error response, upstream (undici) throws `TypeError: terminated` with the socket error as its cause, so `errorMessage` reads `terminated: other side closed (UND_ERR_SOCKET)`. Rust wraps the reqwest error in `SdkError::fetch_failed`, which reads `fetch failed: ...`. `anthropic_messages.rs:1052` already builds the `terminated` error for this case. The doc comments at line 17 and on `SdkError::fetch_failed` in `crates/pi-ai/src/utils/error_body.rs` wrongly say that undici's error while reading a body is `fetch failed`.
- [error-text] crates/pi-ai/src/api/openai_codex_responses.rs:1518: this is the same `terminated` problem when the SSE body breaks off mid-stream in `parseSSE`'s `reader.read()`. Rust reports `fetch failed` here as well.
- [error-text] crates/pi-ai/src/api/openai_codex_responses.rs:780: upstream rebuilds the error response with `statusText: response.statusText`. For an empty error body, `parseErrorResponse` uses the server's reason phrase, or `"Request failed"` when `statusText` is `""` (a custom `fetch` Response or HTTP/2). Rust always passes `status.canonical_reason()`, so an empty 500 body gives `Internal Server Error` where upstream gives `Request failed` or the server's own reason phrase.
- [missing-check] crates/pi-ai/src/api/openai_codex_responses.rs:1382: upstream `mapCodexEvents` skips any event whose type is falsy (`if (!type) continue`), including `type: ""`. Rust skips only a missing or non-string type, so it yields `{"type":""}`. On the WebSocket path that event triggers `onStart`: Rust pushes `start`, marks the WebSocket as started and turns off the SSE fallback, all on an event upstream ignores.
- [bug] crates/pi-ai/src/api/openai_codex_responses.rs:2010: `acquire_websocket` reads `busy` under one lock (lines 2010-2016) and sets `busy = true` under a second lock at line 2021. Two requests on the same session and account, on a multi-threaded runtime, can both see `busy == false` and both take the cached socket. Each then sends `response.create` on it, and one stream reads the other's events. JavaScript reads and sets the flag with no await in between. The check and the set need to happen in one critical section.
- [bug] crates/pi-ai/src/api/openai_codex_responses.rs:1868: the idle-expiry timer checks `busy` after its sleep and then closes the socket and removes the entry. Aborting a tokio task after its sleep has finished does not stop it. If `acquire_websocket` aborts the timer (line 2013) and marks the entry busy in that window, the timer closes a socket a request just took. Upstream's `clearTimeout` guarantees the callback never runs. The timer should check, under the state lock, that it is still the entry's current timer and that the entry is not busy before closing.
