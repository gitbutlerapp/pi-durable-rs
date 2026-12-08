# Provider stream fixtures

Synthetic Anthropic Messages and OpenAI Codex Responses streams for the removed differential tests in
`crates/pi-ai/tests/diff/streams.rs`, which ran each one through upstream's provider under Node and the Rust one and
compared the requests, the parsed provider events, every pushed event and the final message. No test reads them now.

- `anthropic/`, `codex/`: stream parsing. Most come from the canned events of upstream's
  `anthropic-sse-parsing.test.ts` and `openai-codex-stream.test.ts`; the rest add edge cases (unicode, SSE comments and
  fields, error events, refusals, retries).
- `requests/`: request shapes. Each sends a context and options and gets a short stream back.

A fixture is a JSON object:

| Field | Meaning |
| --- | --- |
| `api` | `anthropic-messages` or `openai-codex-responses` |
| `entry` | `stream` (default) or `streamSimple` |
| `model` | `{provider, id, patch?}` from the catalog, `patch` spread over it, or a whole model with an `api` field |
| `context` | The `Context` before `normalizeContext` |
| `options` | Stream options as JSON; the test adds `fetch` and `onProviderStreamEvent` |
| `sse` | The events of the body: `{lines?, event?, data}` with `data` JSON, or `raw` text for `data` |
| `body` | Raw body text instead of `sse` |
| `status`, `responseHeaders` | The response's status (200) and headers (`content-type: text/event-stream`) |
| `before` | Responses to earlier attempts: `{status, headers, body}` |
| `trailingBlankLine` | `false` drops the blank line after the last event |
| `close` | `false` keeps the body open after its chunks |
| `variants` | The chunkings to run (`Variant` in the test); all of them by default |
| `frames` | For WebSocket runs instead of `sse`: the frames answering each sent request |

None holds a real credential. Streams recorded from real traffic need credentials and are not here yet.
