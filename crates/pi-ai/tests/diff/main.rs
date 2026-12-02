//! Differential tests against TypeScript at the pin through pi-oracle.
//!
//! Anthropic Messages and OpenAI Codex Responses: stream parsing and request shapes. Each fixture in
//! `fixtures/streams/` names a model, a context, options and the response a server sends (SSE events, or WebSocket
//! frames per sent request). The test runs it through upstream's provider (oracle/adapters/ai-streams.mjs) and through
//! the Rust one, each with a `fetch` that records the requests and answers with the same bytes in the same chunks,
//! and compares:
//!
//! - the requests: method, URL, headers and body (a zstd body decompressed), all as sent; the fixtures hold no real
//!   credentials, so no value is masked;
//! - the parsed provider events (`onProviderStreamEvent`);
//! - every `AssistantMessageEvent` as it was pushed, its `partial` included;
//! - the final `AssistantMessage`, as JSON text, so its key order counts too;
//! - for WebSocket fixtures, the URLs, the headers the provider asks for (the handshake's own headers left out) and
//!   the requests it sends.
//!
//! An SSE fixture runs in several chunkings made from its body (`Variant`): whole, a chunk per line, 7 and 1 byte
//! chunks (which cut UTF-8 sequences), CRLF line ends, and bodies that end early after half the events or in the
//! middle of one. Two property tests cut the bodies of a few fixtures at random places, with LF or CRLF line ends
//! (`PROPTEST_CASES` cases each, 2000 by default). `Date.now()` and `performance.now()` are fixed on both sides
//! (`FIXED_NOW`).
//!
//! Upstream's output is adjusted for the port's documented deviations before the comparison: the `User-Agent` names
//! the runtime `rust` (utils/identity.rs), and a lone surrogate is U+FFFD (PORTING.md). UUIDv7 request ids keep their
//! time and lose their random bits on both sides. `PI_DIFF_DUMP=1` prints both outputs of every run.
//!
//! Recorded real traffic needs credentials and is not here (PLAN.md, section 5, "Provider streams"). The fixtures'
//! format is in fixtures/streams/README.md.

mod streams;
