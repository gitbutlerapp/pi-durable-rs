# Audit of diff-ai-streams at 815bdc2cb

I found no real differences in task diff-ai-streams (commit 815bdc2cbc8a), so there is nothing to fix.

- **Source:** the commit only changes `now_ms()` in `anthropic_messages.rs` and `openai_responses_shared.rs` to call `pi_js::globals::date_now()`. That reads the system clock unless a test replaces the globals, the same value as upstream's `Date.now()`. No error text or JSON output changes.
- **Skips:** `crates/pi-ai/tests/diff/streams.rs` has no `#[ignore]` and no `// skip:`. This is a tool task with no upstream test cases of its own.
- **What the test compares:** each request's method, URL, all headers and exact body text; the parsed provider events; each pushed event and the final message, also as JSON text so key order counts. For WebSocket runs it also compares the URLs, headers and sent requests. It reports missing keys, extra keys and differing array lengths, and fails if upstream pushed no events.
- **Changes to upstream's output before comparing:** the `User-Agent` runtime becomes `rust` and lone surrogates become U+FFFD (both documented deviations), and UUIDv7 random bits are masked on both sides.
- **Masking:** the notes asked to mask auth values. The fixtures hold only fake keys, so the test compares the raw values, which is the stronger check.
- **Parallel tests:** WebSocket tests can't overwrite each other's stub, because `stub_global_web_socket` holds a lock until its guard drops, as the upstream adapter's `webSocketTurn` queue does.
- **Upstream run of every fixture:** I fed all 52 fixtures (whole variant) through `oracle/runner.mjs`. Each result matches its fixture's description, so none passes only because both sides fail the same way. I also checked `codex/hello` and `anthropic/malformed-tool-json` against upstream's canned events, and both match.

AUDIT: clean
FINDINGS:
- none
