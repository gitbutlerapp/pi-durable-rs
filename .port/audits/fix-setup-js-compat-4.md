# Audit of fix-setup-js-compat-4 at b0b467149

I found nothing to fix. The commit changed only crates/pi-ai/src/utils/event_stream.rs and a comment in crates/pi-durable/src/harness/generation.rs.

The fix in event_stream.rs: next() now returns a NextEvent future. If that future is dropped before it returns its event, its Drop gives the event back to the oldest waiting consumer or to the front of the queue. If it was still waiting, it closes its oneshot receiver first, so a later push skips it, and try_recv picks up any event already sent. The Stream impl keeps a pending NextEvent in the iterator, so dropping the iterator gives its event back too. The six new tests cover these paths. The ones that drop a next() future would fail against the old code. a_stream_poll_that_loses_a_select_keeps_its_event and an_iterator_dropped_while_waiting_gives_back_its_event would also have passed before the fix: valid tests, but not regression tests for it.

The other select sites: I read each one at b0b46714900e, and every branch future is cancel-safe or is only dropped when the call ends.
- Websocket and stream loops: openai_codex_responses.rs:1610, 1518 and 2228, and anthropic_messages.rs:1039 use mpsc recv, SplitStream::next or StreamExt::next on a stored body. In the 1610 loop, the sink sends run inside the handler, not in a branch future.
- Child processes: node.rs:2059 uses AsyncRead::read and Child::wait, keeps its deadlines outside the loop and pins the abort future. node.rs:461 and stdio.rs:451 use pinned futures.
- Pinned or cancel-safe futures: codemode.rs:1140 (mpsc recv, FuturesUnordered::next, a pinned result future), generation.rs:1903 (StreamExt::next, and the stored commit future polled through &mut), callback_server.rs:407 (both futures pinned).
- Oneshots and handles: models.rs:1675 (a JoinHandle), model_runtime.rs:998 and client.rs:1069 (oneshots).
- One-off races: streamable_http.rs:477, 535 and 1416, discovery.rs, sign_in.rs, json_request.rs, both utils/abort.rs files, management_http.rs, chord/context/mod.rs:263 and scheduler.rs:1253.

There are no upstream test files, error texts, JSON formats or skip reasons involved in this task, so checks 1 to 3 have nothing to compare.

AUDIT: clean
FINDINGS:
- none
