# Audit of fix-fix-ai-auth-1-1 at 06cfd2b83

I found nothing to report for commit 06cfd2b83939. It changed only abort-listener cleanup code, and none of the auth source or test files.

- The leak fix holds. In `Waiters::add`, `CodemodeCall::execute`, `CodemodeSandboxBase::execute` and `CombinedAbortSignal`, a future dropped before it finishes now removes its abort listener. A future that runs to the end behaves as upstream's does.
- No deadlocks. `AbortController::abort` takes the listeners out of the signal's lock before running them. Each guard is dropped after the `WaiterSets` lock is released. The new drop-only paths (a withdrawn wait, an execution aborted on drop) run only when the future is dropped, never while someone still awaits it.
- The new tests are valid. Each one counts listeners on the caller's signal after the drop and would fail on the old code.
- The sites left as they were are right to stay. In chord `watch.rs`, the MCP pending request and `callback_server.rs`, the listener lives exactly as long as its owner. `resolve.rs` already used a guard.
- Errors and JSON are unchanged. The only new text is "Execution aborted", which is upstream's default abort message and only appears on a result nobody reads.
- The ignore reasons are true. The 8 `#[ignore = "phase 7: ..."]` tests in `oauth_auth.rs` need the xai, github-copilot, openrouter, openai-chatgpt and kimi-coding OAuth flows and the openai and github-copilot providers. None of these exist in Rust at this commit. `sync/paths.toml` classes them as "later" (phase 7: other providers and OAuth flows).

AUDIT: clean
FINDINGS:
- none
