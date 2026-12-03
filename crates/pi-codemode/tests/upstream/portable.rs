//! Port of packages/codemode/test/portable.test.ts at upstream 0b251093e.
//!
//! Partial (tasks.toml): every case tests `InlineCodemodeSandbox` (runtime/inline.ts) or `RemoteCodemodeSandbox`
//! (runtime/remote.ts). Both are out of scope (PLAN.md, "Modules of pi-codemode": Cloudflare and runtimes without
//! threads), so each case is an out-of-scope skip.

mod inlinecodemodesandbox {
    // skip: fails a script that computes past its interrupt budget as a timeout: out-of-scope: InlineCodemodeSandbox (runtime/inline.ts) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
    // skip: counts the budget across waits on tools: out-of-scope: InlineCodemodeSandbox (runtime/inline.ts) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
}

mod remotecodemodesandbox {
    // skip: runs tools in the caller and the script on the remote: out-of-scope: RemoteCodemodeSandbox (runtime/remote.ts, Cloudflare) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
    // skip: batches output instead of making one exchange per line: out-of-scope: RemoteCodemodeSandbox (runtime/remote.ts, Cloudflare) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
    // skip: caps the interrupt budget and memory at the remote's limits: out-of-scope: RemoteCodemodeSandbox (runtime/remote.ts, Cloudflare) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
    // skip: tells the remote to stop when the caller aborts: out-of-scope: RemoteCodemodeSandbox (runtime/remote.ts, Cloudflare) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
    // skip: reports a failing or vanishing remote as a sandbox error: out-of-scope: RemoteCodemodeSandbox (runtime/remote.ts, Cloudflare) is not ported; the app runs scripts in the Node CodemodeSandbox (server/src/app.ts) and pi-durable imports only types from /portable
}
