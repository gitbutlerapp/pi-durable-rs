//! Port of packages/codemode/src/portable.ts at upstream 0b251093e.
//!
//! Upstream's entry for sandboxes that need no Node built-ins. In Rust it re-exports what such a host uses: the
//! identifier mapping and the types.
//!
//! Not ported: `InlineCodemodeSandbox`, `InlineCodemodeSandboxOptions`, `DEFAULT_INTERRUPT_BUDGET`
//! (runtime/inline.ts): runtimes without threads are out of scope (PLAN.md, "Modules of pi-codemode").
//! Not ported: `RemoteCodemodeSandbox`, `serveCodemodeRemote` and the `CodemodeRemote*` types (runtime/remote.ts):
//! the Cloudflare remote sandbox is out of scope (PLAN.md, "Modules of pi-codemode").
//! Not yet re-exported: `CodemodeSandboxBase` (runtime/execution.rs, task codemode-execution), `MAX_OUTPUT_CHARS`,
//! `MAX_OUTPUT_ITEMS`, `MAX_STORE_TOTAL_CHARS`, `MAX_STORE_VALUE_CHARS` (runtime/prelude_source.rs) and
//! `HostToWorkerMessage`, `VmStartData`, `WorkerToHostMessage` (runtime/protocol.rs, both task codemode-vm). Those
//! tasks add them here when they port the items.

pub use crate::identifier::to_codemode_identifier;
pub use crate::types::{
    CodemodeCall, CodemodeCallStatus, CodemodeDeclaredGlobal, CodemodeDeclaredTool, CodemodeDuring,
    CodemodeError, CodemodeErrorKind, CodemodeExecuteOptions, CodemodeHostCall, CodemodeJsonSchema,
    CodemodeOutcome, CodemodeOutputItem, CodemodeResult, CodemodeRun, CodemodeRunOptions,
    CodemodeSandboxBaseOptions, CodemodeStoreWrites, CodemodeTool, CodemodeToolContext,
};
pub use crate::wasm::CodemodeWasmModule;

#[cfg(test)]
mod tests {
    use super::to_codemode_identifier;

    #[test]
    fn re_exports_the_identifier_mapping() {
        assert_eq!(to_codemode_identifier("remote-api"), "remote_api");
    }
}
