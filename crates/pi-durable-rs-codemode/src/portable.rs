//! What a host that runs no sandbox of its own uses: the identifier mapping and the types.

pub use crate::names::{
    comparable_name, find_tool_named, pending_namespace_of, to_codemode_identifier,
};
pub use crate::runtime::execution::CodemodeSandboxBase;
pub use crate::runtime::prelude_source::{
    MAX_OUTPUT_CHARS, MAX_OUTPUT_ITEMS, MAX_STORE_TOTAL_CHARS, MAX_STORE_VALUE_CHARS,
};
pub use crate::runtime::protocol::{HostToWorkerMessage, VmStartData, WorkerToHostMessage};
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
