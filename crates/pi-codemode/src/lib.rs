//! Port of packages/codemode/src/index.ts at upstream 0b251093e.
//!
//! Not ported: `InlineCodemodeSandbox`, `InlineCodemodeSandboxOptions`, `DEFAULT_INTERRUPT_BUDGET`
//! (runtime/inline.ts) and `RemoteCodemodeSandbox`, `serveCodemodeRemote` and the `CodemodeRemote*` types
//! (runtime/remote.ts): out of scope (PLAN.md, "Modules of pi-codemode").
//! Not yet re-exported: `CodemodeSandboxBase` (runtime/execution.rs, task codemode-execution), `CodemodeSandbox`
//! (task codemode-execution), and `MAX_OUTPUT_CHARS`, `MAX_OUTPUT_ITEMS`, `MAX_STORE_TOTAL_CHARS`,
//! `MAX_STORE_VALUE_CHARS` (runtime/prelude_source.rs, task codemode-vm). Those tasks add them here.

pub mod declarations;
pub mod identifier;
pub mod portable;
pub mod runtime;
pub mod source;
pub mod types;
pub mod wasm;

pub use declarations::{
    CodemodeToolDeclaration, DEFAULT_INPUT_SCHEMA_MAX_CHARS, RenderDeclarationsOptions,
    RenderToolSignatureOptions, SchemaToTypeOptions, render_declarations, render_tool_output_type,
    render_tool_sample, render_tool_signature, resolve_schema_ref, schema_to_type,
};
pub use identifier::to_codemode_identifier;
pub use source::{
    CODEMODE_OPTIONS_PREFIX, CODEMODE_SOURCE_GRAMMAR, CodemodeSourceError, CodemodeSourceOptions,
    ParsedCodemodeSource, parse_codemode_source,
};
pub use types::{
    CodemodeCall, CodemodeCallStatus, CodemodeDeclaredGlobal, CodemodeDeclaredTool, CodemodeDuring,
    CodemodeError, CodemodeErrorKind, CodemodeExecuteOptions, CodemodeHostCall, CodemodeJsonSchema,
    CodemodeOutcome, CodemodeOutputItem, CodemodeResult, CodemodeRun, CodemodeRunOptions,
    CodemodeSandboxBaseOptions, CodemodeSandboxOptions, CodemodeStoreWrites, CodemodeTool,
    CodemodeToolContext,
};
pub use wasm::{CodemodeWasmModule, load_quickjs_wasm};
