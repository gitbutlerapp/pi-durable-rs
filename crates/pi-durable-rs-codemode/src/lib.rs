//! Code mode for pi-durable-rs: runs JavaScript a model writes in a QuickJS sandbox. The sandbox is QuickJS compiled
//! to WebAssembly (`wasm/quickjs.wasm` from the npm package quickjs-wasi), which wasmtime runs with limits on memory,
//! stack and time. A script calls the host's tools as async functions, and its output and tool calls come back as a
//! [`CodemodeResult`].

pub mod declarations;
pub mod discovery;
pub mod names;
pub mod portable;
mod ranking;
pub mod runtime;
pub mod source;
pub mod types;
pub mod wasm;

pub use declarations::{
    CodemodeToolDeclaration, DEFAULT_INPUT_SCHEMA_MAX_CHARS, RenderDeclarationsOptions,
    RenderToolSignatureOptions, SchemaToTypeOptions, describe_tool_output, render_declarations,
    render_tool_output_type, render_tool_sample, render_tool_signature, resolve_schema_ref,
    schema_to_type,
};
pub use names::{comparable_name, find_tool_named, pending_namespace_of, to_codemode_identifier};
pub use runtime::execution::{CodemodeSandboxBase, CodemodeSandboxError};
pub use runtime::host::CodemodeSandbox;
pub use runtime::prelude_source::{
    MAX_OUTPUT_CHARS, MAX_OUTPUT_ITEMS, MAX_STORE_TOTAL_CHARS, MAX_STORE_VALUE_CHARS,
};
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
