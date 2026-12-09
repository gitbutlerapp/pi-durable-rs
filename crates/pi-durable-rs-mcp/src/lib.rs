//! A Model Context Protocol (MCP) client for pi-durable-rs: the client, the stdio, pipe and streamable HTTP
//! transports, OAuth for HTTP servers, server configuration, and the conversion of tools and results for a model.
//!
//! The modules are public, and the `pub use` lines re-export the crate's main items. `McpAuthRequiredError` and
//! `McpSessionExpiredError` are kinds of `McpHttpError`: `McpHttpErrorKind::AuthRequired` and
//! `McpHttpErrorKind::SessionExpired`, re-exported next to it.
//!
//! # Features
//!
//! - `test-hooks`: unstable, and only for the tests of this workspace. It adds test hooks, the stdout join counter of
//!   `JsonRpcLineReader`, which these docs hide. It has no semver guarantee and may change or go away in any release.

pub mod auth_provider;
pub mod client;
pub mod config;
pub mod config_schema;
pub mod input_schema;
pub mod model_content;
pub mod naming;
pub mod oauth;
pub mod output_limit;
pub mod protocol;
pub mod result_schema;
pub mod testing;
pub mod transports;

pub use crate::auth_provider::{AuthProvider, McpFetch, UnauthorizedContext};
pub use crate::client::{
    McpClient, McpClientOptions, McpExtensionResultHandler, McpInitializeRejectedError,
    McpRequestOptions, McpSubscription,
};
pub use crate::config::{
    McpHttpServerConfig, McpOAuthConfig, McpServerConfig, McpServerConfigOptions,
    McpServerConfigResult, McpStdioServerConfig, is_mcp_server_override,
    validate_mcp_server_config,
};
pub use crate::input_schema::{is_mcp_input_schema_declarable, normalize_mcp_input_schema};
pub use crate::model_content::{McpModelContentOptions, to_mcp_model_content};
pub use crate::naming::{create_mcp_tool_name, mcp_namespace, mcp_server_summary};
pub use crate::output_limit::{
    LimitedMcpContent, MCP_OUTPUT_MAX_BYTES, McpOutputSaver, limit_mcp_content,
};
pub use crate::protocol::content::{
    AudioContent, BlobResourceContents, CallToolResult, ContentAnnotations, ContentBlock,
    EmbeddedResourceContent, ImageContent, LlmContent, ResourceLinkContent, TextContent,
    TextResourceContents, to_llm_content,
};
pub use crate::protocol::jsonrpc::{
    JSON_RPC_ERROR_CODES, JsonRpcErrorObject, JsonRpcErrorResponse, JsonRpcId, JsonRpcMessage,
    JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, JsonRpcSuccessResponse, McpAbortError,
    McpConnectionClosedError, McpError, McpTimeoutError, is_json_rpc_notification,
    is_json_rpc_request, is_json_rpc_response, parse_json_rpc_message,
};
pub use crate::protocol::types::{
    CancelledNotification, ClientCapabilities, Implementation, InitializeParams, InitializeResult,
    LATEST_PROTOCOL_VERSION, ListResourceTemplatesResult, ListResourcesResult, ListToolsResult,
    LoggingLevel, McpProtocolMode, ProgressNotification, ReadResourceResult, Resource,
    ResourceTemplate, Root, STATELESS_PROTOCOL_VERSION, SUPPORTED_PROTOCOL_VERSIONS,
    ServerCapabilities, SubscriptionFilter, SupportedProtocolVersion, Tool, ToolAnnotations,
    ToolExecution,
};
pub use crate::result_schema::create_mcp_result_schema;
pub use crate::transports::pipe::{McpPipe, McpPipeHandlers, PipeTransport, PipeTransportOptions};
pub use crate::transports::stdio::{StdioTransport, StdioTransportOptions};
/// `McpHttpError`, `McpAuthRequiredError` and `McpSessionExpiredError` are one `McpHttpError` type whose
/// `McpHttpErrorKind` says which class it is (`AuthRequired` is `McpAuthRequiredError`, `SessionExpired`
/// `McpSessionExpiredError`).
pub use crate::transports::streamable_http::{
    McpHttpError, McpHttpErrorKind, StreamableHttpTransport, StreamableHttpTransportOptions,
};
pub use crate::transports::transport::{
    McpTransport, McpTransportCloseListener, McpTransportErrorListener,
    McpTransportMessageListener, McpTransportSendOptions,
};
