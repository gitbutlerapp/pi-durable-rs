//! Port of packages/mcp/src/transports/lines.ts at upstream 0b251093e.
//!
//! Deviations:
//! - The reader's methods take `&self`: its buffers sit behind a lock, and the callbacks run after the lock is
//!   released, so a callback may read `stderr()` or feed the reader again.
//! - `onError(unknown)` receives a `McpTransportError`.
//! - `stdout_joins()` counts the joins of a pending message's chunks, which upstream's test observes by spying
//!   on `Buffer.concat`.

use std::sync::Arc;

use parking_lot::Mutex;

use crate::protocol::jsonrpc::{JsonRpcMessage, parse_json_rpc_message};
use crate::transports::transport::{DEFAULT_MAX_MESSAGE_BYTES, McpTransportError};

const DEFAULT_MAX_STDERR_BYTES: usize = 64 * 1024;

pub type JsonRpcLineStderrListener = Arc<dyn Fn(&str) + Send + Sync>;

pub struct JsonRpcLineReaderOptions {
    pub max_message_bytes: Option<usize>,
    pub max_stderr_bytes: Option<usize>,
    /// Every stderr chunk, decoded as UTF-8.
    pub on_stderr: Option<JsonRpcLineStderrListener>,
    pub on_message: Box<dyn Fn(JsonRpcMessage) + Send + Sync>,
    pub on_error: Box<dyn Fn(McpTransportError) + Send + Sync>,
}

/// Reads a program's output as MCP's stdio framing: newline-delimited JSON-RPC messages on stdout, and a bounded
/// tail of stderr for diagnostics.
pub struct JsonRpcLineReader {
    options: JsonRpcLineReaderOptions,
    state: Mutex<LineReaderState>,
}

#[derive(Default)]
struct LineReaderState {
    /// The bytes of the incomplete message received so far.
    stdout_chunks: Vec<Vec<u8>>,
    stdout_pending_bytes: usize,
    stderr_buffer: Vec<u8>,
    #[cfg(feature = "test-hooks")]
    stdout_joins: usize,
}

impl JsonRpcLineReader {
    pub fn new(options: JsonRpcLineReaderOptions) -> JsonRpcLineReader {
        JsonRpcLineReader {
            options,
            state: Mutex::new(LineReaderState::default()),
        }
    }

    /// The last `max_stderr_bytes` of stderr.
    pub fn stderr(&self) -> String {
        String::from_utf8_lossy(&self.state.lock().stderr_buffer).into_owned()
    }

    /// How many times the chunks of a pending message were joined.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn stdout_joins(&self) -> usize {
        self.state.lock().stdout_joins
    }

    /// Takes the next stdout bytes and reports every complete message, or the error parsing it. Bytes of an
    /// incomplete message are kept as chunks and joined once when its newline arrives, so a large message that
    /// arrives in many chunks is copied and scanned only once.
    pub fn read_stdout(&self, chunk: &[u8]) {
        let max_message_bytes = self
            .options
            .max_message_bytes
            .unwrap_or(DEFAULT_MAX_MESSAGE_BYTES);
        let mut results = Vec::new();
        {
            let mut state = self.state.lock();
            let data = chunk;
            let mut start = 0;
            loop {
                let Some(newline) = data[start..]
                    .iter()
                    .position(|&byte| byte == b'\n')
                    .map(|offset| start + offset)
                else {
                    if start < data.len() {
                        // Copied, since the caller may reuse the chunk's memory.
                        state.stdout_chunks.push(data[start..].to_vec());
                        state.stdout_pending_bytes += data.len() - start;
                    }
                    if state.stdout_pending_bytes > max_message_bytes {
                        state.stdout_chunks = Vec::new();
                        state.stdout_pending_bytes = 0;
                        results.push(Err(exceeds(max_message_bytes)));
                    }
                    break;
                };
                let mut joined;
                let mut line = &data[start..newline];
                if !state.stdout_chunks.is_empty() {
                    let chunks = std::mem::take(&mut state.stdout_chunks);
                    joined = Vec::with_capacity(state.stdout_pending_bytes + line.len());
                    for chunk in &chunks {
                        joined.extend_from_slice(chunk);
                    }
                    joined.extend_from_slice(line);
                    line = &joined;
                    state.stdout_pending_bytes = 0;
                    #[cfg(feature = "test-hooks")]
                    {
                        state.stdout_joins += 1;
                    }
                }
                start = newline + 1;
                if line.len() > max_message_bytes {
                    results.push(Err(exceeds(max_message_bytes)));
                    continue;
                }
                let decoded = String::from_utf8_lossy(line);
                let text = decoded.strip_suffix('\r').unwrap_or(&decoded);
                if pi_js::trim(text).is_empty() {
                    continue;
                }
                results.push(
                    pi_js::json_parse(text)
                        .map_err(McpTransportError::from)
                        .and_then(|value| {
                            let message = parse_json_rpc_message(&value);
                            // The text may nest deeper than `Value`'s recursive drop fits on the stack.
                            pi_js::drop_deep(value);
                            message.map_err(McpTransportError::from)
                        }),
                );
            }
        }
        for result in results {
            match result {
                Ok(message) => (self.options.on_message)(message),
                Err(error) => (self.options.on_error)(error),
            }
        }
    }

    /// Takes the next stderr bytes into the tail and passes them to `on_stderr`.
    pub fn read_stderr(&self, chunk: &[u8]) {
        let max_stderr_bytes = self
            .options
            .max_stderr_bytes
            .unwrap_or(DEFAULT_MAX_STDERR_BYTES);
        {
            let mut state = self.state.lock();
            state.stderr_buffer.extend_from_slice(chunk);
            if state.stderr_buffer.len() > max_stderr_bytes {
                let excess = state.stderr_buffer.len() - max_stderr_bytes;
                state.stderr_buffer.drain(..excess);
            }
        }
        if let Some(on_stderr) = &self.options.on_stderr {
            on_stderr(&String::from_utf8_lossy(chunk));
        }
    }

    /// Ends stdout: a message without its newline is reported as an error and dropped.
    pub fn end(&self) {
        let incomplete = {
            let mut state = self.state.lock();
            let chunks = std::mem::take(&mut state.stdout_chunks);
            state.stdout_pending_bytes = 0;
            !pi_js::trim(&String::from_utf8_lossy(&chunks.concat())).is_empty()
        };
        if incomplete {
            (self.options.on_error)(McpTransportError::message(
                "MCP stdio server closed with an incomplete JSON-RPC message",
            ));
        }
    }
}

fn exceeds(max_message_bytes: usize) -> McpTransportError {
    McpTransportError::message(format!(
        "MCP stdio message exceeds {max_message_bytes} bytes"
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;

    use serde_json::{Value, json};

    use super::{JsonRpcLineReader, JsonRpcLineReaderOptions};
    use crate::protocol::jsonrpc::{JsonRpcMessage, JsonRpcResponse};

    #[test]
    fn keeps_the_last_stderr_bytes() {
        let errors: Arc<Mutex<Vec<String>>> = Arc::default();
        let sink = errors.clone();
        let reader = JsonRpcLineReader::new(JsonRpcLineReaderOptions {
            max_message_bytes: None,
            max_stderr_bytes: Some(4),
            on_stderr: None,
            on_message: Box::new(|_| {}),
            on_error: Box::new(move |error| sink.lock().push(error.to_string())),
        });
        reader.read_stderr(b"abcdef");
        assert_eq!(reader.stderr(), "cdef");
        reader.read_stdout(b"{}\n");
        assert_eq!(*errors.lock(), vec!["Invalid JSON-RPC message".to_string()]);
    }

    /// How many arrays and objects `value` nests inside one another, found without recursion.
    fn depth_of(value: &Value) -> usize {
        let mut deepest = 0;
        let mut stack = vec![(value, 1)];
        while let Some((value, level)) = stack.pop() {
            let children: Vec<&Value> = match value {
                Value::Array(items) => items.iter().collect(),
                Value::Object(members) => members.values().collect(),
                _ => continue,
            };
            deepest = deepest.max(level);
            stack.extend(children.into_iter().map(|child| (child, level + 1)));
        }
        deepest
    }

    /// What the reader delivers for `text`, in the form of `readLines` in oracle/adapters/json-depth.mjs. Each
    /// message is dropped without recursion once reported.
    fn read_lines_report(text: &str) -> Value {
        let reports: Arc<Mutex<Vec<Value>>> = Arc::default();
        let messages = reports.clone();
        let errors = reports.clone();
        let reader = JsonRpcLineReader::new(JsonRpcLineReaderOptions {
            max_message_bytes: None,
            max_stderr_bytes: None,
            on_stderr: None,
            on_message: Box::new(move |message| {
                let (kind, id, method, payload) = match message {
                    JsonRpcMessage::Request(request) => (
                        "request",
                        request.id.to_value(),
                        json!(request.method),
                        request.params,
                    ),
                    JsonRpcMessage::Notification(notification) => (
                        "notification",
                        Value::Null,
                        json!(notification.method),
                        notification.params,
                    ),
                    JsonRpcMessage::Response(JsonRpcResponse::Success(response)) => (
                        "response",
                        response.id.to_value(),
                        Value::Null,
                        Some(response.result),
                    ),
                    JsonRpcMessage::Response(JsonRpcResponse::Error(_)) => {
                        unreachable!("no error responses here")
                    }
                };
                let payload = payload.unwrap_or(Value::Null);
                messages.lock().push(json!({
                    "kind": kind,
                    "id": id,
                    "method": method,
                    "depth": depth_of(&payload),
                }));
                pi_js::drop_deep(payload);
            }),
            on_error: Box::new(move |error| {
                errors.lock().push(json!({ "error": error.to_string() }))
            }),
        });
        reader.read_stdout(text.as_bytes());
        Value::Array(std::mem::take(&mut *reports.lock()))
    }

    #[test]
    fn messages_nested_1_000_and_100_000_levels_deep_arrive_as_upstream_delivers_them() {
        for depth in [1_000, 100_000] {
            let deep = format!("{}{}", "[".repeat(depth - 1), "]".repeat(depth - 1));
            let text = [
                format!(
                    r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"a":{deep}}}}}"#
                ),
                format!(
                    r#"{{"jsonrpc":"2.0","method":"notifications/x","params":{{"a":{deep}}}}}"#
                ),
                format!(r#"{{"jsonrpc":"2.0","id":"r","result":{{"a":{deep}}},"extra":{deep}}}"#),
                format!(r#"{{"jsonrpc":"2.0","id":2,"extra":{deep}}}"#),
                format!("[{deep}"),
                String::new(),
            ]
            .join("\n");
            let report = read_lines_report(&text);
            assert_eq!(report[0]["depth"], json!(depth), "{depth}");
            let upstream = pi_oracle::Oracle::shared()
                .call("./adapters/json-depth.mjs", "readLines", &[json!(text)])
                .unwrap();
            assert_eq!(report, upstream, "{depth}");
        }
    }
}
