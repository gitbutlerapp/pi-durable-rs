//! Port of packages/mcp/test/lines.test.ts at upstream 0b251093e.
//!
//! The `Buffer.concat` spy is `JsonRpcLineReader::stdout_joins`, which counts the same joins.

use std::sync::Arc;

use parking_lot::Mutex;
use pi_mcp::protocol::jsonrpc::JsonRpcMessage;
use pi_mcp::transports::lines::{JsonRpcLineReader, JsonRpcLineReaderOptions};
use serde_json::Value;

struct StartedReader {
    reader: JsonRpcLineReader,
    messages: Arc<Mutex<Vec<JsonRpcMessage>>>,
    errors: Arc<Mutex<Vec<String>>>,
}

impl StartedReader {
    fn messages(&self) -> Value {
        serde_json::to_value(&*self.messages.lock()).unwrap()
    }

    fn errors(&self) -> Vec<String> {
        self.errors.lock().clone()
    }
}

fn start_reader(max_message_bytes: Option<usize>) -> StartedReader {
    let messages: Arc<Mutex<Vec<JsonRpcMessage>>> = Arc::default();
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let message_sink = messages.clone();
    let error_sink = errors.clone();
    let reader = JsonRpcLineReader::new(JsonRpcLineReaderOptions {
        max_message_bytes,
        max_stderr_bytes: None,
        on_stderr: None,
        on_message: Box::new(move |message| message_sink.lock().push(message)),
        on_error: Box::new(move |error| error_sink.lock().push(error.to_string())),
    });
    StartedReader {
        reader,
        messages,
        errors,
    }
}

fn feed(reader: &JsonRpcLineReader, bytes: &[u8], chunk_size: usize) {
    for chunk in bytes.chunks(chunk_size) {
        reader.read_stdout(chunk);
    }
}

mod jsonrpclinereader {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::{feed, start_reader};

    #[test]
    fn joins_a_message_split_across_many_chunks_once_when_its_newline_arrives() {
        let started = start_reader(None);
        let text = "x".repeat(1024 * 1024);
        let bytes = format!(
            "{}\n",
            json!({ "jsonrpc": "2.0", "id": 1, "result": { "text": text } })
        );
        feed(&started.reader, bytes.as_bytes(), 4096);
        assert_eq!(started.reader.stdout_joins(), 1);
        assert_eq!(started.errors(), Vec::<String>::new());
        assert_eq!(
            started.messages(),
            json!([{ "jsonrpc": "2.0", "id": 1, "result": { "text": text } }])
        );
    }

    #[test]
    fn handles_multi_byte_characters_crlf_blank_lines_and_several_messages_per_chunk_at_any_split()
    {
        let input = [
            json!({ "jsonrpc": "2.0", "id": 1, "result": { "text": "héllo 🌍" } }).to_string(),
            String::new(),
            format!(
                "{}\r",
                json!({ "jsonrpc": "2.0", "method": "notifications/x" })
            ),
            "not json".to_string(),
            json!({ "jsonrpc": "2.0", "id": 2, "result": {} }).to_string(),
            String::new(),
        ]
        .join("\n");
        let input = input.as_bytes();
        for chunk_size in 1..=input.len() {
            let started = start_reader(None);
            feed(&started.reader, input, chunk_size);
            started.reader.end();
            assert_eq!(
                started.messages(),
                json!([
                    { "jsonrpc": "2.0", "id": 1, "result": { "text": "héllo 🌍" } },
                    { "jsonrpc": "2.0", "method": "notifications/x" },
                    { "jsonrpc": "2.0", "id": 2, "result": {} },
                ])
            );
            assert_eq!(started.errors().len(), 1);
        }
    }

    #[test]
    fn drops_an_oversized_message_and_keeps_reading_the_next_one() {
        let started = start_reader(Some(64));
        let next = json!({ "jsonrpc": "2.0", "id": 2, "result": {} }).to_string();
        feed(&started.reader, "a".repeat(50).as_bytes(), 10);
        feed(
            &started.reader,
            format!("{}\n{next}\n", "a".repeat(50)).as_bytes(),
            10,
        );
        assert_eq!(started.errors()[0], "MCP stdio message exceeds 64 bytes");
        assert_eq!(
            started.messages(),
            json!([{ "jsonrpc": "2.0", "id": 2, "result": {} }])
        );
    }

    #[test]
    fn reports_a_message_without_its_newline_at_the_end() {
        let started = start_reader(None);
        feed(&started.reader, br#"{"jsonrpc":"2.0","#, 4);
        started.reader.end();
        assert_eq!(
            started.errors(),
            vec!["MCP stdio server closed with an incomplete JSON-RPC message".to_string()]
        );
    }
}
