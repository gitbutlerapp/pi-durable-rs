//! Port of packages/mcp/test/model-content.test.ts at upstream 0b251093e.

mod tomcpmodelcontent {
    use std::sync::{Arc, Mutex};

    use futures::FutureExt;
    use pi_mcp::model_content::{McpModelContentOptions, to_mcp_model_content};
    use pi_mcp::output_limit::{McpOutputData, McpOutputSaver};
    use pi_mcp::protocol::content::{CallToolResult, ContentBlock, LlmContent};
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    fn link() -> ContentBlock {
        serde_json::from_value(json!({
            "type": "resource_link",
            "uri": "docs://guide",
            "name": "guide",
            "title": "The Guide",
            "mimeType": "text/markdown",
            "size": 2048,
            "description": "How to use it",
        }))
        .unwrap()
    }

    fn pdf() -> ContentBlock {
        serde_json::from_value(json!({
            "type": "resource",
            "resource": { "uri": "file:///r/report.pdf", "mimeType": "application/pdf", "blob": "JVBERg==" },
        }))
        .unwrap()
    }

    fn blocks(value: Value) -> CallToolResult {
        CallToolResult {
            content: serde_json::from_value(value).unwrap(),
            ..CallToolResult::default()
        }
    }

    fn with_content(content: Vec<ContentBlock>) -> CallToolResult {
        CallToolResult {
            content,
            ..CallToolResult::default()
        }
    }

    #[tokio::test]
    async fn names_the_read_tool_in_resource_links_when_there_is_one() {
        let options = McpModelContentOptions {
            read_resource_tool: Some("read_mcp_resource".to_string()),
            ..McpModelContentOptions::default()
        };
        assert_eq!(
            to_mcp_model_content("docs", &with_content(Vec::from([link()])), &options).await,
            Vec::from([LlmContent::text(
                "[Resource docs://guide \"The Guide\" (text/markdown, 2.0KB): How to use it. Read it with read_mcp_resource (server \"docs\")]"
            )])
        );
        assert_eq!(
            to_mcp_model_content(
                "docs",
                &blocks(json!([{ "type": "resource_link", "uri": "file:///a", "name": "a" }])),
                &McpModelContentOptions::default()
            )
            .await,
            Vec::from([LlmContent::text("[Resource file:///a \"a\"]")])
        );
    }

    #[tokio::test]
    async fn saves_binary_resources_shows_text_blobs_as_text_and_keeps_images() {
        let saved: Arc<Mutex<Vec<(McpOutputData, String)>>> = Arc::default();
        let recorder = Arc::clone(&saved);
        let save_output: McpOutputSaver = Arc::new(move |data, extension| {
            recorder.lock().unwrap().push((data, extension.clone()));
            async move { Ok(format!("/tmp/saved{extension}")) }.boxed()
        });
        // `Buffer.from('{"a":1}').toString("base64")`.
        let json = "eyJhIjoxfQ==";
        let mut content = Vec::from([pdf()]);
        content.extend(
            serde_json::from_value::<Vec<ContentBlock>>(json!([
                {
                    "type": "resource",
                    "resource": { "uri": "docs://data", "mimeType": "application/json; charset=utf-8", "blob": json },
                },
                { "type": "resource", "resource": { "uri": "docs://logo", "mimeType": "image/png", "blob": "AAAA" } },
                { "type": "resource", "resource": { "uri": "docs://raw", "blob": "AAAA" } },
            ]))
            .unwrap(),
        );
        let options = McpModelContentOptions {
            save_output: Some(save_output),
            ..McpModelContentOptions::default()
        };
        assert_eq!(
            to_mcp_model_content("docs", &with_content(content), &options).await,
            Vec::from([
                LlmContent::text(
                    "[Binary resource file:///r/report.pdf (application/pdf, 4B) saved to /tmp/saved.pdf]"
                ),
                LlmContent::text("{\"a\":1}"),
                LlmContent::image("AAAA", "image/png"),
                LlmContent::text(
                    "[Binary resource docs://raw (unknown type, 3B) saved to /tmp/saved.bin]"
                ),
            ])
        );
        assert_eq!(
            *saved.lock().unwrap(),
            Vec::from([
                (McpOutputData::Bytes(b"%PDF".to_vec()), ".pdf".to_string()),
                // `Buffer.from("AAAA", "base64")`.
                (
                    McpOutputData::Bytes(Vec::from([0, 0, 0])),
                    ".bin".to_string()
                ),
            ])
        );
    }

    #[tokio::test]
    async fn leaves_binary_resources_out_without_a_saver_and_says_why_when_saving_fails() {
        assert_eq!(
            to_mcp_model_content(
                "docs",
                &with_content(Vec::from([pdf()])),
                &McpModelContentOptions::default()
            )
            .await,
            Vec::from([LlmContent::text(
                "[binary resource file:///r/report.pdf (application/pdf) omitted]"
            )])
        );
        let failing: McpOutputSaver = Arc::new(|_, _| async { Err("disk full".into()) }.boxed());
        let options = McpModelContentOptions {
            save_output: Some(failing),
            ..McpModelContentOptions::default()
        };
        assert_eq!(
            to_mcp_model_content("docs", &with_content(Vec::from([pdf()])), &options).await,
            Vec::from([LlmContent::text(
                "[Binary resource file:///r/report.pdf (application/pdf, 4B) could not be saved: disk full]"
            )])
        );
    }

    #[tokio::test]
    async fn shows_structured_content_as_json_when_there_are_no_content_blocks() {
        let result: CallToolResult =
            serde_json::from_value(json!({ "content": [], "structuredContent": [{ "id": 1 }] }))
                .unwrap();
        assert_eq!(
            to_mcp_model_content("docs", &result, &McpModelContentOptions::default()).await,
            Vec::from([LlmContent::text("[\n  {\n    \"id\": 1\n  }\n]")])
        );
    }
}
