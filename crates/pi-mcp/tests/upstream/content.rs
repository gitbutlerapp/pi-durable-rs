//! Port of packages/mcp/test/content.test.ts at upstream 0b251093e.

mod tollmcontent {
    use pi_mcp::protocol::content::{CallToolResult, ContentBlock, LlmContent, to_llm_content};
    use pretty_assertions::assert_eq;
    use serde_json::{Value, json};

    fn result(value: Value) -> CallToolResult {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn passes_text_and_images_through_and_replaces_other_blocks_with_text() {
        let blocks: Vec<ContentBlock> = serde_json::from_value(json!([
            { "type": "text", "text": "hello", "annotations": { "priority": 1 } },
            { "type": "image", "data": "aW1n", "mimeType": "image/png", "_meta": { "x": 1 } },
            { "type": "audio", "data": "YXVk", "mimeType": "audio/wav" },
            { "type": "resource_link", "uri": "file:///a.txt", "name": "a.txt" },
            { "type": "resource", "resource": { "uri": "file:///b.txt", "text": "inline" } },
            { "type": "resource", "resource": { "uri": "file:///c.png", "mimeType": "image/png", "blob": "Yw==" } },
            { "type": "resource", "resource": { "uri": "file:///d.bin", "blob": "ZA==" } },
        ]))
        .unwrap();
        let content = to_llm_content(&CallToolResult {
            content: blocks,
            ..CallToolResult::default()
        });
        assert_eq!(
            serde_json::to_value(&content).unwrap(),
            json!([
                { "type": "text", "text": "hello" },
                { "type": "image", "data": "aW1n", "mimeType": "image/png" },
                { "type": "text", "text": "[audio audio/wav omitted]" },
                { "type": "text", "text": "a.txt: file:///a.txt" },
                { "type": "text", "text": "inline" },
                { "type": "image", "data": "Yw==", "mimeType": "image/png" },
                { "type": "text", "text": "[binary resource file:///d.bin (unknown type) omitted]" },
            ])
        );
    }

    #[test]
    fn falls_back_to_the_structured_content_as_json_when_there_are_no_blocks() {
        // #10416: structured content may be any JSON value.
        assert_eq!(
            to_llm_content(&result(
                json!({ "content": [], "structuredContent": [1, 2] })
            )),
            Vec::from([LlmContent::text("[\n  1,\n  2\n]")])
        );
        assert_eq!(
            to_llm_content(&result(json!({ "content": [], "structuredContent": null }))),
            Vec::from([LlmContent::text("null")])
        );
        assert_eq!(
            to_llm_content(&result(
                json!({ "content": [], "structuredContent": { "n": 1 } })
            )),
            Vec::from([LlmContent::text("{\n  \"n\": 1\n}")])
        );
        assert_eq!(
            to_llm_content(&result(
                json!({ "content": [{ "type": "text", "text": "n=1" }], "structuredContent": { "n": 1 } })
            )),
            Vec::from([LlmContent::text("n=1")])
        );
    }
}
