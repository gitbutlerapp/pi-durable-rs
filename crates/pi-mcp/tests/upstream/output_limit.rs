//! Port of packages/mcp/test/output-limit.test.ts at upstream 0b251093e.

use pi_mcp::protocol::content::LlmContent;

fn image() -> LlmContent {
    LlmContent::image("AAAA", "image/png")
}

fn text_of(content: &[LlmContent]) -> &str {
    match content.first() {
        Some(LlmContent::Text { text }) => text,
        Some(LlmContent::Image { .. }) | None => panic!("expected a text block first"),
    }
}

/// `/…(\d+) chars truncated…/`: the marker and its number.
fn truncation_marker(text: &str) -> Option<(String, usize)> {
    let mut rest = text;
    while let Some(start) = rest.find('…') {
        let after = &rest[start + '…'.len_utf8()..];
        let digits = after.bytes().take_while(u8::is_ascii_digit).count();
        if digits > 0 && after[digits..].starts_with(" chars truncated…") {
            let marker = format!("…{} chars truncated…", &after[..digits]);
            return Some((marker, after[..digits].parse().unwrap()));
        }
        rest = after;
    }
    None
}

mod limitmcpcontent {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use futures::FutureExt;
    use pi_mcp::output_limit::{
        MCP_OUTPUT_MAX_BYTES, McpOutputData, McpOutputSaver, limit_mcp_content,
    };
    use pi_mcp::protocol::content::LlmContent;
    use pretty_assertions::assert_eq;

    use super::{image, text_of, truncation_marker};

    #[tokio::test]
    async fn returns_content_within_the_limit_as_it_is_without_saving() {
        let content = Vec::from([LlmContent::text("x".repeat(MCP_OUTPUT_MAX_BYTES)), image()]);
        let expected = content.clone();
        let buffer = content.as_ptr();
        let saves = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&saves);
        let save_output: McpOutputSaver = Arc::new(move |_, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Ok("/tmp/full.txt".to_string()) }.boxed()
        });
        let limited = limit_mcp_content(content, Some(&save_output)).await;
        assert_eq!(limited.content, expected);
        assert_eq!(limited.full_output_path, None);
        // `toBe`: the same array.
        assert_eq!(limited.content.as_ptr(), buffer);
        assert_eq!(saves.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn cuts_the_middle_of_longer_text_saves_the_full_text_and_keeps_images() {
        let full = (0..3000)
            .map(|index| format!("line {}", index + 1))
            .collect::<Vec<_>>()
            .join("\n");
        let saved: Arc<Mutex<Vec<(McpOutputData, String)>>> = Arc::default();
        let recorder = Arc::clone(&saved);
        let save_output: McpOutputSaver = Arc::new(move |data, extension| {
            recorder.lock().unwrap().push((data, extension));
            async { Ok("/tmp/full.txt".to_string()) }.boxed()
        });
        let split = 100 + full[100..].find('\n').unwrap();
        let limited = limit_mcp_content(
            Vec::from([
                LlmContent::text(&full[..split]),
                image(),
                LlmContent::text(&full[split + 1..]),
            ]),
            Some(&save_output),
        )
        .await;
        // Text blocks are joined with newlines before the limit applies.
        assert_eq!(
            *saved.lock().unwrap(),
            Vec::from([(McpOutputData::Text(full.clone()), ".txt".to_string())])
        );
        assert_eq!(limited.full_output_path.as_deref(), Some("/tmp/full.txt"));
        assert_eq!(limited.content.len(), 2);
        assert_eq!(limited.content[1], image());
        let text = text_of(&limited.content);
        let start = format!(
            "Warning: truncated output (original token count: {})\nTotal output lines: 3000\n\nline 1\nline 2\n",
            full.len().div_ceil(4)
        );
        assert!(text.starts_with(&start), "{text}");
        assert!(truncation_marker(text).is_some());
        assert!(
            text.ends_with("line 3000\n\n[Full output: /tmp/full.txt (read it with offset/limit)]")
        );
        assert!(text.len() < MCP_OUTPUT_MAX_BYTES + 1024);
    }

    #[tokio::test]
    async fn reports_a_failed_save_and_names_no_file_without_a_saver() {
        let content = Vec::from([LlmContent::text("y".repeat(MCP_OUTPUT_MAX_BYTES + 1))]);
        let failing: McpOutputSaver = Arc::new(|_, _| async { Err("disk full".into()) }.boxed());
        let failed = limit_mcp_content(content.clone(), Some(&failing)).await;
        assert_eq!(failed.full_output_path, None);
        assert!(
            text_of(&failed.content).ends_with("\n\n[Could not save the full output: disk full]")
        );

        let unsaved = limit_mcp_content(content, None).await;
        assert_eq!(unsaved.full_output_path, None);
        // `/^Warning: truncated output .*…\d+ chars truncated…y+$/s`.
        let text = text_of(&unsaved.content);
        assert!(text.starts_with("Warning: truncated output "));
        let (marker, _) = truncation_marker(text).unwrap();
        let tail = &text[text.rfind(&marker).unwrap() + marker.len()..];
        assert!(!tail.is_empty() && tail.bytes().all(|byte| byte == b'y'));
    }

    #[tokio::test]
    async fn cuts_multi_byte_text_only_at_character_boundaries() {
        // After the one-byte prefix, characters start at odd bytes, and both cuts (byte 10240 and byte
        // 40004 - 10240) are even: each lands inside a two-byte character.
        let text = format!("a{}end", "é".repeat(20_000));
        let limited = limit_mcp_content(Vec::from([LlmContent::text(&text)]), None).await;
        let limited = text_of(&limited.content);
        assert!(!limited.contains('\u{FFFD}'));
        assert!(limited.ends_with("end"));
        let (marker, removed) = truncation_marker(limited).expect("expected the truncation marker");
        let body = &limited[limited.find("\n\n").unwrap() + 2..];
        let mut parts = body.split(&marker);
        let head = parts.next().unwrap();
        let tail = parts.next().unwrap();
        assert!(head.len() <= MCP_OUTPUT_MAX_BYTES / 2);
        assert!(tail.len() <= MCP_OUTPUT_MAX_BYTES / 2);
        assert_eq!(
            head.chars().count() + tail.chars().count() + removed,
            text.chars().count()
        );
    }
}
