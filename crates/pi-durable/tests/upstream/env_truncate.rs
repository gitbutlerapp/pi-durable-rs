//! Port of packages/durable/test/env-truncate.test.ts at upstream 0b251093e.

use pi_durable::truncate::{TruncatedBy, TruncationOptions, format_size, truncate_head};

fn byte_length(content: &str) -> usize {
    content.len()
}

fn limits(max_bytes: usize, max_lines: usize) -> TruncationOptions {
    TruncationOptions {
        max_lines: Some(max_lines),
        max_bytes: Some(max_bytes),
    }
}

mod truncate_utilities {
    use super::*;

    #[test]
    fn reports_utf_8_byte_counts_in_truncation_results() {
        let content = "aé🙂\nb";
        let result = truncate_head(content, limits(100, 10));

        assert!(!result.truncated);
        assert_eq!(result.total_bytes, byte_length(content));
        assert_eq!(result.output_bytes, byte_length(content));
        assert_eq!(result.total_bytes, 9);
    }

    // skip: counts UTF-8 bytes and truncates correctly in a runtime without Buffer: js-only: it runs Node with the global Buffer deleted (fixtures/delete-buffer.ts, utf8-byte-length-without-buffer.ts); Rust has no Buffer global

    #[test]
    fn does_not_count_a_trailing_newline_as_an_extra_line() {
        let content = format!("{}\n", ["line"; 3].join("\n"));
        let head = truncate_head(&content, limits(100, 3));

        assert!(!head.truncated);
        assert_eq!(head.total_lines, 3);
        assert_eq!(head.output_lines, 3);
    }

    #[test]
    fn truncates_head_by_line_limits() {
        let content = "one\ntwo\nthree\nfour";
        let result = truncate_head(content, limits(100, 2));
        assert_eq!(result.content, "one\ntwo");
        assert!(result.truncated);
        assert_eq!(result.truncated_by, Some(TruncatedBy::Lines));
        assert_eq!(result.total_lines, 4);
        assert_eq!(result.output_lines, 2);
    }

    #[test]
    fn reports_bytes_when_only_a_trailing_newline_exceeds_limits_at_the_line_cap() {
        let result = truncate_head("hello\nworld\n", limits(11, 2));
        assert_eq!(result.content, "hello\nworld");
        assert!(result.truncated);
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));
        assert_eq!(result.total_lines, 2);
        assert_eq!(result.output_lines, 2);
    }

    #[test]
    fn truncates_head_on_utf_8_byte_limits_without_partial_lines() {
        let content = "éé\nabc";
        let result = truncate_head(content, limits(4, 10));

        assert_eq!(result.content, "éé");
        assert!(result.truncated);
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));
        assert_eq!(result.output_bytes, 4);
        assert!(!result.first_line_exceeds_limit);
    }

    #[test]
    fn reports_head_truncation_when_the_first_line_exceeds_the_byte_limit() {
        let result = truncate_head("éé\nabc", limits(3, 10));

        assert_eq!(result.content, "");
        assert!(result.truncated);
        assert_eq!(result.truncated_by, Some(TruncatedBy::Bytes));
        assert!(result.first_line_exceeds_limit);
    }

    #[test]
    fn formats_sizes() {
        assert_eq!(format_size(1023), "1023B");
        assert_eq!(format_size(1536), "1.5KB");
        assert_eq!(format_size(3 * 1024 * 1024), "3.0MB");
    }
}
