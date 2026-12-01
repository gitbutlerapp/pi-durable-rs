//! Port of packages/telemetry/test/render.test.ts at upstream 0b251093e.

use pi_telemetry::render::render_trace;
use pi_telemetry::{
    AttributeValue, SpanAttributes, SpanError, SpanStatus, StoredSpan, StoredSpanEvent,
    StoredSpanLink,
};

fn span(id: &str) -> StoredSpan {
    StoredSpan {
        id: id.to_owned(),
        trace_id: "trace".to_owned(),
        parent_id: None,
        name: id.to_owned(),
        started_ms: 0.0,
        ended_ms: 10.0,
        attributes: SpanAttributes::new(),
        events: Vec::new(),
        links: Vec::new(),
        status: SpanStatus::Ok,
    }
}

fn span_with(id: &str, overrides: impl FnOnce(&mut StoredSpan)) -> StoredSpan {
    let mut span = span(id);
    overrides(&mut span);
    span
}

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn event(name: &str, time_ms: f64, attributes: SpanAttributes) -> StoredSpanEvent {
    StoredSpanEvent {
        name: name.to_owned(),
        time_ms,
        attributes,
    }
}

fn link(trace_id: &str, span_id: &str, attributes: Option<SpanAttributes>) -> StoredSpanLink {
    StoredSpanLink {
        trace_id: trace_id.to_owned(),
        span_id: span_id.to_owned(),
        attributes,
    }
}

mod rendertrace {
    use super::*;

    #[test]
    fn renders_an_unordered_trace_with_attributes_durations_errors_events_and_links() {
        let root = span_with("root", |span| {
            span.started_ms = 1000.0;
            span.ended_ms = 1020.0;
            span.attributes = attributes([
                ("request", "a b".into()),
                ("attempt", 2.into()),
                ("cached", false.into()),
                ("tags", vec!["a", "b"].into()),
                ("sizes", vec![1.0, 2.0].into()),
                ("flags", vec![true, false].into()),
            ]);
            span.events = vec![
                event("checkpoint", 2.0, attributes([("phase", "tools".into())])),
                event("tick", 3.5, SpanAttributes::new()),
            ];
            span.links = vec![
                link(
                    "remote-trace",
                    "remote",
                    Some(attributes([("reason", "steer".into())])),
                ),
                link("other-trace", "other", None),
            ];
        });
        let first = span_with("first", |span| {
            span.parent_id = Some("root".to_owned());
            span.started_ms = 1005.0;
            span.ended_ms = 1009.5;
            span.status = SpanStatus::Error {
                error: Some(SpanError {
                    name: "Error".to_owned(),
                    message: "failed call".to_owned(),
                }),
            };
        });
        let nested = span_with("nested", |span| {
            span.parent_id = Some("first".to_owned());
            span.started_ms = 1006.0;
            span.ended_ms = 1007.0;
        });
        let second = span_with("second", |span| {
            span.parent_id = Some("root".to_owned());
            span.started_ms = 1010.0;
            span.ended_ms = 1012.0;
            span.status = SpanStatus::Error { error: None };
        });
        let spans = vec![second, nested, first, root];
        let before = spans.clone();
        assert_eq!(
            render_trace(&spans),
            [
                r#"root request="a b" attempt=2 cached=false tags=["a","b"] sizes=[1,2] flags=[true,false] (20ms)"#,
                r#"  · checkpoint phase="tools" (+2ms)"#,
                "  · tick (+3.5ms)",
                r#"  → link trace remote-trace span remote reason="steer""#,
                "  → link trace other-trace span other",
                "  first (4.5ms) error Error: failed call",
                "    nested (1ms)",
                "  second (2ms) error",
            ]
            .join("\n"),
        );
        assert_eq!(spans, before);
    }

    #[test]
    fn treats_missing_parents_as_roots_and_orders_roots_and_children_by_start_time() {
        assert_eq!(
            render_trace(&[
                span_with("later", |span| {
                    span.parent_id = Some("external".to_owned());
                    span.started_ms = 20.0;
                    span.ended_ms = 30.0;
                }),
                span_with("child", |span| {
                    span.parent_id = Some("later".to_owned());
                    span.started_ms = 25.0;
                    span.ended_ms = 30.0;
                }),
                span_with("earlier", |span| {
                    span.started_ms = 10.0;
                    span.ended_ms = 15.0;
                    span.links = vec![link("trace", "later", None)];
                }),
            ]),
            [
                "earlier (5ms)",
                "  → link trace trace span later",
                "later (10ms)",
                "  child (5ms)"
            ]
            .join("\n"),
        );
    }

    #[test]
    fn prints_cross_trace_links_without_following_them_including_cycles() {
        assert_eq!(
            render_trace(&[
                span_with("server:1", |span| {
                    span.name = "server".to_owned();
                    span.trace_id = "server-trace".to_owned();
                    span.links = vec![link("worker-trace", "worker:1", None)];
                }),
                span_with("worker:1", |span| {
                    span.name = "worker".to_owned();
                    span.trace_id = "worker-trace".to_owned();
                    span.links = vec![link("server-trace", "server:1", None)];
                }),
            ]),
            [
                "server (10ms)",
                "  → link trace worker-trace span worker:1",
                "worker (10ms)",
                "  → link trace server-trace span server:1",
            ]
            .join("\n"),
        );
    }

    #[test]
    fn deduplicates_spans_merged_from_stores_by_global_id() {
        let root = span_with("server:1", |span| span.name = "root".to_owned());
        let child = span_with("worker:1", |span| {
            span.name = "child".to_owned();
            span.parent_id = Some("server:1".to_owned());
            span.events = vec![event("done", 3.0, SpanAttributes::new())];
        });
        let grandchild = span_with("worker:2", |span| {
            span.name = "grandchild".to_owned();
            span.parent_id = Some("worker:1".to_owned());
        });
        assert_eq!(
            render_trace(&[
                child.clone(),
                root.clone(),
                grandchild,
                root.clone(),
                child.clone()
            ]),
            "root (10ms)\n  child (10ms)\n    · done (+3ms)\n    grandchild (10ms)",
        );
    }

    #[test]
    fn preserves_input_order_for_equal_start_times_without_mutating_the_input() {
        let spans = vec![
            span("root"),
            span_with("z", |span| span.parent_id = Some("root".to_owned())),
            span_with("a", |span| span.parent_id = Some("root".to_owned())),
            span("other"),
        ];
        let before = spans.clone();
        assert_eq!(
            render_trace(&spans),
            "root (10ms)\n  z (10ms)\n  a (10ms)\nother (10ms)"
        );
        assert_eq!(spans, before);
    }

    #[test]
    fn escapes_string_attribute_values_without_hiding_their_contents() {
        assert_eq!(
            render_trace(&[span_with("root", |span| {
                span.attributes = attributes([("text", "line one\n\"line two\"".into())]);
            })]),
            r#"root text="line one\n\"line two\"" (10ms)"#,
        );
    }

    #[test]
    fn renders_deep_trees_without_recursive_calls() {
        let spans: Vec<StoredSpan> = (0..2000)
            .map(|index| {
                span_with(&index.to_string(), |span| {
                    if index != 0 {
                        span.parent_id = Some((index - 1).to_string());
                    }
                })
            })
            .collect();
        let rendered = render_trace(&spans);
        assert_eq!(rendered.split('\n').count(), spans.len());
        assert!(rendered.ends_with(&format!("{}1999 (10ms)", "  ".repeat(1999))));
    }

    #[test]
    fn renders_lengths_of_time_to_the_microsecond_as_the_adapters_record_them() {
        let root = span_with("root", |span| {
            span.started_ms = 1_793_789_452_816.123;
            span.ended_ms = 1_793_789_452_816.431;
            span.events = vec![event("half", 0.15400000002, SpanAttributes::new())];
        });
        assert_eq!(render_trace(&[root]), "root (0.308ms)\n  · half (+0.154ms)");
    }

    #[test]
    fn renders_an_empty_input_as_an_empty_string() {
        assert_eq!(render_trace(&[]), "");
    }

    #[test]
    fn escapes_control_characters_in_ids_names_attribute_keys_and_error_messages() {
        let hostile = "\u{001b}]0;PWNED\u{0007}\u{001b}[2J";
        let rendered = render_trace(&[span_with("root", |span| {
            span.name = format!("name{hostile}");
            span.attributes = attributes([(&format!("key{hostile}"), hostile.into())]);
            span.events = vec![event(
                &format!("event{hostile}"),
                1.0,
                SpanAttributes::new(),
            )];
            span.links = vec![link(hostile, &format!("span\u{009b}{hostile}"), None)];
            span.status = SpanStatus::Error {
                error: Some(SpanError {
                    name: format!("error{hostile}"),
                    message: format!("message\u{007f}{hostile}"),
                }),
            };
        })]);
        for line in rendered.split('\n') {
            assert!(
                !line
                    .chars()
                    .any(|char| matches!(char, '\u{0000}'..='\u{001f}' | '\u{007f}'..='\u{009f}')),
                "{line:?}",
            );
        }
        assert!(rendered.contains(r"name\u001b]0;PWNED\u0007\u001b[2J"));
        assert!(rendered.contains(r"→ link trace \u001b]0;PWNED"));
        assert!(rendered.contains(r"span\u009b"));
        assert!(rendered.contains(r"message\u007f"));
        assert!(
            rendered
                .contains(r#"key\u001b]0;PWNED\u0007\u001b[2J="\u001b]0;PWNED\u0007\u001b[2J""#)
        );
    }
}
