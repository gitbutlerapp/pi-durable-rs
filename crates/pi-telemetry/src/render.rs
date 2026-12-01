//! Port of packages/telemetry/src/render.ts at upstream 0b251093e.

use std::collections::HashMap;

use indexmap::IndexMap;

use crate::{SpanAttributes, SpanStatus, StoredSpan};

/// C0 and C1 control characters and DEL: a stored id, name or message may come from another process (a carrier), so
/// none reaches a terminal or a viewer raw.
fn is_control(char: char) -> bool {
    matches!(char, '\u{0000}'..='\u{001f}' | '\u{007f}'..='\u{009f}')
}

/// `text` with every control character written as a `\uXXXX` escape.
fn escaped(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    for char in text.chars() {
        if is_control(char) {
            result.push_str(&format!("\\u{:04x}", u32::from(char)));
        } else {
            result.push(char);
        }
    }
    result
}

/// JavaScript's `Math.round`: halves round up, toward positive infinity.
fn js_round(value: f64) -> f64 {
    let floor = value.floor();
    if value - floor >= 0.5 {
        floor + 1.0
    } else {
        floor
    }
}

/// `ms` rounded to the microsecond, as the adapters record span times.
fn microseconds(ms: f64) -> f64 {
    js_round(ms * 1000.0) / 1000.0
}

fn format_attributes(attributes: Option<&SpanAttributes>) -> String {
    let Some(attributes) = attributes else {
        return String::new();
    };
    attributes
        .iter()
        .map(|(key, value)| {
            let json = serde_json::to_value(value).unwrap_or(serde_json::Value::Null);
            format!(" {}={}", escaped(key), pi_js::stringify(&json))
        })
        .collect()
}

/// Render stored spans as a chronological forest, treating absent parents as roots. Lengths of time are milliseconds
/// to the microsecond. Control characters in ids, names, attribute keys and error messages are escaped (attribute
/// values are JSON).
pub fn render_trace(spans: &[StoredSpan]) -> String {
    // A JavaScript `Map`: a later span with the same id replaces the value and keeps the first one's place.
    let mut by_id: IndexMap<&str, &StoredSpan> = IndexMap::new();
    for span in spans {
        by_id.insert(span.id.as_str(), span);
    }
    let mut roots: Vec<&StoredSpan> = Vec::new();
    let mut children: HashMap<&str, Vec<&StoredSpan>> = HashMap::new();
    let mut sorted: Vec<&StoredSpan> = by_id.values().copied().collect();
    sorted.sort_by(|left, right| {
        (left.started_ms - right.started_ms)
            .partial_cmp(&0.0)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    for span in sorted {
        match span.parent_id.as_deref() {
            Some(parent_id) if by_id.contains_key(parent_id) => {
                children.entry(parent_id).or_default().push(span)
            }
            _ => roots.push(span),
        }
    }

    let mut lines: Vec<String> = Vec::new();
    let mut pending: Vec<(&StoredSpan, usize)> =
        roots.into_iter().rev().map(|span| (span, 0)).collect();
    while let Some((span, depth)) = pending.pop() {
        let indent = "  ".repeat(depth);
        let mut error = String::new();
        if let SpanStatus::Error { error: details } = &span.status {
            error.push_str(" error");
            if let Some(details) = details {
                error.push_str(&format!(
                    " {}: {}",
                    escaped(&details.name),
                    escaped(&details.message)
                ));
            }
        }
        lines.push(format!(
            "{indent}{}{} ({}ms){error}",
            escaped(&span.name),
            format_attributes(Some(&span.attributes)),
            pi_js::number_to_string(microseconds(span.ended_ms - span.started_ms)),
        ));
        for event in &span.events {
            lines.push(format!(
                "{indent}  · {}{} (+{}ms)",
                escaped(&event.name),
                format_attributes(Some(&event.attributes)),
                pi_js::number_to_string(microseconds(event.time_ms)),
            ));
        }
        for link in &span.links {
            let ids = format!(
                "trace {} span {}",
                escaped(&link.trace_id),
                escaped(&link.span_id)
            );
            lines.push(format!(
                "{indent}  → link {ids}{}",
                format_attributes(link.attributes.as_ref())
            ));
        }
        if let Some(descendants) = children.get(span.id.as_str()) {
            for descendant in descendants.iter().rev() {
                pending.push((descendant, depth + 1));
            }
        }
    }
    lines.join("\n")
}
