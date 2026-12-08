//! `get_effort_thinking_level_map` belongs to the catalog generator, which is not part of this crate: the crate
//! reads the generator's JSON output. The part of it these tests need is below, with models.dev reasoning options
//! as JSON values.

use std::collections::HashSet;

use pi_durable_rs_ai::types::{ThinkingLevel, ThinkingLevelMap};
use serde_json::{Value, json};

/// A models.dev reasoning option as a JSON value: `{ type: "toggle" }`, `{ type: "effort", values }` or
/// `{ type: "budget_tokens", min?, max? }`.
type ModelsDevReasoningOption = Value;

const THINKING_LEVELS: [ThinkingLevel; 6] = [
    ThinkingLevel::Minimal,
    ThinkingLevel::Low,
    ThinkingLevel::Medium,
    ThinkingLevel::High,
    ThinkingLevel::Xhigh,
    ThinkingLevel::Max,
];

fn level_name(level: ThinkingLevel) -> String {
    serde_json::to_value(level)
        .ok()
        .and_then(|name| name.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// Converts models.dev verified effort values into Pi's selectable thinking levels. Values without a Pi
/// equivalent (`default` and JSON `null`) are intentionally omitted.
fn get_effort_thinking_level_map(options: &[ModelsDevReasoningOption]) -> Option<ThinkingLevelMap> {
    let effort_values: Vec<&Value> = options
        .iter()
        .filter(|option| option["type"] == "effort")
        .flat_map(|option| option["values"].as_array().into_iter().flatten())
        .collect();
    if effort_values.is_empty() {
        return None;
    }

    let supported: HashSet<&str> = effort_values
        .iter()
        .filter_map(|value| value.as_str())
        .collect();
    if !THINKING_LEVELS
        .iter()
        .any(|level| supported.contains(level_name(*level).as_str()))
        && !supported.contains("none")
    {
        return None;
    }

    let entry = |name: String| Some(supported.contains(name.as_str()).then_some(name));
    let mut map = ThinkingLevelMap {
        off: Some(supported.contains("none").then(|| "none".to_owned())),
        ..ThinkingLevelMap::default()
    };
    for level in THINKING_LEVELS {
        let value = entry(level_name(level));
        match level {
            ThinkingLevel::Minimal => map.minimal = value,
            ThinkingLevel::Low => map.low = value,
            ThinkingLevel::Medium => map.medium = value,
            ThinkingLevel::High => map.high = value,
            ThinkingLevel::Xhigh => map.xhigh = value,
            ThinkingLevel::Max => map.max = value,
        }
    }
    Some(map)
}

fn to_json(map: Option<ThinkingLevelMap>) -> Value {
    serde_json::to_value(map).unwrap()
}

mod geteffortthinkinglevelmap {
    use super::*;

    #[test]
    fn exposes_only_verified_effort_values_and_none() {
        assert_eq!(
            to_json(get_effort_thinking_level_map(&[
                json!({ "type": "toggle" }),
                json!({ "type": "effort", "values": ["none", "low", "high", "max"] }),
            ])),
            json!({
                "off": "none",
                "minimal": null,
                "low": "low",
                "medium": null,
                "high": "high",
                "xhigh": null,
                "max": "max",
            })
        );
    }

    #[test]
    fn does_not_infer_thinking_off_from_an_effort_list() {
        assert_eq!(
            to_json(get_effort_thinking_level_map(&[
                json!({ "type": "effort", "values": ["low", "high", "max"] })
            ])),
            json!({
                "off": null,
                "minimal": null,
                "low": "low",
                "medium": null,
                "high": "high",
                "xhigh": null,
                "max": "max",
            })
        );
    }

    #[test]
    fn leaves_toggle_and_budget_controls_for_their_adapter_specific_implementations() {
        assert_eq!(
            get_effort_thinking_level_map(&[json!({ "type": "toggle" })]),
            None
        );
        assert_eq!(
            get_effort_thinking_level_map(&[
                json!({ "type": "budget_tokens", "min": 1024, "max": 32000 })
            ]),
            None
        );
        assert_eq!(
            get_effort_thinking_level_map(&[
                json!({ "type": "effort", "values": [null, "default"] })
            ]),
            None
        );
    }
}
