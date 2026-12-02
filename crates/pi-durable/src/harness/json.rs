//! Port of packages/durable/src/harness/json.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `target` is a Chord [`Draft`] and `key` a [`Seg`]: Rust drafts are explicit handles, not Proxies. A key that
//!   names an object member is `Seg::Key`, an array index `Seg::Index`; `fields` keys the same way.
//! - The `__proto__` guard is not needed: a draft reads own members only.
//! - The recursion adds stack as the value nests (`pi_js::depth::grow`), where upstream's runs on V8's stack.

use chord::delta::{Draft, Json, Seg, TypeError, append_text};
use indexmap::IndexMap;

/// How `assign_json()` writes one value instead of assigning it leaf by leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignPlan {
    /// The string grew by `text` since it was last assigned: append it, when the lengths agree.
    Append { text: String },
    /// Leave the value as it is; the caller writes it.
    Keep,
    /// Plans for some members or items of a container.
    Fields { fields: IndexMap<Seg, AssignPlan> },
}

/// Assign `value` at `target[key]` leaf by leaf. Chord records a container assignment as one full set and only emits
/// an append when a string leaf is reassigned with a longer string, so writing the partial whole would store and
/// publish the complete message on every flush. That append costs a compare of the whole string, though; where `plan`
/// says what a string member grew by, and the committed string plus that text has the new string's length, the text
/// is appended with `append_text()` instead.
pub fn assign_json(
    target: &Draft,
    key: impl Into<Seg>,
    value: &Json,
    plan: Option<&AssignPlan>,
) -> Result<(), TypeError> {
    if let Some(AssignPlan::Keep) = plan {
        return Ok(());
    }
    let key = key.into();
    let current = target.get(key.clone())?;
    let fields = match plan {
        Some(AssignPlan::Fields { fields }) => Some(fields),
        _ => None,
    };
    let field = |seg: &Seg| fields.and_then(|fields| fields.get(seg));
    match (&current, value) {
        (Some(Json::Object(current)), Json::Object(value)) => {
            let slots = target.at(key)?;
            for name in current.keys() {
                if !value.contains_key(name) {
                    slots.delete(name.as_str())?;
                }
            }
            for (name, child) in value.iter() {
                let seg = Seg::Key(name.clone());
                pi_js::depth::grow(|| assign_json(&slots, seg.clone(), child, field(&seg)))?;
            }
            return Ok(());
        }
        (Some(Json::Array(current)), Json::Array(value)) if current.len() <= value.len() => {
            let items = target.at(key)?;
            for (index, child) in value.iter().enumerate() {
                if index < current.len() {
                    let seg = Seg::Index(index);
                    pi_js::depth::grow(|| assign_json(&items, seg.clone(), child, field(&seg)))?;
                } else {
                    items.push([child.clone()])?;
                }
            }
            return Ok(());
        }
        _ => {}
    }
    if let (Some(AssignPlan::Append { text }), Some(Json::String(current)), Json::String(next)) =
        (plan, &current, value)
        && target.value()?.as_array().is_none()
        && pi_js::utf16_len(current) + pi_js::utf16_len(text) == pi_js::utf16_len(next)
    {
        // The checks above established that `target[key]` is a string member of an object.
        return append_text(target, key, text);
    }
    if !current.is_some_and(|current| current.same(value)) {
        target.set(key, value.clone())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use chord::delta::{Op, Tracker, track};
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;

    fn commit(tracker: &Tracker, mutate: impl FnOnce(&Draft)) -> Vec<Op> {
        let mut change = tracker.begin_change();
        mutate(&change.state().unwrap());
        let prepared = change.prepare().unwrap();
        tracker.adopt(&prepared).unwrap();
        prepared.ops().to_vec()
    }

    fn ops(ops: &[Op]) -> serde_json::Value {
        serde_json::Value::Array(ops.iter().map(|op| op.to_json().to_value()).collect())
    }

    #[test]
    fn assigns_leaf_by_leaf_and_appends_planned_text() {
        let tracker = track(Json::from(json!({
            "message": { "content": [{ "type": "text", "text": "hel" }], "stale": 1 }
        })));
        let next = Json::from(json!({ "content": [{ "type": "text", "text": "hello" }] }));
        let plan = AssignPlan::Fields {
            fields: IndexMap::from([(
                Seg::Key("content".into()),
                AssignPlan::Fields {
                    fields: IndexMap::from([(
                        Seg::Index(0),
                        AssignPlan::Fields {
                            fields: IndexMap::from([(
                                Seg::Key("text".into()),
                                AssignPlan::Append { text: "lo".into() },
                            )]),
                        },
                    )]),
                },
            )]),
        };
        let recorded = commit(&tracker, |draft| {
            assign_json(draft, "message", &next, Some(&plan)).unwrap()
        });
        assert_eq!(
            ops(&recorded),
            json!([
                ["d", ["message", "stale"]],
                ["a", ["message", "content", 0, "text"], "lo"]
            ])
        );
        assert_eq!(
            tracker.value().to_value(),
            json!({ "message": next.to_value() })
        );
    }

    #[test]
    fn keep_writes_nothing_and_equal_leaves_are_left_alone() {
        let tracker = track(Json::from(json!({ "a": { "b": 1, "c": "x" } })));
        let recorded = commit(&tracker, |draft| {
            assign_json(draft, "a", &Json::from(json!({ "b": 1, "c": "x" })), None).unwrap();
            assign_json(draft, "z", &Json::from(json!(5)), Some(&AssignPlan::Keep)).unwrap();
        });
        assert_eq!(ops(&recorded), json!([]));
    }

    #[test]
    fn a_shorter_array_or_mismatched_append_is_set_whole() {
        let tracker = track(Json::from(json!({ "items": [1, 2, 3], "text": "ab" })));
        let recorded = commit(&tracker, |draft| {
            assign_json(draft, "items", &Json::from(json!([1])), None).unwrap();
            assign_json(
                draft,
                "text",
                &Json::from(json!("abcd")),
                Some(&AssignPlan::Append { text: "c".into() }),
            )
            .unwrap();
        });
        assert_eq!(
            ops(&recorded),
            json!([["s", ["items"], [1]], ["a", ["text"], "cd"]])
        );
    }
}
