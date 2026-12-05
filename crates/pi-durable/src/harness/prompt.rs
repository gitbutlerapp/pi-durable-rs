//! Port of packages/durable/src/harness/prompt.ts at upstream 0b251093e, with the agent app's change 3,
//! tool-state-changes (patches/ts/03-tool-state-changes.patch).
//!
//! Deviations from upstream:
//! - `planSystemEntries()` returns untyped `pi.system` drafts, `{ ...draft, kind }` as a typed append makes them.

use std::sync::Arc;

use chord::context::Context;
use indexmap::IndexMap;
use pi_ai::types::{Message, SystemMessage, SystemMessageContent, SystemRole, Tool};
use pi_ai::utils::transcript::{
    ToolStateChanges, get_current_tools, get_tool_state_changes, to_tool_declaration,
};
use pi_js::AbortReason;

use crate::entries::SYSTEM_ENTRY;
use crate::harness::types::{AsToolRegistration, ContextView, PromptInput, PromptSection};
use crate::types::{ContextEdit, ContextEditAction, EntryDraft, NoData, TypedEntryDraft};

/// Gets a section's render failure with the section. Its own failure ends the rendering.
pub type ReportSection<T> =
    Arc<dyn Fn(AbortReason, &PromptSection<T>) -> Result<(), AbortReason> + Send + Sync>;

/// Sections in effect after replaying system messages in order: set in place, `null` deletes, re-adding appends.
pub fn replay_sections(messages: &[Message]) -> IndexMap<String, String> {
    let mut shown = IndexMap::new();
    for message in messages {
        let Message::System(SystemMessage {
            sections: Some(sections),
            ..
        }) = message
        else {
            continue;
        };
        for (key, value) in sections {
            match value {
                None => {
                    shown.shift_remove(key);
                }
                Some(value) => {
                    shown.insert(key.clone(), value.clone());
                }
            }
        }
    }
    shown
}

/// Render the agent's sections in order. `None` omits a section; tagged text is wrapped as `<key>\n...\n</key>`. A
/// section that throws keeps its shown text, if any, and is reported; errors after `context` is aborted propagate.
pub async fn render_sections<T: AsToolRegistration>(
    sections: &[PromptSection<T>],
    input: PromptInput<T>,
    shown: &IndexMap<String, String>,
    report: ReportSection<T>,
    context: &Context,
) -> Result<IndexMap<String, String>, AbortReason> {
    let mut desired = IndexMap::new();
    for section in sections {
        let text = match (section.render)(input.clone(), context.clone()).await {
            Ok(text) => text,
            Err(error) => {
                if context
                    .abort_signal()
                    .is_some_and(|signal| signal.aborted())
                {
                    return Err(error);
                }
                report(error, section)?;
                if let Some(kept) = shown.get(&section.key) {
                    desired.insert(section.key.clone(), kept.clone());
                }
                continue;
            }
        };
        let Some(text) = text else {
            continue;
        };
        let text = if section.tag == Some(false) {
            text
        } else {
            format!("<{key}>\n{text}\n</{key}>", key = section.key)
        };
        desired.insert(section.key.clone(), text);
    }
    Ok(desired)
}

type ToolChanges = ToolStateChanges;

/// Plan the `pi.system` entries that make the replayed sections of `view` equal `desired` in values and order, and its
/// replayed tools equal `tools` in values. Each draft is a `pi.system` entry (`TypedEntryDraft<never>`).
///
/// - A head marker with no later `pi.system` entry in context: one complete baseline that omits every retained
///   earlier `pi.system` entry, written even when it restates the replayed values.
/// - Otherwise, when a minimal section patch would leave a different order: remove every shown section, then re-add
///   every desired section in order.
/// - Otherwise the minimal patch of changed values and `null` removals, or nothing.
///
/// Tool changes ride on the last planned entry, or on one entry of their own: only the tools added, removed or
/// changed, so an unchanged tool is never declared again, wherever the desired order puts it.
pub fn plan_system_entries(
    view: &ContextView,
    desired: &IndexMap<String, String>,
    tools: &[Tool],
    timestamp: f64,
) -> Vec<EntryDraft> {
    if let Some(head) = &view.head
        && !view
            .entries
            .iter()
            .any(|entry| SYSTEM_ENTRY.is(Some(entry)) && entry.id > head.id)
    {
        let edits: Vec<ContextEdit> = view
            .entries
            .iter()
            .filter(|entry| SYSTEM_ENTRY.is(Some(entry)))
            .map(|entry| ContextEdit {
                target: entry.id,
                action: ContextEditAction::Omit,
            })
            .collect();
        let sections = desired
            .iter()
            .map(|(key, value)| (key.clone(), Some(value.clone())))
            .collect();
        let mut baseline = system_entry(
            Some(sections),
            Some(&ToolChanges {
                tools_removed: Vec::new(),
                tools_added: tools.iter().map(to_tool_declaration).collect(),
            }),
            timestamp,
        );
        if !edits.is_empty() {
            baseline.edits = Some(edits);
        }
        return vec![into_draft(baseline)];
    }
    let sections = plan_sections(&replay_sections(&view.messages), desired);
    let changes = get_tool_state_changes(&get_current_tools(&view.messages), tools);
    if changes.tools_removed.is_empty() && changes.tools_added.is_empty() {
        return sections
            .into_iter()
            .map(|patch| into_draft(system_entry(Some(patch), None, timestamp)))
            .collect();
    }
    if sections.is_empty() {
        return vec![into_draft(system_entry(None, Some(&changes), timestamp))];
    }
    let last = sections.len() - 1;
    sections
        .into_iter()
        .enumerate()
        .map(|(index, patch)| {
            let tools = (index == last).then_some(&changes);
            into_draft(system_entry(Some(patch), tools, timestamp))
        })
        .collect()
}

/// Section patches: none, the minimal patch, or a remove-all/re-add-all pair when the order would differ.
fn plan_sections(
    shown: &IndexMap<String, String>,
    desired: &IndexMap<String, String>,
) -> Vec<IndexMap<String, Option<String>>> {
    let patched_order = shown
        .keys()
        .filter(|key| desired.contains_key(*key))
        .chain(desired.keys().filter(|key| !shown.contains_key(*key)));
    let desired_order: Vec<&String> = desired.keys().collect();
    if patched_order
        .enumerate()
        .any(|(index, key)| desired_order.get(index) != Some(&key))
    {
        return vec![
            shown.keys().map(|key| (key.clone(), None)).collect(),
            desired
                .iter()
                .map(|(key, value)| (key.clone(), Some(value.clone())))
                .collect(),
        ];
    }

    let mut patch = IndexMap::new();
    for (key, value) in shown {
        let next = desired.get(key);
        if next != Some(value) {
            patch.insert(key.clone(), next.cloned());
        }
    }
    for (key, value) in desired {
        if !shown.contains_key(key) {
            patch.insert(key.clone(), Some(value.clone()));
        }
    }
    if patch.is_empty() {
        Vec::new()
    } else {
        vec![patch]
    }
}

fn system_entry(
    sections: Option<IndexMap<String, Option<String>>>,
    tools: Option<&ToolChanges>,
    timestamp: f64,
) -> TypedEntryDraft<NoData> {
    let message = SystemMessage {
        role: SystemRole::System,
        content: SystemMessageContent::Text(String::new()),
        sections,
        tools_removed: tools
            .filter(|tools| !tools.tools_removed.is_empty())
            .map(|tools| tools.tools_removed.clone()),
        tools_added: tools
            .filter(|tools| !tools.tools_added.is_empty())
            .map(|tools| tools.tools_added.clone()),
        timestamp,
        json: Default::default(),
    };
    TypedEntryDraft {
        model: Some(vec![Message::System(message)]),
        data: None,
        head: None,
        edits: None,
    }
}

/// The `pi.system` draft a typed append makes of `draft`.
fn into_draft(draft: TypedEntryDraft<NoData>) -> EntryDraft {
    draft
        .with_kind(&SYSTEM_ENTRY.kind)
        .expect("a draft without data serializes")
}

#[cfg(test)]
mod tests {
    use chord::context::BACKGROUND_CONTEXT;
    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_ai::providers::model_schema::ModelThinkingLevel;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::context::tests::{session_with_root, system, user};
    use crate::harness::types::{Agent, ToolRegistration};
    use crate::types::{ConversationId, EntryId, EntryRecord, KeyOrder};

    fn sections(pairs: &[(&str, &str)]) -> IndexMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn tool(name: &str, description: &str) -> Tool {
        Tool {
            name: name.to_owned(),
            description: description.to_owned(),
            parameters: json!({ "type": "object" }),
            constrained_sampling: None,
        }
    }

    fn tools_message(added: &[Tool]) -> Message {
        Message::System(SystemMessage {
            role: SystemRole::System,
            content: SystemMessageContent::Text(String::new()),
            sections: None,
            tools_added: Some(added.to_vec()),
            tools_removed: None,
            timestamp: 1.0,
            json: Default::default(),
        })
    }

    fn entry(id: u64, kind: &str, head: Option<u64>) -> EntryRecord {
        EntryRecord {
            id: EntryId(id),
            conversation_id: ConversationId(1),
            kind: kind.to_owned(),
            model: None,
            data: None,
            head: head.map(EntryId),
            edits: None,
            by_task_id: None,
            key_order: KeyOrder::default(),
        }
    }

    fn view(messages: Vec<Message>) -> ContextView {
        ContextView {
            head: None,
            entries: Vec::new(),
            contributions: Vec::new(),
            messages,
        }
    }

    fn model(draft: &EntryDraft) -> serde_json::Value {
        serde_json::to_value(draft.model.as_ref().unwrap()).unwrap()
    }

    /// The draft's model as `JSON.stringify` writes it, keys in order.
    fn model_text(draft: &EntryDraft) -> String {
        pi_js::to_string(draft.model.as_ref().unwrap()).unwrap()
    }

    #[test]
    fn replays_sections_in_order() {
        let messages = vec![
            system(json!({ "a": "A", "b": "B" })),
            user("x"),
            system(json!({ "a": null, "c": "C" })),
            system(json!({ "a": "A2", "b": "B2" })),
        ];
        assert_eq!(
            replay_sections(&messages),
            sections(&[("b", "B2"), ("c", "C"), ("a", "A2")])
        );
    }

    #[test]
    fn plans_a_minimal_patch_with_tool_changes_on_it() {
        let shown = view(vec![
            system(json!({ "a": "A", "b": "B" })),
            tools_message(&[tool("read", "r"), tool("edit", "e")]),
        ]);
        let planned = plan_system_entries(
            &shown,
            &sections(&[("a", "A2")]),
            &[tool("read", "r"), tool("edit", "e2")],
            5.0,
        );
        assert_eq!(planned.len(), 1);
        assert_eq!(planned[0].kind, "pi.system");
        // The stored JSON text, so the key order counts: upstream's `systemEntry()` writes `toolsRemoved` before
        // `toolsAdded`.
        assert_eq!(
            model_text(&planned[0]),
            concat!(
                r#"[{"role":"system","content":"","sections":{"a":"A2","b":null},"#,
                r#""toolsRemoved":[{"name":"edit"}],"#,
                r#""toolsAdded":[{"name":"edit","description":"e2","parameters":{"type":"object"}}],"#,
                r#""timestamp":5}]"#
            )
        );
        assert_eq!(
            plan_system_entries(
                &shown,
                &sections(&[("a", "A"), ("b", "B")]),
                &[tool("read", "r"), tool("edit", "e")],
                5.0
            ),
            Vec::<EntryDraft>::new()
        );
    }

    #[test]
    fn a_different_section_order_re_adds_every_section_but_only_changed_tools() {
        let shown = view(vec![
            system(json!({ "a": "A", "b": "B" })),
            tools_message(&[tool("read", "r"), tool("edit", "e")]),
        ]);
        let planned = plan_system_entries(
            &shown,
            &sections(&[("b", "B"), ("a", "A")]),
            &[tool("edit", "e2"), tool("read", "r")],
            5.0,
        );
        assert_eq!(planned.len(), 2);
        assert_eq!(
            model(&planned[0])[0]["sections"],
            json!({ "a": null, "b": null })
        );
        assert_eq!(model(&planned[0])[0].get("toolsAdded"), None);
        // Change 3 of the app's patch: the changed `edit` is declared again, the unchanged `read` is not, though the
        // desired order puts `edit` first.
        assert_eq!(
            model_text(&planned[1]),
            concat!(
                r#"[{"role":"system","content":"","sections":{"b":"B","a":"A"},"#,
                r#""toolsRemoved":[{"name":"edit"}],"#,
                r#""toolsAdded":[{"name":"edit","description":"e2","parameters":{"type":"object"}}],"#,
                r#""timestamp":5}]"#
            )
        );
    }

    #[test]
    fn a_different_tool_order_alone_plans_nothing() {
        let shown = view(vec![
            system(json!({ "a": "A" })),
            tools_message(&[tool("read", "r"), tool("edit", "e")]),
        ]);
        assert_eq!(
            plan_system_entries(
                &shown,
                &sections(&[("a", "A")]),
                &[tool("edit", "e"), tool("read", "r")],
                5.0
            ),
            Vec::<EntryDraft>::new()
        );
    }

    /// The tool names a pass of system messages declares again with the declaration already in effect.
    fn unchanged_redeclarations(messages: &[Message]) -> Vec<String> {
        let mut declared: IndexMap<String, String> = IndexMap::new();
        let mut unchanged = Vec::new();
        for message in messages {
            let Message::System(message) = message else {
                continue;
            };
            for removed in message.tools_removed.iter().flatten() {
                declared.shift_remove(&removed.name);
            }
            for added in message.tools_added.iter().flatten() {
                let declaration = pi_js::to_string(added).unwrap();
                if declared.get(&added.name) == Some(&declaration) {
                    unchanged.push(added.name.clone());
                }
                declared.insert(added.name.clone(), declaration);
            }
        }
        unchanged
    }

    /// From the agent app's test of change 3, `server/test/toolDeclarations.ts` in ~/code/agent (commit feb1b2604),
    /// on the planner: each offer appends to the messages before it, and declares only the tools that changed.
    #[test]
    fn a_changed_or_new_tool_is_declared_alone_wherever_it_sits() {
        let mut messages = vec![system(json!({ "a": "A" }))];
        let mut offer = |tools: &[Tool]| -> Vec<String> {
            let planned = plan_system_entries(
                &view(messages.clone()),
                &sections(&[("a", "A")]),
                tools,
                5.0,
            );
            let mut added = Vec::new();
            for draft in planned {
                for message in draft.model.unwrap() {
                    if let Message::System(system) = &message {
                        added.extend(
                            system
                                .tools_added
                                .iter()
                                .flatten()
                                .map(|tool| tool.name.clone()),
                        );
                    }
                    messages.push(message);
                }
            }
            let mut offered: Vec<String> = get_current_tools(&messages)
                .into_iter()
                .map(|tool| tool.name)
                .collect();
            offered.sort();
            let mut wanted: Vec<String> = tools.iter().map(|tool| tool.name.clone()).collect();
            wanted.sort();
            assert_eq!(offered, wanted, "replay offers the desired tools");
            added
        };
        let first = tool("first", "The first tool.");
        let second = tool("second", "The second tool.");
        let third = tool("third", "The third tool.");
        let changed = tool("first", "The first tool, changed.");
        let between = tool("between", "The between tool.");
        assert_eq!(
            offer(&[first.clone(), second.clone(), third.clone()]),
            ["first", "second", "third"]
        );
        assert_eq!(
            offer(&[changed.clone(), second.clone(), third.clone()]),
            ["first"],
            "the first of three tools changed"
        );
        assert_eq!(
            offer(&[
                changed.clone(),
                between.clone(),
                second.clone(),
                third.clone()
            ]),
            ["between"],
            "a new tool came between two others"
        );
        assert_eq!(
            offer(&[changed.clone(), between.clone(), third.clone()]),
            Vec::<String>::new(),
            "a tool went"
        );
        assert_eq!(unchanged_redeclarations(&messages), Vec::<String>::new());
    }

    #[test]
    fn after_a_head_marker_writes_one_complete_baseline() {
        let context = ContextView {
            head: Some(entry(5, "pi.compaction", Some(3))),
            entries: vec![
                entry(5, "pi.compaction", Some(3)),
                entry(3, "pi.system", None),
            ],
            contributions: Vec::new(),
            messages: vec![system(json!({ "a": "A" }))],
        };
        let planned = plan_system_entries(
            &context,
            &sections(&[("a", "A")]),
            &[tool("read", "r")],
            9.0,
        );
        assert_eq!(planned.len(), 1);
        assert_eq!(
            serde_json::to_value(&planned[0].edits).unwrap(),
            json!([{ "target": 3, "action": "omit" }])
        );
        assert_eq!(model(&planned[0])[0]["sections"], json!({ "a": "A" }));
        assert_eq!(
            model(&planned[0])[0]["toolsAdded"][0]["name"],
            json!("read")
        );
        // The stored order of a typed append: the content fields, then `kind`.
        assert_eq!(
            planned[0].key_order.keys().collect::<Vec<_>>(),
            vec!["model", "data", "head", "edits", "kind"]
        );
    }

    #[tokio::test]
    async fn renders_sections_keeping_shown_text_of_a_failing_one() {
        let (_memory, session) = session_with_root().await;
        let section = |key: &str, tag: Option<bool>, text: Option<&str>| PromptSection {
            key: key.to_owned(),
            render: {
                let text = text.map(str::to_owned);
                Arc::new(move |_input, _context| {
                    let text = text.clone();
                    async move {
                        match text.as_deref() {
                            Some("fail") => Err(AbortReason::error(chord::watch::PlainError {
                                message: "broke".to_owned(),
                            })),
                            _ => Ok(text),
                        }
                    }
                    .boxed()
                })
            },
            tag,
        };
        let sections_list: Vec<PromptSection<ToolRegistration>> = vec![
            section("a", None, Some("A")),
            section("b", Some(false), Some("B")),
            section("c", None, None),
            section("d", None, Some("fail")),
            section("e", None, Some("fail")),
        ];
        let input = PromptInput {
            conversation_id: ConversationId(1),
            agent: Agent {
                model: None,
                thinking_level: ModelThinkingLevel::Off,
                extensions: Vec::new(),
                tools: Vec::new(),
                callable: Vec::new(),
                deferred: Vec::new(),
                sections: Vec::new(),
                instructions: None,
                cwd: None,
                max_turns: None,
                compaction: None,
                cache_retention: None,
            },
            env: None,
            shown: IndexMap::new(),
            read: session.clone(),
        };
        let reported = Arc::new(Mutex::new(Vec::new()));
        let report: ReportSection<ToolRegistration> = {
            let reported = reported.clone();
            Arc::new(move |error, section| {
                reported
                    .lock()
                    .push((section.key.clone(), error.to_string()));
                Ok(())
            })
        };
        let rendered = render_sections(
            &sections_list,
            input,
            &sections(&[("d", "kept")]),
            report,
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        assert_eq!(
            rendered,
            sections(&[("a", "<a>\nA\n</a>"), ("b", "B"), ("d", "kept")])
        );
        assert_eq!(
            *reported.lock(),
            vec![
                ("d".to_owned(), "broke".to_owned()),
                ("e".to_owned(), "broke".to_owned())
            ]
        );
    }
}
