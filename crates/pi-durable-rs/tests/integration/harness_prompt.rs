use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_durable_rs::documents::AnyDocToken;
use pi_durable_rs::harness::types::{
    Agent, CommitValue, ContextView, Conversation, PromptInput, PromptSection, RenderSection,
    ToolRegistration, downcast_commit,
};
use pi_durable_rs::storage::memory::MemoryStorage;
use pi_durable_rs::types::{
    ContextEditAction, DocArgs, DocumentReader, DraftHead, EntryDraft, EntryId, EntryQuery,
    JsonObject, Tx,
};
use pi_durable_rs_ai::types::{Message, ModelThinkingLevel, Tool};
use pi_durable_rs_ai::utils::transcript::{
    declarations_equal, get_current_tools, to_tool_declaration,
};
use pi_durable_rs_js::AbortReason;
use serde_json::{Value as JsonValue, json};

use crate::harness_support::{open_harness, user};
use crate::session_support::{assert_match_object, context};

/// A commit through a conversation handle, its value taken back as `T`.
async fn commit<T: Send + 'static>(
    conversation: &dyn Conversation,
    f: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>> + Send + 'static,
) -> Result<T, AbortReason> {
    let value = conversation
        .commit(
            Box::new(move |tx| async move { Ok(Box::new(f(tx).await?) as CommitValue) }.boxed()),
            &context(),
            None,
        )
        .await?;
    Ok(downcast_commit::<T>(value).expect("the commit's value"))
}

/// The sections the model has now, in the order it has them: the conversation's system messages replayed.
async fn shown_order(conversation: &dyn Conversation) -> Vec<String> {
    let view = conversation.context(&context(), None).await.unwrap();
    pi_durable_rs::harness::prompt::replay_sections(&view.messages)
        .into_keys()
        .collect()
}

/// Whether planning against `view` writes a baseline: a head marker with no `pi.system` entry after it.
fn rebaselines(view: &ContextView) -> bool {
    view.head.as_ref().is_some_and(|head| {
        !view
            .entries
            .iter()
            .any(|entry| entry.kind == "pi.system" && entry.id > head.id)
    })
}

/// Plans against `conversation`'s context and appends the entry, if any: the view planned against and the entry.
async fn plan_and_append(
    conversation: &dyn Conversation,
    desired: &[(&str, &str)],
    tools: &[Tool],
) -> (ContextView, Option<EntryDraft>) {
    let view = conversation.context(&context(), None).await.unwrap();
    let draft =
        pi_durable_rs::harness::prompt::plan_system_entry(&view, &desired_map(desired), tools, 7.0);
    if let Some(draft) = draft.clone() {
        let id = conversation.id();
        commit(conversation, move |tx| {
            async move {
                tx.append_entry(id, draft).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }
    (view, draft)
}

fn desired_map(desired: &[(&str, &str)]) -> IndexMap<String, String> {
    desired
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn system_message(draft: &EntryDraft) -> &pi_durable_rs_ai::types::SystemMessage {
    match draft.model.as_ref().and_then(|model| model.first()) {
        Some(Message::System(message)) => message,
        other => panic!("expected a system message, got {other:?}"),
    }
}

/// Plan against the current context, append the plan, and check that replay then yields `desired`'s values: after a
/// head cut (a baseline) in `desired`'s order, otherwise with the sections shown before keeping their places and the new
/// ones after them. The planned entry as a list (none or one).
async fn apply(conversation: &dyn Conversation, desired: &[(&str, &str)]) -> Vec<JsonValue> {
    let (view, draft) = plan_and_append(conversation, desired, &[]).await;
    let replayed = pi_durable_rs::harness::prompt::replay_sections(
        &conversation
            .context(&context(), None)
            .await
            .unwrap()
            .messages,
    );
    let desired_values = desired_map(desired);
    let mut replayed_sorted: Vec<_> = replayed.clone().into_iter().collect();
    replayed_sorted.sort();
    let mut desired_sorted: Vec<_> = desired_values.clone().into_iter().collect();
    desired_sorted.sort();
    assert_eq!(replayed_sorted, desired_sorted);
    let replayed_keys: Vec<&String> = replayed.keys().collect();
    if rebaselines(&view) {
        assert_eq!(replayed_keys, desired_values.keys().collect::<Vec<_>>());
    } else {
        let kept: Vec<String> = pi_durable_rs::harness::prompt::replay_sections(&view.messages)
            .into_keys()
            .filter(|key| desired_values.contains_key(key))
            .collect();
        assert_eq!(
            replayed_keys[..kept.len()],
            kept.iter().collect::<Vec<_>>()[..]
        );
    }
    let Some(draft) = draft else {
        return Vec::new();
    };
    let message = system_message(&draft);
    assert_match_object(
        &serde_json::to_value(message).unwrap(),
        &json!({ "role": "system", "content": "", "timestamp": 7.0 }),
    );
    let omit = draft.edits.as_ref().map(|edits| {
        edits
            .iter()
            .map(|edit| {
                assert_eq!(edit.action, ContextEditAction::Omit);
                edit.target
            })
            .collect::<Vec<_>>()
    });
    let sections = serde_json::to_value(message.sections.as_ref().unwrap()).unwrap();
    vec![match omit {
        None => json!({ "sections": sections }),
        Some(omit) => json!({ "sections": sections, "omit": omit }),
    }]
}

async fn root() -> Arc<dyn Conversation> {
    let opened = open_harness(Arc::new(MemoryStorage::new()), &[], Default::default())
        .await
        .unwrap();
    opened.harness.root(&context(), None).await.unwrap()
}

async fn last_system_id(conversation: &dyn Conversation) -> EntryId {
    let page = conversation
        .entries(
            EntryQuery {
                conversation_id: conversation.id(),
                min_entry_id: None,
                max_entry_id: None,
                order: None,
            },
            100,
            None,
            &context(),
        )
        .await
        .unwrap();
    page.items
        .iter()
        .find(|entry| entry.kind == "pi.system")
        .expect("a system entry")
        .id
}

async fn marker(conversation: &dyn Conversation, head: DraftHead) -> EntryId {
    let id = conversation.id();
    let mut draft = EntryDraft::new("summary");
    draft.head = Some(head);
    draft.model = Some(vec![Message::User(user("summary"))]);
    commit(conversation, move |tx| {
        async move { Ok(tx.append_entry(id, draft).await?.id) }.boxed()
    })
    .await
    .unwrap()
}

fn section(
    key: &str,
    render: RenderSection<ToolRegistration>,
    tag: Option<bool>,
) -> PromptSection<ToolRegistration> {
    PromptSection {
        key: key.to_owned(),
        render,
        tag,
    }
}

/// Reads no document.
struct NoReads;

impl DocumentReader for NoReads {
    fn snapshot(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _context: &pi_durable_rs_chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }

    fn snapshot_as_of(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _at: EntryId,
        _context: &pi_durable_rs_chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }
}

fn input() -> PromptInput<ToolRegistration> {
    PromptInput {
        conversation_id: pi_durable_rs::ids::id_from_number(1),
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
        read: Arc::new(NoReads),
    }
}

fn render(
    text: impl Fn() -> Result<Option<String>, AbortReason> + Send + Sync + 'static,
) -> RenderSection<ToolRegistration> {
    let text = Arc::new(text);
    Arc::new(move |_, _| {
        let result = text();
        async move { result }.boxed()
    })
}

mod system_prompt_preparation {
    use pi_durable_rs::harness::agent::{resolve_agent, resolve_settings};
    use pi_durable_rs::harness::define::{SectionOptions, define_extension, wrap_section};
    use pi_durable_rs::harness::prompt::{render_sections, replay_sections};
    use pi_durable_rs::harness::registry::create_registry;
    use pi_durable_rs::harness::types::Extension;
    use pi_durable_rs_js::abort::AbortController;

    use super::*;
    use crate::harness_support::add_section;
    use crate::session_support::{message, plain_error};

    #[tokio::test]
    async fn renders_sections_in_order_with_tags_omissions_wrappers_and_failures() {
        let registry = create_registry::<ToolRegistration>();
        add_section(
            &registry,
            "preamble",
            render(|| Ok(Some("You are helpful.".to_owned()))),
            Some(SectionOptions { tag: Some(false) }),
            None,
        );
        add_section(
            &registry,
            "cwd",
            render(|| Ok(Some("/repo".to_owned()))),
            None,
            None,
        );
        add_section(&registry, "skipped", render(|| Ok(None)), None, None);
        add_section(
            &registry,
            "failing",
            render(|| Err(plain_error("render failed"))),
            None,
            None,
        );
        add_section(
            &registry,
            "new-failing",
            render(|| Err(plain_error("also failed"))),
            None,
            None,
        );
        let mut git = Extension::new("git");
        git.wraps = Some(vec![wrap_section(
            "cwd",
            |inner: PromptSection<ToolRegistration>| {
                let render = inner.render.clone();
                Ok(PromptSection {
                    render: Arc::new(move |value, ctx| {
                        let render = render.clone();
                        async move {
                            let text = render(value, ctx).await?;
                            Ok(Some(format!("{} (git)", text.unwrap_or_default())))
                        }
                        .boxed()
                    }),
                    ..inner
                })
            },
        )]);
        registry.install(Arc::new(define_extension(git))).unwrap();
        let reports: Arc<Mutex<Vec<AbortReason>>> = Arc::default();
        let shown = IndexMap::from([
            (
                "failing".to_owned(),
                "<failing>\nold\n</failing>".to_owned(),
            ),
            ("cwd".to_owned(), "stale".to_owned()),
        ]);
        let agent = resolve_agent(
            None,
            &*registry.snapshot(),
            &resolve_settings(None),
            &|error, _| panic!("{}", message(&error)),
        );
        let report = reports.clone();
        let desired = render_sections(
            &agent.sections,
            input(),
            &shown,
            Arc::new(move |error, _| {
                report.lock().push(error);
                Ok(())
            }),
            &context(),
        )
        .await
        .unwrap();
        assert_eq!(
            desired.into_iter().collect::<Vec<_>>(),
            [
                ("preamble".to_owned(), "You are helpful.".to_owned()),
                ("cwd".to_owned(), "<cwd>\n/repo (git)\n</cwd>".to_owned()),
                (
                    "failing".to_owned(),
                    "<failing>\nold\n</failing>".to_owned()
                ),
            ]
        );
        assert_eq!(
            reports.lock().iter().map(message).collect::<Vec<_>>(),
            ["render failed", "also failed"]
        );
    }

    #[tokio::test]
    async fn propagates_section_errors_after_cancellation() {
        let controller = AbortController::new();
        controller.abort(Some(plain_error("cancelled")));
        let cancelled =
            pi_durable_rs_chord::context::with_abort_signal(controller.signal(), &context());
        let failing = section("a", render(|| Err(plain_error("cancelled"))), None);
        let result = render_sections(
            &[failing],
            input(),
            &IndexMap::new(),
            Arc::new(|_, _| Ok(())),
            &cancelled,
        )
        .await;
        crate::session_support::assert_throws(result, "cancelled");
    }

    #[test]
    fn replays_sections_in_place_deletes_on_null_and_appends_re_additions() {
        let system = |sections: JsonValue| -> Message {
            Message::System(
                serde_json::from_value(json!({
                    "role": "system",
                    "content": "",
                    "sections": sections,
                    "timestamp": 1,
                }))
                .unwrap(),
            )
        };
        let shown = replay_sections(&[
            system(json!({ "a": "1", "b": "2", "c": "3" })),
            Message::User(user("x")),
            system(json!({ "b": "20", "a": null })),
            system(json!({ "a": "10" })),
        ]);
        assert_eq!(
            shown.into_iter().collect::<Vec<_>>(),
            [
                ("b".to_owned(), "20".to_owned()),
                ("c".to_owned(), "3".to_owned()),
                ("a".to_owned(), "10".to_owned()),
            ]
        );
    }

    #[tokio::test]
    async fn emits_minimal_value_patches_removals_and_additions() {
        let conversation = root().await;
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("b", "2"), ("c", "3")]).await,
            [json!({ "sections": { "a": "1", "b": "2", "c": "3" } })]
        );
        assert_eq!(
            apply(
                &*conversation,
                &[("a", "1"), ("b", "20"), ("c", "3"), ("d", "4")]
            )
            .await,
            [json!({ "sections": { "b": "20", "d": "4" } })]
        );
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("c", "3"), ("d", "4")]).await,
            [json!({ "sections": { "b": null } })]
        );
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("c", "3"), ("d", "4")]).await,
            Vec::<JsonValue>::new()
        );
        assert_eq!(
            apply(&*conversation, &[]).await,
            [json!({ "sections": { "a": null, "c": null, "d": null } })]
        );
    }

    #[tokio::test]
    async fn sends_nothing_for_order_only_changes_and_patches_new_and_returning_sections_as_one_key_each_keeping_the_shown_order()
     {
        let conversation = root().await;
        apply(&*conversation, &[("a", "1"), ("b", "2")]).await;
        // The same values in another order: nothing to send.
        assert_eq!(
            apply(&*conversation, &[("b", "2"), ("a", "1")]).await,
            Vec::<JsonValue>::new()
        );
        assert_eq!(shown_order(&*conversation).await, ["a", "b"]);
        // A section new before an existing one appends: one key, no removals.
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("x", "9"), ("b", "2")]).await,
            [json!({ "sections": { "x": "9" } })]
        );
        assert_eq!(shown_order(&*conversation).await, ["a", "b", "x"]);
        let readded = root().await;
        apply(&*readded, &[("a", "1"), ("b", "2"), ("c", "3")]).await;
        assert_eq!(
            apply(&*readded, &[("a", "1"), ("c", "3")]).await,
            [json!({ "sections": { "b": null } })]
        );
        // Coming back, it appends after `c`.
        assert_eq!(
            apply(&*readded, &[("a", "1"), ("b", "2"), ("c", "3")]).await,
            [json!({ "sections": { "b": "2" } })]
        );
        assert_eq!(shown_order(&*readded).await, ["a", "c", "b"]);
        // The next baseline restores the desired order.
        marker(&*readded, DraftHead::SelfEntry).await;
        assert_eq!(
            apply(&*readded, &[("a", "1"), ("b", "2"), ("c", "3")]).await,
            [json!({ "sections": { "a": "1", "b": "2", "c": "3" } })]
        );
        assert_eq!(shown_order(&*readded).await, ["a", "b", "c"]);
    }

    #[tokio::test]
    async fn rebaselines_after_a_head_marker_omitting_retained_deltas_on_both_sides_of_it() {
        let conversation = root().await;
        apply(&*conversation, &[("a", "1"), ("b", "2")]).await;
        let id = conversation.id();
        commit(&*conversation, move |tx| {
            async move {
                let mut draft = EntryDraft::new("pi.user");
                draft.model = Some(vec![Message::User(user("hi"))]);
                tx.append_entry(id, draft).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        apply(&*conversation, &[("a", "1"), ("b", "20")]).await;
        let delta = last_system_id(&*conversation).await;
        // The head keeps the delta but cuts its baseline: replay alone would show only `b`.
        marker(&*conversation, DraftHead::Entry(delta)).await;
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("b", "20")]).await,
            [json!({ "sections": { "a": "1", "b": "20" }, "omit": [delta] })]
        );
        let baseline = last_system_id(&*conversation).await;
        // A system entry follows the marker now, so later changes are ordinary patches.
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("b", "21")]).await,
            [json!({ "sections": { "b": "21" } })]
        );
        let after = last_system_id(&*conversation).await;
        // A second marker keeps deltas from both sides of the first one.
        marker(&*conversation, DraftHead::Entry(delta)).await;
        assert_eq!(
            apply(&*conversation, &[("a", "1"), ("b", "21")]).await,
            [json!({ "sections": { "a": "1", "b": "21" }, "omit": [delta, baseline, after] })]
        );
    }

    #[tokio::test]
    async fn writes_a_complete_post_head_baseline_even_when_replay_already_matches() {
        let conversation = root().await;
        apply(&*conversation, &[("a", "1")]).await;
        let baseline = last_system_id(&*conversation).await;
        marker(&*conversation, DraftHead::Entry(baseline)).await;
        assert_eq!(
            apply(&*conversation, &[("a", "1")]).await,
            [json!({ "sections": { "a": "1" }, "omit": [baseline] })]
        );
        marker(&*conversation, DraftHead::SelfEntry).await;
        assert_eq!(
            apply(&*conversation, &[]).await,
            [json!({ "sections": {} })]
        );
        assert_eq!(apply(&*conversation, &[]).await, Vec::<JsonValue>::new());
    }
}

mod tool_loadout_preparation {
    use pi_durable_rs_schema::builders::{Property, obj};

    use super::*;

    fn declaration(name: &str, description: Option<&str>) -> Tool {
        Tool {
            name: name.to_owned(),
            description: description.unwrap_or(name).to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
        }
    }

    /// The tools the model is offered now, by name, in the order it has them.
    async fn offered_order(conversation: &dyn Conversation) -> Vec<String> {
        let view = conversation.context(&context(), None).await.unwrap();
        get_current_tools(&view.messages)
            .into_iter()
            .map(|tool| tool.name)
            .collect()
    }

    fn names(tools: &[Tool]) -> Vec<&str> {
        tools.iter().map(|tool| tool.name.as_str()).collect()
    }

    /// Plan tools only, append the plan, check that replay offers `tools`' declarations (after a head cut, a baseline,
    /// in `tools`' order; otherwise the ones offered before and unchanged keeping their places, the rest after them),
    /// and return the planned entry's changes as a list (none or one).
    async fn apply_tools(
        conversation: &dyn Conversation,
        tools: &[Tool],
        sections: &[(&str, &str)],
    ) -> Vec<JsonValue> {
        let (view, draft) = plan_and_append(conversation, sections, tools).await;
        let offered = get_current_tools(
            &conversation
                .context(&context(), None)
                .await
                .unwrap()
                .messages,
        );
        let by_name = |list: &[Tool]| -> std::collections::BTreeMap<String, Tool> {
            list.iter()
                .map(|tool| (tool.name.clone(), tool.clone()))
                .collect()
        };
        let declared: Vec<Tool> = tools.iter().map(to_tool_declaration).collect();
        assert_eq!(by_name(&offered), by_name(&declared));
        if rebaselines(&view) {
            assert_eq!(names(&offered), names(tools));
        } else {
            let unchanged: Vec<Tool> = get_current_tools(&view.messages)
                .into_iter()
                .filter(|tool| tools.iter().any(|next| declarations_equal(next, tool)))
                .collect();
            assert_eq!(names(&offered)[..unchanged.len()], names(&unchanged)[..]);
        }
        let Some(draft) = draft else {
            return Vec::new();
        };
        let message = system_message(&draft);
        let mut changes = serde_json::Map::new();
        if let Some(removed) = &message.tools_removed {
            changes.insert(
                "removed".to_owned(),
                json!(removed.iter().map(|tool| &tool.name).collect::<Vec<_>>()),
            );
        }
        if let Some(added) = &message.tools_added {
            changes.insert(
                "added".to_owned(),
                json!(added.iter().map(|tool| &tool.name).collect::<Vec<_>>()),
            );
        }
        if let Some(sections) = &message.sections {
            changes.insert(
                "sections".to_owned(),
                serde_json::to_value(sections).unwrap(),
            );
        }
        vec![JsonValue::Object(changes)]
    }

    #[tokio::test]
    async fn adds_removes_and_replaces_changed_declarations_keeping_the_offered_order() {
        let conversation = root().await;
        let (a, b, c) = (
            declaration("a", None),
            declaration("b", None),
            declaration("c", None),
        );
        assert_eq!(
            apply_tools(&*conversation, &[a.clone(), b.clone()], &[]).await,
            [json!({ "added": ["a", "b"] })]
        );
        assert_eq!(
            apply_tools(&*conversation, &[a.clone(), b.clone()], &[]).await,
            Vec::<JsonValue>::new()
        );
        assert_eq!(
            apply_tools(&*conversation, &[a.clone(), b.clone(), c.clone()], &[]).await,
            [json!({ "added": ["c"] })]
        );
        assert_eq!(
            apply_tools(&*conversation, &[a.clone(), c.clone()], &[]).await,
            [json!({ "removed": ["b"] })]
        );
        // A changed declaration is removed and re-added: it moves to the end, the others stay.
        let a2 = declaration("a", Some("changed"));
        assert_eq!(
            apply_tools(&*conversation, &[a2.clone(), c.clone()], &[]).await,
            [json!({ "removed": ["a"], "added": ["a"] })]
        );
        assert_eq!(offered_order(&*conversation).await, ["c", "a"]);
        // The same declarations in another order: nothing to send.
        assert_eq!(
            apply_tools(&*conversation, &[a2.clone(), c.clone()], &[]).await,
            Vec::<JsonValue>::new()
        );
        // A tool new before an offered one appends: one addition, no removals.
        assert_eq!(
            apply_tools(&*conversation, &[b.clone(), a2.clone(), c.clone()], &[]).await,
            [json!({ "added": ["b"] })]
        );
        assert_eq!(offered_order(&*conversation).await, ["c", "a", "b"]);
        assert_eq!(
            apply_tools(&*conversation, &[], &[]).await,
            [json!({ "removed": ["c", "a", "b"] })]
        );
    }

    #[tokio::test]
    async fn puts_tool_changes_on_the_section_entry_and_re_declares_every_tool_in_order_after_a_head_cut()
     {
        let conversation = root().await;
        let (a, b, c) = (
            declaration("a", None),
            declaration("b", None),
            declaration("c", None),
        );
        assert_eq!(
            apply_tools(
                &*conversation,
                std::slice::from_ref(&a),
                &[("x", "1"), ("y", "2")]
            )
            .await,
            [json!({ "added": ["a"], "sections": { "x": "1", "y": "2" } })]
        );
        let id = conversation.id();
        let kept = commit(&*conversation, move |tx| {
            async move {
                let mut draft = EntryDraft::new("pi.user");
                draft.model = Some(vec![Message::User(user("keep"))]);
                Ok(tx.append_entry(id, draft).await?.id)
            }
            .boxed()
        })
        .await
        .unwrap();
        // A section order change alone sends nothing: the tool change has an entry of its own.
        assert_eq!(
            apply_tools(
                &*conversation,
                &[a.clone(), b.clone()],
                &[("y", "2"), ("x", "1")]
            )
            .await,
            [json!({ "added": ["b"] })]
        );
        // A section and a tool change share one entry.
        assert_eq!(
            apply_tools(
                &*conversation,
                &[a.clone(), b.clone(), c.clone()],
                &[("y", "2"), ("x", "10")]
            )
            .await,
            [json!({ "added": ["c"], "sections": { "x": "10" } })]
        );
        // A tool order change alone sends nothing either.
        assert_eq!(
            apply_tools(
                &*conversation,
                &[c.clone(), b.clone(), a.clone()],
                &[("y", "2"), ("x", "10")]
            )
            .await,
            Vec::<JsonValue>::new()
        );
        // A head keeping the deltas that declared `b` and `c` (offered as a, b, c): the baseline omits them and
        // declares every tool in the desired order.
        marker(&*conversation, DraftHead::Entry(kept)).await;
        assert_eq!(
            apply_tools(
                &*conversation,
                &[c.clone(), b.clone(), a.clone()],
                &[("y", "2"), ("x", "10")]
            )
            .await,
            [json!({ "added": ["c", "b", "a"], "sections": { "y": "2", "x": "10" } })]
        );
        assert_eq!(offered_order(&*conversation).await, ["c", "b", "a"]);
        // After a head that cuts everything, the same.
        marker(&*conversation, DraftHead::SelfEntry).await;
        assert_eq!(
            apply_tools(
                &*conversation,
                &[c.clone(), b.clone(), a.clone()],
                &[("y", "2"), ("x", "10")]
            )
            .await,
            [json!({ "added": ["c", "b", "a"], "sections": { "y": "2", "x": "10" } })]
        );
    }
}
