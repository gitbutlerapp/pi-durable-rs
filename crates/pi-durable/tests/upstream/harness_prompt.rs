//! Port of packages/durable/test/harness-prompt.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `apply()` and `applyTools()` return each planned message's changes as JSON, so the assertions compare JSON
//!   objects as `toEqual` does.
//! - Commit callbacks of conversation handles return a `CommitValue`, taken back with `downcast_commit`.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use parking_lot::Mutex;
use pi_ai::types::{Message, ModelThinkingLevel, Tool};
use pi_ai::utils::transcript::{get_current_tools, to_tool_declaration};
use pi_durable::documents::AnyDocToken;
use pi_durable::harness::types::{
    Agent, CommitValue, Conversation, PromptInput, PromptSection, RenderSection, ToolRegistration,
    downcast_commit,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::{
    ContextEditAction, DocArgs, DocumentReader, DraftHead, EntryDraft, EntryId, EntryQuery,
    JsonObject, Tx,
};
use pi_js::AbortReason;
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

async fn append_all(conversation: &dyn Conversation, drafts: Vec<EntryDraft>) {
    let id = conversation.id();
    commit(conversation, move |tx| {
        async move {
            for draft in drafts {
                tx.append_entry(id, draft).await?;
            }
            Ok(())
        }
        .boxed()
    })
    .await
    .unwrap();
}

fn desired_map(desired: &[(&str, &str)]) -> IndexMap<String, String> {
    desired
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn system_message(draft: &EntryDraft) -> &pi_ai::types::SystemMessage {
    match draft.model.as_ref().and_then(|model| model.first()) {
        Some(Message::System(message)) => message,
        other => panic!("expected a system message, got {other:?}"),
    }
}

/// Plan against the current context, append the plan, and check that replay then yields `desired` in order.
async fn apply(conversation: &dyn Conversation, desired: &[(&str, &str)]) -> Vec<JsonValue> {
    let view = conversation.context(&context(), None).await.unwrap();
    let drafts =
        pi_durable::harness::prompt::plan_system_entries(&view, &desired_map(desired), &[], 7.0);
    append_all(conversation, drafts.clone()).await;
    let replayed = pi_durable::harness::prompt::replay_sections(
        &conversation
            .context(&context(), None)
            .await
            .unwrap()
            .messages,
    );
    assert_eq!(
        replayed.into_iter().collect::<Vec<_>>(),
        desired_map(desired).into_iter().collect::<Vec<_>>()
    );
    drafts
        .iter()
        .map(|draft| {
            let message = system_message(draft);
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
            match omit {
                None => json!({ "sections": sections }),
                Some(omit) => json!({ "sections": sections, "omit": omit }),
            }
        })
        .collect()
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
        _context: &chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }

    fn snapshot_as_of(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _at: EntryId,
        _context: &chord::context::Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        async { Ok(None) }.boxed()
    }
}

fn input() -> PromptInput<ToolRegistration> {
    PromptInput {
        conversation_id: pi_durable::ids::id_from_number(1),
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
    use pi_durable::harness::agent::{resolve_agent, resolve_settings};
    use pi_durable::harness::define::{SectionOptions, define_extension, wrap_section};
    use pi_durable::harness::prompt::{render_sections, replay_sections};
    use pi_durable::harness::registry::create_registry;
    use pi_durable::harness::types::Extension;
    use pi_js::abort::AbortController;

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
        let cancelled = chord::context::with_abort_signal(controller.signal(), &context());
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
    async fn rewrites_order_only_changes_and_re_additions_as_two_entries() {
        let conversation = root().await;
        apply(&*conversation, &[("a", "1"), ("b", "2")]).await;
        assert_eq!(
            apply(&*conversation, &[("b", "2"), ("a", "1")]).await,
            [
                json!({ "sections": { "a": null, "b": null } }),
                json!({ "sections": { "b": "2", "a": "1" } }),
            ]
        );
        let readded = root().await;
        apply(&*readded, &[("a", "1"), ("b", "2"), ("c", "3")]).await;
        assert_eq!(
            apply(&*readded, &[("a", "1"), ("c", "3")]).await,
            [json!({ "sections": { "b": null } })]
        );
        // Patching would append `b` after `c`.
        assert_eq!(
            apply(&*readded, &[("a", "1"), ("b", "2"), ("c", "3")]).await,
            [
                json!({ "sections": { "a": null, "c": null } }),
                json!({ "sections": { "a": "1", "b": "2", "c": "3" } }),
            ]
        );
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
    use pi_schema::builders::{Property, obj};

    use super::*;

    fn declaration(name: &str, description: Option<&str>) -> Tool {
        Tool {
            name: name.to_owned(),
            description: description.unwrap_or(name).to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
        }
    }

    /// Plan tools only, append the plan, check that replay offers `tools` in order, and return each message's
    /// changes.
    async fn apply_tools(
        conversation: &dyn Conversation,
        tools: &[Tool],
        sections: &[(&str, &str)],
    ) -> Vec<JsonValue> {
        apply_tools_offering(conversation, tools, sections, tools).await
    }

    /// `apply_tools`, checking that replay offers `offered` in order. With change 3 of the app's patch
    /// (03-tool-state-changes) the planner leaves the replayed order alone, so replay can offer `tools` in another
    /// order.
    async fn apply_tools_offering(
        conversation: &dyn Conversation,
        tools: &[Tool],
        sections: &[(&str, &str)],
        offered_order: &[Tool],
    ) -> Vec<JsonValue> {
        let view = conversation.context(&context(), None).await.unwrap();
        let drafts = pi_durable::harness::prompt::plan_system_entries(
            &view,
            &desired_map(sections),
            tools,
            7.0,
        );
        append_all(conversation, drafts.clone()).await;
        let offered = get_current_tools(
            &conversation
                .context(&context(), None)
                .await
                .unwrap()
                .messages,
        );
        assert_eq!(
            offered,
            offered_order
                .iter()
                .map(to_tool_declaration)
                .collect::<Vec<_>>()
        );
        drafts
            .iter()
            .map(|draft| {
                let message = system_message(draft);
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
                JsonValue::Object(changes)
            })
            .collect()
    }

    // patched: adds, removes, replaces changed declarations, and rewrites the order when needed: 03-tool-state-changes: getToolStateChanges declares only changed tools and never rewrites the order
    #[tokio::test]
    async fn adds_removes_replaces_changed_declarations_and_rewrites_the_order_when_needed() {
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
        // A changed declaration at the end is removed and re-added in place.
        let c2 = declaration("c", Some("changed"));
        assert_eq!(
            apply_tools(&*conversation, &[a.clone(), c2.clone()], &[]).await,
            [json!({ "removed": ["c"], "added": ["c"] })]
        );
        // A changed declaration in the middle is removed and re-added; the other tools stay declared as they are.
        let a2 = declaration("a", Some("changed"));
        assert_eq!(
            apply_tools_offering(
                &*conversation,
                &[a2.clone(), c2.clone()],
                &[],
                &[c2.clone(), a2.clone()]
            )
            .await,
            [json!({ "removed": ["a"], "added": ["a"] })]
        );
        // Order-only change: nothing is declared again.
        assert_eq!(
            apply_tools_offering(
                &*conversation,
                &[c2.clone(), a2.clone()],
                &[],
                &[c2.clone(), a2.clone()]
            )
            .await,
            Vec::<JsonValue>::new()
        );
        assert_eq!(
            apply_tools(&*conversation, &[], &[]).await,
            [json!({ "removed": ["c", "a"] })]
        );
    }

    #[tokio::test]
    async fn puts_tool_changes_on_the_last_section_entry_and_re_declares_every_tool_after_a_head_cut()
     {
        let conversation = root().await;
        let (a, b) = (declaration("a", None), declaration("b", None));
        assert_eq!(
            apply_tools(
                &*conversation,
                std::slice::from_ref(&a),
                &[("x", "1"), ("y", "2")]
            )
            .await,
            [json!({ "added": ["a"], "sections": { "x": "1", "y": "2" } })]
        );
        // Section order changes need two entries; the tool change rides on the second.
        assert_eq!(
            apply_tools(
                &*conversation,
                &[a.clone(), b.clone()],
                &[("y", "2"), ("x", "1")]
            )
            .await,
            [
                json!({ "sections": { "x": null, "y": null } }),
                json!({ "added": ["b"], "sections": { "y": "2", "x": "1" } }),
            ]
        );
        marker(&*conversation, DraftHead::SelfEntry).await;
        assert_eq!(
            apply_tools(
                &*conversation,
                &[a.clone(), b.clone()],
                &[("y", "2"), ("x", "1")]
            )
            .await,
            [json!({ "added": ["a", "b"], "sections": { "y": "2", "x": "1" } })]
        );
    }
}
