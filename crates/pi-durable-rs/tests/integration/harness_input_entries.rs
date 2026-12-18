//! Inputs placed as application entries, and data-only writes appended at once.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use pi_durable_rs::errors::ConversationBusy;
use pi_durable_rs::harness::types::{SubmissionAbortResult, SubmissionDraft};
use pi_durable_rs::types::EntryRecord;
use pi_durable_rs_ai::types::Message;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{ChatSetup, text_of};
use crate::harness_inbox::{
    Requests, answer, assert_equal_with_numbers, call_count, calls, draft, entries, failure, gated,
    hold, inbox_items, input, js, json_of, live, open, open_on, request_log, reset, setup, sqlite,
    status, submit, tool_result, tool_running, try_submit, wait,
};
use crate::harness_support::add_section;
use crate::live_support::view_history;
use crate::session_support::{assert_match_object, context, message};
use crate::task_support::{Deferred, deferred};

/// Kind, application data, and model text of each entry, skipping system entries.
fn transcript(entries: &[EntryRecord]) -> Vec<JsonValue> {
    entries
        .iter()
        .filter(|entry| entry.kind != "pi.system")
        .map(|entry| {
            let message = entry.model.as_ref().and_then(|model| model.first());
            let text = match message {
                None | Some(Message::ToolResult(_)) => None,
                message => text_of(message),
            };
            let mut row = vec![json!(entry.kind)];
            if let Some(data) = &entry.data
                && !entry.kind.starts_with("pi.")
            {
                row.push(js(data));
            }
            if let Some(text) = text {
                row.push(json!(text));
            }
            JsonValue::Array(row)
        })
        .collect()
}

/// Register a `hold` tool whose calls wait for `gate`.
fn hold_tool(setup: &ChatSetup, gate: &Deferred) {
    crate::harness_inbox::hold_tool(
        setup,
        gate,
        Some(tool_result(
            json!({ "output": [{ "type": "text", "text": "held" }] }),
        )),
    );
}

fn mention(text: &str) -> JsonValue {
    json!({ "kind": "chat.mention", "data": { "author": "ann", "text": text } })
}

/// `{ type: "input", content, entry }`.
fn input_as(content: &str, entry: JsonValue) -> JsonValue {
    json!({ "type": "input", "content": content, "entry": entry })
}

fn first_text(entry: &EntryRecord) -> Option<String> {
    text_of(entry.model.as_ref().and_then(|model| model.first()))
}

mod input_entries {
    use super::*;

    #[tokio::test]
    async fn places_an_idle_input_as_its_entry_the_given_kind_and_data_with_the_content_as_its_user_message()
     {
        let setup = setup();
        setup.set_now(|| 42.0);
        let requests: Requests = Arc::default();
        setup
            .faux
            .set_responses(vec![request_log(&requests, answer("hi ann"))]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input_as("ann: hi", mention("hi"))).await;
        let settled = wait(&submission).await;
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                json!(["chat.mention", { "author": "ann", "text": "hi" }, "ann: hi"]),
                json!(["pi.assistant", "hi ann"]),
            ]
        );
        let placed = all
            .iter()
            .find(|entry| entry.kind == "chat.mention")
            .unwrap();
        assert_eq!(
            json_of(&placed.model),
            json!([{ "role": "user", "content": "ann: hi", "timestamp": 42 }])
        );
        assert_match_object(
            &settled,
            &json!({ "status": "done", "entry": placed.id, "answer": all.last().unwrap().id }),
        );
        assert_eq!(*requests.lock(), vec![vec!["user:ann: hi"]]);
        // The context of a fork at the input is the same as for a pi.user entry.
        let view = root.context(&context(), Some(placed.id)).await.unwrap();
        let messages: Vec<Message> = view
            .messages
            .into_iter()
            .filter(|message| !matches!(message, Message::System(_)))
            .collect();
        assert_eq!(json_of(&messages), json_of(&placed.model));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_an_input_entry_whose_kind_is_not_a_non_empty_string_writing_nothing() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        let before = entries(root.as_ref()).await.len();
        // A number is no kind at all: such a draft is not a `SubmissionDraft`.
        assert!(
            serde_json::from_value::<SubmissionDraft>(input_as("x", json!({ "kind": 123 })))
                .is_err()
        );
        for kind in [""] {
            let rejected = try_submit(root.as_ref(), input_as("x", json!({ "kind": kind }))).await;
            let error = rejected.err().expect("a rejection");
            assert!(
                message(&error).contains("An input entry's kind must be"),
                "{}",
                message(&error)
            );
        }
        assert_eq!(entries(root.as_ref()).await.len(), before);
        assert_eq!(live(harness.as_ref(), root.id()).await, Some(json!({})));
        // Writes keep their kinds: reset() writes pi.reset.
        reset(root.as_ref(), None).await;
        assert_eq!(
            entries(root.as_ref())
                .await
                .last()
                .map(|entry| entry.kind.clone()),
            Some("pi.reset".to_owned())
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn places_an_input_as_a_pi_entry_kind_the_prefix_is_pi_core_s_by_convention_not_checked()
    {
        let setup = setup();
        setup.faux.set_responses(vec![answer("hi").into()]);
        let (harness, root) = open(&setup).await;
        let entry = json!({ "kind": "pi.harness.input", "data": { "author": "ann" } });
        let settled = wait(&submit(root.as_ref(), input_as("hi", entry)).await).await;
        let all = entries(root.as_ref()).await;
        let placed = all
            .iter()
            .find(|record| record.kind == "pi.harness.input")
            .unwrap();
        assert_eq!(placed.data, Some(json!({ "author": "ann" })));
        assert_match_object(&settled, &json!({ "status": "done", "entry": placed.id }));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn takes_only_kind_and_data_from_an_untyped_caller_s_entry() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![
            answer("idle").into(),
            first.step.clone(),
            answer("queued").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let extra = json!({
            "kind": "chat.mention",
            "model": [{ "role": "user", "content": "forged", "timestamp": 0 }],
            "head": "self",
            "edits": [{ "target": 1, "action": "omit" }],
        });
        let untyped = |content: &str| input_as(content, extra.clone());
        wait(&submit(root.as_ref(), untyped("idle")).await).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let queued = submit(root.as_ref(), untyped("later")).await;
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await.last(),
            Some(&json!({
                "id": queued.id(),
                "mode": "followUp",
                "content": "later",
                "entry": { "kind": "chat.mention" },
            }))
        );
        first.release();
        queued.wait(&context()).await.unwrap();
        let mentions: Vec<JsonValue> = entries(root.as_ref())
            .await
            .iter()
            .filter(|entry| entry.kind == "chat.mention")
            .map(|entry| {
                json!([
                    entry.head,
                    entry.edits.as_ref().map(json_of),
                    first_text(entry),
                    entry.model.as_ref().map(Vec::len),
                ])
            })
            .collect();
        assert_eq!(
            mentions,
            [
                json!([null, null, "idle", 1]),
                json!([null, null, "later", 1])
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn queues_busy_inputs_with_their_entries_in_the_inbox_and_places_them_as_those_entries_at_boundaries()
     {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(&setup, &gate);
        setup.faux.set_responses(vec![
            hold(),
            answer("after tools").into(),
            answer("follow-up").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let steer = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "s", "entry": mention("s"), "whenBusy": "steer", "requestId": "r-s" }),
        )
        .await;
        let follow_up = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "f", "entry": { "kind": "p2.input" }, "whenBusy": "followUp" }),
        )
        .await;
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await,
            [
                json!({
                    "id": steer.id(),
                    "mode": "steer",
                    "content": "s",
                    "entry": { "kind": "chat.mention", "data": { "author": "ann", "text": "s" } },
                }),
                json!({ "id": follow_up.id(), "mode": "followUp", "content": "f", "entry": { "kind": "p2.input" } }),
            ]
        );
        // The request ID deduplicates a queued input with an entry as any other.
        let again = submit(
            root.as_ref(),
            json!({
                "type": "input",
                "content": "other",
                "entry": mention("other"),
                "whenBusy": "steer",
                "requestId": "r-s",
            }),
        )
        .await;
        assert_eq!(again.id(), steer.id());
        let rejected = try_submit(
            root.as_ref(),
            json!({ "type": "input", "content": "x", "entry": mention("x"), "whenBusy": "reject" }),
        )
        .await;
        let error = rejected.err().expect("a rejection");
        assert!(
            error.downcast_ref::<ConversationBusy>().is_some(),
            "{}",
            message(&error)
        );
        assert_eq!(inbox_items(harness.as_ref(), root.as_ref()).await.len(), 2);

        gate.resolve(());
        follow_up.wait(&context()).await.unwrap();
        let all = entries(root.as_ref()).await;
        assert_eq!(
            transcript(&all),
            [
                json!(["pi.user", "a"]),
                json!(["pi.assistant"]),
                json!(["pi.tool-result"]),
                json!(["chat.mention", { "author": "ann", "text": "s" }, "s"]),
                json!(["pi.assistant", "after tools"]),
                json!(["p2.input", "f"]),
                json!(["pi.assistant", "follow-up"]),
            ]
        );
        let answers: Vec<&EntryRecord> = all
            .iter()
            .filter(|entry| entry.kind == "pi.assistant")
            .collect();
        let placed = |kind: &str| all.iter().find(|entry| entry.kind == kind).unwrap().id;
        assert_match_object(
            &status(&input_).await,
            &json!({ "status": "done", "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&steer).await,
            &json!({ "status": "done", "entry": placed("chat.mention"), "answer": answers[1].id }),
        );
        assert_match_object(
            &status(&follow_up).await,
            &json!({ "status": "done", "entry": placed("p2.input"), "answer": answers[2].id }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn withdraws_queued_inputs_with_entries_one_by_one_and_by_conversation_abort() {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let withdrawn = submit(root.as_ref(), input_as("w", mention("w"))).await;
        let aborted = submit(root.as_ref(), input_as("x", mention("x"))).await;
        assert_eq!(
            withdrawn.abort(&context()).await.unwrap(),
            SubmissionAbortResult::Aborted
        );
        let ids: Vec<JsonValue> = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .iter()
            .map(|item| item["id"].clone())
            .collect();
        assert_eq!(ids, [json!(aborted.id())]);
        let later = submit(
            root.as_ref(),
            json!({ "type": "input", "content": [{ "type": "text", "text": "y" }], "whenBusy": "followUp" }),
        )
        .await;
        // The abort returns what it withdrew, in ID order: a host can hand each input back.
        let result = root.abort(&context(), None).await.unwrap();
        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            json!({
                "withdrawn": [
                    {
                        "conversationId": root.id(),
                        "id": aborted.id(),
                        "mode": "followUp",
                        "content": "x",
                        "entry": mention("x"),
                    },
                    {
                        "conversationId": root.id(),
                        "id": later.id(),
                        "mode": "followUp",
                        "content": [{ "type": "text", "text": "y" }],
                    },
                ],
            })
        );
        for submission in [&withdrawn, &aborted, &later] {
            assert_match_object(
                &wait(submission).await,
                &json!({ "status": "unanswered", "reason": "aborted" }),
            );
        }
        assert_match_object(
            &wait(&input_).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert!(
            inbox_items(harness.as_ref(), root.as_ref())
                .await
                .is_empty()
        );
        assert!(
            !entries(root.as_ref())
                .await
                .iter()
                .any(|entry| entry.kind == "chat.mention")
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_onabort_keep_inputs_queued_through_a_conversation_abort_the_next_input_places_them()
     {
        let setup = setup();
        let first = gated(answer("first"));
        let requests: Requests = Arc::default();
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let withdrawn = submit(root.as_ref(), input("w")).await;
        let kept = submit(
            root.as_ref(),
            json!({
                "type": "input",
                "content": "k",
                "entry": mention("k"),
                "whenBusy": "followUp",
                "onAbort": "keep",
            }),
        )
        .await;
        // The abort answers only what it withdrew: the kept input is not among them.
        let result = root.abort(&context(), None).await.unwrap();
        assert_eq!(
            result
                .withdrawn
                .iter()
                .map(|item| item.id)
                .collect::<Vec<_>>(),
            [withdrawn.id()]
        );
        assert_match_object(
            &wait(&withdrawn).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        assert_match_object(
            &wait(&input_).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        // Kept as a failed run keeps its queue: still queued, no run started for it.
        assert_eq!(
            inbox_items(harness.as_ref(), root.as_ref()).await,
            [json!({
                "id": kept.id(),
                "mode": "followUp",
                "content": "k",
                "entry": mention("k"),
                "onAbort": "keep",
            })]
        );
        assert_eq!(status(&kept).await["status"], "queued");
        assert!(
            live(harness.as_ref(), root.id())
                .await
                .is_some_and(|live| live.get("run").is_none())
        );
        // The next input queues behind it and places it first (one follow-up at a time: a run each).
        setup.faux.set_responses(vec![
            request_log(&requests, answer("second")),
            request_log(&requests, answer("third")),
        ]);
        let next = submit(root.as_ref(), input("n")).await;
        assert_match_object(&wait(&kept).await, &json!({ "status": "done" }));
        assert_match_object(&wait(&next).await, &json!({ "status": "done" }));
        let last: Vec<Option<String>> = requests
            .lock()
            .iter()
            .map(|messages| messages.last().cloned())
            .collect();
        assert_eq!(last, [Some("user:k".to_owned()), Some("user:n".to_owned())]);
        // The explicit withdrawal still withdraws a kept input.
        let busy = gated(answer("fourth"));
        setup.faux.set_responses(vec![busy.step.clone()]);
        let running = submit(root.as_ref(), input("b")).await;
        busy.reached().await;
        let explicit = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "e", "onAbort": "keep" }),
        )
        .await;
        assert_eq!(
            explicit.abort(&context()).await.unwrap(),
            SubmissionAbortResult::Aborted
        );
        busy.release();
        assert_match_object(&wait(&running).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }
}

mod data_only_writes {
    use super::*;

    #[tokio::test]
    async fn appends_a_data_only_write_mid_run_in_time_order_leaving_the_model_s_messages_unchanged()
     {
        let setup = setup();
        let gate = deferred::<()>();
        hold_tool(&setup, &gate);
        let requests: Requests = Arc::default();
        setup.faux.set_responses(vec![
            request_log(&requests, calls(&[("hold", "c1")])),
            request_log(&requests, answer("done")),
        ]);
        let (harness, root) = open(&setup).await;
        let history = view_history(harness.as_ref(), root.id()).await.unwrap();
        let input_ = submit(root.as_ref(), input("a")).await;
        tool_running(&harness, root.as_ref()).await;
        let chat = json!({ "kind": "chat.message", "data": { "author": "bob", "text": "lunch?" } });
        let write_request = json!({ "type": "write", "entry": chat, "requestId": "bob:1" });
        let write = submit(root.as_ref(), write_request.clone()).await;
        // Settled and appended in its own commit, between the call and its still-running tool's result.
        let settled = status(&write).await;
        assert_eq!(settled["status"], "done");
        assert!(
            inbox_items(harness.as_ref(), root.as_ref())
                .await
                .is_empty()
        );
        assert_eq!(
            transcript(&entries(root.as_ref()).await),
            [
                json!(["pi.user", "a"]),
                json!(["pi.assistant"]),
                json!(["chat.message", { "author": "bob", "text": "lunch?" }]),
            ]
        );
        // The view shows it while the run goes on.
        let shown = history
            .views
            .lock()
            .iter()
            .find(|view| {
                view.entries
                    .iter()
                    .any(|entry| entry.kind == "chat.message")
            })
            .cloned()
            .expect("a view with the write");
        assert_match_object(
            &json_of(shown.entries.last().unwrap()),
            &json!({ "kind": "chat.message", "id": settled["entry"] }),
        );
        assert_eq!(
            js(&shown.docs["pi.live"].to_value())["run"]["inputs"],
            json!([input_.id()])
        );
        // A repeated request ID returns the same write without a second entry.
        assert_eq!(submit(root.as_ref(), write_request).await.id(), write.id());

        gate.resolve(());
        input_.wait(&context()).await.unwrap();
        assert_eq!(
            transcript(&entries(root.as_ref()).await),
            [
                json!(["pi.user", "a"]),
                json!(["pi.assistant"]),
                json!(["chat.message", { "author": "bob", "text": "lunch?" }]),
                json!(["pi.tool-result"]),
                json!(["pi.assistant", "done"]),
            ]
        );
        assert_eq!(
            *requests.lock(),
            vec![
                vec!["system:", "user:a"],
                vec!["system:", "user:a", "assistant:", "toolResult:held"],
            ]
        );
        history.detach();
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn queues_a_data_only_write_behind_a_queued_reset_so_it_lands_after_the_reset_and_stays_visible()
     {
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![first.step.clone()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        reset(root.as_ref(), None).await;
        let chat = submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "chat.message", "data": "hi" } }),
        )
        .await;
        assert_eq!(status(&chat).await["status"], "queued");
        first.release();
        input_.wait(&context()).await.unwrap();
        let settled = wait(&chat).await;
        let all = entries(root.as_ref()).await;
        let reset_entry = all.iter().find(|entry| entry.kind == "pi.reset").unwrap();
        assert_eq!(settled["status"], "done");
        assert!(settled["entry"].as_u64().unwrap() > json_of(&reset_entry.id).as_u64().unwrap());
        let kinds: Vec<String> = root
            .context(&context(), None)
            .await
            .unwrap()
            .entries
            .into_iter()
            .map(|entry| entry.kind)
            .collect();
        assert_eq!(kinds, ["pi.reset", "chat.message"]);
        // Once the reset is placed, display-only writes go in at once again.
        let later = submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "chat.message", "data": "again" } }),
        )
        .await;
        assert_eq!(status(&later).await["status"], "done");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn leaves_the_request_unchanged_by_a_data_only_write_that_lands_while_the_generation_prepares()
     {
        let setup = setup();
        let rendering = deferred::<()>();
        let render = deferred::<()>();
        let renders = Arc::new(AtomicUsize::new(0));
        {
            let (rendering, render) = (rendering.clone(), render.promise.clone());
            add_section(
                &setup.registry,
                "slow",
                Arc::new(move |_, _| {
                    let second = renders.fetch_add(1, Ordering::SeqCst) == 1;
                    let (rendering, render) = (rendering.clone(), render.clone());
                    async move {
                        if second {
                            rendering.resolve(());
                            render.await?;
                        }
                        Ok(Some("SLOW".to_owned()))
                    }
                    .boxed()
                }),
                None,
                None,
            );
        }
        let requests: Requests = Arc::default();
        setup.faux.set_responses(vec![
            request_log(&requests, answer("one")),
            request_log(&requests, answer("two")),
        ]);
        let (harness, root) = open(&setup).await;
        wait(&submit(root.as_ref(), input("a")).await).await;
        let second = submit(root.as_ref(), input("b")).await;
        rendering.promise.clone().await.unwrap();
        submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "chat.message", "data": "hi" } }),
        )
        .await;
        render.resolve(());
        second.wait(&context()).await.unwrap();
        assert_eq!(
            requests.lock()[1],
            ["system:", "user:a", "assistant:one", "user:b"]
        );
        let kinds: Vec<String> = entries(root.as_ref())
            .await
            .into_iter()
            .map(|entry| entry.kind)
            .collect();
        // The unchanged prompt adds no second pi.system entry.
        assert_eq!(
            kinds,
            [
                "pi.user",
                "pi.system",
                "pi.assistant",
                "pi.user",
                "chat.message",
                "pi.assistant"
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn appends_a_data_only_write_while_idle_after_a_failed_run_without_placing_the_queued_items()
     {
        let setup = setup();
        let failing = gated(failure("invalid request"));
        setup
            .faux
            .set_responses(vec![failing.step.clone(), answer("for f").into()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        failing.reached().await;
        let f = submit(root.as_ref(), input_as("f", mention("f"))).await;
        failing.release();
        assert_match_object(
            &wait(&input_).await,
            &json!({ "status": "unanswered", "reason": "model_error" }),
        );
        harness.wait_for_idle(&context()).await.unwrap();
        let note = submit(
            root.as_ref(),
            json!({ "type": "write", "entry": { "kind": "note", "data": "n" } }),
        )
        .await;
        assert_eq!(status(&note).await["status"], "done");
        harness.wait_for_idle(&context()).await.unwrap();
        assert_eq!(status(&f).await["status"], "queued");
        let ids: Vec<JsonValue> = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .iter()
            .map(|item| item["id"].clone())
            .collect();
        assert_eq!(ids, [json!(f.id())]);
        let live = live(harness.as_ref(), root.id()).await.unwrap();
        assert_eq!(live.as_object().unwrap().len(), 1);
        assert_equal_with_numbers(
            &live["runFailure"],
            &json!({
                "inputs": [input_.id()],
                "reason": "model_error",
                "detail": "invalid request",
            }),
            &["taskId", "first"],
        );
        assert_eq!(call_count(&setup), 1);
        // The next input places the waiting mention first.
        let g = submit(root.as_ref(), input("g")).await;
        g.wait(&context()).await.unwrap();
        let rows: Vec<JsonValue> = transcript(&entries(root.as_ref()).await)
            .into_iter()
            .filter(|row| row[0] != "pi.assistant")
            .collect();
        assert_eq!(
            rows,
            [
                json!(["pi.user", "a"]),
                json!(["note", "n"]),
                json!(["chat.mention", { "author": "ann", "text": "f" }, "f"]),
                json!(["pi.user", "g"]),
            ]
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_a_queued_input_s_entry_across_reopen_and_places_it_as_that_entry() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-input-entries-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        let setup = setup();
        let first = gated(answer("first"));
        setup.faux.set_responses(vec![
            first.step.clone(),
            answer("first again").into(),
            answer("for f").into(),
        ]);
        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let f = submit(root.as_ref(), input_as("f", mention("f")))
            .await
            .id();
        harness.close(&context()).await.unwrap();

        let (harness, root) = open_on(sqlite(&path).await, &setup).await;
        let item = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .into_iter()
            .find(|item| item["id"] == json!(f))
            .expect("the queued input");
        assert_match_object(&item, &json!({ "entry": mention("f") }));
        let submission = harness.submission(f, &context()).await.unwrap().unwrap();
        let settled = wait(&submission).await;
        let placed = entries(root.as_ref())
            .await
            .into_iter()
            .find(|entry| entry.kind == "chat.mention")
            .unwrap();
        assert_match_object(&settled, &json!({ "status": "done", "entry": placed.id }));
        assert_match_object(
            &json_of(&placed),
            &json!({ "data": mention("f")["data"], "model": [{ "role": "user", "content": "f" }] }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn appends_a_data_only_write_at_once_behind_a_non_empty_inbox_and_still_queues_writes_with_model_or_edits()
     {
        let setup = setup();
        let first = gated(answer("first"));
        setup
            .faux
            .set_responses(vec![first.step.clone(), answer("second").into()]);
        let (harness, root) = open(&setup).await;
        let input_ = submit(root.as_ref(), input("a")).await;
        first.reached().await;
        let follow_up = submit(root.as_ref(), input("f")).await;
        let model = submit(
            root.as_ref(),
            json!({
                "type": "write",
                "entry": { "kind": "note", "model": [{ "role": "user", "content": "m", "timestamp": 0 }] },
            }),
        )
        .await;
        let target = entries(root.as_ref())
            .await
            .into_iter()
            .find(|entry| entry.kind == "pi.user")
            .unwrap();
        let edit = submit(
            root.as_ref(),
            json!({
                "type": "write",
                "entry": { "kind": "redact", "edits": [{ "target": target.id, "action": "omit" }] },
            }),
        )
        .await;
        let note = root
            .submit(
                draft(json!({ "type": "write", "entry": { "kind": "note", "data": "n" } })),
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(status(&note).await["status"], "done");
        let items: Vec<JsonValue> = inbox_items(harness.as_ref(), root.as_ref())
            .await
            .iter()
            .map(|item| json!([item["id"], item["mode"]]))
            .collect();
        assert_eq!(
            items,
            [
                json!([follow_up.id(), "followUp"]),
                json!([model.id(), "write"]),
                json!([edit.id(), "write"]),
            ]
        );
        first.release();
        follow_up.wait(&context()).await.unwrap();
        assert_eq!(
            transcript(&entries(root.as_ref()).await),
            [
                json!(["pi.user", "a"]),
                json!(["note", "n"]),
                json!(["pi.assistant", "first"]),
                json!(["note", "m"]),
                json!(["redact"]),
                json!(["pi.user", "f"]),
                json!(["pi.assistant", "second"]),
            ]
        );
        assert_match_object(&status(&input_).await, &json!({ "status": "done" }));
        harness.close(&context()).await.unwrap();
    }
}
