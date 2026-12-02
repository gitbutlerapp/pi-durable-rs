//! Port of packages/durable/test/harness-run-failure.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `pi.live` is read as JSON (`crate::harness_inbox::live`), with an absent document as `{}`; `toMatchObject` is
//!   `assert_match_object`, `expect.any(Number)` checks that the member is a number.
//! - The helpers shared with the inbox tests (`answer`, `failure`, `tool`, `calls`, submitting and waiting) come from
//!   `crate::harness_inbox`.

use std::sync::Arc;

use futures::FutureExt;
use pi_ai::providers::faux::FauxResponseStep;
use pi_durable::harness::types::ToolReturn;
use pi_durable::harness::types::{AfterFailedRun, AgentChange, Conversation, Harness, ModelRef};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::types::Id as _;
use serde_json::{Value as JsonValue, json};

use crate::chat_support::{ChatSetup, OpenChatOptions, open_chat, unanswered};
use crate::harness_inbox::{answer, calls, failure, input, setup, submit, tool, tool_result, wait};
use crate::harness_support::add_tool;
use crate::session_support::{assert_match_object, context};
use crate::task_support::{Deferred, deferred};

async fn live(harness: &dyn Harness, conversation: &dyn Conversation) -> JsonValue {
    crate::harness_inbox::live(harness, conversation.id())
        .await
        .unwrap_or_else(|| json!({}))
}

/// What [`failing_once`] returns.
struct FailingOnce {
    step: FauxResponseStep,
    gate: Deferred,
    reached: Deferred,
}

/// A response that fails for good once `gate` opens; `reached` resolves when it was requested.
fn failing_once() -> FailingOnce {
    let gate = deferred::<()>();
    let reached = deferred::<()>();
    let (opened, reach) = (gate.promise.clone(), reached.clone());
    let step = FauxResponseStep::async_factory(move |_request, _options, _state, _model| {
        reach.resolve(());
        let opened = opened.clone();
        async move {
            opened.await.expect("the gate opens");
            Ok(failure("Invalid request"))
        }
    });
    FailingOnce {
        step,
        gate,
        reached,
    }
}

async fn open(setup: &ChatSetup) -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
    let opened = open_chat(
        Arc::new(MemoryStorage::new()),
        setup,
        OpenChatOptions::default(),
    )
    .await
    .unwrap();
    (opened.harness, opened.root)
}

/// The member `key` of `value`, checked to be a number and replaced by `null`.
#[track_caller]
fn any_number(value: &mut JsonValue, key: &str) {
    let member = &mut value[key];
    assert!(
        member.is_number(),
        "expected a number at {key}, got {member}"
    );
    *member = JsonValue::Null;
}

mod pi_live_runfailure {
    use super::*;

    #[tokio::test]
    async fn records_a_model_error_with_its_text_and_a_later_run_clears_it() {
        let setup = setup();
        setup.faux.set_responses(vec![
            failure("Invalid request").into(),
            answer("fine").into(),
        ]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        let settled = wait(&submission).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "model_error", "detail": "Invalid request" }),
        );
        let mut failure = live(harness.as_ref(), root.as_ref()).await["runFailure"].clone();
        any_number(&mut failure, "taskId");
        any_number(&mut failure, "first");
        assert_eq!(
            failure,
            json!({
                "taskId": null,
                "inputs": [submission.id().get()],
                "reason": "model_error",
                "detail": "Invalid request",
                "first": null,
            })
        );
        let next = submit(root.as_ref(), input("again")).await;
        // The commit that starts the next run removes it.
        assert_eq!(
            live(harness.as_ref(), root.as_ref())
                .await
                .get("runFailure"),
            None
        );
        assert_eq!(wait(&next).await["status"], "done");
        assert_eq!(live(harness.as_ref(), root.as_ref()).await, json!({}));
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_a_missing_model_with_which_one() {
        let setup = setup();
        let (harness, root) = open(&setup).await;
        root.configure(
            AgentChange {
                model: Some(Some(ModelRef {
                    provider: "faux".to_owned(),
                    model_id: "gone".to_owned(),
                })),
                ..AgentChange::default()
            },
            &context(),
        )
        .await
        .unwrap();
        let submission = submit(root.as_ref(), input("hi")).await;
        let settled = wait(&submission).await;
        assert_match_object(
            &settled,
            &json!({ "status": "unanswered", "reason": "no_model" }),
        );
        // The settlement is unchanged: no detail.
        assert_eq!(settled.get("detail"), None);
        assert_match_object(
            &live(harness.as_ref(), root.as_ref()).await["runFailure"],
            &json!({
                "inputs": [submission.id().get()],
                "reason": "no_model",
                "detail": "Model faux/gone is not available",
            }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_an_abort() {
        let setup = setup();
        let busy = unanswered();
        setup.faux.set_responses(vec![busy.step.clone()]);
        let (harness, root) = open(&setup).await;
        let submission = submit(root.as_ref(), input("hi")).await;
        busy.reached.clone().await.unwrap();
        let task_id = live(harness.as_ref(), root.as_ref()).await["run"]["taskId"].clone();
        root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &wait(&submission).await,
            &json!({ "status": "unanswered", "reason": "aborted" }),
        );
        let mut failure = live(harness.as_ref(), root.as_ref()).await["runFailure"].clone();
        any_number(&mut failure, "first");
        assert_eq!(
            failure,
            json!({
                "taskId": task_id,
                "inputs": [submission.id().get()],
                "reason": "aborted",
                "first": null,
            })
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn records_a_reset_that_cut_the_run_before_an_answer_kept_by_the_run_its_queued_input_starts()
     {
        let setup = setup();
        let gate = deferred::<()>();
        let started = deferred::<()>();
        let (opened, start) = (gate.promise.clone(), started.clone());
        add_tool(
            &setup.registry,
            tool(
                "hold",
                "Waits",
                Arc::new(move |_, _, _| {
                    start.resolve(());
                    let opened = opened.clone();
                    async move {
                        opened.await?;
                        Ok(ToolReturn::Result(tool_result(json!({}))))
                    }
                    .boxed()
                }),
            ),
            None,
        );
        let second = unanswered();
        setup
            .faux
            .set_responses(vec![calls(&[("hold", "c1")]).into(), second.step.clone()]);
        let (harness, root) = open(&setup).await;
        let first = submit(root.as_ref(), input("go")).await;
        started.promise.clone().await.unwrap();
        root.reset(None, &context()).await.unwrap();
        let follow_up = submit(
            root.as_ref(),
            json!({ "type": "input", "content": "next", "whenBusy": "followUp" }),
        )
        .await;
        gate.resolve(());
        assert_match_object(
            &wait(&first).await,
            &json!({ "status": "unanswered", "reason": "reset" }),
        );
        second.reached.clone().await.unwrap();
        let state = live(harness.as_ref(), root.as_ref()).await;
        // The follow-up's run started in the commit that ended the first; the failure stays until a later run starts.
        assert_eq!(state["run"]["inputs"], json!([follow_up.id().get()]));
        assert_match_object(
            &state["runFailure"],
            &json!({ "inputs": [first.id().get()], "reason": "reset" }),
        );
        root.abort(&context(), None).await.unwrap();
        assert_match_object(
            &live(harness.as_ref(), root.as_ref()).await["runFailure"],
            &json!({ "inputs": [follow_up.id().get()], "reason": "aborted" }),
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn keeps_the_failure_while_a_run_continues_the_queue_in_the_same_commit_and_replaces_it_with_the_next()
     {
        for policy in [AfterFailedRun::Continue, AfterFailedRun::Keep] {
            let setup = setup();
            setup.settings.lock().after_failed_run = Some(policy);
            let failing = failing_once();
            let busy = unanswered();
            setup.faux.set_responses(vec![
                failing.step.clone(),
                busy.step.clone(),
                answer("third").into(),
            ]);
            let (harness, root) = open(&setup).await;
            let first = submit(root.as_ref(), input("first")).await;
            failing.reached.promise.clone().await.unwrap();
            let second = submit(
                root.as_ref(),
                json!({ "type": "input", "content": "second", "whenBusy": "followUp" }),
            )
            .await;
            failing.gate.resolve(());
            first.wait(&context()).await.unwrap();
            if policy == AfterFailedRun::Continue {
                busy.reached.clone().await.unwrap();
                let state = live(harness.as_ref(), root.as_ref()).await;
                assert_eq!(state["run"]["inputs"], json!([second.id().get()]));
                assert_match_object(
                    &state["runFailure"],
                    &json!({ "inputs": [first.id().get()], "reason": "model_error" }),
                );
            } else {
                harness.wait_for_idle(&context()).await.unwrap();
                assert_match_object(
                    &live(harness.as_ref(), root.as_ref()).await["runFailure"],
                    &json!({ "inputs": [first.id().get()] }),
                );
            }
            harness.close(&context()).await.unwrap();
        }
    }
}
