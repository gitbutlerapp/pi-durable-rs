//! Port of packages/durable/test/harness-failed-run-inbox.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Submission records are compared as JSON (`crate::harness_inbox::json_of`); `toMatchObject` is
//!   `assert_match_object`.
//! - The helpers this file shares with harness-inbox.test.ts (opening, submitting, `answer`) come from
//!   `crate::harness_inbox`.

use std::sync::Arc;

use futures::FutureExt;
use pi_ai::providers::faux::FauxResponseStep;
use pi_durable::entries::ASSISTANT_ENTRY;
use pi_durable::harness::types::{AfterFailedRun, Conversation, Harness, Submission};
use pi_durable::types::EntryId;
use pi_durable::types::EntryRecord;
use serde_json::json;

use crate::chat_support::{ChatSetup, text_of};
use crate::harness_inbox::{answer, commit, failure, input, open, setup, status, submit, wait};
use crate::session_support::{assert_match_object, context};
use crate::task_support::{Deferred, deferred};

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

/// What [`fail_with_queued_input`] returns.
struct Failed {
    /// Kept for the test's length, as upstream's closure keeps it.
    _setup: ChatSetup,
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
    second: Arc<dyn Submission>,
}

/// A run that fails with an input queued behind it, under `policy`; returns how the queued input settled.
async fn fail_with_queued_input(policy: Option<AfterFailedRun>) -> Failed {
    let setup = setup();
    if policy.is_some() {
        setup.settings.lock().after_failed_run = policy;
    }
    let failing = failing_once();
    setup.faux.set_responses(vec![
        failing.step.clone(),
        answer("second answer").into(),
        answer("third answer").into(),
    ]);
    let (harness, root) = open(&setup).await;
    let first = submit(
        root.as_ref(),
        json!({ "type": "input", "content": "Analyze this report" }),
    )
    .await;
    failing.reached.promise.clone().await.unwrap();
    let second = submit(
        root.as_ref(),
        json!({ "type": "input", "content": "Email me the summary", "whenBusy": "followUp" }),
    )
    .await;
    failing.gate.resolve(());
    assert_match_object(
        &wait(&first).await,
        &json!({ "status": "unanswered", "reason": "model_error" }),
    );
    Failed {
        _setup: setup,
        harness,
        root,
        second,
    }
}

mod inputs_queued_behind_a_failed_run {
    use super::*;

    #[tokio::test]
    async fn stay_queued_by_default() {
        let Failed {
            harness,
            root,
            second,
            ..
        } = fail_with_queued_input(None).await;
        harness.wait_for_idle(&context()).await.unwrap();
        assert_match_object(&status(&second).await, &json!({ "status": "queued" }));
        // The next input runs the queue, as before.
        let third = submit(root.as_ref(), input("Anything else?")).await;
        assert_eq!(wait(&second).await["status"], "done");
        assert_eq!(wait(&third).await["status"], "done");
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn start_the_next_run_with_continue() {
        let Failed {
            harness,
            root,
            second,
            ..
        } = fail_with_queued_input(Some(AfterFailedRun::Continue)).await;
        let settled = wait(&second).await;
        assert!(
            settled["status"] == "done" && settled["type"] == "input",
            "Unexpected {}",
            settled["status"]
        );
        let answer_id: EntryId = serde_json::from_value(settled["answer"].clone()).unwrap();
        let answer: Option<EntryRecord> = commit(root.as_ref(), move |tx| {
            async move { tx.entry(answer_id).await }.boxed()
        })
        .await
        .unwrap()
        .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)));
        assert_eq!(
            text_of(
                answer
                    .as_ref()
                    .and_then(|entry| entry.model.as_ref())
                    .and_then(|model| model.first())
            )
            .as_deref(),
            Some("second answer")
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn place_queued_writes_and_keep_them_with_withdraw() {
        for policy in [AfterFailedRun::Continue, AfterFailedRun::Withdraw] {
            let setup = setup();
            setup.settings.lock().after_failed_run = Some(policy);
            let failing = failing_once();
            setup
                .faux
                .set_responses(vec![failing.step.clone(), answer("second answer").into()]);
            let (harness, root) = open(&setup).await;
            let first = submit(root.as_ref(), input("first")).await;
            failing.reached.promise.clone().await.unwrap();
            let note =
                json!({ "role": "user", "content": "a note the model sees", "timestamp": 1 });
            let write = submit(
                root.as_ref(),
                json!({ "type": "write", "entry": { "kind": "test.note", "model": [note] } }),
            )
            .await;
            assert_match_object(&status(&write).await, &json!({ "status": "queued" }));
            failing.gate.resolve(());
            first.wait(&context()).await.unwrap();
            harness.wait_for_idle(&context()).await.unwrap();
            // `continue` places the write at the failed run's boundary; `withdraw` withdraws inputs only.
            let expected = if policy == AfterFailedRun::Continue {
                "done"
            } else {
                "queued"
            };
            assert_match_object(&status(&write).await, &json!({ "status": expected }));
            harness.close(&context()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn settle_unanswered_with_run_failed_with_withdraw() {
        let Failed {
            harness, second, ..
        } = fail_with_queued_input(Some(AfterFailedRun::Withdraw)).await;
        assert_match_object(
            &wait(&second).await,
            &json!({ "status": "unanswered", "reason": "run_failed" }),
        );
        harness.close(&context()).await.unwrap();
    }
}
