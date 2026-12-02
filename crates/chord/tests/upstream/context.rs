//! Port of packages/chord/test/context.test.ts at upstream 0b251093e.
//!
//! Promises become futures: work that upstream starts before it waits is a shared future fed by a channel, and a
//! waiter is polled once where upstream calls `awaitWithContext` before the abort. `vi.fn()` is a counter.

mod abort_origin;

use std::fmt;
use std::sync::Arc;

/// `new Error(message)`.
#[derive(Debug)]
struct JsError(&'static str);

impl fmt::Display for JsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for JsError {}

fn error(message: &'static str) -> pi_js::AbortReason {
    pi_js::AbortReason::from_error_arc(Arc::new(JsError(message)))
}

mod context {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use chord::context::{
        BACKGROUND_CONTEXT, TODO_CONTEXT, await_with_context, create_context_key, trace_in,
        with_abort_signal, with_cancel, with_context_value, with_telemetry, without_abort_signal,
    };
    use futures::FutureExt;
    use futures::channel::oneshot;
    use pi_js::abort::{AbortController, AbortReason};
    use pi_telemetry::{
        AsSpanError, InMemoryTelemetryContext, NOOP_TELEMETRY_CONTEXT, SpanError, SpanLink,
        SpanOptions, TelemetryContext, TelemetryContextExt,
    };

    use super::error;

    #[test]
    fn provides_distinct_empty_root_contexts() {
        let key = create_context_key::<String>("value");

        assert!(!TODO_CONTEXT.ptr_eq(&BACKGROUND_CONTEXT));
        assert!(TODO_CONTEXT.abort_signal().is_none());
        assert!(Arc::ptr_eq(
            &TODO_CONTEXT.telemetry(),
            &NOOP_TELEMETRY_CONTEXT
        ));
        assert!(Arc::ptr_eq(
            &BACKGROUND_CONTEXT.telemetry(),
            &NOOP_TELEMETRY_CONTEXT
        ));
        assert_eq!(TODO_CONTEXT.value(&key), None);
        assert_eq!(
            BACKGROUND_CONTEXT.to_string(),
            "[Context BACKGROUND_CONTEXT]"
        );
        assert_eq!(TODO_CONTEXT.to_string(), "[Context TODO_CONTEXT]");
    }

    #[test]
    fn layers_typed_values_without_modifying_parents() {
        let first_key = create_context_key::<String>("first");
        let second_key = create_context_key::<f64>("second");
        let first = with_context_value(&first_key, "one".to_owned(), &BACKGROUND_CONTEXT);
        let second = with_context_value(&second_key, 2.0, &first);
        let replaced = with_context_value(&first_key, "updated".to_owned(), &second);

        assert_eq!(BACKGROUND_CONTEXT.value(&first_key), None);
        assert_eq!(first.value(&first_key).map(String::as_str), Some("one"));
        assert_eq!(first.value(&second_key), None);
        assert_eq!(second.value(&first_key).map(String::as_str), Some("one"));
        assert_eq!(second.value(&second_key), Some(&2.0));
        assert_eq!(
            replaced.value(&first_key).map(String::as_str),
            Some("updated")
        );
        assert_eq!(second.value(&first_key).map(String::as_str), Some("one"));
        assert_eq!(
            replaced.to_string(),
            "[Context BACKGROUND_CONTEXT].WithValue(first).WithValue(second).WithValue(first)"
        );
    }

    #[test]
    fn inherits_parent_cancellation_and_isolates_child_cancellation() {
        let parent_controller = AbortController::new();
        let parent = with_abort_signal(parent_controller.signal(), &BACKGROUND_CONTEXT);
        let child = with_cancel(&parent);
        let sibling = with_cancel(&parent);
        let child_listener = Arc::new(AtomicUsize::new(0));
        let calls = child_listener.clone();
        child
            .context
            .abort_signal()
            .unwrap()
            .add_abort_listener(move || {
                calls.fetch_add(1, Ordering::SeqCst);
            });

        child.cancel(Some(AbortReason::value("child")));
        assert!(child.context.abort_signal().unwrap().aborted());
        assert_eq!(
            child
                .context
                .abort_signal()
                .unwrap()
                .reason()
                .unwrap()
                .downcast_ref::<&str>(),
            Some(&"child")
        );
        assert!(!sibling.context.abort_signal().unwrap().aborted());
        assert!(!parent.abort_signal().unwrap().aborted());
        assert_eq!(child_listener.load(Ordering::SeqCst), 1);

        parent_controller.abort(Some(AbortReason::value("parent")));
        assert!(sibling.context.abort_signal().unwrap().aborted());
        assert_eq!(
            sibling
                .context
                .abort_signal()
                .unwrap()
                .reason()
                .unwrap()
                .downcast_ref::<&str>(),
            Some(&"parent")
        );
    }

    #[test]
    fn masks_caller_cancellation_for_mandatory_cleanup() {
        let controller = AbortController::new();
        let key = create_context_key::<String>("value");
        let context = with_context_value(
            &key,
            "preserved".to_owned(),
            &with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT),
        );
        let cleanup = without_abort_signal(&context);

        controller.abort(None);
        assert!(context.abort_signal().unwrap().aborted());
        assert!(cleanup.abort_signal().is_none());
        assert_eq!(cleanup.value(&key).map(String::as_str), Some("preserved"));
    }

    #[tokio::test]
    async fn derives_telemetry_independently_from_values_and_cancellation() {
        let telemetry = InMemoryTelemetryContext::new();
        let other = InMemoryTelemetryContext::new();
        let recorded = telemetry.clone();
        telemetry
            .start_span(SpanOptions::new("caller"), |parent| async move {
                other
                    .start_span(SpanOptions::new("other"), |other_span| async move {
                        let key = create_context_key::<String>("principal");
                        let controller = AbortController::new();
                        let base = with_context_value(
                            &key,
                            "owner".to_owned(),
                            &with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT),
                        );
                        let context = with_telemetry(parent.clone(), &base);
                        let replaced = with_telemetry(other_span.clone(), &context);
                        assert!(Arc::ptr_eq(&base.telemetry(), &NOOP_TELEMETRY_CONTEXT));
                        assert!(Arc::ptr_eq(&context.telemetry(), &parent));
                        assert!(Arc::ptr_eq(&replaced.telemetry(), &other_span));
                        assert_eq!(replaced.value(&key).map(String::as_str), Some("owner"));
                        assert_eq!(replaced.abort_signal(), base.abort_signal());
                        assert!(Arc::ptr_eq(
                            &without_abort_signal(&context).telemetry(),
                            &parent
                        ));
                        let (key_ref, context_ref) = (&key, &context);
                        trace_in(
                            SpanOptions::new("outer"),
                            |child| async move {
                                assert_eq!(child.value(key_ref).map(String::as_str), Some("owner"));
                                assert_eq!(child.abort_signal(), context_ref.abort_signal());
                                child.telemetry().add_event("started", None).unwrap();
                                let link: Arc<dyn TelemetryContext> = child.telemetry();
                                trace_in(
                                    SpanOptions::new("inner"),
                                    |nested| async move {
                                        nested.telemetry().add_link(&SpanLink::new(link));
                                        Ok::<_, Infallible>(42)
                                    },
                                    &child,
                                )
                                .await
                            },
                            &context,
                        )
                        .await?;
                        let spans = recorded.get_spans();
                        let (caller, outer, inner) = (spans.first(), spans.get(1), spans.get(2));
                        assert_eq!(
                            outer.and_then(|span| span.parent_id),
                            caller.map(|span| span.id)
                        );
                        assert_eq!(
                            inner.and_then(|span| span.parent_id),
                            outer.map(|span| span.id)
                        );
                        assert_eq!(
                            inner
                                .and_then(|span| span.links.first())
                                .map(|link| &link.context),
                            outer.map(|span| &span.context)
                        );
                        assert!(Arc::ptr_eq(&context.telemetry(), &parent));
                        controller.abort(None);
                        assert!(context.abort_signal().unwrap().aborted());
                        Ok::<_, Infallible>(())
                    })
                    .await
            })
            .await
            .unwrap();
    }

    /// A thrown value that is no `Error`: `{ reason: "same value" }`.
    #[derive(Debug)]
    struct Failure {
        reason: &'static str,
    }

    impl AsSpanError for Failure {
        fn as_span_error(&self) -> Option<SpanError> {
            None
        }
    }

    #[tokio::test]
    async fn isolates_concurrent_tracein_branches_and_preserves_callback_results_and_errors() {
        let telemetry = InMemoryTelemetryContext::new();
        let recorded = telemetry.clone();
        telemetry
            .start_span(SpanOptions::new("caller"), |parent| async move {
                let context = with_telemetry(parent.clone(), &BACKGROUND_CONTEXT);
                let (release, gate) = oneshot::channel::<()>();
                let first = trace_in(
                    SpanOptions::new("first"),
                    |child| async move {
                        gate.await.unwrap();
                        trace_in(
                            SpanOptions::new("first.child"),
                            |_| async { Ok::<_, Infallible>("first") },
                            &child,
                        )
                        .await
                    },
                    &context,
                );
                let second = trace_in(
                    SpanOptions::new("second"),
                    |child| async move {
                        let result = trace_in(
                            SpanOptions::new("second.child"),
                            |_| async { Ok::<_, Infallible>("second") },
                            &child,
                        )
                        .await;
                        release.send(()).unwrap();
                        result
                    },
                    &context,
                );
                let (first, second) = futures::join!(first, second);
                assert_eq!([first.unwrap(), second.unwrap()], ["first", "second"]);
                let spans = recorded.get_spans();
                for name in ["first", "second"] {
                    let parent = spans.iter().find(|span| span.name == name);
                    let child_name = format!("{name}.child");
                    assert_eq!(
                        spans
                            .iter()
                            .find(|span| span.name == child_name)
                            .and_then(|span| span.parent_id),
                        parent.map(|span| span.id)
                    );
                }
                let failure = Arc::new(Failure {
                    reason: "same value",
                });
                let thrown = failure.clone();
                let error = trace_in(
                    SpanOptions::new("throw"),
                    |_| async move { Err::<(), _>(thrown) },
                    &context,
                )
                .await
                .unwrap_err();
                assert!(Arc::ptr_eq(&error, &failure));
                let error = trace_in(
                    SpanOptions::new("reject"),
                    |_| futures::future::ready(Err::<(), _>(failure.clone())),
                    &context,
                )
                .await
                .unwrap_err();
                assert!(Arc::ptr_eq(&error, &failure));
                assert_eq!(failure.reason, "same value");
                assert_eq!(
                    trace_in(
                        SpanOptions::new("noop"),
                        |child| async move {
                            let link: Arc<dyn TelemetryContext> = parent.clone();
                            child.telemetry().add_link(&SpanLink::new(link));
                            Ok::<_, Infallible>(42)
                        },
                        &BACKGROUND_CONTEXT,
                    )
                    .await,
                    Ok(42)
                );
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn stops_waiting_when_the_invocation_is_cancelled() {
        let controller = AbortController::new();
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let (resolve_work, work) = oneshot::channel::<String>();
        let work = work
            .map(|value| Ok::<_, AbortReason>(value.unwrap()))
            .shared();
        let mut waiting = Box::pin(await_with_context(work.clone(), &context));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        let cancellation = error("cancelled");

        controller.abort(Some(cancellation.clone()));
        assert!(waiting.await.unwrap_err().ptr_eq(&cancellation));
        resolve_work.send("completed later".to_owned()).unwrap();
        assert_eq!(work.await.unwrap(), "completed later");
        assert_eq!(
            await_with_context(
                futures::future::ready(Ok::<_, AbortReason>("completed")),
                &BACKGROUND_CONTEXT
            )
            .await
            .unwrap(),
            "completed"
        );
    }

    // ERNDL-1191 (Astra, round 4): work an aborted waiter never waited for rejected unobserved and ended the process.
    // Rust has no unhandled rejections: the waiter drops the work, so its rejection reaches nobody.
    #[tokio::test]
    async fn observes_work_it_does_not_wait_for_when_the_invocation_was_cancelled_already() {
        let controller = AbortController::new();
        controller.abort(Some(error("cancelled")));
        let context = with_abort_signal(controller.signal(), &BACKGROUND_CONTEXT);
        let unhandled: Vec<AbortReason> = Vec::new();
        let (reject_work, work) = oneshot::channel::<Result<String, AbortReason>>();
        let work = work.map(|outcome| outcome.unwrap());
        assert_eq!(
            await_with_context(work, &context)
                .await
                .unwrap_err()
                .to_string(),
            "cancelled"
        );
        // The receiver is gone with the work it fed, so the late rejection goes nowhere.
        assert!(
            reject_work
                .send(Err(error("failed after the cancellation")))
                .is_err()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(unhandled.is_empty());
    }
}

// Astra, round 5 of ERNDL-1191: controls of the observed promise of an already cancelled waiter.
mod a_waiter_cancelled_already {
    use chord::context::{BACKGROUND_CONTEXT, await_with_context, with_abort_signal};
    use futures::FutureExt;
    use futures::channel::oneshot;
    use pi_js::abort::{AbortController, AbortReason};

    use super::error;

    enum Outcome {
        Resolve,
        Reject,
    }

    /// `it.each(["resolve", "reject"])`: "preserves the cancellation reason and leaves a second active waiter free to
    /// %s with the producer".
    async fn preserves_the_cancellation_reason(outcome: Outcome) {
        let (ac, bc) = (AbortController::new(), AbortController::new());
        let reason = error("caller gone");
        let err = error("producer failed");
        ac.abort(Some(reason.clone()));
        let (producer, work) = oneshot::channel::<Result<i32, AbortReason>>();
        let work = work.map(|outcome| outcome.unwrap()).shared();
        let abandoned_context = with_abort_signal(ac.signal(), &BACKGROUND_CONTEXT);
        let active_context = with_abort_signal(bc.signal(), &BACKGROUND_CONTEXT);
        let abandoned = await_with_context(work.clone(), &abandoned_context);
        let mut active = Box::pin(await_with_context(work.clone(), &active_context));
        assert!(futures::poll!(active.as_mut()).is_pending());
        assert!(abandoned.await.unwrap_err().ptr_eq(&reason));
        match outcome {
            Outcome::Resolve => {
                producer.send(Ok(42)).unwrap();
                assert_eq!(active.await.unwrap(), 42);
            }
            Outcome::Reject => {
                producer.send(Err(err.clone())).unwrap();
                assert!(active.await.unwrap_err().ptr_eq(&err));
            }
        }
    }

    #[tokio::test]
    async fn preserves_the_cancellation_reason_and_leaves_a_second_active_waiter_free_to_resolve_with_the_producer()
     {
        preserves_the_cancellation_reason(Outcome::Resolve).await;
    }

    #[tokio::test]
    async fn preserves_the_cancellation_reason_and_leaves_a_second_active_waiter_free_to_reject_with_the_producer()
     {
        preserves_the_cancellation_reason(Outcome::Reject).await;
    }
}
