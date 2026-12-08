use std::convert::Infallible;
use std::sync::Arc;

use pi_durable_rs_telemetry::{
    AttributeValue, InMemoryTelemetryContext, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_PROPAGATION,
    RecordedTelemetryLink, RecordedTelemetrySpan, SpanAttributes, SpanLink, SpanOptions,
    TelemetryCarrier, TelemetryContext, TelemetryContextExt, TelemetryPropagation, TelemetrySpan,
};

fn attributes<const N: usize>(entries: [(&str, AttributeValue); N]) -> SpanAttributes {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

fn carrier<const N: usize>(entries: [(&str, &str); N]) -> TelemetryCarrier {
    entries
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

mod propagation_and_links {
    use super::*;
    use crate::propagation_worker::{CARRIER_VARIABLE, OUTPUT_VARIABLE};
    use futures::FutureExt;
    use futures::future::{BoxFuture, Shared};
    use parking_lot::Mutex;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn continues_a_parent_in_another_node_process_without_shared_recorder_state() {
        let telemetry = InMemoryTelemetryContext::new();
        let recorder = telemetry.clone();
        let carrier = telemetry
            .start_span(SpanOptions::new("caller"), |span| async move {
                Ok::<_, Infallible>(recorder.inject(&*span))
            })
            .await
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let output_path = directory.path().join("spans.json");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "propagation_worker::propagation_worker",
                "--exact",
                "--quiet",
                "--test-threads=1",
            ])
            .env(
                CARRIER_VARIABLE,
                pi_durable_rs_js::to_string(&carrier).unwrap(),
            )
            .env(OUTPUT_VARIABLE, &output_path)
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap();
        assert!(status.success());
        let output = std::fs::read_to_string(&output_path).unwrap();
        let recorded: Vec<RecordedTelemetrySpan> = serde_json::from_str(&output).unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].parent_context, carrier);
        assert_eq!(recorded[0].parent_id, None);
        assert_ne!(Some(&recorded[0].context), carrier.as_ref());
    }

    #[tokio::test]
    async fn isolates_crossed_concurrent_remote_parents_and_links_shared_roots() {
        let caller = InMemoryTelemetryContext::new();
        let provider = InMemoryTelemetryContext::new();
        let activation: Mutex<Option<Arc<dyn TelemetrySpan>>> = Mutex::new(None);
        let gate = Notify::new();
        let shared: Mutex<Option<Shared<BoxFuture<'_, ()>>>> = Mutex::new(None);
        let (activation, gate, shared) = (&activation, &gate, &shared);
        let (caller_ref, provider_ref) = (&caller, &provider);
        futures::future::join_all(["first", "later"].map(|name| {
            caller_ref.start_span(SpanOptions::new(name), move |trigger| async move {
                let parent = provider_ref.extract(caller_ref.inject(&*trigger).as_ref());
                parent
                    .start_span(
                        SpanOptions::new(format!("{name}.method")),
                        move |getter| async move {
                            let started = shared.lock().is_none().then(|| {
                                let options = SpanOptions {
                                    links: vec![SpanLink::new(getter.clone())],
                                    ..SpanOptions::new("activation")
                                };
                                let future: BoxFuture<'_, ()> = provider_ref
                                    .start_span(options, move |span| async move {
                                        *activation.lock() = Some(span);
                                        gate.notified().await;
                                        Ok::<_, Infallible>(())
                                    })
                                    .map(|result| result.unwrap())
                                    .boxed();
                                future.shared()
                            });
                            if let Some(future) = started {
                                // A JavaScript promise starts at once: run the activation up to its first wait.
                                let mut poll = future.clone();
                                let _ = futures::poll!(&mut poll);
                                *shared.lock() = Some(future);
                            }
                            let current = activation.lock().clone();
                            if let Some(activation) = current {
                                getter.add_link(&SpanLink::new(activation));
                            }
                            if name == "later" {
                                gate.notify_one();
                            }
                            let future = shared.lock().clone().unwrap();
                            future.await;
                            Ok::<_, Infallible>(())
                        },
                    )
                    .await
            })
        }))
        .await;
        let spans = provider.get_spans();
        let root = spans.iter().find(|span| span.name == "activation").unwrap();
        assert_eq!(root.parent_context, None);
        let first = spans
            .iter()
            .find(|span| span.name == "first.method")
            .unwrap();
        let later = spans
            .iter()
            .find(|span| span.name == "later.method")
            .unwrap();
        assert_eq!(
            first.parent_context.as_ref(),
            Some(&caller.get_spans()[0].context)
        );
        assert_eq!(
            later.parent_context.as_ref(),
            Some(&caller.get_spans()[1].context)
        );
        assert_eq!(root.links[0].context, first.context);
        assert_eq!(later.links[0].context, root.context);
    }

    #[tokio::test]
    async fn detaches_carrier_and_link_snapshots_and_retains_settled_target_identities() {
        let telemetry = InMemoryTelemetryContext::new();
        let target = telemetry
            .start_span(SpanOptions::new("target"), |span| async move {
                Ok::<_, Infallible>(span)
            })
            .await
            .unwrap();
        let original = telemetry.inject(&*target);
        let mut injected = telemetry.inject(&*target).expect("Expected carrier");
        injected.insert("pi-memory-span".to_owned(), "999".to_owned());
        assert_eq!(telemetry.inject(&*target), original);
        let options = SpanOptions {
            links: vec![SpanLink {
                context: target.clone(),
                attributes: Some(attributes([("tags", vec!["original"].into())])),
            }],
            ..SpanOptions::new("linked")
        };
        telemetry
            .start_span(options, |_| async { Ok::<_, Infallible>(()) })
            .await
            .unwrap();
        let mut spans = telemetry.get_spans();
        let [first, linked] = spans.as_mut_slice() else {
            panic!("Expected spans and link")
        };
        first
            .context
            .insert("pi-memory-span".to_owned(), "123".to_owned());
        let link = linked.links.first_mut().expect("Expected spans and link");
        link.context
            .insert("pi-memory-span".to_owned(), "456".to_owned());
        link.attributes
            .insert("tags".to_owned(), vec!["mutated"].into());
        assert_eq!(
            telemetry.get_spans()[1].links,
            vec![RecordedTelemetryLink {
                context: original.unwrap(),
                attributes: attributes([("tags", vec!["original"].into())]),
            }],
        );
    }

    #[tokio::test]
    async fn links_a_new_root_to_an_extracted_remote_target() {
        let sender = InMemoryTelemetryContext::new();
        let receiver = InMemoryTelemetryContext::new();
        let recorder = sender.clone();
        let carrier = sender
            .start_span(SpanOptions::new("trigger"), |span| async move {
                Ok::<_, Infallible>(recorder.inject(&*span))
            })
            .await
            .unwrap()
            .unwrap();
        let sent: TelemetryCarrier =
            serde_json::from_str(&pi_durable_rs_js::to_string(&carrier).unwrap()).unwrap();
        let target = receiver.extract(Some(&sent));
        let options = SpanOptions {
            links: vec![SpanLink {
                context: target.clone(),
                attributes: Some(attributes([("reason", "restart".into())])),
            }],
            ..SpanOptions::new("background")
        };
        receiver
            .start_span(options, |span| async move {
                span.add_link(&SpanLink::new(target));
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
        let recorded = &receiver.get_spans()[0];
        assert_eq!(recorded.parent_context, None);
        assert_eq!(
            recorded.links,
            vec![
                RecordedTelemetryLink {
                    context: carrier.clone(),
                    attributes: attributes([("reason", "restart".into())])
                },
                RecordedTelemetryLink {
                    context: carrier,
                    attributes: SpanAttributes::new()
                },
            ],
        );
    }

    #[tokio::test]
    async fn uses_the_root_for_absent_and_unknown_carriers() {
        let telemetry = InMemoryTelemetryContext::new();
        let root: Arc<dyn TelemetryContext> = telemetry.clone();
        let carriers = [
            None,
            Some(TelemetryCarrier::new()),
            Some(carrier([("unknown", "format")])),
        ];
        for carrier in &carriers {
            assert!(Arc::ptr_eq(&telemetry.extract(carrier.as_ref()), &root));
        }
        assert_eq!(
            NOOP_TELEMETRY_PROPAGATION.inject(&**NOOP_TELEMETRY_CONTEXT),
            None
        );
        let noop: Arc<dyn TelemetryContext> = NOOP_TELEMETRY_CONTEXT.clone();
        assert!(Arc::ptr_eq(
            &NOOP_TELEMETRY_PROPAGATION.extract(Some(&carrier([("unknown", "format")]))),
            &noop,
        ));
        NOOP_TELEMETRY_CONTEXT
            .start_span(SpanOptions::new("noop"), |span| async move {
                span.add_link(&SpanLink::new(span.clone()));
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn treats_recognized_carrier_identifiers_as_opaque_strings() {
        let telemetry = InMemoryTelemetryContext::new();
        let carrier = carrier([
            ("pi-memory-scope", "external-recorder"),
            ("pi-memory-span", "external-span"),
            ("pi-memory-trace", "external-trace"),
        ]);
        telemetry
            .extract(Some(&carrier))
            .start_span(SpanOptions::new("receiver"), |_| async {
                Ok::<_, Infallible>(())
            })
            .await
            .unwrap();
        assert_eq!(telemetry.get_spans()[0].parent_context, Some(carrier));
    }
}
