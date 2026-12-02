//! Port of packages/durable/test/harness-host-inputs.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - A models function is `HarnessModels::Current`, a settings function `HarnessSettingsSource::Current`.

use std::sync::Arc;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::models::{Models, MutableModels, create_models};
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_provider, faux_text, faux_tool_call,
};
use pi_ai::types::StopReason;
use pi_durable::harness::define::{define_extension, define_tool};
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, Conversation, ConversationStreamOptions, Extension, Harness, HarnessModels,
    HarnessOptions, HarnessSettings, HarnessSettingsSource, ModelRef, Registry, RootOptions,
    SubmissionDraft, ToolExecutionResult, ToolRegistration, ToolReturn,
};
use pi_durable::storage::memory::MemoryStorage;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{all_entries, text_of};
use crate::session_support::context;

/// A `Models` whose only provider is a faux one answering every request with `text`.
fn answering(text: &str) -> Arc<dyn MutableModels> {
    let faux = faux_provider(RegisterFauxProviderOptions::default());
    faux.set_responses(
        (0..10)
            .map(|_| {
                faux_assistant_message(faux_text(text), FauxAssistantMessageOptions::default())
                    .into()
            })
            .collect(),
    );
    let models = create_models(None);
    models.set_provider(faux.provider.clone());
    models
}

struct Opened {
    harness: Arc<dyn Harness>,
    root: Arc<dyn Conversation>,
}

async fn open(
    models: HarnessModels,
    settings: Option<HarnessSettingsSource>,
    registry: Option<Arc<dyn Registry>>,
) -> Opened {
    let registry = registry.unwrap_or_else(create_registry::<ToolRegistration>);
    let harness = <dyn Harness>::open(
        Arc::new(MemoryStorage::new()),
        HarnessOptions {
            telemetry: None,
            models,
            identity: None,
            registry,
            settings,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: None,
            read_only: None,
        },
        &context(),
    )
    .await
    .unwrap();
    let root = harness
        .root(
            &context(),
            Some(RootOptions {
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef {
                        provider: "faux".to_owned(),
                        model_id: "faux-1".to_owned(),
                    })),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await
        .unwrap();
    Opened { harness, root }
}

async fn turn(root: &dyn Conversation, content: &str) -> Option<String> {
    let draft: SubmissionDraft =
        serde_json::from_value(json!({ "type": "input", "content": content })).unwrap();
    let settled = root
        .submit(draft, &context())
        .await
        .unwrap()
        .wait(&context())
        .await
        .unwrap();
    assert_eq!(serde_json::to_value(&settled).unwrap()["status"], "done");
    let entries = all_entries(root, None).await.unwrap();
    text_of(
        entries
            .last()
            .and_then(|entry| entry.model.as_ref()?.first()),
    )
}

mod harnessoptions_models_and_settings_as_functions {
    use super::*;

    #[tokio::test]
    async fn generation_uses_the_current_return_value_of_a_models_function_at_each_request() {
        let current: Arc<Mutex<Arc<dyn MutableModels>>> = Arc::new(Mutex::new(answering("first")));
        let read = current.clone();
        let opened = open(
            HarnessModels::Current(Arc::new(move || read.lock().clone() as Arc<dyn Models>)),
            None,
            None,
        )
        .await;
        assert_eq!(
            turn(opened.root.as_ref(), "one").await.as_deref(),
            Some("first")
        );
        *current.lock() = answering("second");
        assert_eq!(
            turn(opened.root.as_ref(), "two").await.as_deref(),
            Some("second")
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn still_accepts_a_plain_models_object() {
        let opened = open(HarnessModels::Models(answering("plain")), None, None).await;
        assert_eq!(
            turn(opened.root.as_ref(), "one").await.as_deref(),
            Some("plain")
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn tools_read_the_current_models_at_each_access_of_api_models() {
        let first = create_models(None);
        let second = create_models(None);
        let faux = faux_provider(RegisterFauxProviderOptions::default());
        faux.set_responses(vec![
            faux_assistant_message(
                faux_tool_call(
                    "probe",
                    Default::default(),
                    FauxToolCallOptions {
                        id: Some("call-1".to_owned()),
                    },
                ),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..Default::default()
                },
            )
            .into(),
            faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
                .into(),
        ]);
        first.set_provider(faux.provider.clone());
        second.set_provider(faux.provider.clone());
        // Marks the second Models: tools see views of the host's Models that add the Harness identity.
        second.set_provider(
            faux_provider(RegisterFauxProviderOptions {
                provider: Some("second-only".to_owned()),
                ..Default::default()
            })
            .provider,
        );
        let current: Arc<Mutex<Arc<dyn MutableModels>>> = Arc::new(Mutex::new(first));
        let seen: Arc<Mutex<Vec<Arc<dyn Models>>>> = Arc::default();
        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("probe");
        let (swap, record) = (current.clone(), seen.clone());
        let next = second.clone();
        extension.tools = Some(vec![define_tool(ToolRegistration {
            name: "probe".to_owned(),
            description: "Records api.models before and after the host swaps it".to_owned(),
            parameters: obj(Vec::<(String, Property)>::new()).into_value(),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(move |_args, api, _call_context| {
                record.lock().push(api.models());
                *swap.lock() = next.clone();
                record.lock().push(api.models());
                async {
                    Ok(ToolReturn::Result(ToolExecutionResult {
                        output: Some(Vec::new().into()),
                        ..Default::default()
                    }))
                }
                .boxed()
            }),
            cancel: None,
        })]);
        registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        let read = current.clone();
        let opened = open(
            HarnessModels::Current(Arc::new(move || read.lock().clone() as Arc<dyn Models>)),
            None,
            Some(registry),
        )
        .await;
        assert_eq!(
            turn(opened.root.as_ref(), "go").await.as_deref(),
            Some("done")
        );
        let seen = seen.lock().clone();
        assert!(seen[0].get_provider("second-only").is_none());
        assert!(seen[1].get_provider("second-only").is_some());
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn generation_reads_the_current_return_value_of_a_settings_function() {
        let timeouts: Arc<Mutex<Vec<Option<f64>>>> = Arc::default();
        let faux = faux_provider(RegisterFauxProviderOptions::default());
        let reply = || {
            let timeouts = timeouts.clone();
            FauxResponseStep::factory(move |_request, options, _state, _model| {
                timeouts
                    .lock()
                    .push(options.and_then(|options| options.base.timeout_ms));
                Ok(faux_assistant_message(
                    faux_text("ok"),
                    FauxAssistantMessageOptions::default(),
                ))
            })
        };
        faux.set_responses(vec![reply(), reply()]);
        let models = create_models(None);
        models.set_provider(faux.provider.clone());
        let settings_of = |timeout_ms: f64| HarnessSettings {
            stream: Some(ConversationStreamOptions {
                timeout_ms: Some(timeout_ms),
                ..Default::default()
            }),
            ..Default::default()
        };
        let settings = Arc::new(Mutex::new(settings_of(1000.0)));
        let read = settings.clone();
        let opened = open(
            HarnessModels::Models(models),
            Some(HarnessSettingsSource::Current(Arc::new(move || {
                Some(read.lock().clone())
            }))),
            None,
        )
        .await;
        turn(opened.root.as_ref(), "one").await;
        *settings.lock() = settings_of(2000.0);
        turn(opened.root.as_ref(), "two").await;
        assert_eq!(*timeouts.lock(), vec![Some(1000.0), Some(2000.0)]);
        opened.harness.close(&context()).await.unwrap();
    }
}
