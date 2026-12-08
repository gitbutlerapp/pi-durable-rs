//! A minimal terminal chat on pi-durable-rs.
//!
//! Each line you type is a user message. The model's answer streams to the terminal as it arrives, and the whole
//! conversation so far goes with each new message. Ctrl-D ends the chat.
//!
//! The chat is a pi-durable-rs Harness over in-memory storage. The Harness stores the conversation, runs the model
//! and commits the answer being generated to the conversation's `pi.live` document about every 100 ms. This program
//! watches that document to print the answer as it grows.

use std::io::Write;
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use pi_durable_rs::harness::types::{
    AgentChange, Harness, HarnessModels, HarnessOptions, InputSubmissionDraft, ModelRef,
    RootOptions, SubmissionDraft, SubmissionDraftKind, ToolRegistration,
};
use pi_durable_rs::{
    ConversationView, LIVE_DOC, LiveState, MemoryStorage, WatchCall, create_registry,
};
use pi_durable_rs_ai::models::create_models;
use pi_durable_rs_ai::providers::anthropic::anthropic_provider;
use pi_durable_rs_ai::types::{AssistantContent, AssistantMessage, Message, UserMessageContent};
use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
use pi_durable_rs_js::AbortReason;
use tokio::io::{AsyncBufReadExt, BufReader};

/// The model when `--model` isn't given: an ID from the Anthropic model catalog of pi-durable-rs-ai.
const DEFAULT_MODEL: &str = "claude-sonnet-4-6";

/// The text of the answer being streamed that is already on the terminal, or `None` between answers.
type Printed = Arc<Mutex<Option<String>>>;

#[tokio::main]
async fn main() -> Result<(), AbortReason> {
    let model = model_from_args();
    // Every call into the Harness takes a context, which can carry an abort signal. This chat never aborts.
    let context = BACKGROUND_CONTEXT.clone();

    // The models the Harness may call: only Anthropic's. The provider reads the API key from `ANTHROPIC_API_KEY`
    // when it makes a request.
    let models = create_models(None);
    models.set_provider(anthropic_provider());
    if models.get_model("anthropic", &model).is_none() {
        eprintln!("Unknown Anthropic model {model:?}");
        std::process::exit(2);
    }

    // Open a Harness over storage that lives only as long as this process. A SQLite file would keep the chat
    // across restarts. The registry holds the tools and extensions conversations may use, and this chat has none.
    let harness = <dyn Harness>::open(
        Arc::new(MemoryStorage::new()),
        HarnessOptions {
            telemetry: None,
            models: HarnessModels::Models(models),
            identity: None,
            registry: create_registry::<ToolRegistration>(),
            settings: None,
            env: None,
            conversation_created: None,
            now: None,
            set_timer: None,
            on_wake: None,
            on_report: None,
            read_only: None,
        },
        &context,
    )
    .await?;

    // The root conversation is created on first use, here with the model it answers with.
    let chat = harness
        .root(
            &context,
            Some(RootOptions {
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef::new("anthropic", model))),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await?;

    // Watch the conversation and print each new piece of the answer being generated.
    let printed: Printed = Arc::default();
    let watch = chat.watch(&context, None).await?;
    let listener_printed = printed.clone();
    watch
        .start(Arc::new(move |call, _context| {
            match call {
                WatchCall::Value { value, .. } => {
                    if let Some(text) = partial_answer(&value) {
                        print_new_text(&listener_printed, &text);
                    }
                }
                // The watch reports a failure it may recover from. The final answer is printed either way.
                WatchCall::Failed { .. } => {}
            }
            async { Ok(()) }.boxed()
        }))
        .map_err(AbortReason::error)?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        print!("> ");
        std::io::stdout().flush().map_err(AbortReason::error)?;
        let Some(line) = lines.next_line().await.map_err(AbortReason::error)? else {
            // Ctrl-D or the end of piped input.
            println!();
            break;
        };
        if line.trim().is_empty() {
            continue;
        }

        *printed.lock().unwrap() = Some(String::new());
        // Admit the message to the conversation. That starts a run, which sends the conversation to the model.
        let submission = chat.submit(user_message(line), &context).await?;
        // Wait until the run has answered, or ended without an answer.
        let settled = submission.wait(&context).await?;
        if settled.answer.is_some() {
            // Print what the last partial didn't have yet: the stored answer is the model's whole response.
            let messages = chat.context(&context, None).await?.messages;
            if let Some(Message::Assistant(answer)) = messages.last() {
                print_new_text(&printed, &text_of(answer));
            }
            println!("\n");
        } else {
            // Such as an error from the model's API or a missing API key.
            let reason = settled.reason.unwrap_or_default();
            let detail = settled.detail.map(|detail| detail.to_string());
            eprintln!("\nNo answer ({reason}): {}\n", detail.unwrap_or_default());
        }
        *printed.lock().unwrap() = None;
    }

    watch.stop().await;
    harness.close(&context).await
}

/// The model ID from `--model ID`, or [`DEFAULT_MODEL`].
fn model_from_args() -> String {
    let mut args = std::env::args().skip(1);
    match (args.next().as_deref(), args.next()) {
        (Some("--model"), Some(model)) => model,
        (None, None) => DEFAULT_MODEL.to_owned(),
        (_, _) => {
            eprintln!("Usage: basic [--model ID]");
            std::process::exit(2);
        }
    }
}

/// A submission of the user's line as a message to the model.
fn user_message(line: String) -> SubmissionDraft {
    SubmissionDraft {
        request_id: None,
        notify: None,
        draft: SubmissionDraftKind::Input(InputSubmissionDraft {
            content: UserMessageContent::Text(line),
            when_busy: None,
            when_idle: None,
            on_abort: None,
            entry: None,
        }),
    }
}

/// The text of the answer the model is generating, from the conversation's `pi.live` document.
fn partial_answer(view: &ConversationView) -> Option<String> {
    let live = view.docs.get(&LIVE_DOC.definition.kind)?;
    let live: LiveState = serde_json::from_value(live.to_value()).ok()?;
    Some(text_of(&live.generation?.message?))
}

/// The text blocks of a model response, without its thinking.
fn text_of(message: &AssistantMessage) -> String {
    let mut text = String::new();
    for content in &message.content {
        match content {
            AssistantContent::Text(block) => text.push_str(&block.text),
            AssistantContent::Thinking(_)
            | AssistantContent::ToolCall(_)
            | AssistantContent::Unknown(_) => {}
        }
    }
    text
}

/// Print the part of `text` that isn't on the terminal yet. Does nothing between answers, or when `text` doesn't
/// continue what's printed, as when the model's API failed and the Harness retries the request from the start.
fn print_new_text(printed: &Printed, text: &str) {
    let mut printed = printed.lock().unwrap();
    let Some(printed) = printed.as_mut() else {
        return;
    };
    if let Some(new) = text.strip_prefix(printed.as_str()) {
        print!("{new}");
        let _ = std::io::stdout().flush();
        printed.push_str(new);
    }
}
