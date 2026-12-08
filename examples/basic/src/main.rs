//! A minimal terminal chat on pi-durable-rs. Type a message and the model's answer streams in. Ctrl-D exits.
//!
//! ```sh
//! ANTHROPIC_API_KEY=sk-ant-... cargo run -p example-basic
//! ```

use std::io::Write;
use std::sync::Arc;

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
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), AbortReason> {
    let context = BACKGROUND_CONTEXT.clone();

    let models = create_models(None);
    models.set_provider(anthropic_provider());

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

    let chat = harness
        .root(
            &context,
            Some(RootOptions {
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef::new("anthropic", "claude-sonnet-4-6"))),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await?;

    let (partials, mut partials_rx) = mpsc::unbounded_channel();
    let watch = chat.watch(&context, None).await?;
    watch
        .start(Arc::new(move |call, _context| {
            if let WatchCall::Value { value, .. } = call
                && let Some(text) = partial_answer(&value)
            {
                let _ = partials.send(text);
            }
            async { Ok(()) }.boxed()
        }))
        .map_err(AbortReason::error)?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    loop {
        print!("> ");
        std::io::stdout().flush().map_err(AbortReason::error)?;
        let Some(line) = lines.next_line().await.map_err(AbortReason::error)? else {
            println!();
            break;
        };
        if line.trim().is_empty() {
            continue;
        }

        let submission = chat.submit(user_message(line), &context).await?;
        let wait = submission.wait(&context);
        tokio::pin!(wait);
        let mut printed = String::new();
        let settled = loop {
            tokio::select! {
                settled = &mut wait => break settled?,
                Some(text) = partials_rx.recv() => print_new_text(&mut printed, &text),
            }
        };
        if settled.answer.is_some() {
            // The last partial may lack the end of the answer.
            let messages = chat.context(&context, None).await?.messages;
            if let Some(Message::Assistant(answer)) = messages.last() {
                print_new_text(&mut printed, &text_of(answer));
            }
            println!("\n");
        } else {
            let reason = settled.reason.unwrap_or_default();
            let detail = settled.detail.map(|detail| detail.to_string());
            eprintln!("\nNo answer ({reason}): {}\n", detail.unwrap_or_default());
        }
        // Drop partials of this answer that arrived after it settled.
        while partials_rx.try_recv().is_ok() {}
    }

    watch.stop().await;
    harness.close(&context).await
}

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

fn partial_answer(view: &ConversationView) -> Option<String> {
    let live = view.docs.get(&LIVE_DOC.definition.kind)?;
    let live: LiveState = serde_json::from_value(live.to_value()).ok()?;
    Some(text_of(&live.generation?.message?))
}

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

// `text` doesn't continue what's printed when the model's API failed and the Harness retries from the start.
fn print_new_text(printed: &mut String, text: &str) {
    if let Some(new) = text.strip_prefix(printed.as_str()) {
        print!("{new}");
        let _ = std::io::stdout().flush();
        printed.push_str(new);
    }
}
