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
    RootOptions, Submission, SubmissionDraft, SubmissionDraftKind, ToolRegistration,
};
use pi_durable_rs::{
    ConversationView, EntryId, LIVE_DOC, LiveState, MemoryStorage, SubmissionId, WatchCall,
    create_registry,
};
use pi_durable_rs_ai::models::create_models;
use pi_durable_rs_ai::providers::anthropic::anthropic_provider;
use pi_durable_rs_ai::types::{AssistantContent, AssistantMessage, Message, UserMessageContent};
use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, Context};
use pi_durable_rs_js::AbortReason;
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> Result<(), AbortReason> {
    let context = BACKGROUND_CONTEXT.clone();

    let models = create_models(None);
    models.set_provider(anthropic_provider(None));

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

    // `views` holds the newest view of the chat. Each view has the whole answer so far, so skipping one loses nothing.
    let watch = chat.watch(&context, None).await?;
    let (views_tx, mut views) = watch::channel(watch.value());
    watch
        .start(Arc::new(move |call, _context| {
            if let WatchCall::Value { value, .. } = call {
                views_tx.send_replace(value);
            }
            async { Ok(()) }.boxed()
        }))
        .map_err(AbortReason::error)?;

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = read_prompt(&mut lines).await? {
        if line.trim().is_empty() {
            continue;
        }

        let user_message = SubmissionDraft {
            request_id: None,
            notify: None,
            draft: SubmissionDraftKind::Input(InputSubmissionDraft {
                content: UserMessageContent::Text(line),
                when_busy: None,
                when_idle: None,
                on_abort: None,
                entry: None,
            }),
        };
        let submission = chat.submit(user_message, &context).await?;

        print_answer(&*submission, &mut views, &context).await?;
    }

    watch.stop().await;
    harness.close(&context).await
}

/// Read a line from stdin, or `None` once it ends.
async fn read_prompt(lines: &mut Lines<BufReader<Stdin>>) -> Result<Option<String>, AbortReason> {
    print!("> ");
    std::io::stdout().flush().map_err(AbortReason::error)?;
    let line = lines.next_line().await.map_err(AbortReason::error)?;
    if line.is_none() {
        println!();
    }
    Ok(line)
}

/// Print the answer to `submission` as the model writes it, or why there is none.
async fn print_answer(
    submission: &dyn Submission,
    views: &mut watch::Receiver<ConversationView>,
    context: &Context,
) -> Result<(), AbortReason> {
    let mut printed = String::new();
    let settled = submission.wait(context);
    tokio::pin!(settled);
    let settled = loop {
        tokio::select! {
            settled = &mut settled => break settled?,
            Ok(()) = views.changed() => {
                if let Some(text) = partial_answer(&views.borrow_and_update(), submission.id()) {
                    print_text(&mut printed, &text);
                }
            }
        }
    };

    let Some(answer) = settled.answer else {
        let reason = settled.reason.unwrap_or_default();
        let detail = settled.detail.map(|detail| detail.to_string());
        eprintln!("\nNo answer ({reason}): {}\n", detail.unwrap_or_default());
        return Ok(());
    };

    // `wait` can return before the watch shows the commit that settled the submission, and the last partial may lack
    // the end of the answer. That commit appends the answer, so print the rest from it once the watch shows it.
    let view = views
        .wait_for(|view| answer_text(view, answer).is_some())
        .await
        .map_err(AbortReason::error)?;
    if let Some(text) = answer_text(&view, answer) {
        print_text(&mut printed, &text);
    }
    println!("\n");
    Ok(())
}

/// The text the model has written so far for the run that answers `submission`. Partials of an earlier run, which a
/// late view can still show, don't count.
fn partial_answer(view: &ConversationView, submission: SubmissionId) -> Option<String> {
    // The view holds its documents as JSON, keyed by kind. `pi.live` holds the run and its generation in flight.
    let live = view.docs.get(&LIVE_DOC.definition.kind)?;
    let live: LiveState = serde_json::from_value(live.to_value()).ok()?;
    if !live.run?.inputs.contains(&submission) {
        return None;
    }
    Some(assistant_message_text(&live.generation?.message?))
}

/// The text of the answer entry `answer`, once the view holds it.
fn answer_text(view: &ConversationView, answer: EntryId) -> Option<String> {
    let entry = view.entries.iter().find(|entry| entry.id == answer)?;
    entry
        .model
        .iter()
        .flatten()
        .find_map(|message| match message {
            Message::Assistant(message) => Some(assistant_message_text(message)),
            Message::System(_) | Message::User(_) | Message::ToolResult(_) => None,
        })
}

fn assistant_message_text(message: &AssistantMessage) -> String {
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

/// Print what `text` adds to `printed`, the answer so far. When the model's API fails, the Harness retries from the
/// start, so text that doesn't continue `printed` is a new attempt: print it whole on a new line.
fn print_text(printed: &mut String, text: &str) {
    match text.strip_prefix(printed.as_str()) {
        Some(new) => print!("{new}"),
        None => print!("\n{text}"),
    }
    let _ = std::io::stdout().flush();
    *printed = text.to_owned();
}
