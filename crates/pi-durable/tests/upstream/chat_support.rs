//! Port of packages/durable/test/chat-support.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ChatSetup`'s mutable fields are shared cells, so a test changes them after open as upstream assigns them:
//!   `settings` is read through `HarnessSettingsSource::Current` at each use, `now` through the Harness clock at each
//!   call ([`ChatSetup::set_now`]). `reports` and `infos` are shared vectors the report callback fills. `identity` is
//!   read at open, as upstream reads it.
//! - `openChat()`'s `env` is [`ChatEnv`]: one environment, or an `env` builder.
//! - `waitFor()` panics with upstream's message when the condition is not reached, which fails the test as upstream's
//!   rejection does. Its check returns a `bool` or a `BoxFuture<bool>`, as for `eventually()` (task_support.rs).
//! - `unanswered()`'s `reached` is a shared future. The faux step rejects with an error carrying the signal's reason
//!   as its message, since a provider error is a Rust error value.
//! - `toolsNamed()` panics where upstream throws.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chord::context::Context;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::models::{MutableModels, create_models};
use pi_ai::providers::faux::{
    FauxProviderHandle, FauxResponseStep, RegisterFauxProviderOptions, faux_provider,
};
use pi_ai::types::{AssistantContent, Message, TextOrImageContent, UserMessageContent};
use pi_ai::utils::identity::ClientIdentity;
use pi_durable::env::ExecutionEnv;
use pi_durable::harness::registry::create_registry;
use pi_durable::harness::types::{
    AgentChange, Conversation, EnvBuilder, Harness, HarnessModels, HarnessOptions, HarnessSettings,
    HarnessSettingsSource, ModelRef, Registry, RootOptions, ToolRegistration,
};
use pi_durable::types::{EntryQuery, EntryRecord, ReportInfo, Storage};
use pi_js::AbortReason;

use crate::session_support::context;
use crate::task_support::{Condition, Deferred, Promise, deferred};

/// The Harness clock of a [`ChatSetup`].
pub type Now = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Models and registry that survive a close/reopen, like a host process's own objects.
pub struct ChatSetup {
    pub faux: FauxProviderHandle,
    pub models: Arc<dyn MutableModels>,
    pub registry: Arc<dyn Registry>,
    pub reports: Arc<Mutex<Vec<AbortReason>>>,
    /// What each report was about, in the order of `reports`.
    pub infos: Arc<Mutex<Vec<ReportInfo>>>,
    /// Live Harness settings; tests assign fields to change them between decisions.
    pub settings: Arc<Mutex<HarnessSettings>>,
    pub now: Arc<Mutex<Now>>,
    /// `HarnessOptions.identity`.
    pub identity: Option<ClientIdentity>,
}

impl ChatSetup {
    /// Replace the clock every Harness opened over this setup reads.
    pub fn set_now(&self, now: impl Fn() -> f64 + Send + Sync + 'static) {
        *self.now.lock() = Arc::new(now);
    }

    /// The setup's clock, now.
    pub fn now(&self) -> f64 {
        let now = self.now.lock().clone();
        now()
    }
}

/// `Date.now()`.
fn date_now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_millis() as f64)
}

pub fn chat_setup(options: RegisterFauxProviderOptions) -> ChatSetup {
    let faux = faux_provider(options);
    let models = create_models(None);
    models.set_provider(faux.provider.clone());
    ChatSetup {
        faux,
        models,
        registry: create_registry::<ToolRegistration>(),
        reports: Arc::default(),
        infos: Arc::default(),
        settings: Arc::default(),
        now: Arc::new(Mutex::new(Arc::new(date_now))),
        identity: None,
    }
}

/// One environment for every conversation, or an `env` function.
#[derive(Clone)]
pub enum ChatEnv {
    Env(Arc<dyn ExecutionEnv>),
    Builder(EnvBuilder),
}

/// The options of [`open_chat`].
#[derive(Clone, Default)]
pub struct OpenChatOptions {
    pub env: Option<ChatEnv>,
}

/// What [`open_chat`] opened.
pub struct OpenedChat {
    pub harness: Arc<dyn Harness>,
    pub root: Arc<dyn Conversation>,
}

/// Open a Harness over `storage` and return its root, configured with the faux model on first creation.
pub async fn open_chat(
    storage: Arc<dyn Storage>,
    setup: &ChatSetup,
    options: OpenChatOptions,
) -> Result<OpenedChat, AbortReason> {
    open_chat_with_models(
        storage,
        setup,
        options,
        HarnessModels::Models(setup.models.clone()),
    )
    .await
}

/// [`open_chat`] with the Harness reading `models` in place of the setup's, such as a coding agent `ModelRuntime`.
pub async fn open_chat_with_models(
    storage: Arc<dyn Storage>,
    setup: &ChatSetup,
    options: OpenChatOptions,
    models: HarnessModels,
) -> Result<OpenedChat, AbortReason> {
    let settings = setup.settings.clone();
    let now = setup.now.clone();
    let (reports, infos) = (setup.reports.clone(), setup.infos.clone());
    let env: Option<EnvBuilder> = options.env.map(|env| match env {
        ChatEnv::Builder(builder) => builder,
        ChatEnv::Env(env) => Arc::new(move |_target, _context| {
            let env = env.clone();
            async move { Ok(Some(env)) }.boxed()
        }) as EnvBuilder,
    });
    let harness = <dyn Harness>::open(
        storage,
        HarnessOptions {
            telemetry: None,
            models,
            identity: setup.identity.clone(),
            registry: setup.registry.clone(),
            settings: Some(HarnessSettingsSource::Current(Arc::new(move || {
                Some(settings.lock().clone())
            }))),
            env,
            conversation_created: None,
            now: Some(Arc::new(move || {
                let now = now.lock().clone();
                Ok(now())
            })),
            set_timer: None,
            on_wake: None,
            on_report: Some(Arc::new(move |report| {
                reports.lock().push(report.error);
                infos.lock().push(report.info);
                Ok(())
            })),
            read_only: None,
        },
        &context(),
    )
    .await?;
    let root = harness
        .root(
            &context(),
            Some(RootOptions {
                agent: Some(AgentChange {
                    model: Some(Some(ModelRef::new("faux", "faux-1"))),
                    ..AgentChange::default()
                }),
                init: None,
            }),
        )
        .await?;
    Ok(OpenedChat { harness, root })
}

/// Raw entries of a conversation, oldest first.
pub async fn all_entries(
    conversation: &dyn Conversation,
    call_context: Option<&Context>,
) -> Result<Vec<EntryRecord>, AbortReason> {
    let default_context = context();
    let page = conversation
        .entries(
            EntryQuery {
                conversation_id: conversation.id(),
                min_entry_id: None,
                max_entry_id: None,
                order: None,
            },
            1000,
            None,
            call_context.unwrap_or(&default_context),
        )
        .await?;
    let mut items = page.items;
    items.reverse();
    Ok(items)
}

/// Text of the first text content of a message.
pub fn text_of(message: Option<&Message>) -> Option<String> {
    let message = message?;
    match message {
        Message::System(_) => None,
        Message::User(user) => match &user.content {
            UserMessageContent::Text(text) => Some(text.clone()),
            UserMessageContent::Blocks(blocks) => first_text(blocks),
        },
        Message::Assistant(assistant) => {
            assistant.content.iter().find_map(|content| match content {
                AssistantContent::Text(text) => Some(text.text.to_string()),
                _ => None,
            })
        }
        Message::ToolResult(result) => first_text(&result.content),
    }
}

fn first_text(blocks: &[TextOrImageContent]) -> Option<String> {
    blocks.iter().find_map(|content| match content {
        TextOrImageContent::Text(text) => Some(text.text.to_string()),
        _ => None,
    })
}

/// Poll `check` in real time until it holds; for waits that span throttle windows and timers.
#[track_caller]
pub fn wait_for<'a, C: Condition<'a>>(
    mut check: impl FnMut() -> C + 'a,
    timeout_ms: Option<u64>,
) -> impl Future<Output = ()> + 'a {
    let location = std::panic::Location::caller();
    async move {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms.unwrap_or(5000));
        while !check().holds().await {
            if Instant::now() > deadline {
                panic!("Condition was not reached (wait_for at {location})");
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// A faux step's rejection: the reason of the request's aborted signal.
#[derive(Debug)]
struct Rejected(AbortReason);

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for Rejected {}

/// [`unanswered`]'s step, and when it was reached.
pub struct Unanswered {
    pub step: FauxResponseStep,
    pub reached: Promise<()>,
}

/// Faux response that never answers; the run stays busy until its generation is cancelled. `reached` resolves once the
/// request was sent, after the generation's preparation and request commits.
pub fn unanswered() -> Unanswered {
    let reach: Deferred<()> = deferred();
    let reached = reach.promise.clone();
    let step = FauxResponseStep::async_factory(move |_context, options, _state, _model| {
        reach.resolve(());
        let signal = options
            .and_then(|options| options.base.signal.clone())
            .expect("a generation's request has a signal");
        async move {
            signal.wait().await;
            let reason = signal.reason().expect("an aborted signal has a reason");
            Err(Box::new(Rejected(reason)) as pi_ai::types::ProviderError)
        }
    });
    Unanswered { step, reached }
}

/// The installed tools with these names, as `configure()` takes them.
#[track_caller]
pub fn tools_named(setup: &ChatSetup, names: &[&str]) -> Vec<ToolRegistration> {
    let installed = setup.registry.snapshot().tools();
    names
        .iter()
        .map(|name| {
            let Some(found) = installed.iter().find(|each| each.tool.name == *name) else {
                panic!("Tool {name} is not installed");
            };
            found.tool.clone()
        })
        .collect()
}
