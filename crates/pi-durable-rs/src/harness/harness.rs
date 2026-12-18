use std::any::Any;
use std::sync::{Arc, LazyLock, Weak};

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable_rs_ai::models::Models;
use pi_durable_rs_ai::session_resources::cleanup_session_resources;
use pi_durable_rs_ai::types::{Message, UserMessage, UserMessageContent};
use pi_durable_rs_ai::utils::identity::{
    ClientIdentity, PI_ATTRIBUTION, merge_client_identity, with_client_identity,
};
use pi_durable_rs_chord::context::{Context, with_abort_signal, without_abort_signal};
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_telemetry::{
    AttributeValue, NOOP_TELEMETRY_CONTEXT, NOOP_TELEMETRY_METRICS, SpanAttributes,
    TelemetryContext, create_typed_metrics,
};

use crate::documents::AnyDocToken;
use crate::entries::RESET_ENTRY;
use crate::env::ExecutionEnv;
use crate::harness::agent::{AGENT_DOC, configure, create_agent, resolve_agent, resolve_settings};
use crate::harness::compaction::{CompactionInput, create_compaction};
use crate::harness::context::read_context;
use crate::harness::inbox::{INBOX_DOC, QueueModes, withdraw_aborted_inputs};
use crate::harness::live::{LIMITS_RESTARTS, LIVE_DOC, settle_scheduler_outcome};
use crate::harness::provider::PROVIDER_DOC;
use crate::harness::registry::BUILTIN_TASKS;
use crate::harness::run_ends::{RunEndsHost, follow_run_ends};
use crate::harness::scheduler::{
    IdleState, IndexSizes, InvocationBinding, TaskScheduler, TaskSchedulerOptions,
};
use crate::harness::submissions::Submissions;
use crate::harness::task_graph::{TaskGraph, TaskGraphBlocking, TaskGraphView, TaskGraphWatch};
use crate::harness::telemetry::DURABLE_TELEMETRY_SCHEMA;
use crate::harness::tool::{gated_call, keeps_children};
use crate::harness::types::{
    AbortSubmissionResult, AbortTaskResult, Agent, AgentChange, AgentState, AsToolRegistration,
    CommitValue, CompactionReason, ContextView, Conversation, ConversationAbortOptions,
    ConversationAbortResult, ConversationCreateOptions, ConversationHandle, ConversationInit,
    ConversationWatch, EnvBuilder, EnvTarget, Harness, HarnessInspection, HarnessModels,
    HarnessOptions, HarnessSettings, HarnessSettingsSource, OnReport, RegistryReader,
    RegistrySnapshot, RootOptions, SettledTask, Submission, SubmissionAbortResult, SubmissionDraft,
    SubmissionDraftKind, ToolRegistration, Wake,
};
use crate::harness::usage::{USAGE_DOC, UsageState, add_usage_state};
use crate::harness::util::{conversation_entries, scan_all};
use crate::harness::view::{ConversationView, ConversationViews, ConversationWindow};
use crate::session::session::{CommitWithFn, SessionHooks, SessionImpl, SessionOptions, contained};
use crate::session::transaction::{Transaction, TransactionScope};
use crate::signals::{SignalResult, SignalToken};
use crate::timers::host_timers;
use crate::types::{
    CloseListener, CommitChangeFn, CommitObservation, CommitObserver, CommitOptions,
    ConversationId, ConversationOwnership, ConversationQuery, ConversationRecord, Cursor, Detach,
    DocArgs, DocumentObserver, DocumentReader, DocumentWatch, DraftHead, EntryDraft, EntryId,
    EntryQuery, EntryRecord, JsonObject, KeyOrder, Observation, Observer, Page,
    ROOT_CONVERSATION_ID, Report, ReportInfo, Session, SessionEnd, Storage, SubmissionId,
    SubmissionQuery, SubmissionRecord, SubmissionStatus, TaskId, TaskRecord, Tx,
};

const SCAN_PAGE_SIZE: usize = 256;

/// Key of the Harness's internal index-size getter, for tests.
pub const SCHEDULER_INDEX_SIZES: &str = "pi-durable.schedulerIndexSizes";

/// Key of the Harness's internal idle-state getter (kept contexts against a full recompute), for tests.
pub const SCHEDULER_IDLE_STATE: &str = "pi-durable.schedulerIdleState";

/// Request identity of a Harness's model requests: pi-ai's defaults with `client: "pi-durable"` and provider
/// attribution to pi.
pub static DEFAULT_HARNESS_IDENTITY: LazyLock<ClientIdentity> = LazyLock::new(|| ClientIdentity {
    user_agent: None,
    attribution: Some(Some(PI_ATTRIBUTION.clone())),
    version: None,
    client: Some("pi-durable".to_owned()),
});

/// `report(error, info, context?)`, as the Harness's components call it.
type ReportFn = Arc<dyn Fn(AbortReason, ReportInfo, Option<&Context>) + Send + Sync>;

/// Where a conversation is created (`CreateTarget`).
enum CreateTarget {
    Root,
    Independent {
        ownership: ConversationOwnership,
    },
    Fork {
        parent_id: ConversationId,
        at: EntryId,
        ownership: ConversationOwnership,
    },
}

/// What the conveniences apply in the creating commit, after the creation hook.
#[derive(Default)]
struct CreateOptions {
    agent: Option<AgentChange>,
    init: Option<ConversationInit>,
}

#[derive(Clone)]
struct ConversationImpl {
    id: ConversationId,
    host: Arc<HarnessImpl>,
}

#[async_trait]
impl Conversation for ConversationImpl {
    fn id(&self) -> ConversationId {
        self.id
    }

    fn agent(&self, context: &Context) -> BoxFuture<'static, Result<Agent, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.agent(&context));
        self.host.resolve_agent(self.id, None, context)
    }

    fn configure(
        &self,
        change: AgentChange,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.configure(change, &context));
        let id = self.id;
        self.host.session.commit_with(
            Box::new(move |tx| async move { configure(tx, id, &change).await }.boxed()),
            context,
            None,
            None,
        )
    }

    fn submit(
        &self,
        submission: SubmissionDraft,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.submit(submission, &context));
        self.host.submissions.submit(self.id, submission, context)
    }

    fn admit<'a>(
        &'a self,
        tx: &'a dyn Tx,
        submission: SubmissionDraft,
    ) -> BoxFuture<'a, Result<SubmissionId, AbortReason>> {
        self.host.submissions.admit(tx, self.id, submission)
    }

    fn reset(
        &self,
        handoff: Option<String>,
        context: &Context,
    ) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.reset(handoff, &context));
        let mut entry = EntryDraft::new(RESET_ENTRY.kind.clone());
        entry.head = Some(DraftHead::SelfEntry);
        let mut keys = vec!["kind", "head"];
        if let Some(handoff) = handoff {
            entry.model = Some(vec![Message::User(UserMessage {
                content: UserMessageContent::Text(handoff),
                timestamp: (self.host.now)(),
                ..UserMessage::default()
            })]);
            keys.push("model");
        }
        entry.key_order = KeyOrder::new(keys);
        let submitted = self.host.submissions.submit(
            self.id,
            SubmissionDraft {
                request_id: None,
                notify: None,
                draft: SubmissionDraftKind::Write { entry },
            },
            context,
        );
        async move {
            submitted.await?;
            Ok(())
        }
        .boxed()
    }

    fn compact(
        &self,
        instructions: Option<String>,
        context: &Context,
    ) -> BoxFuture<'static, Result<TaskId, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.compact(instructions, &context));
        if let Err(error) = self.host.tasks.resume() {
            return failed(error);
        }
        let id = self.id;
        let input = CompactionInput {
            reason: CompactionReason::Manual,
            instructions,
        };
        self.host.session.commit_with(
            Box::new(move |tx| async move { create_compaction(tx, id, input, None).await }.boxed()),
            context,
            None,
            None,
        )
    }

    fn commit(
        &self,
        change: CommitChangeFn<'static, CommitValue>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.commit(change, &context, options));
        let change: CommitWithFn<'static, CommitValue> = Box::new(move |tx| change(tx));
        self.host.session.commit_with(
            change,
            context,
            Some(TransactionScope {
                conversation_id: Some(self.id),
                task_id: None,
            }),
            options,
        )
    }

    fn context(
        &self,
        context: &Context,
        at: Option<EntryId>,
    ) -> BoxFuture<'static, Result<ContextView, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.context(&context, at));
        let storage = self.host.session.storage();
        read_context(&self.host.session, storage, self.id, context, at)
    }

    fn entries(
        &self,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.entries(query, limit, cursor, &context));
        let scan = conversation_entries(self.id, &query);
        let context = context.clone();
        self.host.session.read_on_line(move |storage| {
            async move {
                storage
                    .scan_entries(&scan, limit, cursor.as_ref(), &context)
                    .await
            }
            .boxed()
        })
    }

    fn fork(
        &self,
        at: EntryId,
        options: ConversationCreateOptions,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.fork(at, options, &context));
        self.host.create(
            CreateTarget::Fork {
                parent_id: self.id,
                at,
                ownership: options.ownership,
            },
            CreateOptions {
                agent: options.agent,
                init: options.init,
            },
            context,
        )
    }

    fn abort(
        &self,
        context: &Context,
        options: Option<ConversationAbortOptions>,
    ) -> BoxFuture<'static, Result<ConversationAbortResult, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.abort(&context, options));
        if let Err(error) = self.host.tasks.resume() {
            return failed(error);
        }
        let background = options.and_then(|options| options.background) == Some(true);
        self.host
            .tasks
            .abort_conversation(self.id, background, context)
    }

    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.wait_for_idle(&context));
        if let Err(error) = self.host.tasks.resume() {
            return failed(error);
        }
        self.host.tasks.wait_for_idle(Some(self.id), context)
    }

    fn watch(
        &self,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<ConversationWatch, AbortReason>> {
        crate::off_core!(self.host.session.core(), this = self.clone(), [context] => this.watch(&context, window));
        self.host.views.watch(self.id, context, window)
    }
}

/// A rejected promise: the error an operation found before its first wait, delivered when it is awaited.
fn failed<T: Send + 'static>(error: AbortReason) -> BoxFuture<'static, Result<T, AbortReason>> {
    futures::future::ready(Err(error)).boxed()
}

/// `HarnessOptions.models` as a function with `HarnessOptions.identity` applied. A plain `Models` is wrapped once; a
/// function's result is wrapped at each call.
fn current_models(
    models: HarnessModels,
    identity: Option<&ClientIdentity>,
) -> Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync> {
    let merged = merge_client_identity(&[Some(&DEFAULT_HARNESS_IDENTITY), identity])
        .unwrap_or_else(|| DEFAULT_HARNESS_IDENTITY.clone());
    match models {
        HarnessModels::Current(models) => {
            Arc::new(move || with_client_identity(models(), merged.clone()))
        }
        HarnessModels::Models(models) => {
            let wrapped = with_client_identity(models, merged);
            Arc::new(move || wrapped.clone())
        }
    }
}

/// `HarnessOptions.settings` as a function: plain settings, or none, are returned at every call.
fn current_settings(
    settings: Option<HarnessSettingsSource>,
) -> Arc<dyn Fn() -> Option<HarnessSettings> + Send + Sync> {
    match settings {
        Some(HarnessSettingsSource::Current(settings)) => settings,
        Some(HarnessSettingsSource::Settings(settings)) => Arc::new(move || Some(settings.clone())),
        None => Arc::new(|| None),
    }
}

/// Session kernel extended with conversation handles and a registry.
pub struct HarnessImpl {
    session: Arc<SessionImpl>,
    weak: Weak<HarnessImpl>,
    registry: Arc<dyn RegistryReader>,
    env: Option<EnvBuilder>,
    conversation_created: Option<crate::harness::types::ConversationCreated>,
    host_settings: Arc<dyn Fn() -> Option<HarnessSettings> + Send + Sync>,
    report: ReportFn,
    tasks: Arc<TaskScheduler>,
    submissions: Arc<Submissions>,
    task_graph: TaskGraphView,
    views: Arc<ConversationViews>,
    now: Arc<dyn Fn() -> f64 + Send + Sync>,
    /// What the `onRunEnd` hooks read and report through, kept for the Harness's life.
    run_ends: std::sync::OnceLock<Arc<dyn RunEndsHost>>,
    /// Internal, for tests: resolutions of the host settings so far ([`HarnessImpl::settings_resolutions`]).
    #[cfg(feature = "test-hooks")]
    settings_resolutions: Arc<std::sync::atomic::AtomicUsize>,
}

impl HarnessImpl {
    fn new(
        raw_storage: Arc<dyn Storage>,
        options: HarnessOptions<ToolRegistration>,
        context: &Context,
    ) -> Arc<Self> {
        let telemetry = options
            .telemetry
            .clone()
            .unwrap_or_else(|| NOOP_TELEMETRY_CONTEXT.clone());
        let report = safe_report(options.on_report.clone(), telemetry);
        let report_ = report.clone();
        let now = safe_now(
            options.now.clone(),
            Arc::new(move |error, info| report_(error, info, None)),
        );
        let host_settings = current_settings(options.settings.clone());
        // Read at each use, as all settings are, but only these fields: they are read on every commit.
        let retention_settings = host_settings.clone();
        let persist_settings = host_settings.clone();
        let read_only = options.read_only == Some(true);
        let session = SessionImpl::new(
            raw_storage,
            SessionOptions {
                now: Some({
                    let now = now.clone();
                    Arc::new(move || Ok(now()))
                }),
                document_retention_ms: Some(Arc::new(move || {
                    Ok(retention_settings().and_then(|settings| settings.document_retention_ms))
                })),
                set_timer: options.set_timer.clone(),
                read_only,
                persist_within_ms: Some(Arc::new(move || {
                    Ok(persist_settings()
                        .and_then(|settings| settings.progress)
                        .and_then(|progress| progress.persist_within_ms))
                })),
            },
        );
        // Every component reads and writes through the Session's failure guard.
        let storage = session.storage();
        let settings_source = host_settings.clone();
        #[cfg(feature = "test-hooks")]
        let settings_resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        #[cfg(feature = "test-hooks")]
        let counted = settings_resolutions.clone();
        let settings = Arc::new(move || {
            #[cfg(feature = "test-hooks")]
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            resolve_settings(settings_source().as_ref())
        }) as Arc<dyn Fn() -> crate::harness::types::Settings + Send + Sync>;
        let models = current_models(options.models.clone(), options.identity.as_ref());
        let harness = Arc::new_cyclic(|weak: &Weak<HarnessImpl>| {
            let report_timer = report.clone();
            let scheduler_report = report.clone();
            let agent_harness = weak.clone();
            let env_harness = weak.clone();
            let conversation_harness = weak.clone();
            let write_session = Arc::downgrade(&session);
            let tasks = TaskScheduler::new(TaskSchedulerOptions {
                telemetry: options.telemetry.clone(),
                session: session.clone(),
                storage: storage.clone(),
                registry: options.registry.clone(),
                models: models.clone(),
                // Resolved at the call: `resolveAgent()` takes the registry snapshot and starts the `pi.agent` read
                // before it returns.
                agent: Arc::new(
                    move |id, snapshot, call_context| match agent_harness.upgrade() {
                        Some(harness) => harness.resolve_agent(id, Some(snapshot), &call_context),
                        None => futures::future::ready(Err(closed())).boxed(),
                    },
                ),
                settings: settings.clone(),
                env: Arc::new(move |id, call_context| {
                    let harness = env_harness.clone();
                    async move {
                        let harness = harness.upgrade().ok_or_else(closed)?;
                        harness.build_env(id, &call_context).await
                    }
                    .boxed()
                }),
                now: now.clone(),
                on_wake: options.on_wake.clone(),
                timers: host_timers(
                    options.set_timer.clone(),
                    Arc::new(move |error| {
                        report_timer(
                            error,
                            ReportInfo::HostError {
                                callback: crate::types::HostCallback::SetTimer,
                                task: None,
                            },
                            None,
                        )
                    }),
                ),
                write_at_close: Arc::new(move |writes| match write_session.upgrade() {
                    Some(session) => session.write_at_close(writes),
                    None => futures::future::ready(Ok(())).boxed(),
                }),
                report: Arc::new(move |error, info, context| {
                    scheduler_report(error, info, context.as_ref())
                }),
                limits_restarts: Arc::new(|kind| LIMITS_RESTARTS.contains(&kind)),
                keeps_abandoned: Arc::new(keeps_children),
                gated: Arc::new(gated_call),
                settle_outcome: Arc::new(|tx, record, outcome| {
                    async move { settle_scheduler_outcome(tx, record, &outcome).await }.boxed()
                }),
                withdraw_inputs: Arc::new(|tx, id| withdraw_aborted_inputs(tx, id).boxed()),
                conversation: Arc::new(move |id, binding, call_context| {
                    let harness = conversation_harness.clone();
                    async move {
                        let harness = harness.upgrade().ok_or_else(closed)?;
                        let read_context = call_context.clone();
                        let record = harness
                            .session
                            .read_on_line(move |line| {
                                async move { line.conversation(id, &read_context).await }.boxed()
                            })
                            .await?;
                        Ok(record.map(|_| {
                            bound_conversation(
                                id,
                                binding,
                                harness.submissions.clone(),
                                harness.tasks.clone(),
                            )
                        }))
                    }
                    .boxed()
                }),
                context: without_abort_signal(context),
                read_only: Some(read_only),
            });
            let resume_tasks = Arc::downgrade(&tasks);
            let queue_settings = settings.clone();
            let submissions = Submissions::new(
                session.clone(),
                now.clone(),
                Arc::new(move || {
                    let settings = queue_settings();
                    QueueModes {
                        steering_mode: settings.steering_mode,
                        follow_up_mode: settings.follow_up_mode,
                    }
                }),
                Arc::new(move || match resume_tasks.upgrade() {
                    Some(tasks) => tasks.resume(),
                    // The Harness is gone, and its Session with it.
                    None => Ok(()),
                }),
                options.telemetry.clone(),
            );
            // Weak: an attached graph watch keeps the graph, its Session and the Harness, which owns the scheduler. A
            // scheduler that is gone blocks nothing, and has no changes to subscribe to.
            let blocked_tasks = Arc::downgrade(&tasks);
            let subscribe_tasks = Arc::downgrade(&tasks);
            let task_graph = TaskGraphView::new(
                session.clone(),
                TaskGraphBlocking {
                    blocked: Arc::new(move |record| {
                        blocked_tasks
                            .upgrade()
                            .and_then(|tasks| tasks.blocked_reason(record))
                    }),
                    subscribe_blocked: Arc::new(move |listener| match subscribe_tasks.upgrade() {
                        Some(tasks) => tasks.subscribe_blocked(listener),
                        None => Arc::new(|| {}),
                    }),
                },
            );
            HarnessImpl {
                session: session.clone(),
                weak: weak.clone(),
                registry: options.registry.clone(),
                env: options.env.clone(),
                conversation_created: options.conversation_created.clone(),
                host_settings: host_settings.clone(),
                report: report.clone(),
                tasks,
                submissions,
                task_graph,
                views: ConversationViews::new(session.clone()),
                now: now.clone(),
                run_ends: std::sync::OnceLock::new(),
                #[cfg(feature = "test-hooks")]
                settings_resolutions: settings_resolutions.clone(),
            }
        });
        let run_ends: Arc<dyn RunEndsHost> = Arc::new(HarnessRunEnds {
            session: harness.session.clone(),
            registry: harness.registry.clone(),
            models,
            settings,
            now: harness.now.clone(),
            report: harness.report.clone(),
        });
        // Followed for the Harness's life: the Session drops its note listeners at close.
        let run_ends_host = Arc::downgrade(&run_ends);
        harness.run_ends.set(run_ends).ok();
        follow_run_ends(&harness.session, run_ends_host, context)
            .expect("a new Session takes listeners");
        let hooks: Weak<dyn SessionHooks> = Arc::downgrade(&harness) as Weak<dyn SessionHooks>;
        harness.session.set_hooks(hooks);
        harness
    }

    fn arc(&self) -> Arc<Self> {
        self.weak
            .upgrade()
            .expect("a Harness method runs while the Harness is alive")
    }

    /// The Session the Harness runs on.
    pub fn session(&self) -> &Arc<SessionImpl> {
        &self.session
    }

    /// Resolve a conversation's committed `pi.agent` against `snapshot`, or the current one, and the current
    /// settings. The registry snapshot and the document read are taken at the call; settings are read once the
    /// document is.
    pub fn resolve_agent(
        &self,
        id: ConversationId,
        snapshot: Option<Arc<dyn RegistrySnapshot>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Agent, AbortReason>> {
        let registry = snapshot.unwrap_or_else(|| self.registry.snapshot());
        let state = self.agent_state(id, context);
        let report = self.report.clone();
        let host_settings = self.host_settings.clone();
        #[cfg(feature = "test-hooks")]
        let counted = self.settings_resolutions.clone();
        let context = context.clone();
        async move {
            let state = state.await?;
            #[cfg(feature = "test-hooks")]
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(resolve_agent(
                state.as_ref(),
                registry.as_ref(),
                &resolve_settings(host_settings().as_ref()),
                &|error, extension| {
                    report(
                        error,
                        ReportInfo::ExtensionError {
                            extension: Some(extension.to_owned()),
                            task: None,
                            conversation_id: Some(id),
                        },
                        Some(&context),
                    )
                },
            ))
        }
        .boxed()
    }

    /// The conversation's committed `pi.agent`, read from the call.
    fn agent_state(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<AgentState>, AbortReason>> {
        let value = DocumentReader::snapshot(
            &*self.session,
            &AGENT_DOC.erased(),
            DocArgs::owned(id),
            context,
        );
        async move {
            value
                .await?
                .map(|value| {
                    pi_durable_rs_js::from_value(value.to_value()).map_err(AbortReason::error)
                })
                .transpose()
        }
        .boxed()
    }

    /// Build a conversation's environment from its current `cwd`; `None` without an `env` option. The document read
    /// starts at the call.
    pub fn build_env(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn ExecutionEnv>>, AbortReason>> {
        let Some(build) = self.env.clone() else {
            return futures::future::ready(Ok(None)).boxed();
        };
        let state = self.agent_state(id, context);
        let read = self.session.clone();
        let context = context.clone();
        async move {
            let cwd = state.await?.and_then(|state| state.cwd);
            build(
                EnvTarget {
                    conversation_id: id,
                    cwd,
                    read,
                },
                context,
            )
            .await
        }
        .boxed()
    }

    /// Reconcile surviving `running` tasks to `pending`; part of open.
    fn open_tasks(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        self.tasks.open(context)
    }

    /// Internal, for tests: sizes of the scheduler's ownership indexes (`SCHEDULER_INDEX_SIZES`).
    pub fn index_sizes(&self) -> IndexSizes {
        self.tasks.index_sizes()
    }

    /// Internal, for tests: the live task records in the scheduler's memory.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn live_records(&self) -> Vec<crate::types::TaskRecord> {
        self.tasks.live_records()
    }

    /// Internal, for tests: the child entries the scheduler's walks down visited so far.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn walked_entries(&self) -> usize {
        self.tasks.walked_entries()
    }

    /// Internal, for tests: how often the Harness resolved the host settings so far. The Session's
    /// reads of `documentRetentionMs` and `progress` call the host settings source without resolving and do not count.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn settings_resolutions(&self) -> usize {
        self.settings_resolutions
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Internal, for tests: steps of the scheduler's index upkeep so far ([`TaskScheduler::index_work`]).
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub fn index_work(&self) -> usize {
        self.tasks.index_work()
    }

    /// Internal, for tests: the kept contexts' idle state and its disagreements with a full recompute
    /// (`SCHEDULER_IDLE_STATE`).
    pub fn idle_state(&self) -> IdleState {
        self.tasks.idle_state()
    }

    /// Checks the Harness and puts the creating commit on the line at the call.
    fn create(
        &self,
        target: CreateTarget,
        options: CreateOptions,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>> {
        if let Err(error) = self.session.assert_usable() {
            return failed(error);
        }
        let creating = self.session.commit_with(
            Box::new(move |tx: &Transaction| {
                async move {
                    if matches!(target, CreateTarget::Root)
                        && tx.conversation(ROOT_CONVERSATION_ID).await?.is_some()
                    {
                        return Ok(ROOT_CONVERSATION_ID);
                    }
                    let record = match target {
                        CreateTarget::Root => tx.create_root_conversation().await?,
                        CreateTarget::Fork {
                            parent_id,
                            at,
                            ownership,
                        } => tx.fork_conversation(parent_id, at, ownership).await?,
                        CreateTarget::Independent { ownership } => {
                            tx.create_conversation(ownership).await?
                        }
                    };
                    if let Some(agent) = &options.agent {
                        configure(tx, record.id, agent).await?;
                    }
                    if let Some(init) = &options.init {
                        init(tx, record.id).await?;
                    }
                    Ok(record.id)
                }
                .boxed()
            }),
            context,
            None,
            None,
        );
        let host = self.arc();
        async move {
            let id = creating.await?;
            Ok(Arc::new(ConversationImpl { id, host }) as Arc<dyn Conversation>)
        }
        .boxed()
    }
}

#[async_trait]
impl SessionHooks for HarnessImpl {
    fn report(&self, error: AbortReason, info: ReportInfo, context: Option<&Context>) {
        (self.report)(error, info, context);
    }

    /// The built-in creation hook, in every commit that creates or forks a conversation: empty `pi.live`, `pi.inbox`,
    /// and `pi.usage`, a fresh `pi.provider`, the conversation's `pi.agent` (see `create_agent()`), then
    /// `HarnessOptions.conversationCreated`.
    async fn conversation_created(
        &self,
        tx: &Transaction,
        record: &ConversationRecord,
    ) -> Result<(), AbortReason> {
        let tokens: [AnyDocToken; 4] = [
            LIVE_DOC.erased(),
            INBOX_DOC.erased(),
            USAGE_DOC.erased(),
            PROVIDER_DOC.erased(),
        ];
        for token in &tokens {
            tx.doc(token, DocArgs::owned(record.id), None).await?;
        }
        create_agent(tx, record).await?;
        if let Some(created) = &self.conversation_created {
            created(tx, record.clone()).await?;
        }
        Ok(())
    }

    /// The ownership memberships a commit's task changes write, from the scheduler's index.
    async fn membership_keys(&self, tx: &Transaction) -> Result<Vec<String>, AbortReason> {
        self.tasks.membership_keys(tx).await
    }

    /// Join task invocations before releasing provider resources, so none close while in use or outlive the Harness.
    async fn before_close(&self) {
        let _ = self.tasks.join().await;
        let ids: Vec<String> = self.tasks.provider_session_ids.lock().drain().collect();
        for session_id in ids {
            let report = self.report.clone();
            contained(
                || cleanup_session_resources(Some(&session_id)).map_err(AbortReason::error),
                |error| {
                    report(
                        error,
                        ReportInfo::HostError {
                            callback: crate::types::HostCallback::Models,
                            task: None,
                        },
                        None,
                    )
                },
            );
        }
    }
}

/// The Harness as the `onRunEnd` hooks see it (`RunEndsHost`).
struct HarnessRunEnds {
    session: Arc<SessionImpl>,
    registry: Arc<dyn RegistryReader>,
    models: Arc<dyn Fn() -> Arc<dyn Models> + Send + Sync>,
    settings: Arc<dyn Fn() -> crate::harness::types::Settings + Send + Sync>,
    now: Arc<dyn Fn() -> f64 + Send + Sync>,
    report: ReportFn,
}

impl DocumentReader for HarnessRunEnds {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot(&*self.session, token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot_as_of(&*self.session, token, args, at, context)
    }
}

impl RunEndsHost for HarnessRunEnds {
    fn entry(
        &self,
        conversation_id: ConversationId,
        id: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        let context = context.clone();
        let read = self.session.read_on_line(move |storage| {
            async move { storage.entry_in(conversation_id, id, &context).await }.boxed()
        });
        async move { Ok(read.await?.map(|stored| stored.entry)) }.boxed()
    }

    fn entries(
        &self,
        conversation_id: ConversationId,
        query: EntryQuery,
        limit: usize,
        cursor: Option<Cursor>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        let scan = conversation_entries(conversation_id, &query);
        let context = context.clone();
        self.session.read_on_line(move |storage| {
            async move {
                storage
                    .scan_entries(&scan, limit, cursor.as_ref(), &context)
                    .await
            }
            .boxed()
        })
    }

    fn registry_snapshot(&self) -> Arc<dyn RegistrySnapshot> {
        self.registry.snapshot()
    }

    fn settings(&self) -> crate::harness::types::Settings {
        (self.settings)()
    }

    fn models(&self) -> Arc<dyn Models> {
        (self.models)()
    }

    fn now(&self) -> f64 {
        (self.now)()
    }

    fn report(&self, error: AbortReason, info: ReportInfo, context: Option<&Context>) {
        (self.report)(error, info, context)
    }
}

impl DocumentReader for HarnessImpl {
    fn snapshot(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot(&*self.session, token, args, context)
    }

    fn snapshot_as_of(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        at: EntryId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        DocumentReader::snapshot_as_of(&*self.session, token, args, at, context)
    }
}

impl DocumentObserver for HarnessImpl {
    fn watch_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
        DocumentObserver::watch_doc(&*self.session, token, args, context)
    }
}

impl Session for HarnessImpl {
    fn commit<T: Send + 'static>(
        &self,
        change: CommitChangeFn<'static, T>,
        context: &Context,
        options: Option<CommitOptions>,
    ) -> BoxFuture<'static, Result<T, AbortReason>> {
        Session::commit(&*self.session, change, context, options)
    }

    fn close(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        Session::close(&*self.session, context)
    }

    fn closed(&self) -> BoxFuture<'static, SessionEnd> {
        Session::closed(&*self.session)
    }

    fn observe_doc(
        &self,
        token: &AnyDocToken,
        args: DocArgs,
        observer: Arc<dyn Observer<JsonObject>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Observation<JsonObject>>, AbortReason>> {
        Session::observe_doc(&*self.session, token, args, observer, context)
    }

    fn observe_commits(&self, observer: Arc<dyn CommitObserver>) -> CommitObservation {
        Session::observe_commits(&*self.session, observer)
    }

    fn subscribe_close(&self, listener: Box<CloseListener>) -> Detach {
        Session::subscribe_close(&*self.session, listener)
    }
}

impl Harness for HarnessImpl {
    fn resume(&self) -> Result<(), AbortReason> {
        crate::off_core_sync!(self.session.core(), this = self.arc(), [] => this.resume());
        self.session.assert_usable()?;
        self.tasks.resume()
    }

    fn wake(&self) -> Wake {
        crate::off_core_sync!(self.session.core(), this = self.arc(), [] => this.wake());
        self.tasks.wake()
    }

    fn root(
        &self,
        context: &Context,
        options: Option<RootOptions>,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.root(&context, options));
        let options = options.unwrap_or_default();
        self.create(
            CreateTarget::Root,
            CreateOptions {
                agent: options.agent,
                init: options.init,
            },
            context,
        )
    }

    fn conversation(
        &self,
        id: ConversationId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn Conversation>>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.conversation(id, &context));
        if let Err(error) = self.session.assert_usable() {
            return failed(error);
        }
        let read = context.clone();
        let record = self.session.read_on_line(move |storage| {
            async move { storage.conversation(id, &read).await }.boxed()
        });
        let host = self.arc();
        async move {
            Ok(record.await?.map(|record| {
                Arc::new(ConversationImpl {
                    id: record.id,
                    host,
                }) as Arc<dyn Conversation>
            }))
        }
        .boxed()
    }

    fn create_conversation(
        &self,
        options: ConversationCreateOptions,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Conversation>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.create_conversation(options, &context));
        self.create(
            CreateTarget::Independent {
                ownership: options.ownership,
            },
            CreateOptions {
                agent: options.agent,
                init: options.init,
            },
            context,
        )
    }

    fn get_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<TaskRecord>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.get_task(id, &context));
        let read = context.clone();
        self.session
            .read_on_line(move |storage| async move { storage.task(id, &read).await }.boxed())
    }

    fn inspect(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<HarnessInspection, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.inspect(&context));
        let tasks = self.tasks.clone();
        let registry = self.registry.clone();
        let context = context.clone();
        self.session.read_on_line(move |storage| {
            async move {
                // The registry as it is when the job runs.
                let inspection = tasks.inspect(registry.snapshot()).await?;
                let mut submissions: Vec<SubmissionRecord> = Vec::new();
                for status in [SubmissionStatus::Queued, SubmissionStatus::Placed] {
                    let query = SubmissionQuery {
                        status: Some(status),
                        ..SubmissionQuery::default()
                    };
                    let scanned = scan_all(|cursor| {
                        let storage = storage.clone();
                        let query = query.clone();
                        let context = context.clone();
                        async move {
                            storage
                                .scan_submissions(&query, SCAN_PAGE_SIZE, cursor.as_ref(), &context)
                                .await
                        }
                    })
                    .await?;
                    submissions.extend(scanned);
                }
                submissions.sort_by_key(|submission| submission.id);
                Ok(HarnessInspection {
                    scheduling: inspection.scheduling,
                    tasks: inspection.tasks,
                    submissions,
                })
            }
            .boxed()
        })
    }

    fn submission(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn Submission>>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.submission(id, &context));
        self.submissions.get(id, context)
    }

    fn abort_submission(
        &self,
        id: SubmissionId,
        context: &Context,
        conversation_id: Option<ConversationId>,
    ) -> BoxFuture<'static, Result<AbortSubmissionResult, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.abort_submission(id, &context, conversation_id));
        self.submissions.abort(id, context, conversation_id)
    }

    fn abort_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<AbortTaskResult, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.abort_task(id, &context));
        self.tasks.abort(id, context, false)
    }

    fn signal(
        &self,
        task_id: TaskId,
        token: &SignalToken,
        key: &str,
        value: JsonValue,
        context: &Context,
    ) -> BoxFuture<'static, Result<SignalResult, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [token, key, context] => this.signal(task_id, &token, &key, value, &context));
        if let Err(error) = self.tasks.resume() {
            return failed(error);
        }
        let token = token.clone();
        let key = key.to_owned();
        self.session.commit_with(
            Box::new(move |tx| {
                async move { tx.signal(task_id, &token, &key, value).await }.boxed()
            }),
            context,
            None,
            None,
        )
    }

    fn wait_for_task(
        &self,
        id: TaskId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledTask, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.wait_for_task(id, &context));
        if let Err(error) = self.tasks.resume() {
            return failed(error);
        }
        self.tasks.wait_for_task(id, context)
    }

    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.wait_for_idle(&context));
        if let Err(error) = self.tasks.resume() {
            return failed(error);
        }
        self.tasks.wait_for_idle(None, context)
    }

    /// Sum every conversation's committed `pi.usage`. Each document is read at its own point; totals only grow.
    fn usage(&self, context: &Context) -> BoxFuture<'static, Result<UsageState, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.usage(&context));
        let read = context.clone();
        let scanned = self.session.read_on_line(move |storage| {
            async move {
                scan_all(|cursor| {
                    let storage = storage.clone();
                    let read = read.clone();
                    async move {
                        storage
                            .scan_conversations(
                                &ConversationQuery::default(),
                                SCAN_PAGE_SIZE,
                                cursor.as_ref(),
                                &read,
                            )
                            .await
                    }
                })
                .await
            }
            .boxed()
        });
        let session = self.session.clone();
        let context = context.clone();
        async move {
            let conversations = scanned.await?;
            let mut total = UsageState::default();
            for conversation in conversations {
                let state = DocumentReader::snapshot(
                    &*session,
                    &USAGE_DOC.erased(),
                    DocArgs::owned(conversation.id),
                    &context,
                )
                .await?;
                if let Some(state) = state {
                    let state: UsageState = pi_durable_rs_js::from_value(state.to_value())
                        .map_err(AbortReason::error)?;
                    add_usage_state(&mut total, &state);
                }
            }
            Ok(total)
        }
        .boxed()
    }

    fn watch_task_graph(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<TaskGraphWatch, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.watch_task_graph(&context));
        self.task_graph.watch(context)
    }

    fn observe_conversation(
        &self,
        id: ConversationId,
        observer: Arc<dyn Observer<ConversationView>>,
        context: &Context,
        window: Option<ConversationWindow>,
    ) -> BoxFuture<'static, Result<Observation<ConversationView>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.observe_conversation(id, observer, &context, window));
        if let Err(error) = self.session.assert_usable() {
            return failed(error);
        }
        self.views.observe(id, observer, context, window)
    }

    fn observe_task_graph(
        &self,
        observer: Arc<dyn Observer<TaskGraph>>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Observation<TaskGraph>, AbortReason>> {
        crate::off_core!(self.session.core(), this = self.arc(), [context] => this.observe_task_graph(observer, &context));
        if let Err(error) = self.session.assert_usable() {
            return failed(error);
        }
        self.task_graph.observe(observer, context)
    }
}

/// Report to `onReport`, then count it and record its event. Never throws, since reports also come from inside
/// Storage's `adopt`: a throwing `onReport` is dropped, and so is a throwing metric or event, as reporting it would
/// report again.
fn safe_report(on_report: Option<OnReport>, telemetry: Arc<dyn TelemetryContext>) -> ReportFn {
    let reports = create_typed_metrics(
        telemetry
            .metrics()
            .unwrap_or_else(|| NOOP_TELEMETRY_METRICS.clone()),
        &[&DURABLE_TELEMETRY_SCHEMA],
    )
    .counter("pi.durable.reports");
    Arc::new(move |error, info, context| {
        if let Some(on_report) = &on_report {
            let report = Report {
                info: info.clone(),
                error,
            };
            contained(|| on_report(report), |_| {});
        }
        let mut attributes =
            SpanAttributes::from([("type".to_owned(), AttributeValue::from(info.kind()))]);
        let mut set = |key: &str, value: Option<AttributeValue>| {
            if let Some(value) = value {
                attributes.insert(key.to_owned(), value);
            }
        };
        let task_id = |id: TaskId| AttributeValue::Number(id.0 as f64);
        let text = |value: &Option<String>| value.as_deref().map(AttributeValue::from);
        let reason = |reason: JsonValue| reason.as_str().map(AttributeValue::from);
        match &info {
            ReportInfo::TaskFaulted {
                task,
                extension,
                reason: why,
            } => {
                set(
                    "reason",
                    reason(serde_json::to_value(why).unwrap_or_default()),
                );
                set("extension", text(extension));
                set("task.id", Some(task_id(task.id)));
            }
            ReportInfo::TaskInterrupted {
                task,
                extension,
                reason: why,
                ..
            } => {
                set(
                    "reason",
                    reason(serde_json::to_value(why).unwrap_or_default()),
                );
                set("extension", text(extension));
                set("task.id", Some(task_id(task.id)));
            }
            ReportInfo::TaskOutdated {
                task,
                extension,
                reason: why,
            } => {
                set(
                    "reason",
                    reason(serde_json::to_value(why).unwrap_or_default()),
                );
                set("extension", text(extension));
                set("task.id", Some(task_id(task.id)));
            }
            ReportInfo::MigrationFailed { task, extension }
            | ReportInfo::TaskError { task, extension } => {
                set("extension", text(extension));
                set("task.id", Some(task_id(task.id)));
            }
            ReportInfo::ExtensionError {
                extension, task, ..
            } => {
                set("extension", text(extension));
                set("task.id", task.as_ref().map(|task| task_id(task.id)));
            }
            ReportInfo::HostError { task, .. } => {
                set("task.id", task.as_ref().map(|task| task_id(task.id)));
            }
            ReportInfo::StorageFailed | ReportInfo::ListenerError => {}
        }
        let kind = SpanAttributes::from([("type".to_owned(), AttributeValue::from(info.kind()))]);
        // Dropped: see above.
        let _ = reports.add(1.0, Some(&kind)).and_then(|()| match context {
            Some(context) => context
                .telemetry()
                .add_event("pi.durable.report", Some(&attributes)),
            None => Ok(()),
        });
    })
}

/// `Date.now()`.
fn date_now() -> f64 {
    pi_durable_rs_js::globals::date_now()
}

/// The host clock, falling back to `Date.now` when it throws: a broken clock must not stop commits. The first throw
/// is reported; the clock is read in every task change, so later ones are not.
pub fn safe_now(
    now: Option<Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>>,
    report: Arc<dyn Fn(AbortReason, ReportInfo) + Send + Sync>,
) -> Arc<dyn Fn() -> f64 + Send + Sync> {
    let Some(now) = now else {
        return Arc::new(date_now);
    };
    let reported = std::sync::atomic::AtomicBool::new(false);
    Arc::new(move || match now() {
        Ok(now) => now,
        Err(error) => {
            // Set first: a report handler that reads the clock again must not report again.
            if !reported.swap(true, std::sync::atomic::Ordering::SeqCst) {
                report(
                    error,
                    ReportInfo::HostError {
                        callback: crate::types::HostCallback::Now,
                        task: None,
                    },
                );
            }
            date_now()
        }
    })
}

/// Invocation-bound handle for tasks and tools. Every operation, and every operation of a submission it returns,
/// first checks the invocation and runs under its signal, so it rejects once the invocation ends; admitted work stays
/// durable.
fn bound_conversation(
    id: ConversationId,
    binding: Arc<dyn InvocationBinding>,
    submissions: Arc<Submissions>,
    tasks: Arc<TaskScheduler>,
) -> Arc<dyn ConversationHandle> {
    Arc::new(BoundConversation {
        id,
        binding,
        submissions,
        tasks,
    })
}

#[derive(Clone)]
struct BoundConversation {
    id: ConversationId,
    binding: Arc<dyn InvocationBinding>,
    submissions: Arc<Submissions>,
    tasks: Arc<TaskScheduler>,
}

fn bind(binding: &dyn InvocationBinding, context: &Context) -> Context {
    with_abort_signal(&binding.signal(), context)
}

#[async_trait]
impl ConversationHandle for BoundConversation {
    fn id(&self) -> ConversationId {
        self.id
    }

    fn submit(
        &self,
        submission: SubmissionDraft,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>> {
        crate::off_core!(self.submissions.core(), this = self.clone(), [context] => this.submit(submission, &context));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        let submitted =
            self.submissions
                .submit(self.id, submission, &bind(&*self.binding, context));
        let binding = self.binding.clone();
        let core = self.submissions.core().clone();
        async move {
            let submission = submitted.await?;
            Ok(Arc::new(BoundSubmission {
                submission,
                binding,
                core,
            }) as Arc<dyn Submission>)
        }
        .boxed()
    }

    fn admit<'a>(
        &'a self,
        tx: &'a dyn Tx,
        submission: SubmissionDraft,
    ) -> BoxFuture<'a, Result<SubmissionId, AbortReason>> {
        let checked = self.binding.check().and_then(|()| {
            // The caller's commit carries its own context, so the invocation's abort is checked here.
            self.binding.signal().throw_if_aborted()
        });
        match checked {
            Ok(()) => self.submissions.admit(tx, self.id, submission),
            Err(error) => futures::future::ready(Err(error)).boxed(),
        }
    }

    fn abort(
        &self,
        context: &Context,
        options: Option<ConversationAbortOptions>,
    ) -> BoxFuture<'static, Result<ConversationAbortResult, AbortReason>> {
        crate::off_core!(self.submissions.core(), this = self.clone(), [context] => this.abort(&context, options));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        let background = options.and_then(|options| options.background) == Some(true);
        self.tasks
            .abort_conversation(self.id, background, &bind(&*self.binding, context))
    }

    fn wait_for_idle(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        crate::off_core!(self.submissions.core(), this = self.clone(), [context] => this.wait_for_idle(&context));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        self.tasks
            .wait_for_idle(Some(self.id), &bind(&*self.binding, context))
    }
}

/// A submission whose operations check the invocation first and run under its signal.
#[derive(Clone)]
struct BoundSubmission {
    submission: Arc<dyn Submission>,
    binding: Arc<dyn InvocationBinding>,
    core: crate::session::core_thread::CoreHandle,
}

impl Submission for BoundSubmission {
    fn id(&self) -> SubmissionId {
        self.submission.id()
    }

    fn status(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        crate::off_core!(&self.core, this = self.clone(), [context] => this.status(&context));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        self.submission.status(&bind(&*self.binding, context))
    }

    fn wait(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<crate::harness::types::SettledSubmissionRecord, AbortReason>>
    {
        crate::off_core!(&self.core, this = self.clone(), [context] => this.wait(&context));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        self.submission.wait(&bind(&*self.binding, context))
    }

    fn abort(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionAbortResult, AbortReason>> {
        crate::off_core!(&self.core, this = self.clone(), [context] => this.abort(&context));
        if let Err(error) = self.binding.check() {
            return failed(error);
        }
        self.submission.abort(&bind(&*self.binding, context))
    }
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(pi_durable_rs_chord::watch::PlainError {
        message: message.into(),
    })
}

fn closed() -> AbortReason {
    plain_error("Session is closed")
}

/// The Harness behind `harness`, for tests and adapters in this crate.
pub fn harness_impl(harness: &dyn Harness) -> Option<&HarnessImpl> {
    let any: &dyn Any = harness;
    any.downcast_ref::<HarnessImpl>()
}

impl dyn Harness {
    /// Run host code on the Harness's core ([`SessionImpl::run_on_core`]). Its calls into the Harness, its
    /// conversations, submissions and tasks run at once on the core and its continuations are tasks of the core, so
    /// it gets the full ordering guarantees whatever runtime the caller uses: a commit's,
    /// `waitForTask()`'s or `Submission.wait()`'s continuation starts before the next commit is published, and a
    /// `close()` after `await abortTask(id)` seals before the core's next step. A caller off the core is only resumed
    /// before the core's next step, so a host on any runtime drives the Harness through it wherever such an order
    /// matters.
    pub fn run_on_core<R, F, Fut>(&self, work: F) -> BoxFuture<'static, R>
    where
        R: Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: std::future::Future<Output = R> + Send + 'static,
    {
        harness_impl(self)
            .expect("every Harness is a HarnessImpl")
            .session()
            .run_on_core(work)
    }

    /// Open a Harness over storage. The registry may keep changing while the Harness runs. Builds the Harness and
    /// puts the open's commit on the Session line at the call.
    pub fn open<T: AsToolRegistration>(
        storage: Arc<dyn Storage>,
        options: HarnessOptions<T>,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Harness>, AbortReason>> {
        if let Some(signal) = context.abort_signal()
            && let Err(error) = signal.throw_if_aborted()
        {
            return failed(error);
        }
        let options: Box<dyn Any> = Box::new(options);
        let Ok(options) = options.downcast::<HarnessOptions<ToolRegistration>>() else {
            return failed(plain_error(
                "Harness.open takes a registry of ToolRegistration tools",
            ));
        };
        let options = *options;
        let snapshot = options.registry.snapshot();
        let missing: Vec<&str> = BUILTIN_TASKS
            .iter()
            .map(|task| task.definition.name())
            .filter(|name| snapshot.task(name).is_none())
            .collect();
        if !missing.is_empty() {
            return failed(plain_error(format!(
                "Registry lacks built-in tasks {}; create it with createRegistry()",
                missing.join(", ")
            )));
        }
        let harness = HarnessImpl::new(storage, options, context);
        // The open's commit and everything after it run on the Harness's core thread.
        let opening = {
            let harness = harness.clone();
            let context = context.clone();
            harness
                .session
                .core()
                .clone()
                .call(move || harness.open_tasks(&context))
        };
        let context = context.clone();
        async move {
            if let Err(error) = opening.await {
                // The caller's context may be what failed open: close without it, and return the open error. A
                // failing Storage close fails the Session, which reports it.
                let _ = Session::close(&*harness, &without_abort_signal(&context)).await;
                return Err(error);
            }
            Ok(harness as Arc<dyn Harness>)
        }
        .boxed()
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::LazyLock;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use indexmap::IndexMap;
    use pi_durable_rs_ai::models::create_models;
    use pi_durable_rs_ai::providers::faux::{
        FauxProviderHandle, RegisterFauxProviderOptions, faux_assistant_message, faux_provider,
    };
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use pi_durable_rs_js::AbortSignal;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::registry::create_registry;
    use crate::harness::scheduler::{
        close_signal, ended_by_crashes, from_json, provider_sessions, to_json,
    };
    use crate::harness::types::{
        AnyTask, Extension, InputSubmissionDraft, ModelRef, downcast_commit,
    };
    use crate::session::core_thread::{eventually, eventually_async, steady};
    use crate::storage::memory::MemoryStorage;
    use crate::tasks::define_task;
    use crate::types::{
        NextTaskState, ScanOrder, Task, TaskDefinition, TaskOptions, TaskOutcome, TaskOwnership,
        TaskRuntime,
    };

    type JsonTask = Task<JsonValue, JsonValue, JsonValue, ()>;

    /// A draft of `kind` with `data`.
    fn entry(kind: &str, data: JsonValue) -> EntryDraft {
        let mut draft = EntryDraft::new(kind);
        draft.data = Some(data);
        draft
    }

    /// `app.steps`: phase `start` makes two commits, polling the second first; phase `next` completes with the
    /// input.
    pub(crate) static STEPS: LazyLock<JsonTask> = LazyLock::new(|| {
        let mut phases: IndexMap<
            String,
            crate::types::PhaseHandler<JsonValue, JsonValue, JsonValue, ()>,
        > = IndexMap::new();
        phases.insert(
            "start".to_owned(),
            Arc::new(
                |_task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        let conversation = runtime.conversation_id();
                        let first = runtime.commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    tx.append_entry(
                                        conversation,
                                        entry("app.step", json!("first")),
                                    )
                                    .await?;
                                    Ok(None)
                                }
                                .boxed()
                            }),
                            &context,
                            None,
                        );
                        let second = runtime.commit(
                            Box::new(move |tx, _current| {
                                async move {
                                    tx.append_entry(
                                        conversation,
                                        entry("app.step", json!("second")),
                                    )
                                    .await?;
                                    Ok(Some(NextTaskState::Running {
                                        checkpoint: json!({ "phase": "next" }),
                                    }))
                                }
                                .boxed()
                            }),
                            &context,
                            None,
                        );
                        // Polled in reverse order: the commits still run in call order.
                        second.await?;
                        first.await?;
                        Ok(())
                    }
                    .boxed()
                },
            ),
        );
        phases.insert(
            "next".to_owned(),
            Arc::new(
                |task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        let result = task.input.clone();
                        runtime
                            .commit(
                                Box::new(move |_tx, _current| {
                                    async move {
                                        Ok(Some(NextTaskState::Terminal {
                                            outcome: TaskOutcome::Completed { result },
                                        }))
                                    }
                                    .boxed()
                                }),
                                &context,
                                None,
                            )
                            .await
                    }
                    .boxed()
                },
            ),
        );
        phases.insert(
            "nap".to_owned(),
            Arc::new(
                |_task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        let until = runtime.now()? + NAP_MS;
                        runtime
                            .sleep_until(until, json!({ "phase": "next" }), &context)
                            .await
                    }
                    .boxed()
                },
            ),
        );
        phases.insert(
            "stuck".to_owned(),
            Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
        );
        phases.insert(
            "probe".to_owned(),
            Arc::new(
                |task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        let tag = task.input["tag"].as_str().unwrap().to_owned();
                        let sessions = provider_sessions(&runtime.signal());
                        sessions.lock().insert(format!("{tag}-session"));
                        PROBES
                            .lock()
                            .insert(tag, (close_signal(&runtime.signal()), sessions));
                        complete(&runtime, json!("probed"), &context).await
                    }
                    .boxed()
                },
            ),
        );
        phases.insert(
            "keep".to_owned(),
            Arc::new(
                |task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        let tag = task.input["tag"].as_str().unwrap().to_owned();
                        // Live, the clock answers.
                        runtime.now()?;
                        KEPT.lock().insert(tag, runtime.clone());
                        complete(&runtime, json!("kept"), &context).await
                    }
                    .boxed()
                },
            ),
        );
        phases.insert(
            "crash".to_owned(),
            Arc::new(
                |_task,
                 runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                 context| {
                    async move {
                        runtime
                            .commit(
                                Box::new(|_tx, _current| {
                                    async move {
                                        let next: NextTaskState = NextTaskState::Terminal {
                                            outcome: TaskOutcome::Completed {
                                                result: json!("answered"),
                                            },
                                        };
                                        // As generation's `endAnsweredCutOff` does: the state goes through JSON.
                                        let marked = ended_by_crashes(
                                            to_json(&next)?,
                                            "Task app.steps was cut off 3 times",
                                        );
                                        Ok(Some(from_json(marked)?))
                                    }
                                    .boxed()
                                }),
                                &context,
                                None,
                            )
                            .await
                    }
                    .boxed()
                },
            ),
        );
        define_task(TaskDefinition {
            name: "app.steps".to_owned(),
            version: 1,
            initial: Arc::new(|input: &JsonValue| {
                Ok(json!({ "phase": input.get("phase").and_then(JsonValue::as_str).unwrap_or("start") }))
            }),
            phases,
            abort: Arc::new(|_task, runtime, context| {
                async move {
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async move {
                                    Ok(Some(NextTaskState::Terminal {
                                        outcome: TaskOutcome::Aborted {
                                            reason: None,
                                            result: None,
                                        },
                                    }))
                                }
                                .boxed()
                            }),
                            &context,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
            migrate: None,
            hooks: None,
        })
        .unwrap()
    });

    /// How long phase `nap` sleeps before it goes on with `next`.
    const NAP_MS: f64 = 1000.0;

    /// The close signal and provider session set each `probe` phase saw, by its input's `tag`.
    static PROBES: LazyLock<parking_lot::Mutex<HashMap<String, Probe>>> =
        LazyLock::new(Default::default);

    /// A runtime's close signal and provider session set.
    type Probe = (AbortSignal, Arc<parking_lot::Mutex<HashSet<String>>>);

    /// The runtime each `keep` phase ran with, by its input's `tag`.
    static KEPT: LazyLock<parking_lot::Mutex<HashMap<String, Arc<JsonRuntime>>>> =
        LazyLock::new(Default::default);

    type JsonRuntime = dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>;

    async fn complete(
        runtime: &Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
        result: JsonValue,
        context: &Context,
    ) -> Result<(), AbortReason> {
        runtime
            .commit(
                Box::new(move |_tx, _current| {
                    async move {
                        Ok(Some(NextTaskState::Terminal {
                            outcome: TaskOutcome::Completed { result },
                        }))
                    }
                    .boxed()
                }),
                context,
                None,
            )
            .await
    }

    /// What a test Harness runs on: the faux provider and the reports.
    pub(crate) struct Opened {
        pub harness: Arc<dyn Harness>,
        pub faux: FauxProviderHandle,
        pub reports: Arc<parking_lot::Mutex<Vec<Report>>>,
        pub registry: Arc<dyn crate::harness::types::Registry<ToolRegistration>>,
    }

    /// A Harness over memory with the faux provider and the `app.steps` task.
    pub(crate) async fn open_harness() -> Opened {
        open_harness_with(Vec::new()).await
    }

    /// A Harness over memory with the faux provider, the `app.steps` task, and `tools` in extension `app`.
    pub(crate) async fn open_harness_with(tools: Vec<ToolRegistration>) -> Opened {
        open_harness_on(Arc::new(MemoryStorage::new()), tools, None).await
    }

    /// A Harness over `storage` with the faux provider, the `app.steps` task, and `tools` in extension `app`.
    pub(crate) async fn open_harness_on(
        storage: Arc<MemoryStorage>,
        tools: Vec<ToolRegistration>,
        read_only: Option<bool>,
    ) -> Opened {
        open_harness_traced(storage, tools, read_only, None).await
    }

    /// [`open_harness_on`] with `telemetry`.
    pub(crate) async fn open_harness_traced(
        storage: Arc<MemoryStorage>,
        tools: Vec<ToolRegistration>,
        read_only: Option<bool>,
        telemetry: Option<Arc<dyn pi_durable_rs_telemetry::TelemetryContext>>,
    ) -> Opened {
        open_harness_clocked(storage, tools, read_only, telemetry, counter_clock()).await
    }

    /// A clock that counts its reads: 1, 2, 3, and so on. With `PI_CLOCK_TRACE` set, each read prints its number and
    /// a backtrace to stderr, to find which code reads the clock.
    pub(crate) fn counter_clock() -> Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync> {
        let now = Arc::new(parking_lot::Mutex::new(0.0));
        let trace = std::env::var_os("PI_CLOCK_TRACE").is_some();
        Arc::new(move || {
            let mut now = now.lock();
            *now += 1.0;
            if trace {
                eprintln!(
                    "CLOCK {}\n{}\nENDCLOCK",
                    *now,
                    std::backtrace::Backtrace::force_capture()
                );
            }
            Ok(*now)
        })
    }

    /// [`open_harness_traced`] over any Storage, with the clock `now`.
    pub(crate) async fn open_harness_clocked(
        storage: Arc<dyn Storage>,
        tools: Vec<ToolRegistration>,
        read_only: Option<bool>,
        telemetry: Option<Arc<dyn pi_durable_rs_telemetry::TelemetryContext>>,
        now: Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>,
    ) -> Opened {
        let (options, parts) = harness_options(tools, read_only, telemetry, now, None);
        let harness = <dyn Harness>::open(storage, options, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        parts.opened(harness)
    }

    /// What a test Harness runs on, before it opens.
    pub(crate) struct Parts {
        faux: FauxProviderHandle,
        reports: Arc<parking_lot::Mutex<Vec<Report>>>,
        registry: Arc<dyn crate::harness::types::Registry<ToolRegistration>>,
    }

    impl Parts {
        pub(crate) fn opened(self, harness: Arc<dyn Harness>) -> Opened {
            Opened {
                harness,
                faux: self.faux,
                reports: self.reports,
                registry: self.registry,
            }
        }
    }

    /// The options of a test Harness over the faux provider and the `app.steps` task, with `tools` in extension
    /// `app`, and what it runs on.
    pub(crate) fn harness_options(
        tools: Vec<ToolRegistration>,
        read_only: Option<bool>,
        telemetry: Option<Arc<dyn pi_durable_rs_telemetry::TelemetryContext>>,
        now: Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>,
        env: Option<crate::harness::types::EnvBuilder>,
    ) -> (HarnessOptions<ToolRegistration>, Parts) {
        let registry = create_registry::<ToolRegistration>();
        let mut extension = Extension::new("app");
        extension.tasks = Some(vec![AnyTask::new(STEPS.clone())]);
        extension.tools = Some(tools);
        registry.install(Arc::new(extension)).unwrap();
        let faux = faux_provider(RegisterFauxProviderOptions::default());
        let models = create_models(None);
        models.set_provider(faux.provider.clone());
        let reports: Arc<parking_lot::Mutex<Vec<Report>>> = Arc::default();
        let kept = reports.clone();
        let options = HarnessOptions {
            telemetry,
            models: HarnessModels::Models(models),
            identity: None,
            registry: registry.clone(),
            settings: None,
            env,
            conversation_created: None,
            now: Some(now),
            set_timer: None,
            on_wake: None,
            on_report: Some(Arc::new(move |report| {
                kept.lock().push(report);
                Ok(())
            })),
            read_only,
        };
        (
            options,
            Parts {
                faux,
                reports,
                registry,
            },
        )
    }

    /// Every entry of `conversation`, oldest first, as JSON text.
    pub(crate) async fn entries_text(conversation: &dyn Conversation) -> Vec<String> {
        let page = conversation
            .entries(
                EntryQuery {
                    conversation_id: conversation.id(),
                    min_entry_id: None,
                    max_entry_id: None,
                    order: Some(ScanOrder::Ascending),
                },
                100,
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        page.items
            .iter()
            .map(|entry| pi_durable_rs_js::stringify(&serde_json::to_value(entry).unwrap()))
            .collect()
    }

    pub(crate) async fn create_steps(conversation: &dyn Conversation, input: JsonValue) -> TaskId {
        let value = conversation
            .commit(
                Box::new(move |tx| {
                    async move {
                        let id = tx
                            .create_task(
                                &*STEPS,
                                input,
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        Ok(Box::new(id) as CommitValue)
                    }
                    .boxed()
                }),
                &BACKGROUND_CONTEXT,
                None,
            )
            .await
            .unwrap();
        downcast_commit::<TaskId>(value).unwrap()
    }

    /// A test Harness whose clock and timers follow the test's paused tokio clock: its `now` is [`tokio_clock`] and
    /// its `setTimer` sleeps on the test's runtime (`timers::timer_on`), as native timers sleep on the core's runtime,
    /// whose clock the test cannot pause.
    async fn open_harness_paused(storage: Arc<dyn Storage>) -> Opened {
        let (mut options, parts) = harness_options(Vec::new(), None, None, tokio_clock(), None);
        options.set_timer = Some(crate::timers::timer_on(tokio::runtime::Handle::current()));
        let harness = <dyn Harness>::open(storage, options, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        parts.opened(harness)
    }

    /// The Harness clock on tokio's clock, which a paused test advances, from 2026-01-01: the clock of the test's
    /// runtime, also when the core thread reads it, as the Harness's timers sleep there ([`open_harness_paused`]).
    fn tokio_clock() -> Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync> {
        let runtime = tokio::runtime::Handle::current();
        let start = tokio::time::Instant::now();
        Arc::new(move || {
            let _runtime = runtime.enter();
            Ok(1_767_225_600_000.0 + start.elapsed().as_secs_f64() * 1000.0)
        })
    }

    /// The state of task `id` as JSON, read without letting a paused clock advance meanwhile.
    async fn task_state(harness: &dyn Harness, id: TaskId) -> JsonValue {
        let record = steady(harness.get_task(id, &BACKGROUND_CONTEXT))
            .await
            .unwrap()
            .unwrap();
        serde_json::to_value(&record.state).unwrap()
    }

    /// The status of task `id` as `storage` has it.
    async fn stored_status(
        storage: &MemoryStorage,
        id: TaskId,
    ) -> Option<crate::types::TaskStatus> {
        storage
            .task(id, &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .map(|record| record.state.status())
    }

    #[tokio::test(start_paused = true)]
    async fn a_harness_dropped_without_close_wakes_and_runs_its_sleeping_task() {
        let memory = Arc::new(MemoryStorage::new());
        let Opened {
            harness, reports, ..
        } = steady(open_harness_paused(memory.clone())).await;
        let root = steady(harness.root(&BACKGROUND_CONTEXT, None))
            .await
            .unwrap();
        let id = steady(create_steps(root.as_ref(), json!({ "phase": "nap" }))).await;
        harness.resume().unwrap();
        for _ in 0..100 {
            if task_state(harness.as_ref(), id).await["status"] == "sleeping" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(task_state(harness.as_ref(), id).await["status"], "sleeping");
        let weak = Arc::downgrade(&harness);
        drop((harness, root));
        // The wake timer holds the Harness, so it is still there to run the task when it wakes.
        assert!(weak.upgrade().is_some());
        tokio::time::sleep(Duration::from_millis(NAP_MS as u64 * 2)).await;
        // The wake timer fired on the test's runtime; the task runs on the core.
        eventually_async(|| async {
            stored_status(&memory, id).await == Some(crate::types::TaskStatus::Terminal)
        })
        .await;
        let Opened { harness, .. } = open_harness_on(memory, Vec::new(), Some(true)).await;
        assert_eq!(
            task_state(harness.as_ref(), id).await,
            json!({ "status": "terminal", "outcome": { "status": "completed", "result": { "phase": "nap" } } })
        );
        assert!(reports.lock().is_empty());
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_harness_reports_the_failed_store_of_its_hold_timer() {
        use crate::session::session::tests::{Failing, push_note};
        use crate::types::{CommitOptions, CommitPersistence};

        let failing = Arc::new(Failing::new());
        let Opened {
            harness, reports, ..
        } = steady(open_harness_paused(failing.clone())).await;
        steady(harness.root(&BACKGROUND_CONTEXT, None))
            .await
            .unwrap();
        let session = harness_impl(harness.as_ref()).unwrap().session().clone();
        let deferred = Some(CommitOptions {
            persistence: Some(CommitPersistence::Deferred {
                within_ms: Some(50.0),
            }),
        });
        // The first commit creates the document, which is stored at once; the second is held.
        steady(push_note(&session, "stored", None)).await.unwrap();
        steady(push_note(&session, "held", deferred)).await.unwrap();
        failing.fail.store(true, Ordering::SeqCst);
        drop((harness, session));
        tokio::time::sleep(Duration::from_millis(100)).await;
        // The hold timer fired on the test's runtime; its store runs on the core.
        eventually(|| !reports.lock().is_empty()).await;
        // The hold timer holds the Session, which is the Harness: its failed store reaches `onReport`.
        let kinds: Vec<&str> = reports
            .lock()
            .iter()
            .map(|report| report.info.kind())
            .collect();
        assert_eq!(kinds, vec!["storage_failed"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_harness_is_freed_once_nothing_is_pending() {
        let Opened { harness, .. } =
            steady(open_harness_paused(Arc::new(MemoryStorage::new()))).await;
        let root = steady(harness.root(&BACKGROUND_CONTEXT, None))
            .await
            .unwrap();
        let id = steady(create_steps(root.as_ref(), json!({ "n": 1 }))).await;
        steady(harness.wait_for_task(id, &BACKGROUND_CONTEXT))
            .await
            .unwrap();
        let weak = Arc::downgrade(&harness);
        let session = Arc::downgrade(harness_impl(harness.as_ref()).unwrap().session());
        drop((harness, root));
        // The eviction of idle documents and the expiry of idle task contexts are background timers that keep the
        // Harness until they fire; nothing else does.
        tokio::time::sleep(Duration::from_secs(24 * 60 * 60)).await;
        // The timers fired on the test's runtime; what they free runs on the core.
        eventually(|| weak.upgrade().is_none() && session.upgrade().is_none()).await;
        assert!(weak.upgrade().is_none());
        assert!(session.upgrade().is_none());
    }

    #[tokio::test]
    async fn runs_a_task_through_its_phases_with_commits_in_call_order() {
        let Opened {
            harness, reports, ..
        } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        let id = create_steps(root.as_ref(), json!({ "n": 1 })).await;
        let settled = harness
            .wait_for_task(id, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&settled.state).unwrap(),
            json!({ "status": "terminal", "outcome": { "status": "completed", "result": { "n": 1 } } })
        );
        let entries = entries_text(root.as_ref()).await;
        let steps: Vec<&String> = entries
            .iter()
            .filter(|entry| entry.contains("app.step"))
            .collect();
        assert_eq!(
            steps,
            vec![
                &format!(
                    r#"{{"kind":"app.step","data":"first","id":8,"conversationId":1,"byTaskId":{id}}}"#
                ),
                &format!(
                    r#"{{"kind":"app.step","data":"second","id":9,"conversationId":1,"byTaskId":{id}}}"#
                ),
            ]
        );
        assert!(reports.lock().is_empty());
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn faults_a_phase_without_durable_progress() {
        let Opened {
            harness, reports, ..
        } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        let id = create_steps(root.as_ref(), json!({ "phase": "stuck" })).await;
        let settled = harness
            .wait_for_task(id, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&settled.state).unwrap()),
            r#"{"status":"terminal","outcome":{"status":"faulted","error":{"message":"Task app.steps phase stuck returned without durable progress"}}}"#
        );
        // Reported once the fault is durable, after the wait resumed.
        eventually(|| !reports.lock().is_empty()).await;
        let kinds: Vec<&str> = reports
            .lock()
            .iter()
            .map(|report| report.info.kind())
            .collect();
        assert_eq!(kinds, vec!["task_faulted"]);
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn opens_with_the_built_in_documents_and_finds_its_views() {
        let Opened { harness, .. } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        for token in [
            LIVE_DOC.erased(),
            INBOX_DOC.erased(),
            USAGE_DOC.erased(),
            PROVIDER_DOC.erased(),
        ] {
            let value = harness
                .snapshot(&token, DocArgs::owned(root.id()), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert!(value.is_some());
        }
        let views = crate::harness::view::conversation_views(&harness).unwrap();
        let watch = views
            .watch(root.id(), &BACKGROUND_CONTEXT, None)
            .await
            .unwrap();
        let view = serde_json::to_value(watch.value()).unwrap();
        assert!(view["docs"].get("pi.agent").is_some(), "{view}");
        assert!(view["docs"].get("pi.live").is_some(), "{view}");
        drop(watch.stop());
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_generation_with_the_faux_provider() {
        let Opened {
            harness,
            faux,
            reports,
            ..
        } = open_harness().await;
        faux.set_responses(vec![
            faux_assistant_message("hello", Default::default()).into(),
        ]);
        let root = harness
            .root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(AgentChange {
                        model: Some(Some(ModelRef::new("faux", "faux-1"))),
                        ..AgentChange::default()
                    }),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let submission = root
            .submit(
                SubmissionDraft {
                    request_id: None,
                    notify: None,
                    draft: SubmissionDraftKind::Input(InputSubmissionDraft {
                        content: UserMessageContent::Text("hi".to_owned()),
                        when_busy: None,
                        when_idle: None,
                        on_abort: None,
                        entry: None,
                    }),
                },
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        let settled = submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
        harness.wait_for_idle(&BACKGROUND_CONTEXT).await.unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&settled).unwrap()),
            r#"{"conversationId":1,"type":"input","status":"done","entry":7,"id":8,"answer":10}"#
        );
        // The faux provider's `api` and the answer's `timestamp` differ per run.
        let entries: Vec<String> = entries_text(root.as_ref())
            .await
            .into_iter()
            .map(|text| {
                let mut entry: JsonValue = serde_json::from_str(&text).unwrap();
                if let Some(message) = entry["model"][0].as_object_mut()
                    && message["role"] == "assistant"
                {
                    message.insert("api".to_owned(), json!("faux"));
                    message.insert("timestamp".to_owned(), json!(0));
                }
                pi_durable_rs_js::stringify(&entry)
            })
            .collect();
        assert_eq!(
            entries,
            vec![
                r#"{"model":[{"role":"user","content":"hi","timestamp":19}],"kind":"pi.user","id":7,"conversationId":1}"#,
                r#"{"model":[{"role":"assistant","content":[{"type":"text","text":"hello"}],"api":"faux","provider":"faux","model":"faux-1","usage":{"input":0,"output":2,"cacheRead":0,"cacheWrite":2,"totalTokens":4,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"stop","timestamp":0,"thinkingLevel":"off"}],"kind":"pi.assistant","id":10,"conversationId":1,"byTaskId":9}"#,
            ]
        );
        let generation = harness
            .get_task(TaskId(9), &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(generation.kind, "pi.generation");
        assert_eq!(
            serde_json::to_value(&generation.state).unwrap()["status"],
            json!("terminal")
        );
        assert!(reports.lock().is_empty());
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    /// The faux model as an agent change.
    pub(crate) fn faux_agent() -> AgentChange {
        AgentChange {
            model: Some(Some(ModelRef::new("faux", "faux-1"))),
            ..AgentChange::default()
        }
    }

    pub(crate) fn input(text: &str) -> SubmissionDraft {
        SubmissionDraft {
            request_id: None,
            notify: None,
            draft: SubmissionDraftKind::Input(InputSubmissionDraft {
                content: UserMessageContent::Text(text.to_owned()),
                when_busy: None,
                when_idle: None,
                on_abort: None,
                entry: None,
            }),
        }
    }

    async fn provider_session_id(harness: &dyn Harness, id: ConversationId) -> String {
        let value = harness
            .snapshot(
                &PROVIDER_DOC.erased(),
                DocArgs::owned(id),
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap()
            .unwrap();
        value.to_value()["sessionId"].as_str().unwrap().to_owned()
    }

    /// The session IDs the close cleans up, recorded by a pi-ai session resource cleanup while `f` runs.
    async fn cleaned_up<F: std::future::Future<Output = ()>>(f: F) -> Vec<String> {
        let cleaned: Arc<parking_lot::Mutex<Vec<String>>> = Arc::default();
        let record = cleaned.clone();
        let unregister = pi_durable_rs_ai::session_resources::register_session_resource_cleanup(
            Arc::new(move |id: Option<&str>| {
                record.lock().extend(id.map(str::to_owned));
                Ok(())
            }),
        );
        f.await;
        unregister();
        cleaned.lock().clone()
    }

    #[tokio::test]
    async fn close_signal_and_provider_sessions_follow_the_harness() {
        let Opened { harness, .. } = open_harness().await;
        let Opened { harness: other, .. } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        let other_root = other.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        for (conversation, host, tag) in [
            (&root, &harness, "close-a"),
            (&other_root, &other, "close-b"),
        ] {
            let id = create_steps(
                conversation.as_ref(),
                json!({ "phase": "probe", "tag": tag }),
            )
            .await;
            host.wait_for_task(id, &BACKGROUND_CONTEXT).await.unwrap();
        }
        let (signal, sessions) = PROBES.lock().get("close-a").cloned().unwrap();
        let (other_signal, other_sessions) = PROBES.lock().get("close-b").cloned().unwrap();
        let tasks = &harness_impl(harness.as_ref()).unwrap().tasks;
        assert!(Arc::ptr_eq(&sessions, &tasks.provider_session_ids));
        assert!(!Arc::ptr_eq(&sessions, &other_sessions));
        assert_eq!(
            tasks
                .provider_session_ids
                .lock()
                .iter()
                .cloned()
                .collect::<Vec<_>>(),
            vec!["close-a-session".to_owned()]
        );
        assert!(!signal.aborted());
        let cleaned = cleaned_up(async { harness.close(&BACKGROUND_CONTEXT).await.unwrap() }).await;
        assert!(
            cleaned.contains(&"close-a-session".to_owned()),
            "{cleaned:?}"
        );
        assert!(
            !cleaned.contains(&"close-b-session".to_owned()),
            "{cleaned:?}"
        );
        // The close aborts the signal of the closed Harness only, and drains its set.
        assert!(signal.aborted());
        assert!(!other_signal.aborted());
        assert!(tasks.provider_session_ids.lock().is_empty());
        other.close(&BACKGROUND_CONTEXT).await.unwrap();
        assert!(other_signal.aborted());
        // A runtime the scheduler did not make has a close signal that never aborts and a set of its own.
        let loose = pi_durable_rs_js::AbortController::new();
        assert!(!close_signal(loose.signal()).aborted());
        assert!(provider_sessions(loose.signal()).lock().is_empty());
    }

    #[tokio::test]
    async fn ended_by_crashes_marks_survive_the_json_round_trip() {
        let Opened {
            harness, reports, ..
        } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        let id = create_steps(root.as_ref(), json!({ "phase": "crash" })).await;
        let settled = harness
            .wait_for_task(id, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&settled.state).unwrap()),
            r#"{"status":"terminal","outcome":{"status":"completed","result":"answered"}}"#
        );
        // Reported after the wait resumed.
        eventually(|| !reports.lock().is_empty()).await;
        let reports = reports.lock().clone();
        assert_eq!(reports.len(), 1);
        assert_eq!(
            pi_durable_rs_js::stringify(&serde_json::to_value(&reports[0].info).unwrap()),
            format!(
                r#"{{"kind":"task_interrupted","task":{{"id":{id},"kind":"app.steps","conversationId":1}},"extension":"app","reason":"restart_limit","restarts":0}}"#
            )
        );
        assert_eq!(
            reports[0].error.to_string(),
            "Task app.steps was cut off 3 times"
        );
        // Outside a runtime commit the mark marks nothing.
        assert_eq!(ended_by_crashes(json!(1), "x"), json!(1));
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn generations_of_one_harness_share_the_provider_session_set() {
        let Opened { harness, faux, .. } = open_harness().await;
        faux.set_responses(vec![
            faux_assistant_message("one", Default::default()).into(),
            faux_assistant_message("two", Default::default()).into(),
        ]);
        let root = harness
            .root(
                &BACKGROUND_CONTEXT,
                Some(RootOptions {
                    agent: Some(faux_agent()),
                    init: None,
                }),
            )
            .await
            .unwrap();
        let other = harness
            .create_conversation(
                ConversationCreateOptions {
                    ownership: ConversationOwnership::Ownerless,
                    agent: Some(faux_agent()),
                    init: None,
                },
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        for conversation in [&root, &other] {
            let submission = conversation
                .submit(input("hi"), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
        }
        harness.wait_for_idle(&BACKGROUND_CONTEXT).await.unwrap();
        let mut expected = vec![
            provider_session_id(harness.as_ref(), root.id()).await,
            provider_session_id(harness.as_ref(), other.id()).await,
        ];
        expected.sort();
        assert_ne!(expected[0], expected[1]);
        let tasks = &harness_impl(harness.as_ref()).unwrap().tasks;
        let mut seen: Vec<String> = tasks.provider_session_ids.lock().iter().cloned().collect();
        seen.sort();
        assert_eq!(seen, expected);
        let mut cleaned =
            cleaned_up(async { harness.close(&BACKGROUND_CONTEXT).await.unwrap() }).await;
        cleaned.retain(|id| expected.contains(id));
        cleaned.sort();
        assert_eq!(cleaned, expected);
    }

    #[tokio::test]
    async fn the_close_sees_a_provider_session_only_a_compaction_used() {
        let Opened {
            harness,
            faux,
            reports,
            ..
        } = open_harness().await;
        faux.set_responses(vec![
            faux_assistant_message("the summary", Default::default()).into(),
        ]);
        // Run on the Harness's core: the clock reads, and so the timestamps, do not
        // depend on how the test's calls interleave with the core's work.
        let on_core = harness.clone();
        let session_id = harness
            .run_on_core(move || async move {
                let harness = on_core;
                let root = harness
                    .root(
                        &BACKGROUND_CONTEXT,
                        Some(RootOptions {
                            agent: Some(AgentChange {
                                compaction: Some(Some(crate::harness::types::CompactionSettings {
                                    keep_recent_tokens: Some(1.0),
                                    ..Default::default()
                                })),
                                ..faux_agent()
                            }),
                            init: None,
                        }),
                    )
                    .await
                    .unwrap();
                // History without a run: two written entries, so no generation uses the provider session.
                for (kind, message) in [
                    (
                        "pi.user",
                        json!({ "role": "user", "content": "hi", "timestamp": 1 }),
                    ),
                    (
                        "pi.assistant",
                        json!({
                            "role": "assistant", "content": [{ "type": "text", "text": "hello" }], "api": "faux",
                            "provider": "faux", "model": "faux-1",
                            "usage": { "input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2,
                                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 } },
                            "stopReason": "stop", "timestamp": 2
                        }),
                    ),
                ] {
                    let mut entry = EntryDraft::new(kind);
                    entry.model = Some(vec![pi_durable_rs_js::from_value(message).unwrap()]);
                    let submission = root
                        .submit(
                            SubmissionDraft {
                                request_id: None,
                                notify: None,
                                draft: SubmissionDraftKind::Write { entry },
                            },
                            &BACKGROUND_CONTEXT,
                        )
                        .await
                        .unwrap();
                    submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
                }
                let id = root.compact(None, &BACKGROUND_CONTEXT).await.unwrap();
                let settled = harness
                    .wait_for_task(id, &BACKGROUND_CONTEXT)
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::to_value(&settled.state).unwrap()["outcome"]["status"],
                    json!("completed"),
                    "{:?} {:?}",
                    settled.state,
                    reports
                        .lock()
                        .iter()
                        .map(|report| report.error.to_string())
                        .collect::<Vec<_>>()
                );
                let session_id = provider_session_id(harness.as_ref(), root.id()).await;
                let entries = entries_text(root.as_ref()).await;
                // Every stored task, finished ones included: one counter numbers tasks, entries and conversations, and the
                // compaction's entry took the newest.
                let newest: JsonValue = serde_json::from_str(entries.last().unwrap()).unwrap();
                let mut kinds = Vec::new();
                for task in 1..=newest["id"].as_u64().unwrap() {
                    if let Some(record) = harness
                        .get_task(TaskId(task), &BACKGROUND_CONTEXT)
                        .await
                        .unwrap()
                    {
                        kinds.push(record.kind);
                    }
                }
                assert_eq!(kinds, vec!["pi.compaction".to_owned()]);
                assert_eq!(
                    entries.last().unwrap(),
                    r#"{"kind":"pi.compaction","model":[{"role":"user","content":[{"type":"text","text":"The conversation history before this point was compacted into the following summary:\n\n<summary>\nthe summary\n</summary>"}],"timestamp":70}],"data":{"reason":"manual","durationMs":14},"id":12,"conversationId":1,"head":9,"byTaskId":11}"#
                );
                session_id
            })
            .await;
        let cleaned = cleaned_up(async { harness.close(&BACKGROUND_CONTEXT).await.unwrap() }).await;
        assert!(cleaned.contains(&session_id), "{cleaned:?}");
    }

    #[tokio::test]
    async fn the_clock_and_reports_of_an_ended_invocation_fail() {
        let Opened {
            harness, reports, ..
        } = open_harness().await;
        let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
        let id = create_steps(root.as_ref(), json!({ "phase": "keep", "tag": "ended" })).await;
        harness
            .wait_for_task(id, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let runtime = KEPT.lock().remove("ended").unwrap();
        // The invocation ends after the wait resumed.
        eventually(|| runtime.now().is_err()).await;
        let ended = format!("Task {id} invocation has ended");
        assert_eq!(runtime.now().unwrap_err().to_string(), ended);
        assert_eq!(
            runtime
                .report(plain_error("late"), None)
                .unwrap_err()
                .to_string(),
            ended
        );
        // Hooks get the runtime's clock.
        let hooks = crate::harness::scheduler::hook_api(&runtime);
        assert_eq!(hooks.now().unwrap_err().to_string(), ended);
        assert!(reports.lock().is_empty());
        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn a_read_only_harness_refuses_submits_and_waits_before_any_work() {
        let storage = Arc::new(MemoryStorage::new());
        let writer = open_harness_on(storage.clone(), Vec::new(), None).await;
        let root = writer
            .harness
            .root(&BACKGROUND_CONTEXT, None)
            .await
            .unwrap();
        let write = || SubmissionDraft {
            request_id: None,
            notify: None,
            draft: SubmissionDraftKind::Write {
                entry: entry("app.note", json!("written")),
            },
        };
        let submission = root.submit(write(), &BACKGROUND_CONTEXT).await.unwrap();
        submission.wait(&BACKGROUND_CONTEXT).await.unwrap();
        // A viewer of the same storage, with the writer still open: Memory storage does not survive a close.
        let viewer = open_harness_on(storage, Vec::new(), Some(true)).await;
        let refused = "Read-only Harness: running tasks refused";
        let conversation = viewer
            .harness
            .conversation(root.id(), &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        let submitted = conversation
            .submit(write(), &BACKGROUND_CONTEXT)
            .await
            .err()
            .unwrap();
        assert_eq!(submitted.to_string(), refused);
        let handle = viewer
            .harness
            .submission(submission.id(), &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .unwrap();
        // Settled, yet the wait is refused before it reads.
        assert_eq!(
            handle
                .wait(&BACKGROUND_CONTEXT)
                .await
                .unwrap_err()
                .to_string(),
            refused
        );
        viewer.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        writer.harness.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    /// Each operation does its first part at the call: a call made before a commit and
    /// awaited after it sees the state before the commit, or takes its place on the line before it.
    mod call_time {
        use pi_durable_rs_schema::builders::obj;
        use pretty_assertions::assert_eq;

        use super::*;
        use crate::harness::types::{Scheduling, TaskInspectionState};
        use crate::harness::usage::{UsageBucket, record_usage};
        use crate::ids::id_from_number;
        use crate::signals::{SignalDefinition, define_signal};
        use crate::types::{
            StorageWrite, SubmissionCreate, SubmissionSettlement, SubmissionType, TaskState,
        };
        use pi_durable_rs_chord::watch::{WatchCall, WatchEnd};
        use pi_durable_rs_js::AbortController;

        async fn opened() -> (Arc<dyn Harness>, Arc<dyn Conversation>) {
            let Opened { harness, .. } = open_harness().await;
            let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
            (harness, root)
        }

        fn commit_on<T: Send + 'static>(
            harness: &dyn Harness,
            change: impl for<'t> FnOnce(&'t dyn Tx) -> BoxFuture<'t, Result<T, AbortReason>>
            + Send
            + 'static,
        ) -> BoxFuture<'static, Result<T, AbortReason>> {
            harness_impl(harness)
                .unwrap()
                .commit(Box::new(change), &BACKGROUND_CONTEXT, None)
        }

        async fn append(harness: &dyn Harness, id: ConversationId, kind: &str) -> EntryRecord {
            let kind = kind.to_owned();
            commit_on(harness, move |tx| {
                async move { tx.append_entry(id, EntryDraft::new(kind)).await }.boxed()
            })
            .await
            .unwrap()
        }

        async fn kinds(conversation: &dyn Conversation) -> Vec<String> {
            let query = EntryQuery {
                order: Some(ScanOrder::Ascending),
                ..EntryQuery::new(conversation.id())
            };
            let page = conversation
                .entries(query, 100, None, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            page.items.into_iter().map(|entry| entry.kind).collect()
        }

        /// A queued write submission of conversation `id`, created raw.
        async fn queued_submission(harness: &dyn Harness, id: ConversationId) -> SubmissionId {
            commit_on(harness, move |tx| {
                async move {
                    let record = tx
                        .create_submission(SubmissionCreate {
                            trace: None,
                            conversation_id: id,
                            request_id: None,
                            notify: None,
                            type_: SubmissionType::Write,
                            status: SubmissionStatus::Queued,
                            entry: None,
                            answer: None,
                            reason: None,
                            detail: None,
                        })
                        .await?;
                    Ok(record.id)
                }
                .boxed()
            })
            .await
            .unwrap()
        }

        async fn settle_submission(harness: &dyn Harness, id: SubmissionId) {
            commit_on(harness, move |tx| {
                async move {
                    tx.settle_submission(
                        id,
                        SubmissionSettlement::Unanswered {
                            reason: "aborted".to_owned(),
                            detail: None,
                        },
                    );
                    Ok(())
                }
                .boxed()
            })
            .await
            .unwrap();
        }

        fn ownerless() -> ConversationCreateOptions {
            ConversationCreateOptions {
                ownership: ConversationOwnership::Ownerless,
                agent: None,
                init: None,
            }
        }

        /// The ID a third equal creation gets after `first` and `second`: one sequence numbers every record, and
        /// equal creations take equal steps of it.
        fn third<I: crate::types::Id>(first: I, second: I) -> I {
            id_from_number(second.get() + (second.get() - first.get()))
        }

        /// The ID of the next `app.steps` task of `conversation`, after two probes.
        async fn next_task(conversation: &dyn Conversation) -> TaskId {
            let first = create_steps(conversation, json!({ "phase": "stuck" })).await;
            let second = create_steps(conversation, json!({ "phase": "stuck" })).await;
            third(first, second)
        }

        /// The ID of the next ownerless conversation, after two probes.
        async fn next_conversation(harness: &dyn Harness) -> ConversationId {
            let first = harness.create_conversation(ownerless(), &BACKGROUND_CONTEXT);
            let first = first.await.unwrap().id();
            let second = harness.create_conversation(ownerless(), &BACKGROUND_CONTEXT);
            third(first, second.await.unwrap().id())
        }

        /// The ID of the next queued submission of `conversation`, after two probes.
        async fn next_submission(
            harness: &dyn Harness,
            conversation: ConversationId,
        ) -> SubmissionId {
            let first = queued_submission(harness, conversation).await;
            let second = queued_submission(harness, conversation).await;
            third(first, second)
        }

        /// An observer that keeps nothing.
        struct Ignore;

        impl<T> Observer<T> for Ignore {
            fn advance(
                &self,
                _call: WatchCall<T>,
                _context: &Context,
            ) -> crate::types::ObserverAdvance {
                Ok(None)
            }

            fn end(&self, _end: WatchEnd) -> Result<(), pi_durable_rs_js::AbortReason> {
                Ok(())
            }
        }

        /// A table write takes effect at its call, and `admit()` checks for one at its call: an admission after an
        /// append the callback has not awaited yet fails with `ReadAfterWrite`.
        #[tokio::test]
        async fn conversation_admit_checks_for_a_table_write_at_the_call() {
            let (harness, root) = opened().await;
            let id = root.id();
            let failure = commit_on(harness.as_ref(), move |tx| {
                let root = root.clone();
                async move {
                    let appended = tx.append_entry(id, EntryDraft::new("note"));
                    let admitted = root.admit(
                        tx,
                        SubmissionDraft {
                            request_id: None,
                            notify: None,
                            draft: SubmissionDraftKind::Write {
                                entry: EntryDraft::new("other"),
                            },
                        },
                    );
                    let failure = admitted.await.unwrap_err();
                    appended.await?;
                    Ok(failure)
                }
                .boxed()
            })
            .await
            .unwrap();
            let read_after_write = failure
                .downcast_ref::<crate::errors::ReadAfterWrite>()
                .unwrap_or_else(|| panic!("{failure:?}"));
            assert_eq!(
                format!("{}: {read_after_write}", read_after_write.name()),
                "ReadAfterWrite: submit(tx, draft) cannot read tables after the first table write"
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// `admit()` asks for progress first: the scheduler's `wakeDue()` reads the clock once per sleeping task, and
        /// only then does the admission read it, for the input's timestamp. With this setup, for 0, 1 and 2 sleeping
        /// tasks: `resume()` reads the clock 0, 1 and 2 times, the call to `admit()`
        /// reads it 2, 3 and 4 times, and the input's timestamp is the 1st, 2nd and 3rd of those reads, after the
        /// reads of `wakeDue()`.
        #[tokio::test]
        async fn admit_reads_the_clock_after_resume_woke_each_sleeping_task() {
            for sleepers in 0..3u32 {
                let count = Arc::new(parking_lot::Mutex::new(0.0));
                let clock = count.clone();
                let Opened { harness, faux, .. } = open_harness_clocked(
                    Arc::new(MemoryStorage::new()),
                    Vec::new(),
                    None,
                    None,
                    Arc::new(move || {
                        let mut now = clock.lock();
                        *now += 1.0;
                        Ok(*now)
                    }),
                )
                .await;
                faux.set_responses(vec![
                    faux_assistant_message("ok", Default::default()).into(),
                ]);
                // Run on the Harness's core: the core runs nothing between
                // `resume()` and the read of the clock after it, so the reads counted are resume's own.
                let on_core = harness.clone();
                on_core
                    .run_on_core(move || async move {
                        let root = harness
                            .root(
                                &BACKGROUND_CONTEXT,
                                Some(RootOptions {
                                    agent: Some(faux_agent()),
                                    init: None,
                                }),
                            )
                            .await
                            .unwrap();
                        harness.resume().unwrap();
                        let mut naps = Vec::new();
                        for _ in 0..sleepers {
                            naps.push(create_steps(root.as_ref(), json!({ "phase": "nap" })).await);
                        }
                        for id in naps {
                            eventually_async(|| {
                                let harness = harness.clone();
                                async move {
                                    harness
                                        .get_task(id, &BACKGROUND_CONTEXT)
                                        .await
                                        .unwrap()
                                        .is_some_and(|task| {
                                            task.state.status()
                                                == crate::types::TaskStatus::Sleeping
                                        })
                                }
                            })
                            .await;
                        }
                        crate::session::core_thread::flush().await;
                        let before = *count.lock();
                        harness.resume().unwrap();
                        let resume_reads = *count.lock() - before;
                        crate::session::core_thread::flush().await;
                        let reads = count.clone();
                        let admitting = root.clone();
                        let (start, admitted, id) = commit_on(harness.as_ref(), move |tx| {
                            async move {
                                let start = *reads.lock();
                                let admission = admitting.admit(tx, input("go"));
                                let admitted = *reads.lock();
                                Ok((start, admitted, admission.await?))
                            }
                            .boxed()
                        })
                        .await
                        .unwrap();
                        let entry = commit_on(harness.as_ref(), move |tx| {
                            async move {
                                let submission = tx.submission(id).await?.unwrap();
                                Ok(tx.entry(submission.entry.unwrap()).await?.unwrap())
                            }
                            .boxed()
                        })
                        .await
                        .unwrap();
                        let timestamp =
                            serde_json::to_value(&entry).unwrap()["model"][0]["timestamp"]
                                .as_f64()
                                .unwrap();
                        let sleepers = f64::from(sleepers);
                        assert_eq!(
                            (resume_reads, timestamp - start),
                            (sleepers, sleepers + 1.0),
                            "{sleepers} sleeping"
                        );
                        // Two reads during the call: the admission's own, and its `InboxDoc` load touching
                        // the cache before the load's first `await`. What comes after that `await` runs after the call.
                        assert_eq!(admitted - start, sleepers + 2.0, "{sleepers} sleeping");
                        harness.close(&BACKGROUND_CONTEXT).await.unwrap();
                    })
                    .await;
            }
        }

        /// `runtime.abortOwned()` runs to its end unawaited: after its read of the child it aborts it, so a phase that
        /// drops the call and waits for the child sees it aborted.
        #[tokio::test]
        async fn an_unawaited_abort_owned_runs_on_after_its_read() {
            let mut phases: IndexMap<
                String,
                crate::types::PhaseHandler<JsonValue, JsonValue, JsonValue, ()>,
            > = IndexMap::new();
            phases.insert(
                "parent".to_owned(),
                Arc::new(
                    |_task,
                     runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                     context| {
                        async move {
                            let owner = runtime.task_id();
                            runtime
                                .commit(
                                    Box::new(move |tx, _current| {
                                        async move {
                                            tx.create_task(
                                                &*STEPS,
                                                json!({ "phase": "nap" }),
                                                TaskOptions::new(TaskOwnership::Task {
                                                    task_id: owner,
                                                }),
                                            )
                                            .await?;
                                            Ok(None)
                                        }
                                        .boxed()
                                    }),
                                    &context,
                                    None,
                                )
                                .await?;
                            let child = runtime.owned_tasks(&context).await?[0].id;
                            while runtime.get_task(child, &context).await?.is_none_or(|task| {
                                task.state.status() != crate::types::TaskStatus::Sleeping
                            }) {
                                tokio::time::sleep(Duration::from_millis(5)).await;
                            }
                            // Dropped after its first poll, at the read on the line.
                            drop(runtime.abort_owned(child, &context));
                            let settled = runtime.wait_for_task(child, &context).await?;
                            let result =
                                serde_json::to_value(&settled.state).map_err(AbortReason::error)?;
                            runtime
                                .commit(
                                    Box::new(move |_tx, _current| {
                                        async move {
                                            Ok(Some(NextTaskState::Terminal {
                                                outcome: TaskOutcome::Completed { result },
                                            }))
                                        }
                                        .boxed()
                                    }),
                                    &context,
                                    None,
                                )
                                .await
                        }
                        .boxed()
                    },
                ),
            );
            let parent: JsonTask = define_task(TaskDefinition {
                name: "app.parent".to_owned(),
                version: 1,
                initial: Arc::new(|_input: &JsonValue| Ok(json!({ "phase": "parent" }))),
                phases,
                abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
                migrate: None,
                hooks: None,
            })
            .unwrap();
            let Opened {
                harness,
                registry,
                reports,
                ..
            } = open_harness().await;
            let mut extension = Extension::new("parent");
            extension.tasks = Some(vec![AnyTask::new(parent.clone())]);
            registry.install(Arc::new(extension)).unwrap();
            let root = harness
                .root(
                    &BACKGROUND_CONTEXT,
                    Some(RootOptions {
                        agent: Some(faux_agent()),
                        init: None,
                    }),
                )
                .await
                .unwrap();
            let id = root
                .commit(
                    Box::new(move |tx| {
                        async move {
                            let id = tx
                                .create_task(
                                    &parent,
                                    JsonValue::Null,
                                    TaskOptions::new(TaskOwnership::Conversation),
                                )
                                .await?;
                            Ok(Box::new(id) as CommitValue)
                        }
                        .boxed()
                    }),
                    &BACKGROUND_CONTEXT,
                    None,
                )
                .await
                .unwrap();
            let id = downcast_commit::<TaskId>(id).unwrap();
            let settled = tokio::time::timeout(
                Duration::from_secs(5),
                harness.wait_for_task(id, &BACKGROUND_CONTEXT),
            )
            .await
            .expect("the child is aborted")
            .unwrap();
            assert_eq!(
                serde_json::to_value(&settled.state).unwrap()["outcome"]["result"],
                json!({ "status": "terminal", "outcome": { "status": "aborted" } }),
                "{:?}",
                reports
                    .lock()
                    .iter()
                    .map(|report| report.error.to_string())
                    .collect::<Vec<_>>()
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        /// `runtime.agent()` resolves at the call: the registry snapshot and the `pi.agent` read are taken
        /// before it returns, so a phase that calls it and then commits a change to the agent gets the agent from
        /// before the change, and keeps it for the phase.
        #[tokio::test]
        async fn a_phase_agent_resolves_at_the_call() {
            let mut phases: IndexMap<
                String,
                crate::types::PhaseHandler<JsonValue, JsonValue, JsonValue, ()>,
            > = IndexMap::new();
            phases.insert(
                "probe".to_owned(),
                Arc::new(
                    |_task,
                     runtime: Arc<dyn TaskRuntime<JsonValue, JsonValue, JsonValue, ()>>,
                     context| {
                        async move {
                            let pending = runtime.agent(&context);
                            let conversation_id = runtime.conversation_id();
                            runtime
                                .commit(
                                    Box::new(move |tx, _current| {
                                        async move {
                                            configure(
                                                tx,
                                                conversation_id,
                                                &AgentChange {
                                                    instructions: Some(Some("newer".to_owned())),
                                                    ..AgentChange::default()
                                                },
                                            )
                                            .await?;
                                            Ok(None)
                                        }
                                        .boxed()
                                    }),
                                    &context,
                                    None,
                                )
                                .await?;
                            let agent = pending.await?;
                            let later = runtime.agent(&context).await?;
                            let result = json!([agent.instructions, later.instructions]);
                            runtime
                                .commit(
                                    Box::new(move |_tx, _current| {
                                        async move {
                                            Ok(Some(NextTaskState::Terminal {
                                                outcome: TaskOutcome::Completed { result },
                                            }))
                                        }
                                        .boxed()
                                    }),
                                    &context,
                                    None,
                                )
                                .await
                        }
                        .boxed()
                    },
                ),
            );
            let probe: JsonTask = define_task(TaskDefinition {
                name: "app.probe".to_owned(),
                version: 1,
                initial: Arc::new(|_input: &JsonValue| Ok(json!({ "phase": "probe" }))),
                phases,
                abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
                migrate: None,
                hooks: None,
            })
            .unwrap();
            let Opened {
                harness, registry, ..
            } = open_harness().await;
            let mut extension = Extension::new("probe");
            extension.tasks = Some(vec![AnyTask::new(probe.clone())]);
            registry.install(Arc::new(extension)).unwrap();
            let root = harness
                .root(
                    &BACKGROUND_CONTEXT,
                    Some(RootOptions {
                        agent: Some(faux_agent()),
                        init: None,
                    }),
                )
                .await
                .unwrap();
            let id = root
                .commit(
                    Box::new(move |tx| {
                        async move {
                            let id = tx
                                .create_task(
                                    &probe,
                                    JsonValue::Null,
                                    TaskOptions::new(TaskOwnership::Conversation),
                                )
                                .await?;
                            Ok(Box::new(id) as CommitValue)
                        }
                        .boxed()
                    }),
                    &BACKGROUND_CONTEXT,
                    None,
                )
                .await
                .unwrap();
            let id = downcast_commit::<TaskId>(id).unwrap();
            let settled = harness
                .wait_for_task(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(&settled.state).unwrap()["outcome"]["result"],
                json!([null, null])
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_entries_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = root.entries(EntryQuery::new(root.id()), 10, None, &BACKGROUND_CONTEXT);
            append(harness.as_ref(), root.id(), "late").await;
            let early = early.await.unwrap();
            assert!(early.items.iter().all(|entry| entry.kind != "late"));
            assert_eq!(kinds(root.as_ref()).await.last().unwrap(), "late");
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_context_reads_at_the_call() {
            let (harness, root) = opened().await;
            let before = root.context(&BACKGROUND_CONTEXT, None).await.unwrap();
            let early = root.context(&BACKGROUND_CONTEXT, None);
            append(harness.as_ref(), root.id(), "late").await;
            let early = early.await.unwrap();
            assert_eq!(early.entries.len(), before.entries.len());
            let after = root.context(&BACKGROUND_CONTEXT, None).await.unwrap();
            assert_eq!(after.entries.last().unwrap().kind, "late");
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_agent_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = root.agent(&BACKGROUND_CONTEXT);
            root.configure(faux_agent(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert_eq!(early.await.unwrap().model, None);
            assert!(
                root.agent(&BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
                    .model
                    .is_some()
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_configure_commits_in_call_order() {
            let (harness, root) = opened().await;
            let early = root.configure(faux_agent(), &BACKGROUND_CONTEXT);
            let clear = AgentChange {
                model: Some(None),
                ..AgentChange::default()
            };
            root.configure(clear, &BACKGROUND_CONTEXT).await.unwrap();
            early.await.unwrap();
            assert_eq!(root.agent(&BACKGROUND_CONTEXT).await.unwrap().model, None);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_submit_admits_in_call_order() {
            let (harness, root) = opened().await;
            let mut entry = EntryDraft::new("early");
            entry.key_order = KeyOrder::new(vec!["kind"]);
            let early = root.submit(
                SubmissionDraft {
                    request_id: None,
                    notify: None,
                    draft: SubmissionDraftKind::Write { entry },
                },
                &BACKGROUND_CONTEXT,
            );
            append(harness.as_ref(), root.id(), "late").await;
            early.await.unwrap();
            let kinds = kinds(root.as_ref()).await;
            assert_eq!(kinds[kinds.len() - 2..], ["early", "late"]);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_reset_admits_in_call_order() {
            let (harness, root) = opened().await;
            let early = root.reset(None, &BACKGROUND_CONTEXT);
            append(harness.as_ref(), root.id(), "late").await;
            early.await.unwrap();
            let kinds = kinds(root.as_ref()).await;
            assert_eq!(
                kinds[kinds.len() - 2..],
                [RESET_ENTRY.kind.clone(), "late".to_owned()]
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_compact_creates_its_task_in_call_order() {
            let (harness, root) = opened().await;
            let early = root.compact(None, &BACKGROUND_CONTEXT);
            let later = create_steps(root.as_ref(), json!({ "n": 1 })).await;
            assert!(early.await.unwrap() < later);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_fork_creates_in_call_order() {
            let (harness, root) = opened().await;
            let at = append(harness.as_ref(), root.id(), "at").await;
            let early = root.fork(at.id, ownerless(), &BACKGROUND_CONTEXT);
            let later = harness
                .create_conversation(ownerless(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert!(early.await.unwrap().id() < later.id());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_abort_marks_only_tasks_committed_before_the_call() {
            let (harness, root) = opened().await;
            let early = root.abort(&BACKGROUND_CONTEXT, None);
            let later = create_steps(root.as_ref(), json!({ "n": 1 })).await;
            early.await.unwrap();
            let record = harness
                .get_task(later, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            assert!(!record.abort_requested);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_wait_for_idle_checks_at_the_call() {
            let (harness, root) = opened().await;
            let early = root.wait_for_idle(&BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            // Idle at the call: settled, though a task is live now.
            assert!(matches!(early.now_or_never(), Some(Ok(()))));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn conversation_watch_reads_its_window_at_the_call() {
            let (harness, root) = opened().await;
            let early = root.watch(&BACKGROUND_CONTEXT, None);
            append(harness.as_ref(), root.id(), "late").await;
            let watch = early.await.unwrap();
            assert!(
                watch
                    .value()
                    .entries
                    .iter()
                    .all(|entry| entry.kind != "late")
            );
            watch.stop().await;
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_root_creates_at_the_call() {
            let Opened { harness, .. } = open_harness().await;
            let early = harness.root(&BACKGROUND_CONTEXT, None);
            let found = harness
                .conversation(ROOT_CONVERSATION_ID, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert!(found.is_some());
            early.await.unwrap();
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_create_conversation_creates_in_call_order() {
            let (harness, _root) = opened().await;
            let early = harness.create_conversation(ownerless(), &BACKGROUND_CONTEXT);
            let later = harness
                .create_conversation(ownerless(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert!(early.await.unwrap().id() < later.id());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_conversation_reads_at_the_call() {
            let (harness, _root) = opened().await;
            let id = next_conversation(harness.as_ref()).await;
            let early = harness.conversation(id, &BACKGROUND_CONTEXT);
            let created = harness
                .create_conversation(ownerless(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert_eq!(created.id(), id);
            assert!(early.await.unwrap().is_none());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_get_task_reads_at_the_call() {
            let (harness, root) = opened().await;
            let id = next_task(root.as_ref()).await;
            let early = harness.get_task(id, &BACKGROUND_CONTEXT);
            assert_eq!(
                create_steps(root.as_ref(), json!({ "phase": "stuck" })).await,
                id
            );
            assert!(early.await.unwrap().is_none());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_inspect_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness.inspect(&BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            assert!(early.await.unwrap().tasks.is_empty());
            assert_eq!(
                harness
                    .inspect(&BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
                    .tasks
                    .len(),
                1
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_inspect_reads_the_registry_when_its_job_runs() {
            let Opened {
                harness, registry, ..
            } = open_harness().await;
            let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
            let mut definition = (*STEPS.definition).clone();
            definition.name = "test.late".to_owned();
            let late: JsonTask = define_task(definition).unwrap();
            {
                let late = late.clone();
                root.commit(
                    Box::new(move |tx| {
                        async move {
                            let id = tx
                                .create_task(
                                    &late,
                                    JsonValue::Null,
                                    TaskOptions::new(TaskOwnership::Conversation),
                                )
                                .await?;
                            Ok(Box::new(id) as CommitValue)
                        }
                        .boxed()
                    }),
                    &BACKGROUND_CONTEXT,
                    None,
                )
                .await
                .unwrap();
            }
            // Hold the line, ask for an inspection, then install the definition before the inspection's turn.
            let (release, held) = futures::channel::oneshot::channel::<()>();
            let holding = commit_on(harness.as_ref(), move |_tx| {
                async move {
                    let _ = held.await;
                    Ok(())
                }
                .boxed()
            });
            let early = harness.inspect(&BACKGROUND_CONTEXT);
            let mut extension = Extension::new("late");
            extension.tasks = Some(vec![AnyTask::new(late)]);
            registry.install(Arc::new(extension)).unwrap();
            release.send(()).unwrap();
            holding.await.unwrap();
            let tasks = early.await.unwrap().tasks;
            assert_eq!(tasks.len(), 1);
            assert!(
                matches!(tasks[0].state, TaskInspectionState::Pending { .. }),
                "{:?}",
                tasks[0].state
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_wait_for_task_checks_on_the_line_at_the_call() {
            let (harness, root) = opened().await;
            let id = next_task(root.as_ref()).await;
            let early = harness.wait_for_task(id, &BACKGROUND_CONTEXT);
            assert_eq!(
                create_steps(root.as_ref(), json!({ "phase": "stuck" })).await,
                id
            );
            let error = early.await.expect_err("no task at the call");
            assert_eq!(error.to_string(), format!("Task {id} does not exist"));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_abort_task_commits_at_the_call() {
            let (harness, root) = opened().await;
            let id = next_task(root.as_ref()).await;
            let early = harness.abort_task(id, &BACKGROUND_CONTEXT);
            assert_eq!(
                create_steps(root.as_ref(), json!({ "phase": "stuck" })).await,
                id
            );
            let error = early.await.expect_err("no task at the call");
            assert_eq!(error.to_string(), format!("Task {id} does not exist"));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_signal_commits_at_the_call() {
            let (harness, root) = opened().await;
            let token = define_signal(SignalDefinition {
                name: "test.call-time".to_owned(),
                version: 1,
                schema: obj([("approved", pi_durable_rs_schema::builders::bool().into())]).typed(),
                migrate: None,
            })
            .unwrap();
            let id = next_task(root.as_ref()).await;
            let early = harness.signal(
                id,
                &token,
                "key",
                json!({ "approved": true }),
                &BACKGROUND_CONTEXT,
            );
            assert_eq!(
                create_steps(root.as_ref(), json!({ "phase": "stuck" })).await,
                id
            );
            assert_eq!(early.await.unwrap(), SignalResult::NotFound);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_wait_for_idle_checks_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness.wait_for_idle(&BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            assert!(matches!(early.now_or_never(), Some(Ok(()))));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_usage_scans_conversations_at_the_call() {
            let (harness, _root) = opened().await;
            let early = harness.usage(&BACKGROUND_CONTEXT);
            let created = harness
                .create_conversation(ownerless(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let id = created.id();
            commit_on(harness.as_ref(), move |tx| {
                async move {
                    record_usage(tx, id, UsageBucket::Tools, "late", &Default::default()).await
                }
                .boxed()
            })
            .await
            .unwrap();
            // The conversation came after the scan, so its usage is not in the total.
            assert!(!early.await.unwrap().tools.contains_key("late"));
            assert!(
                harness
                    .usage(&BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
                    .tools
                    .contains_key("late")
            );
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_watch_task_graph_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness.watch_task_graph(&BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            let watch = early.await.unwrap();
            assert!(watch.value().tasks.is_empty());
            watch.stop().await;
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_observe_task_graph_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness.observe_task_graph(Arc::new(Ignore), &BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            let observation = early.await.unwrap();
            assert!(observation.value.tasks.is_empty());
            (observation.detach)();
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_observe_conversation_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness.observe_conversation(
                root.id(),
                Arc::new(Ignore),
                &BACKGROUND_CONTEXT,
                None,
            );
            append(harness.as_ref(), root.id(), "late").await;
            let observation = early.await.unwrap();
            assert!(
                observation
                    .value
                    .entries
                    .iter()
                    .all(|entry| entry.kind != "late")
            );
            (observation.detach)();
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_submission_reads_at_the_call() {
            let (harness, root) = opened().await;
            let id = next_submission(harness.as_ref(), root.id()).await;
            let early = harness.submission(id, &BACKGROUND_CONTEXT);
            assert_eq!(queued_submission(harness.as_ref(), root.id()).await, id);
            assert!(early.await.unwrap().is_none());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_abort_submission_commits_at_the_call() {
            let (harness, root) = opened().await;
            let id = next_submission(harness.as_ref(), root.id()).await;
            let early = harness.abort_submission(id, &BACKGROUND_CONTEXT, None);
            assert_eq!(queued_submission(harness.as_ref(), root.id()).await, id);
            assert_eq!(early.await.unwrap(), AbortSubmissionResult::NotFound);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn submission_status_reads_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = harness
                .submission(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            let early = submission.status(&BACKGROUND_CONTEXT);
            settle_submission(harness.as_ref(), id).await;
            assert_eq!(early.await.unwrap().status, SubmissionStatus::Queued);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn submission_abort_commits_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = harness
                .submission(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            let early = submission.abort(&BACKGROUND_CONTEXT);
            settle_submission(harness.as_ref(), id).await;
            assert_eq!(early.await.unwrap(), SubmissionAbortResult::Aborted);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn submission_wait_resumes_and_registers_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = harness
                .submission(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            let early = submission.wait(&BACKGROUND_CONTEXT);
            assert_eq!(
                harness
                    .inspect(&BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
                    .scheduling,
                Scheduling::Running
            );
            settle_submission(harness.as_ref(), id).await;
            // The wait's read was on the line before the close: a read placed at the first poll fails on the closed
            // Session.
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
            assert_eq!(early.await.unwrap().status, SubmissionStatus::Unanswered);
        }

        /// An invocation that never ends.
        struct Unended(AbortController);

        impl InvocationBinding for Unended {
            fn signal(&self) -> AbortSignal {
                self.0.signal().clone()
            }

            fn check(&self) -> Result<(), AbortReason> {
                Ok(())
            }
        }

        fn unended() -> Arc<dyn InvocationBinding> {
            Arc::new(Unended(AbortController::new()))
        }

        /// The invocation-bound handle of conversation `id`, as a task's `conversation()` returns it. Such a handle
        /// exists only while an invocation runs, so scheduling runs too.
        fn bound(harness: &dyn Harness, id: ConversationId) -> Arc<dyn ConversationHandle> {
            harness.resume().unwrap();
            let inner = harness_impl(harness).unwrap();
            bound_conversation(
                id,
                unended(),
                inner.submissions.clone(),
                inner.tasks.clone(),
            )
        }

        /// The invocation-bound handle of submission `id`, as a bound conversation's `submit()` returns it.
        async fn bound_submission(harness: &dyn Harness, id: SubmissionId) -> Arc<dyn Submission> {
            let submission = harness
                .submission(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            Arc::new(BoundSubmission {
                submission,
                binding: unended(),
                core: harness_impl(harness).unwrap().session().core().clone(),
            })
        }

        #[tokio::test]
        async fn bound_conversation_submit_admits_in_call_order() {
            let (harness, root) = opened().await;
            let handle = bound(harness.as_ref(), root.id());
            let mut entry = EntryDraft::new("early");
            entry.key_order = KeyOrder::new(vec!["kind"]);
            let early = handle.submit(
                SubmissionDraft {
                    request_id: None,
                    notify: None,
                    draft: SubmissionDraftKind::Write { entry },
                },
                &BACKGROUND_CONTEXT,
            );
            append(harness.as_ref(), root.id(), "late").await;
            early.await.unwrap();
            let kinds = kinds(root.as_ref()).await;
            assert_eq!(kinds[kinds.len() - 2..], ["early", "late"]);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn bound_conversation_abort_marks_only_tasks_committed_before_the_call() {
            let (harness, root) = opened().await;
            let handle = bound(harness.as_ref(), root.id());
            let early = handle.abort(&BACKGROUND_CONTEXT, None);
            let later = create_steps(root.as_ref(), json!({ "n": 1 })).await;
            early.await.unwrap();
            let record = harness
                .get_task(later, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            assert!(!record.abort_requested);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn bound_conversation_wait_for_idle_checks_at_the_call() {
            let (harness, root) = opened().await;
            let handle = bound(harness.as_ref(), root.id());
            let early = handle.wait_for_idle(&BACKGROUND_CONTEXT);
            create_steps(root.as_ref(), json!({ "n": 1 })).await;
            assert!(matches!(early.now_or_never(), Some(Ok(()))));
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn bound_submission_status_reads_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = bound_submission(harness.as_ref(), id).await;
            let early = submission.status(&BACKGROUND_CONTEXT);
            settle_submission(harness.as_ref(), id).await;
            assert_eq!(early.await.unwrap().status, SubmissionStatus::Queued);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn bound_submission_abort_commits_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = bound_submission(harness.as_ref(), id).await;
            let early = submission.abort(&BACKGROUND_CONTEXT);
            settle_submission(harness.as_ref(), id).await;
            assert_eq!(early.await.unwrap(), SubmissionAbortResult::Aborted);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn bound_submission_wait_registers_at_the_call() {
            let (harness, root) = opened().await;
            let id = queued_submission(harness.as_ref(), root.id()).await;
            let submission = bound_submission(harness.as_ref(), id).await;
            let early = submission.wait(&BACKGROUND_CONTEXT);
            settle_submission(harness.as_ref(), id).await;
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
            assert_eq!(early.await.unwrap().status, SubmissionStatus::Unanswered);
        }

        #[tokio::test]
        async fn harness_open_commits_at_the_call() {
            let storage = Arc::new(MemoryStorage::new());
            // A task a dead process left `running`; the first Harness stays open and idle.
            let Opened { harness: first, .. } =
                open_harness_on(storage.clone(), Vec::new(), None).await;
            let root = first.root(&BACKGROUND_CONTEXT, None).await.unwrap();
            let id = create_steps(root.as_ref(), json!({ "phase": "stuck" })).await;
            first.wait_for_task(id, &BACKGROUND_CONTEXT).await.unwrap();
            let mut record = storage
                .task(id, &BACKGROUND_CONTEXT)
                .await
                .unwrap()
                .unwrap();
            record.state = TaskState::Running {
                checkpoint: json!({ "phase": "stuck" }),
                wake: None,
            };
            crate::testing::commit_writes::commit_writes(
                &*storage,
                vec![StorageWrite::Task {
                    value: Box::new(record),
                }],
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
            let (options, parts) =
                harness_options(Vec::new(), None, None, Arc::new(|| Ok(1.0)), None);
            let early = <dyn Harness>::open(storage.clone(), options, &BACKGROUND_CONTEXT);
            // Not polled: the open's commit, which makes the task pending again, lands anyway.
            let mut reconciled = None;
            for _ in 0..1000 {
                let record = storage
                    .task(id, &BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
                    .unwrap();
                if matches!(record.state, TaskState::Pending { .. }) {
                    reconciled = Some(record);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(reconciled.expect("reconciled").restarts, Some(1));
            let Opened { harness, .. } = parts.opened(early.await.unwrap());
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_resolve_agent_reads_at_the_call() {
            let (harness, root) = opened().await;
            let early = harness_impl(harness.as_ref()).unwrap().resolve_agent(
                root.id(),
                None,
                &BACKGROUND_CONTEXT,
            );
            root.configure(faux_agent(), &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            assert_eq!(early.await.unwrap().model, None);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }

        #[tokio::test]
        async fn harness_build_env_reads_at_the_call() {
            let built: Arc<parking_lot::Mutex<Vec<Option<String>>>> = Arc::default();
            let kept = built.clone();
            let (options, parts) = harness_options(
                Vec::new(),
                None,
                None,
                Arc::new(|| Ok(1.0)),
                Some(Arc::new(move |target, _context| {
                    kept.lock().push(target.cwd);
                    futures::future::ready(Ok(None)).boxed()
                })),
            );
            let Opened { harness, .. } = parts.opened(
                <dyn Harness>::open(Arc::new(MemoryStorage::new()), options, &BACKGROUND_CONTEXT)
                    .await
                    .unwrap(),
            );
            let root = harness.root(&BACKGROUND_CONTEXT, None).await.unwrap();
            let early = harness_impl(harness.as_ref())
                .unwrap()
                .build_env(root.id(), &BACKGROUND_CONTEXT);
            let late = AgentChange {
                cwd: Some(Some("/late".to_owned())),
                ..AgentChange::default()
            };
            root.configure(late, &BACKGROUND_CONTEXT).await.unwrap();
            assert!(early.await.unwrap().is_none());
            assert_eq!(*built.lock(), [None]);
            harness.close(&BACKGROUND_CONTEXT).await.unwrap();
        }
    }
}
