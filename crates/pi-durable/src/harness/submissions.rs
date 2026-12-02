//! Port of packages/durable/src/harness/submissions.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `Admission` and its `status` are public types, as `admit_submission()` returns them.
//! - `Submissions::abort` returns `AbortSubmissionResult`, whose `not_found` is upstream's `"not_found"`.
//! - Errors of an admission reach the `pi.durable.submit` span through a wrapper that records no error details: the
//!   callback sets the span's status itself, as upstream's does.
//! - `copyJson(..., { omitUndefinedProperties: true })` of a queued item's value is its serialization: typed drafts
//!   hold no `undefined`.
//! - A JavaScript async method runs up to its first `await` at its call. `submit`, `get`, `status`, `wait` and `abort`
//!   are plain functions that do that part at the call (`resume()`, the read or commit on the Session line) and
//!   return the rest as a future. Rust's span starter runs its callback only when polled, so `traced` polls the
//!   span's future once at the call ([`start_on_core`]), which opens the span and puts the admission's commit on the
//!   line, as upstream's synchronous `startSpan` does, and runs it on by itself from there.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use chord::context::{Context, with_telemetry};
use chord::delta::Json;
use chord::json::TypeError;
use chord::watch::PlainError;
use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_js::AbortReason;
use pi_telemetry::{
    AsSpanError, AttributeValue, NOOP_TELEMETRY_CONTEXT, SpanError, SpanLink, SpanStatus,
    TelemetryContext, TelemetrySpan, create_typed_span_starter,
};
use serde::{Deserialize, Serialize};

use crate::errors::{ConversationBusy, ConversationIdle, ReadAfterWrite};
use crate::harness::generation::{StartRun, start_run};
use crate::harness::inbox::{
    BoundaryAt, INBOX_DOC, InboxInputMode, InboxItem, InboxOnAbort, InboxWriteMode, QueueModes,
    append_input, apply_boundary, has_queued_reset, is_display_only, is_stale, pick_input_entry,
    prepare_boundary, remove_inbox_item,
};
use crate::harness::live::LIVE_DOC;
use crate::harness::telemetry::DURABLE_TELEMETRY_SCHEMA;
use crate::harness::types::{
    AbortSubmissionResult, InputEntry, OnAbort, SettledSubmissionRecord, Submission,
    SubmissionAbortResult, SubmissionDraft, SubmissionDraftKind, WhenBusy, WhenIdle,
};
use crate::harness::util::{Waiters, closed_error};
use crate::session::core_thread::start_on_core;
use crate::session::session::{ObservedCommit, SessionImpl};
use crate::signals::is_settled;
use crate::types::{
    CommitChange, ConversationId, DocArgs, EntryId, Id, SubmissionCreate, SubmissionId,
    SubmissionRecord, SubmissionSettlement, SubmissionStatus, SubmissionType, TableCommitChange,
    TaskId, Tx,
};

/// `Admission.status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum AdmissionStatus {
    Queued,
    Placed,
    Done,
}

impl AdmissionStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Placed => "placed",
            Self::Done => "done",
        }
    }
}

/// What `admitSubmission()` admitted: the submission and where it went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admission {
    pub id: SubmissionId,
    pub status: AdmissionStatus,
}

/// An admission's error as the span starter sees it. The span's status is set by the callback, so it records nothing.
struct SpanFailure(AbortReason);

impl AsSpanError for SpanFailure {
    fn as_span_error(&self) -> Option<SpanError> {
        None
    }
}

/// Admission, waits, and withdrawal of the durable submissions of one Harness.
pub struct Submissions {
    telemetry: Arc<dyn TelemetryContext>,
    session: Arc<SessionImpl>,
    now: Arc<dyn Fn() -> f64 + Send + Sync>,
    /// Read at each admission, on the Session line.
    queue_modes: Arc<dyn Fn() -> QueueModes + Send + Sync>,
    /// Enable task scheduling; submitting or waiting asks for progress. A read-only Harness refuses it.
    resume: Arc<dyn Fn() -> Result<(), AbortReason> + Send + Sync>,
    waiters: Arc<Waiters<SubmissionId, SettledSubmissionRecord>>,
    closed: Arc<AtomicBool>,
}

impl Submissions {
    /// The core thread of the Session the submissions are on.
    pub(crate) fn core(&self) -> &crate::session::core_thread::CoreHandle {
        self.session.core()
    }

    /// `telemetry` defaults to the no-op context.
    pub fn new(
        session: Arc<SessionImpl>,
        now: Arc<dyn Fn() -> f64 + Send + Sync>,
        queue_modes: Arc<dyn Fn() -> QueueModes + Send + Sync>,
        resume: Arc<dyn Fn() -> Result<(), AbortReason> + Send + Sync>,
        telemetry: Option<Arc<dyn TelemetryContext>>,
    ) -> Arc<Self> {
        let submissions = Arc::new(Self {
            telemetry: telemetry.unwrap_or_else(|| NOOP_TELEMETRY_CONTEXT.clone()),
            session: session.clone(),
            now,
            queue_modes,
            resume,
            waiters: Arc::new(Waiters::new()),
            closed: Arc::new(AtomicBool::new(false)),
        });
        let follower: Weak<Self> = Arc::downgrade(&submissions);
        let _ = session.follow_commits(Arc::new(move |publication, _context| {
            if let Some(submissions) = follower.upgrade() {
                submissions.observe(publication);
            }
            Ok(())
        }));
        let closer: Weak<Self> = Arc::downgrade(&submissions);
        let _ = session.try_subscribe_close(Arc::new(move || {
            if let Some(submissions) = closer.upgrade() {
                submissions.closed.store(true, Ordering::SeqCst);
                submissions
                    .waiters
                    .reject_all(closed_error(submissions.session.failure().as_ref()));
            }
            Ok(())
        }));
        submissions
    }

    /// Admit a submission in one commit; see `admit_submission()`. The commit takes its place on the line at the
    /// call.
    pub fn submit(
        self: &Arc<Self>,
        conversation_id: ConversationId,
        draft: SubmissionDraft,
        context: &Context,
    ) -> BoxFuture<'static, Result<Arc<dyn Submission>, AbortReason>> {
        let session = self.session.clone();
        let now = self.now.clone();
        let queue_modes = self.queue_modes.clone();
        let commit_context = context.clone();
        let admitted = draft.clone();
        let admission = self.traced(conversation_id, &draft, context, move |span| {
            let context = with_telemetry(span.clone(), &commit_context);
            session.commit_with(
                Box::new(move |tx| {
                    async move {
                        admit_submission(
                            tx,
                            conversation_id,
                            &admitted,
                            now(),
                            queue_modes(),
                            Some(&*span),
                        )
                        .await
                    }
                    .boxed()
                }),
                &context,
                None,
                None,
            )
        });
        let submissions = self.clone();
        async move {
            let Admission { id, .. } = admission.await?;
            Ok(Arc::new(SubmissionHandle { id, submissions }) as Arc<dyn Submission>)
        }
        .boxed()
    }

    /// Admit a submission inside the caller's commit `tx`, with the rules of `submit()`. The admission is stored or
    /// lost with that commit. It must come before the commit's first table write, another admission's included.
    /// The ownership and write checks run, the span opens and the admission runs up to its first wait, at the call, as
    /// upstream's before its first `await`.
    pub fn admit<'a>(
        &self,
        tx: &'a dyn Tx,
        conversation_id: ConversationId,
        draft: SubmissionDraft,
    ) -> BoxFuture<'a, Result<SubmissionId, AbortReason>> {
        let Some(transaction) = self.session.owns_transaction(tx) else {
            return futures::future::ready(Err(plain_error(
                "The transaction belongs to another Session",
            )))
            .boxed();
        };
        // Enforced on every path: admission reads tables only on some (request IDs, an idle boundary, a steer's
        // trace).
        if transaction.has_table_write() {
            return futures::future::ready(Err(AbortReason::error(ReadAfterWrite::new(
                "submit(tx, draft)",
            ))))
            .boxed();
        }
        let context = transaction.context();
        // Owned, so the admission runs on by itself after its first wait, as upstream's does unawaited.
        let transaction = transaction.clone();
        let now = self.now.clone();
        let queue_modes = self.queue_modes.clone();
        let admitted = draft.clone();
        // The clock and the queue modes are read in the span, after `traced` asked for progress, as upstream's
        // `admitSubmission(tx, conversationId, draft, this.#now(), this.#queueModes(), span)`.
        let admission = self.traced(conversation_id, &draft, &context, move |span| {
            let now = now();
            let queue_modes = queue_modes();
            async move {
                admit_submission(
                    &transaction,
                    conversation_id,
                    &admitted,
                    now,
                    queue_modes,
                    Some(&*span),
                )
                .await
            }
        });
        async move { Ok(admission.await?.id) }.boxed()
    }

    /// Run one admission in its `pi.durable.submit` span, asking for progress first, as the run it starts needs it.
    /// The span opens and `admit` runs up to its first wait at the call, and on by itself from there, so the span
    /// ends with the admission whether or not the caller awaits it.
    fn traced<F, Fut>(
        &self,
        conversation_id: ConversationId,
        draft: &SubmissionDraft,
        context: &Context,
        admit: F,
    ) -> BoxFuture<'static, Result<Admission, AbortReason>>
    where
        F: FnOnce(Arc<dyn TelemetrySpan>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<Admission, AbortReason>> + Send + 'static,
    {
        if let Err(error) = (self.resume)() {
            return futures::future::ready(Err(error)).boxed();
        }
        // Inputs and continues start runs: root traces linked to their callers.
        let starts_run = !matches!(draft.draft, SubmissionDraftKind::Write { .. });
        let parent: Arc<dyn TelemetryContext> = if starts_run {
            self.telemetry.clone()
        } else {
            context.telemetry()
        };
        let caller: Arc<dyn TelemetryContext> = context.telemetry();
        let attributes = IndexMap::from([
            (
                "submission.type".to_owned(),
                AttributeValue::from(draft_type(&draft.draft).as_str()),
            ),
            (
                "conversation.id".to_owned(),
                AttributeValue::Number(conversation_id.get() as f64),
            ),
        ]);
        let starter = create_typed_span_starter(parent, &[&DURABLE_TELEMETRY_SCHEMA]);
        start_on_core(async move {
            starter
                .start_span(
                    "pi.durable.submit",
                    attributes,
                    move |span, _child| async move {
                        if starts_run {
                            span.add_link(&SpanLink::new(caller));
                        }
                        match admit(span.clone()).await {
                            Ok(admission) => {
                                span.set_attributes(&IndexMap::from([
                                    (
                                        "submission.id".to_owned(),
                                        AttributeValue::Number(admission.id.get() as f64),
                                    ),
                                    (
                                        "result".to_owned(),
                                        AttributeValue::from(admission.status.as_str()),
                                    ),
                                ]));
                                Ok(admission)
                            }
                            Err(error) => {
                                // Error text may contain caller content. Record only the status.
                                span.set_status(&SpanStatus::Error { error: None });
                                Err(SpanFailure(error))
                            }
                        }
                    },
                )
                .await
                .map_err(|SpanFailure(error)| error)
        })
    }

    /// Handle for an existing submission, or `None`. The read takes its place on the line at the call.
    pub fn get(
        self: &Arc<Self>,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<Arc<dyn Submission>>, AbortReason>> {
        let read = self.read(id, context);
        let submissions = self.clone();
        async move {
            let record = read.await?;
            Ok(record.map(|record| {
                Arc::new(SubmissionHandle {
                    id: record.id,
                    submissions,
                }) as Arc<dyn Submission>
            }))
        }
        .boxed()
    }

    /// The read takes its place on the line at the call.
    pub fn status(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        let read = self.read(id, context);
        async move { read.await?.ok_or_else(|| does_not_exist(id)) }.boxed()
    }

    /// The committed record of `id`, read on the line; registered there at the call.
    fn read(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<Option<SubmissionRecord>, AbortReason>> {
        let context = context.clone();
        self.session.read_on_line(move |storage| {
            async move { storage.submission(id, &context).await }.boxed()
        })
    }

    /// Asks for progress and takes its place on the line at the call.
    pub fn wait(
        &self,
        id: SubmissionId,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledSubmissionRecord, AbortReason>> {
        if let Err(error) = (self.resume)() {
            return futures::future::ready(Err(error)).boxed();
        }
        // Check and register on the line so no settling publication falls between them.
        let session = self.session.clone();
        let waiters = self.waiters.clone();
        let closed = self.closed.clone();
        let wait_context = context.clone();
        let found = self.session.read_on_line(move |storage| {
            async move {
                let Some(record) = storage.submission(id, &wait_context).await? else {
                    return Err(does_not_exist(id));
                };
                if is_settled(&record) {
                    return Ok(futures::future::ready(Ok(record)).boxed());
                }
                // Close rejects registered waiters synchronously and may begin during the read.
                if closed.load(Ordering::SeqCst) {
                    return Err(closed_error(session.failure().as_ref()));
                }
                Ok(waiters.add(id, &wait_context).boxed())
            }
            .boxed()
        });
        async move {
            let found: BoxFuture<'static, Result<SettledSubmissionRecord, AbortReason>> =
                found.await?;
            let settled = found.await;
            // Upstream's async `wait` returns `found.promise`. Its caller resumes 2 microtasks after a pending waiter
            // settles, or 3 through a bound handle, whose async wrapper (harness.ts:571-576) adopts once more; for a
            // record already settled, 3 microtasks after the line read, or 4 through a bound handle. Rust yields 2 here
            // on every path: a caller resumes 3 microtasks after a waiter settles and 2 after the line read, whatever
            // its handle. No test observes the difference (PORTING.md, "Microtask offsets no test observes").
            for _ in 0..2 {
                crate::session::core_thread::microtask().await;
            }
            settled
        }
        .boxed()
    }

    /// Withdraw a queued submission and remove its inbox item; placed inputs and settled submissions are reported.
    /// `not_found` for an unknown one or one of another conversation than `conversation_id`. The commit takes its
    /// place on the line at the call.
    pub fn abort(
        &self,
        id: SubmissionId,
        context: &Context,
        conversation_id: Option<ConversationId>,
    ) -> BoxFuture<'static, Result<AbortSubmissionResult, AbortReason>> {
        self.session.commit_with(
            Box::new(move |tx| {
                async move {
                    let record = tx.submission(id).await?;
                    let Some(record) = record.filter(|record| {
                        conversation_id.is_none_or(|expected| record.conversation_id == expected)
                    }) else {
                        return Ok(AbortSubmissionResult::NotFound);
                    };
                    if record.status == SubmissionStatus::Queued {
                        tx.settle_submission(
                            id,
                            SubmissionSettlement::Unanswered {
                                reason: "aborted".to_owned(),
                                detail: None,
                            },
                        )?;
                        remove_inbox_item(tx, record.conversation_id, id).await?;
                        return Ok(AbortSubmissionResult::Aborted);
                    }
                    Ok(if record.status == SubmissionStatus::Placed {
                        AbortSubmissionResult::AlreadyPlaced
                    } else {
                        AbortSubmissionResult::Settled
                    })
                }
                .boxed()
            }),
            context,
            None,
            None,
        )
    }

    fn observe(&self, publication: &ObservedCommit) {
        // A commit held in memory changes documents only.
        let ObservedCommit::Stored { changes, .. } = publication else {
            return;
        };
        for change in changes {
            let CommitChange::Table(TableCommitChange::Submission { value }) = change else {
                continue;
            };
            if !is_settled(value) {
                continue;
            }
            self.waiters.resolve(&value.id, value.clone());
        }
    }
}

/// The `Submission` handle `Submissions` returns.
#[derive(Clone)]
pub struct SubmissionHandle {
    pub id: SubmissionId,
    pub submissions: Arc<Submissions>,
}

impl Submission for SubmissionHandle {
    fn id(&self) -> SubmissionId {
        self.id
    }

    fn status(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionRecord, AbortReason>> {
        crate::off_core!(self.submissions.session.core(), this = self.clone(), [context] => this.status(&context));
        self.submissions.status(self.id, context)
    }

    fn wait(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SettledSubmissionRecord, AbortReason>> {
        crate::off_core!(self.submissions.session.core(), this = self.clone(), [context] => this.wait(&context));
        self.submissions.wait(self.id, context)
    }

    fn abort(
        &self,
        context: &Context,
    ) -> BoxFuture<'static, Result<SubmissionAbortResult, AbortReason>> {
        crate::off_core!(self.submissions.session.core(), this = self.clone(), [context] => this.abort(&context));
        let id = self.id;
        let aborted = self.submissions.abort(id, context, None);
        async move {
            match aborted.await? {
                AbortSubmissionResult::Aborted => Ok(SubmissionAbortResult::Aborted),
                AbortSubmissionResult::AlreadyPlaced => Ok(SubmissionAbortResult::AlreadyPlaced),
                AbortSubmissionResult::Settled => Ok(SubmissionAbortResult::Settled),
                AbortSubmissionResult::NotFound => Err(does_not_exist(id)),
            }
        }
        .boxed()
    }
}

fn does_not_exist(id: SubmissionId) -> AbortReason {
    plain_error(format!("Submission {id} does not exist"))
}

fn plain_error(message: impl Into<String>) -> AbortReason {
    AbortReason::error(PlainError {
        message: message.into(),
    })
}

/// A draft's `type`.
fn draft_type(draft: &SubmissionDraftKind) -> SubmissionType {
    match draft {
        SubmissionDraftKind::Input(_) => SubmissionType::Input,
        SubmissionDraftKind::Write { .. } => SubmissionType::Write,
        SubmissionDraftKind::Continue => SubmissionType::Continue,
    }
}

trait TypeName {
    fn as_str(&self) -> &'static str;
}

impl TypeName for SubmissionType {
    fn as_str(&self) -> &'static str {
        match self {
            SubmissionType::Input => "input",
            SubmissionType::Write => "write",
            SubmissionType::Continue => "continue",
        }
    }
}

/// Reject an input entry an untyped caller got wrong: its kind must be a non-empty string outside the `pi.` prefix.
fn check_input_entry(entry: &InputEntry) -> Result<(), AbortReason> {
    let kind = &entry.kind;
    if kind.is_empty() || kind.starts_with("pi.") {
        return Err(AbortReason::error(TypeError {
            message: format!(
                "An input entry's kind must be a non-empty string not starting with \"pi.\", got {kind}"
            ),
        }));
    }
    Ok(())
}

fn draft_error(error: TypeError) -> AbortReason {
    AbortReason::error(error)
}

fn to_json(value: &impl Serialize) -> Result<Json, AbortReason> {
    serde_json::to_value(value)
        .map(Json::from)
        .map_err(AbortReason::error)
}

/// The fields every submission an admission creates starts with: `{ conversationId, requestId, trace, notify }`, then
/// `type` and `status`.
struct Fields<'a> {
    conversation_id: ConversationId,
    draft: &'a SubmissionDraft,
    trace: Option<pi_telemetry::TelemetryCarrier>,
}

impl Fields<'_> {
    fn create(&self, type_: SubmissionType, status: SubmissionStatus) -> SubmissionCreate {
        SubmissionCreate {
            trace: self.trace.clone(),
            conversation_id: self.conversation_id,
            request_id: self.draft.request_id.clone(),
            notify: self.draft.notify.clone(),
            type_,
            status,
            entry: None,
            answer: None,
            reason: None,
            detail: None,
        }
    }
}

/// `pi.live.run.taskId`, while busy.
fn run_task(live: &chord::delta::Draft) -> Result<Option<TaskId>, AbortReason> {
    let run = live.get("run").map_err(draft_error)?;
    Ok(run
        .as_ref()
        .and_then(|run| run.get("taskId"))
        .and_then(Json::as_f64)
        .map(|id| TaskId(id as u64)))
}

/// `pi.live.runFailure?.first`.
fn run_failure_first(live: &chord::delta::Draft) -> Result<Option<EntryId>, AbortReason> {
    let failure = live.get("runFailure").map_err(draft_error)?;
    Ok(failure
        .as_ref()
        .and_then(|failure| failure.get("first"))
        .and_then(Json::as_f64)
        .map(|id| EntryId(id as u64)))
}

/// The queued items of a draft of `pi.inbox`.
fn inbox_items(inbox: &chord::delta::Draft) -> Result<Vec<InboxItem>, AbortReason> {
    let items = inbox
        .at("items")
        .and_then(|items| items.value())
        .map_err(draft_error)?;
    pi_js::from_value(items.to_value()).map_err(AbortReason::error)
}

/// Admit a submission inside a commit (spec §6); both `Conversation.submit()` forms and conversation-owned
/// compactions share it. A known request ID returns its existing submission without writing. A display-only write
/// (only `kind` and `data`) is appended and settled `done` at once, busy or not, as it changes nothing the model sees;
/// only behind a queued reset it queues, so it lands after the reset instead of before it in the context the reset
/// ends. A busy conversation queues anything else in `pi.inbox`, or rejects `whenBusy: "reject"` input and any
/// continue with `ConversationBusy`; an idle one rejects `whenIdle: "reject"` input with `ConversationIdle`. An idle
/// continue places queued items and starts a run with them and itself, placing no entry of its own. An idle
/// conversation with queued items queues it behind them and runs a final boundary. Otherwise idle input places its
/// entry (`pi.user`, or the input's own) and starts a run, and an idle write appends its entry and settles `done`, or
/// `stale` when its head reaches before the active range.
pub async fn admit_submission(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    draft: &SubmissionDraft,
    now: f64,
    queue_modes: QueueModes,
    span: Option<&dyn TelemetrySpan>,
) -> Result<Admission, AbortReason> {
    if let SubmissionDraftKind::Input(input) = &draft.draft
        && let Some(entry) = &input.entry
    {
        check_input_entry(entry)?;
    }
    let type_ = draft_type(&draft.draft);
    if let Some(request_id) = &draft.request_id
        && let Some(existing) = tx
            .submission_by_request(conversation_id, request_id)
            .await?
    {
        if existing.type_ != type_ {
            return Err(plain_error(format!(
                "Request {request_id} already identifies a submission of type {}",
                existing.type_.as_str()
            )));
        }
        let status = match existing.status {
            SubmissionStatus::Queued => AdmissionStatus::Queued,
            SubmissionStatus::Placed => AdmissionStatus::Placed,
            SubmissionStatus::Done | SubmissionStatus::Unanswered => AdmissionStatus::Done,
        };
        return Ok(Admission {
            id: existing.id,
            status,
        });
    }
    let fields = Fields {
        conversation_id,
        draft,
        trace: span.and_then(|span| {
            span.propagation()
                .and_then(|propagation| propagation.inject(span as &dyn TelemetryContext))
        }),
    };
    if let SubmissionDraftKind::Write { entry } = &draft.draft
        && is_display_only(entry)
    {
        let inbox = tx
            .doc(&INBOX_DOC.erased(), DocArgs::owned(conversation_id), None)
            .await?;
        if !has_queued_reset(&inbox_items(&inbox)?) {
            let entry = tx.append_entry(conversation_id, entry.clone()).await?;
            let write = SubmissionCreate {
                entry: Some(entry.id),
                ..fields.create(SubmissionType::Write, SubmissionStatus::Done)
            };
            return Ok(Admission {
                id: tx.create_submission(write).await?.id,
                status: AdmissionStatus::Done,
            });
        }
    }
    let live = tx
        .doc(&LIVE_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    let run = run_task(&live)?;
    let busy = run.is_some();
    if let SubmissionDraftKind::Input(input) = &draft.draft
        && input.when_busy == Some(WhenBusy::Steer)
        && let Some(run) = run
        && let Some(span) = span
        && let Some(propagation) = span.propagation()
    {
        let run = tx.task(run).await?;
        if let Some(trace) = run.and_then(|run| run.trace) {
            span.add_link(&SpanLink::new(propagation.extract(Some(&trace))));
        }
    }
    if let SubmissionDraftKind::Input(input) = &draft.draft {
        if busy && input.when_busy == Some(WhenBusy::Reject) {
            return Err(AbortReason::error(ConversationBusy::new(conversation_id)));
        }
        if !busy && input.when_idle == Some(WhenIdle::Reject) {
            return Err(AbortReason::error(ConversationIdle::new(conversation_id)));
        }
    }
    if let SubmissionDraftKind::Continue = &draft.draft {
        // Never queued: whether a run can continue depends on how the current one ends. Rejected before any write.
        if busy {
            return Err(AbortReason::error(ConversationBusy::new(conversation_id)));
        }
        let mut boundary = prepare_boundary(tx, conversation_id, queue_modes).await?;
        let id = tx
            .create_submission(fields.create(SubmissionType::Continue, SubmissionStatus::Placed))
            .await?
            .id;
        // Items an earlier failed run left queued (`afterFailedRun: "keep"`) are placed first and join the run. Its
        // history starts with the failed run's, so `afterRun` hooks see what that run did.
        let placed = apply_boundary(tx, &mut boundary, BoundaryAt::Final, now).await?;
        let mut inputs = placed.users;
        inputs.push(id);
        let first = run_failure_first(&live)?.or(placed.first);
        start_run(tx, conversation_id, &live, StartRun { inputs, first }, None).await?;
        return Ok(Admission {
            id,
            status: AdmissionStatus::Placed,
        });
    }
    // A boundary reads the table, so it is prepared before the first table write; a busy one needs none.
    let mut boundary = if busy {
        None
    } else {
        Some(prepare_boundary(tx, conversation_id, queue_modes).await?)
    };
    let queued_items = match &boundary {
        Some(boundary) => !inbox_items(&boundary.inbox)?.is_empty(),
        None => true,
    };
    if queued_items {
        let id = tx
            .create_submission(fields.create(type_, SubmissionStatus::Queued))
            .await?
            .id;
        let inbox = match &boundary {
            Some(boundary) => boundary.inbox.clone(),
            None => {
                tx.doc(&INBOX_DOC.erased(), DocArgs::owned(conversation_id), None)
                    .await?
            }
        };
        let item = match &draft.draft {
            SubmissionDraftKind::Write { entry } => InboxItem::Write {
                id,
                mode: InboxWriteMode::Write,
                entry: entry.clone(),
            },
            SubmissionDraftKind::Input(input) => InboxItem::Input {
                id,
                mode: if input.when_busy == Some(WhenBusy::Steer) {
                    InboxInputMode::Steer
                } else {
                    InboxInputMode::FollowUp
                },
                content: input.content.clone(),
                entry: input.entry.as_ref().map(pick_input_entry),
                on_abort: (input.on_abort == Some(OnAbort::Keep)).then_some(InboxOnAbort::Keep),
            },
            SubmissionDraftKind::Continue => unreachable!("a continue never queues"),
        };
        let value = to_json(&item)?;
        inbox
            .at("items")
            .and_then(|items| items.push([value]))
            .map_err(draft_error)?;
        let Some(boundary) = boundary.as_mut() else {
            return Ok(Admission {
                id,
                status: AdmissionStatus::Queued,
            });
        };
        let placed = apply_boundary(tx, boundary, BoundaryAt::Final, now).await?;
        let last = placed.users.last().copied();
        if !placed.users.is_empty() {
            let run = StartRun {
                inputs: placed.users,
                first: placed.first,
            };
            start_run(tx, conversation_id, &live, run, None).await?;
        }
        let status = if type_ == SubmissionType::Write {
            AdmissionStatus::Done
        } else if last == Some(id) {
            AdmissionStatus::Placed
        } else {
            AdmissionStatus::Queued
        };
        return Ok(Admission { id, status });
    }
    let boundary = boundary.expect("an idle admission prepares a boundary");
    match &draft.draft {
        SubmissionDraftKind::Write { entry } => {
            if is_stale(&boundary, entry) {
                let stale = SubmissionCreate {
                    reason: Some("stale".to_owned()),
                    ..fields.create(SubmissionType::Write, SubmissionStatus::Unanswered)
                };
                return Ok(Admission {
                    id: tx.create_submission(stale).await?.id,
                    status: AdmissionStatus::Done,
                });
            }
            let entry = tx.append_entry(conversation_id, entry.clone()).await?;
            let write = SubmissionCreate {
                entry: Some(entry.id),
                ..fields.create(SubmissionType::Write, SubmissionStatus::Done)
            };
            Ok(Admission {
                id: tx.create_submission(write).await?.id,
                status: AdmissionStatus::Done,
            })
        }
        SubmissionDraftKind::Input(input) => {
            let entry = append_input(
                tx,
                conversation_id,
                &input.content,
                input.entry.as_ref(),
                now,
            )
            .await?;
            let create = SubmissionCreate {
                entry: Some(entry.id),
                ..fields.create(SubmissionType::Input, SubmissionStatus::Placed)
            };
            let id = tx.create_submission(create).await?.id;
            let run = StartRun {
                inputs: vec![id],
                first: Some(entry.id),
            };
            start_run(tx, conversation_id, &live, run, None).await?;
            Ok(Admission {
                id,
                status: AdmissionStatus::Placed,
            })
        }
        SubmissionDraftKind::Continue => unreachable!("a continue returned above"),
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::types::EntryDraft;

    fn message(error: AbortReason) -> String {
        error.to_string()
    }

    #[test]
    fn input_entries_need_a_kind_outside_pi() {
        for kind in ["", "pi.user"] {
            let entry = InputEntry {
                kind: kind.to_owned(),
                data: None,
            };
            assert_eq!(
                message(check_input_entry(&entry).unwrap_err()),
                format!(
                    "An input entry's kind must be a non-empty string not starting with \"pi.\", got {kind}"
                )
            );
        }
        let entry = InputEntry {
            kind: "app.note".to_owned(),
            data: None,
        };
        assert!(check_input_entry(&entry).is_ok());
    }

    #[test]
    fn created_submissions_have_upstreams_key_order() {
        let entry = EntryDraft::new("pi.compaction");
        let draft = SubmissionDraft {
            request_id: Some("compaction:14".to_owned()),
            notify: None,
            draft: SubmissionDraftKind::Write { entry },
        };
        let fields = Fields {
            conversation_id: ConversationId(1),
            draft: &draft,
            trace: None,
        };
        let write = SubmissionCreate {
            entry: Some(EntryId(16)),
            ..fields.create(SubmissionType::Write, SubmissionStatus::Done)
        };
        // The record of the compaction-threshold scenario's summary write.
        assert_eq!(
            pi_js::to_string(&write.with_id(SubmissionId(17))).unwrap(),
            r#"{"conversationId":1,"requestId":"compaction:14","type":"write","status":"done","entry":16,"id":17}"#
        );
        let stale = SubmissionCreate {
            reason: Some("stale".to_owned()),
            ..fields.create(SubmissionType::Write, SubmissionStatus::Unanswered)
        };
        assert_eq!(
            pi_js::to_string(&stale.with_id(SubmissionId(18))).unwrap(),
            r#"{"conversationId":1,"requestId":"compaction:14","type":"write","status":"unanswered","reason":"stale","id":18}"#
        );
    }

    #[test]
    fn admission_statuses_name_upstreams_results() {
        assert_eq!(
            [
                AdmissionStatus::Queued,
                AdmissionStatus::Placed,
                AdmissionStatus::Done
            ]
            .map(AdmissionStatus::as_str),
            ["queued", "placed", "done"]
        );
        assert_eq!(
            draft_type(&SubmissionDraftKind::Continue).as_str(),
            "continue"
        );
        assert_eq!(
            message(does_not_exist(SubmissionId(5))),
            "Submission 5 does not exist"
        );
    }
}
