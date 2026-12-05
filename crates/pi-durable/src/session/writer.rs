//! Port of packages/durable/src/session/writer.ts at upstream 0b251093e.
//!
//! The Session's writer: commits the mutation line admitted, stored in batches off the line and published in line
//! order.
//!
//! Deviations from upstream:
//! - Errors of any kind (`unknown`) are [`AbortReason`]s; `new SessionFailed(error)` is
//!   `AbortReason::error(SessionFailed::new(error))`, and `new Error(message)` a [`PlainError`].
//! - Promises are shared futures: a part's `outcome` ([`Outcome`]) and its gate ([`Gate`]). `void this.#flush(parts)`
//!   is `core_thread::start_now`: the flush runs inside `admit()` up to its first suspension, the storage call, as
//!   upstream's does, and then goes on as a task of the core (PORTING.md, "Runtime"). After each storage call it takes
//!   one microtask, as `await this.#send(parts)` resumes one later, before it takes the next batch.
//! - `hop()` (a macrotask) is `core_thread::hop`, a macrotask of the core: it never waits on a host's runtime.
//! - Every host callback the writer reaches returns its throw as `Err`: Storage's `commit`, and its publication scope
//!   through `WriterHost.publishing`. What upstream's two `catch`es still take is a throw the writer did not expect,
//!   which in Rust is a panic, a bug in Durable's own code. They stay `catch_unwind`, as each guards shared state:
//!   `#flush`'s abandons the parts, so no outcome or gate is stranded and the line goes on; the publication's makes a
//!   panic in the read caches or a part's `publish` an adoption failure, which fails the Session, as memory may be
//!   behind what is stored.
//! - `PartSpec.publish` and `discard` are `FnOnce`: the writer calls each at most once. A part's writes move into the
//!   storage call, so `Part` keeps `index`, `keys` and `context` but not `writes`.
//! - `WriterHost.publishing` takes the publication as a boxed closure, as `Storage::publishing` does, and returns a
//!   future when the publication did not run at once.
//! - A part whose own observer threw resolves after `WriterHost.fail()`, where upstream resolves it before the
//!   microtask that fails the Session. Upstream's caller sees the resolution several promise links later, after the
//!   failure; a tokio task woken by the resolution may run before the writer's yield returns, so the writer resolves
//!   it once the Session has failed, and the caller finds it failed, as upstream's does.
//! - `WriterHost.fail(error, at, own)`: upstream passes `own[0]` as `at` for a rejected call, which is `undefined`
//!   when no part kept the storage error (one failed externally first); Rust passes the first part's index then.

use std::any::Any;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use async_trait::async_trait;
use chord::context::{Context, without_abort_signal};
use chord::watch::PlainError;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::errors::SessionFailed;
use crate::session::core_thread::{returned, spawn_on_core};
use crate::types::{CommitResult, Seq, StorageWrite};

/// What failed a part's publication: memory could not adopt it, or one of the Session's own observers threw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishFailureKind {
    Adoption,
    Listener,
}

/// A part's own failure at publication: memory could not adopt it, or one of the Session's own observers threw.
#[derive(Debug, Clone)]
pub struct PublishFailure {
    pub kind: PublishFailureKind,
    pub error: AbortReason,
}

/// Publish a part in memory, in line order, once it is durable (with its seq) or, held, once the parts before it are.
pub type Publish = Box<dyn FnOnce(Option<Seq>) -> Option<PublishFailure> + Send>;

/// A part will never be published: abort what it prepared.
pub type Discard = Box<dyn FnOnce() + Send>;

/// Resolves once a part is published; rejects once it never will be, and also after publication when its storage call
/// rejected or the Session failed meanwhile.
pub type Outcome = Shared<BoxFuture<'static, Result<(), AbortReason>>>;

/// Opens once a part is published or never will be; never fails.
pub type Gate = Shared<BoxFuture<'static, ()>>;

/// One logical commit the line admitted: stored (`writes`, never empty), or held in memory only (no `writes`).
pub struct PartSpec {
    /// Line index of the job that admitted it: a failure it causes makes only later jobs' outcomes `SessionFailed`.
    pub index: usize,
    pub writes: Option<Vec<StorageWrite>>,
    /// Keys it writes: a read of one waits for its publication.
    pub keys: Vec<String>,
    pub context: Context,
    /// Publish it in memory, in line order, once it is durable (with its seq) or, held, once the parts before it are.
    pub publish: Publish,
    /// It will never be published: abort what it prepared.
    pub discard: Discard,
}

/// An admitted part and its outcome.
#[derive(Clone)]
pub struct Part {
    pub index: usize,
    pub keys: Vec<String>,
    pub context: Context,
    /// Resolves once it is published; rejects once it never will be, and also after publication when its storage call
    /// rejected or the Session failed meanwhile. A part nobody awaits rejects silently.
    pub outcome: Outcome,
}

struct Admitted {
    index: usize,
    keys: Vec<String>,
    context: Context,
    /// Whether it is stored: its writes leave for the storage call once it is sent.
    stored: bool,
    writes: Mutex<Option<Vec<StorageWrite>>>,
    publish: Mutex<Option<Publish>>,
    discard: Mutex<Option<Discard>>,
    /// Taken once its outcome is settled: `done` is its absence.
    settle: Mutex<Option<oneshot::Sender<Result<(), AbortReason>>>>,
    /// Opens once it is published or never will be; never rejects.
    gate: Gate,
    open: Mutex<Option<oneshot::Sender<()>>>,
}

impl Admitted {
    fn done(&self) -> bool {
        self.settle.lock().is_none()
    }

    fn resolve(&self) {
        self.settle_with(Ok(()));
    }

    fn reject(&self, error: AbortReason) {
        self.settle_with(Err(error));
    }

    fn settle_with(&self, result: Result<(), AbortReason>) {
        if let Some(settle) = self.settle.lock().take() {
            let _ = settle.send(result);
        }
    }

    fn discard(&self) {
        let discard = self.discard.lock().take();
        if let Some(discard) = discard {
            discard();
        }
    }
}

/// How a part that will not resolve settles: with an error of its own or `SessionFailed`.
#[derive(Clone)]
enum FailedOutcome {
    Own(AbortReason),
    Failed,
}

/// What the writer needs of its Session.
#[async_trait]
pub trait WriterHost: Send + Sync {
    async fn commit(
        &self,
        batches: &[Vec<StorageWrite>],
        receive: &mut (dyn FnMut(usize, Seq) + Send),
        context: &Context,
    ) -> Result<CommitResult, AbortReason>;
    /// Apply a stored batch to the Session's read caches, right before it is published.
    fn stored(&self, writes: &[StorageWrite]);
    /// Run one part's publication inside the Storage's own scope (`Storage.publishing`); `None` when it ran at once,
    /// else a future that settles once it ran.
    fn publishing(
        &self,
        publish: Box<dyn FnOnce() + Send>,
        context: &Context,
    ) -> Option<BoxFuture<'static, ()>>;
    /// The Session's failure, if it failed.
    fn failure(&self) -> Option<AbortReason>;
    /// Fail the Session; `at` is the line index of the first job whose outcome the failure is, and `own` the jobs
    /// after it whose outcome is still their own error (the other parts of a call that rejected), not
    /// `SessionFailed`.
    fn fail(&self, error: AbortReason, at: usize, own: &[usize]);
    /// Report an own observer's throw that cannot fail the Session, as it fails with a storage error.
    fn report(&self, error: AbortReason, context: &Context);
}

#[derive(Default)]
struct State {
    /// Admitted parts not yet sent, in line order.
    queue: Vec<Arc<Admitted>>,
    flight: bool,
    /// Per key, the newest unpublished part that writes it.
    unpublished: HashMap<String, Arc<Admitted>>,
    /// The newest admitted part that is not yet published, whose gate opens after every earlier one's.
    newest: Option<Arc<Admitted>>,
}

struct Inner {
    host: Arc<dyn WriterHost>,
    state: Mutex<State>,
}

/// The writer of one Session. The line admits each commit as a part once its callback and settlement succeeded; the
/// writer sends every part admitted while no call is in flight as one `commit()` call, off the line, and publishes
/// the parts of a call one by one, in line order, with a yield between two, so the continuations of the waits one
/// resolves start before the next is published. Held commits are parts without writes, published when the parts
/// before them are.
///
/// Each part registers the keys it writes; until it is published, it is the newest unpublished writer of each, and a
/// job that touches one waits for its gate. A key leaves when its newest writer is published, so the map holds one
/// entry per key with an unpublished writer.
#[derive(Clone)]
pub struct Writer {
    inner: Arc<Inner>,
}

impl Writer {
    pub fn new(host: Arc<dyn WriterHost>) -> Self {
        Self {
            inner: Arc::new(Inner {
                host,
                state: Mutex::new(State::default()),
            }),
        }
    }

    /// Admit a part: register its keys, queue it, and send it at once unless a call is in flight.
    pub fn admit(&self, spec: PartSpec) -> Part {
        let (settle, outcome) = oneshot::channel::<Result<(), AbortReason>>();
        let outcome: Outcome = outcome
            .map(|result| result.unwrap_or_else(|_| Err(writer_dropped())))
            .boxed()
            .shared();
        let (open, gate) = oneshot::channel::<()>();
        let gate: Gate = gate.map(|_| ()).boxed().shared();
        let part = Arc::new(Admitted {
            index: spec.index,
            keys: spec.keys,
            context: spec.context,
            stored: spec.writes.is_some(),
            writes: Mutex::new(spec.writes),
            publish: Mutex::new(Some(spec.publish)),
            discard: Mutex::new(Some(spec.discard)),
            settle: Mutex::new(Some(settle)),
            gate,
            open: Mutex::new(Some(open)),
        });
        {
            let mut state = self.inner.state.lock();
            for key in &part.keys {
                state.unpublished.insert(key.clone(), part.clone());
            }
            state.newest = Some(part.clone());
            state.queue.push(part.clone());
        }
        self.inner.pump();
        Part {
            index: part.index,
            keys: part.keys.clone(),
            context: part.context.clone(),
            outcome,
        }
    }

    /// The gate of the newest unpublished writer of `key`, or `None` when it has none.
    pub fn gate(&self, key: &str) -> Option<Gate> {
        self.inner
            .state
            .lock()
            .unpublished
            .get(key)
            .map(|part| part.gate.clone())
    }

    /// Opens once every part admitted so far is published or never will be.
    pub fn drained(&self) -> Option<Gate> {
        self.inner
            .state
            .lock()
            .newest
            .as_ref()
            .map(|part| part.gate.clone())
    }

    /// Keys with an unpublished writer, for tests that bound memory.
    pub fn unpublished(&self) -> usize {
        self.inner.state.lock().unpublished.len()
    }
}

/// A stop of a call's publication: its error, the line index it is at, and whether something else failed the
/// Session (`external`).
struct Stop {
    error: AbortReason,
    at: usize,
    external: bool,
}

/// What a part's publication left: whether the Session had failed when it ran, and the part's own failure.
#[derive(Default)]
struct Publication {
    external: Option<AbortReason>,
    failure: Option<PublishFailure>,
}

impl Inner {
    fn pump(self: &Arc<Self>) {
        let parts = {
            let mut state = self.state.lock();
            if state.flight || state.queue.is_empty() {
                return;
            }
            state.flight = true;
            std::mem::take(&mut state.queue)
        };
        // Upstream's `void this.#flush(parts)` runs the flush at once, up to its first wait (the storage call, or the
        // hop between two publications), as here; the rest goes on as a task of the core.
        let rest = crate::session::core_thread::start_now(self.clone().flush(parts));
        drop(spawn_on_core(rest));
    }

    /// Send and publish `parts`, then what was admitted meanwhile. Never fails: a panic the writer did not expect
    /// fails the Session and settles the parts (`abandon()`), so no outcome or gate is stranded.
    async fn flush(self: Arc<Self>, parts: Vec<Arc<Admitted>>) {
        // Upstream catches any throw of `#send` here. Host failures reach it as `Err` and settle the parts inside
        // `send`; what is left is a panic, which would otherwise leave `flight` set and every part's outcome and gate
        // pending, so the writer would never send again.
        let mut parts = parts;
        loop {
            let sent = AssertUnwindSafe(self.send(&parts)).catch_unwind().await;
            if let Err(panic) = sent {
                self.abandon(&parts, panic_reason(panic));
            }
            // Upstream's `#pump()` at the end starts the next flush at once, here in this task, after `await
            // this.#send(parts)` resumed: a microtask, so what the publications queued (the delivery of the outcomes
            // they released) comes first.
            crate::session::core_thread::microtask().await;
            let mut state = self.state.lock();
            if state.queue.is_empty() {
                state.flight = false;
                return;
            }
            parts = std::mem::take(&mut state.queue);
        }
    }

    /// Store `parts` in one call, then publish them in order; settles every one of them.
    async fn send(self: &Arc<Self>, parts: &[Arc<Admitted>]) {
        let mut seqs: Vec<Option<Seq>> = Vec::new();
        let mut result: Option<CommitResult> = None;
        let mut rejected: Option<AbortReason> = None;
        if let Some(failed) = self.host.failure() {
            for part in parts {
                self.unpublish(part, session_failed(failed.clone()));
            }
            return;
        }
        let stored: Vec<&Arc<Admitted>> = parts.iter().filter(|part| part.stored).collect();
        let mut batches: Vec<Vec<StorageWrite>> = Vec::with_capacity(stored.len());
        for part in &stored {
            batches.push(part.writes.lock().take().unwrap_or_default());
        }
        crate::core_trace!(
            "writer send {:?}",
            parts.iter().map(|part| part.index).collect::<Vec<_>>()
        );
        if let Some(first) = stored.first() {
            seqs.resize(batches.len(), None);
            let context = without_abort_signal(&first.context);
            let mut receive = |index: usize, seq: Seq| {
                if index >= seqs.len() {
                    seqs.resize(index + 1, None);
                }
                seqs[index] = Some(seq);
            };
            // `await this.#host.commit(...)`, an async function.
            match returned(self.host.commit(&batches, &mut receive, &context)).await {
                Ok(committed) => result = Some(committed),
                Err(error) => rejected = Some(error),
            }
            crate::core_trace!("writer stored {seqs:?}");
        }
        // A call that settles once another failure failed the Session reports `SessionFailed` with that first error,
        // whatever it returned (spec §10.1), and publishes nothing.
        if let Some(failed) = self.host.failure() {
            for part in parts {
                self.unpublish(part, session_failed(failed.clone()));
            }
            return;
        }
        self.publish(parts, Arc::new(batches), &seqs, result, rejected)
            .await;
    }

    /// Publish the received parts and held ones in order, a yield apart, and settle every part (group commit §3.4). A
    /// refusal, a rejection, or a part whose adoption or own observer throws fails the Session once the parts before
    /// it are published and the host observers got the last one; the parts after it are not published, and reject
    /// with `SessionFailed`. What the failure decides (the outcomes, and the gates of the parts it concerns) is
    /// settled only once the Session failed, so no job waiting at such a gate, and no later outcome, goes on as if it
    /// had not.
    async fn publish(
        self: &Arc<Self>,
        parts: &[Arc<Admitted>],
        batches: Arc<Vec<Vec<StorageWrite>>>,
        seqs: &[Option<Seq>],
        result: Option<CommitResult>,
        rejected: Option<AbortReason>,
    ) {
        let mut stop: Option<Stop> = None;
        // Settled once the Session failed: each part, its outcome (an error of its own, or `SessionFailed`), and
        // whether it was published.
        let mut failing: Vec<(Arc<Admitted>, FailedOutcome, bool)> = Vec::new();
        let mut stored_index = 0;
        let mut published = 0;
        // The part whose own observer threw: it resolves once the Session has failed.
        let mut resolve_after_fail: Option<Arc<Admitted>> = None;
        for part in parts {
            let index = if part.stored {
                stored_index += 1;
                Some(stored_index - 1)
            } else {
                None
            };
            if let Some(stop) = &stop {
                // A part after a rejected call's last receipt has the call's error; any other part after a stop was
                // not sent, nor any part once something else failed the Session.
                let outcome = match &rejected {
                    Some(error) if index.is_some() && !stop.external => {
                        FailedOutcome::Own(error.clone())
                    }
                    _ => FailedOutcome::Failed,
                };
                failing.push((part.clone(), outcome, false));
                continue;
            }
            let seq = index.and_then(|index| seqs.get(index).copied().flatten());
            if let (Some(index), None) = (index, seq) {
                let error = match (&rejected, &result) {
                    (Some(error), _) => error.clone(),
                    (None, Some(CommitResult::Refused { stored, refused })) if *stored == index => {
                        refused.clone()
                    }
                    _ => AbortReason::error(PlainError {
                        message: "Storage committed without adopting the batch".to_owned(),
                    }),
                };
                failing.push((part.clone(), FailedOutcome::Own(error.clone()), false));
                stop = Some(Stop {
                    error,
                    at: part.index,
                    external: false,
                });
                continue;
            }
            // A yield between two parts: what the first resolves runs before the second is published.
            if published > 0 {
                hop().await;
            }
            published += 1;
            // Failed by something else meanwhile, during the yield or before a storage's scope runs the publication:
            // nothing more of the call is published. Checked right before it would be, after every wait.
            let outcome = Arc::new(Mutex::new(Publication::default()));
            let run = {
                let inner = self.clone();
                let part = part.clone();
                let batches = batches.clone();
                let outcome = outcome.clone();
                move || {
                    if let Some(external) = inner.host.failure() {
                        outcome.lock().external = Some(external);
                        return;
                    }
                    // Its keys leave first, so what its publication schedules sees it published; its waiters wake
                    // after it.
                    inner.unregister(&part);
                    // A throw anywhere in it, the read caches included, leaves memory behind what is stored: like an
                    // adoption's. No host code runs here (`publish` returns an adoption's failure), so what upstream's
                    // catch takes is a panic. It must fail the Session: a storage scope may run this outside `send`,
                    // where nothing else would see it.
                    let ran = catch_unwind(AssertUnwindSafe(|| {
                        if let Some(writes) = index.and_then(|index| batches.get(index)) {
                            inner.host.stored(writes);
                        }
                        let publish = part.publish.lock().take();
                        publish.and_then(|publish| publish(seq))
                    }));
                    outcome.lock().failure = match ran {
                        Ok(failure) => failure,
                        Err(panic) => Some(PublishFailure {
                            kind: PublishFailureKind::Adoption,
                            error: panic_reason(panic),
                        }),
                    };
                }
            };
            crate::core_trace!("writer publish {} seq={seq:?}", part.index);
            if let Some(publication) = self.host.publishing(Box::new(run), &part.context) {
                publication.await;
            }
            let Publication { external, failure } = std::mem::take(&mut *outcome.lock());
            if let Some(external) = external {
                stop = Some(Stop {
                    error: external,
                    at: part.index,
                    external: true,
                });
                failing.push((part.clone(), FailedOutcome::Failed, false));
                continue;
            }
            if let Some(PublishFailure {
                kind: PublishFailureKind::Adoption,
                error,
            }) = &failure
            {
                failing.push((part.clone(), FailedOutcome::Own(error.clone()), true));
                stop = Some(Stop {
                    error: error.clone(),
                    at: part.index,
                    external: false,
                });
                continue;
            }
            // A part published while its call rejected is durable but rejects (spec §10.1); an own observer's throw
            // is then reported, as the Session fails with the storage error.
            if let Some(error) = &rejected {
                if let Some(failure) = failure {
                    self.host.report(failure.error, &part.context);
                }
                failing.push((part.clone(), FailedOutcome::Own(error.clone()), true));
                continue;
            }
            // An own observer's throw: the commit stands; the Session fails after it.
            if let Some(failure) = &failure {
                stop = Some(Stop {
                    error: failure.error.clone(),
                    at: part.index,
                    external: false,
                });
            }
            match self.host.failure() {
                Some(failed) if failure.is_none() => part.reject(session_failed(failed)),
                _ if failure.is_some() => resolve_after_fail = Some(part.clone()),
                _ => part.resolve(),
            }
            self.open(part);
        }
        if rejected.is_some() || stop.is_some() {
            // After the host dispatch of the last part published.
            hop().await;
            // Every part of the call that rejected keeps the storage error; the first of them is the failure's
            // boundary.
            let own: Vec<usize> = failing
                .iter()
                .filter_map(|(part, outcome, _)| {
                    matches!(outcome, FailedOutcome::Own(_)).then_some(part.index)
                })
                .collect();
            if let Some(error) = &rejected {
                let at = own.first().copied().unwrap_or(parts[0].index);
                self.host.fail(error.clone(), at, &own);
            } else if let Some(stop) = &stop {
                self.host.fail(stop.error.clone(), stop.at, &own);
            }
        }
        if let Some(part) = resolve_after_fail {
            part.resolve();
        }
        for (part, outcome, stored) in failing {
            let error = match outcome {
                FailedOutcome::Own(error) => error,
                FailedOutcome::Failed => {
                    let stop = stop
                        .as_ref()
                        .expect("a part fails with SessionFailed only after a stop");
                    self.failed(stop.error.clone())
                }
            };
            if stored {
                part.reject(error);
                self.open(&part);
            } else {
                self.unpublish(&part, error);
            }
        }
        // Admitted while this call ran, after the failure: never sent.
        if let Some(failure) = self.host.failure() {
            let queued = std::mem::take(&mut self.state.lock().queue);
            for part in &queued {
                self.unpublish(part, session_failed(failure.clone()));
            }
        }
    }

    /// A panic the writer itself did not expect while sending or publishing `parts` (a bug): fail the Session at the
    /// first of them and settle every one not settled yet, so no outcome, gate, or close waits on it forever.
    fn abandon(self: &Arc<Self>, parts: &[Arc<Admitted>], error: AbortReason) {
        self.host.fail(error.clone(), parts[0].index, &[]);
        for part in parts {
            if !part.done() {
                self.unpublish(part, self.failed(error.clone()));
            }
            self.unregister(part);
            self.open(part);
        }
    }

    /// `SessionFailed` with the Session's failure, or with `error` until the Session records it.
    fn failed(&self, error: AbortReason) -> AbortReason {
        session_failed(self.host.failure().unwrap_or(error))
    }

    /// Settle a part that will never be published: discard it, reject it with `error`, and open its gate.
    fn unpublish(&self, part: &Arc<Admitted>, error: AbortReason) {
        part.discard();
        part.reject(error);
        self.unregister(part);
        self.open(part);
    }

    /// Drop the keys a part is still the newest writer of: it is published, or never will be.
    fn unregister(&self, part: &Arc<Admitted>) {
        let mut state = self.state.lock();
        for key in &part.keys {
            if state
                .unpublished
                .get(key)
                .is_some_and(|writer| Arc::ptr_eq(writer, part))
            {
                state.unpublished.remove(key);
            }
        }
    }

    /// Open a part's gate: the jobs waiting for it go on. The newest part's opens `drained()` too.
    fn open(&self, part: &Arc<Admitted>) {
        if let Some(open) = part.open.lock().take() {
            let _ = open.send(());
        }
        let mut state = self.state.lock();
        if state
            .newest
            .as_ref()
            .is_some_and(|newest| Arc::ptr_eq(newest, part))
        {
            state.newest = None;
        }
    }
}

/// `new SessionFailed(error)`.
fn session_failed(error: AbortReason) -> AbortReason {
    AbortReason::error(SessionFailed::new(error))
}

/// The outcome of a part whose writer was dropped before settling it: the Session went away.
fn writer_dropped() -> AbortReason {
    AbortReason::error(PlainError {
        message: "Session writer dropped before the commit settled".to_owned(),
    })
}

/// A panic's payload as the error it stands for.
fn panic_reason(panic: Box<dyn Any + Send>) -> AbortReason {
    let message = if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "panic".to_owned()
    };
    AbortReason::error(PlainError { message })
}

/// Yield to the event loop once: work queued before it, such as wait continuations, runs first
/// (`core_thread::hop`).
async fn hop() {
    crate::session::core_thread::hop().await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConversationId, ConversationRecord};
    use chord::context::BACKGROUND_CONTEXT;

    /// What the fake host saw, in order.
    #[derive(Default)]
    struct Log {
        calls: Vec<usize>,
        events: Vec<String>,
        failed: Option<(AbortReason, usize, Vec<usize>)>,
    }

    struct Host {
        log: Mutex<Log>,
        refuse_at: Option<usize>,
        next_seq: Mutex<u64>,
    }

    impl Host {
        fn new(refuse_at: Option<usize>) -> Arc<Self> {
            Arc::new(Self {
                log: Mutex::new(Log::default()),
                refuse_at,
                next_seq: Mutex::new(0),
            })
        }
    }

    #[async_trait]
    impl WriterHost for Host {
        async fn commit(
            &self,
            batches: &[Vec<StorageWrite>],
            receive: &mut (dyn FnMut(usize, Seq) + Send),
            _context: &Context,
        ) -> Result<CommitResult, AbortReason> {
            self.log.lock().calls.push(batches.len());
            tokio::task::yield_now().await;
            let stored = self.refuse_at.unwrap_or(batches.len()).min(batches.len());
            for index in 0..stored {
                let seq = {
                    let mut next = self.next_seq.lock();
                    *next += 1;
                    Seq(*next)
                };
                receive(index, seq);
            }
            Ok(match self.refuse_at {
                Some(_) if stored < batches.len() => CommitResult::Refused {
                    stored,
                    refused: AbortReason::error(PlainError {
                        message: "refused".to_owned(),
                    }),
                },
                _ => CommitResult::Stored { stored },
            })
        }

        fn stored(&self, writes: &[StorageWrite]) {
            self.log
                .lock()
                .events
                .push(format!("stored {}", writes.len()));
        }

        fn publishing(
            &self,
            publish: Box<dyn FnOnce() + Send>,
            _context: &Context,
        ) -> Option<BoxFuture<'static, ()>> {
            publish();
            None
        }

        fn failure(&self) -> Option<AbortReason> {
            self.log
                .lock()
                .failed
                .as_ref()
                .map(|(error, _, _)| error.clone())
        }

        fn fail(&self, error: AbortReason, at: usize, own: &[usize]) {
            let mut log = self.log.lock();
            if log.failed.is_none() {
                log.failed = Some((error, at, own.to_vec()));
            }
        }

        fn report(&self, error: AbortReason, _context: &Context) {
            self.log.lock().events.push(format!("report {error}"));
        }
    }

    fn write(id: u64) -> Vec<StorageWrite> {
        vec![StorageWrite::Conversation {
            value: ConversationRecord {
                id: ConversationId(id),
                parent: None,
                owner: None,
            },
        }]
    }

    fn spec(
        host: &Arc<Host>,
        index: usize,
        writes: Option<Vec<StorageWrite>>,
        key: &str,
    ) -> PartSpec {
        let published = host.clone();
        let discarded = host.clone();
        PartSpec {
            index,
            writes,
            keys: vec![key.to_owned()],
            context: BACKGROUND_CONTEXT.clone(),
            publish: Box::new(move |seq| {
                published
                    .log
                    .lock()
                    .events
                    .push(format!("publish {index} {seq:?}"));
                None
            }),
            discard: Box::new(move || {
                discarded.log.lock().events.push(format!("discard {index}"));
            }),
        }
    }

    /// Run `test` on a core thread of its own, as a Session's writer runs on the Session's core.
    async fn on_core<F>(test: impl FnOnce() -> F + Send + 'static)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let core = crate::session::core_thread::Core::start();
        core.handle().call(move || test().boxed()).await;
    }

    #[tokio::test]
    async fn sends_what_was_admitted_meanwhile_as_one_call_and_publishes_in_line_order() {
        on_core(sends_what_was_admitted_meanwhile).await;
    }

    async fn sends_what_was_admitted_meanwhile() {
        let host = Host::new(None);
        let writer = Writer::new(host.clone());
        let a = writer.admit(spec(&host, 0, Some(write(1)), "a"));
        let b = writer.admit(spec(&host, 1, None, "b"));
        let c = writer.admit(spec(&host, 2, Some(write(2)), "a"));
        assert_eq!(writer.unpublished(), 2);
        assert!(writer.gate("a").is_some());
        assert!(writer.gate("z").is_none());
        let drained = writer.drained().unwrap();
        a.outcome.await.unwrap();
        b.outcome.await.unwrap();
        c.outcome.await.unwrap();
        drained.await;
        assert!(writer.drained().is_none());
        assert_eq!(writer.unpublished(), 0);
        let log = host.log.lock();
        assert_eq!(log.calls, [1, 1]);
        assert_eq!(
            log.events,
            [
                "stored 1",
                "publish 0 Some(1)",
                "publish 1 None",
                "stored 1",
                "publish 2 Some(2)"
            ]
        );
    }

    #[tokio::test]
    async fn fails_the_session_at_a_refused_batch() {
        on_core(fails_at_a_refused_batch).await;
    }

    async fn fails_at_a_refused_batch() {
        let host = Host::new(Some(1));
        let writer = Writer::new(host.clone());
        // Admitted while the first call is in flight, so the second call carries two batches.
        let a = writer.admit(spec(&host, 0, Some(write(1)), "a"));
        let b = writer.admit(spec(&host, 1, Some(write(2)), "b"));
        let c = writer.admit(spec(&host, 2, Some(write(3)), "c"));
        let d = writer.admit(spec(&host, 3, Some(write(4)), "d"));
        a.outcome.await.unwrap();
        b.outcome.await.unwrap();
        let refused = c.outcome.await.unwrap_err();
        assert_eq!(refused.to_string(), "refused");
        let failed = d.outcome.await.unwrap_err();
        assert!(failed.downcast_ref::<SessionFailed>().is_some());
        assert!(writer.drained().is_none());
        assert_eq!(writer.unpublished(), 0);
        let log = host.log.lock();
        assert_eq!(log.calls, [1, 3]);
        let (error, at, own) = log.failed.as_ref().unwrap();
        assert_eq!(error.to_string(), "refused");
        assert_eq!((*at, own.as_slice()), (2, [2].as_slice()));
        assert_eq!(
            log.events,
            [
                "stored 1",
                "publish 0 Some(1)",
                "stored 1",
                "publish 1 Some(2)",
                "discard 2",
                "discard 3"
            ]
        );
    }
}
