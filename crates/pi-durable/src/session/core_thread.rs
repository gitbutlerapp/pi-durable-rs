//! The core thread of a Session and the Harness on it. Rust only: upstream has no file for it, as JavaScript runs all
//! of it on its one thread.
//!
//! PLAN.md, "Harness concurrency", and PORTING.md, "Runtime": a Harness's core (the Session line, the writer, the
//! scheduler, task state, publication, observers) runs on one thread of its own, on a current-thread tokio runtime,
//! whatever runtime its caller uses. Upstream's ordering guarantees come from JavaScript's single thread; here they come
//! from that thread and from how work enters and leaves it:
//! - Every task of the core runs on the core thread, without tokio's cooperative budget
//!   (`tokio::task::unconstrained`): a ready channel or timer never returns `Pending` to make a task yield, so a
//!   section that runs straight through in JavaScript runs straight through here.
//! - A call from another thread enters the core through its inbox and runs there while the caller waits, so it ran
//!   at the call, as a JavaScript call runs its synchronous part at once; the calls of one thread run in the order it
//!   makes them ([`CoreHandle::enter`]). A call made on the core thread (from a tool, hook or observer) runs at once.
//! - Host code run on the core ([`CoreHandle::run`], `SessionImpl::run_on_core`, `Harness::run_on_core`) is a task of
//!   the core: its calls run at once and its continuations are core tasks, so it gets every guarantee upstream's code
//!   on the Session's event loop gets.
//! - A caller on a single-threaded runtime holds the core for each synchronous stretch of its code ([`Segment`]), and
//!   the core hands it the result of a call as JavaScript resumes an `await`: it waits until the woken caller's task
//!   yields again ([`Deliver::send`]). While held, the core runs the calls of that caller's thread and nothing else;
//!   calls from other threads wait until the hold ends ([`Queue::hold`]). What the caller does right after its
//!   `await` therefore comes before the core's next step, as a microtask comes before the next task in JavaScript.
//!   A marker task spawned on the caller's runtime ends the hold when it runs, or when that runtime drops it; no timer
//!   ends it. A caller that blocks its thread on something only another thread's call can bring, while it holds the
//!   core, therefore waits forever: JavaScript code cannot block its thread that way. So does a caller whose
//!   `block_on` returned while it held the core, until the runtime is driven again or dropped. A thread of the
//!   runtime's blocking pool, which runs beside the thread that drives the runtime, holds nothing once a marker showed
//!   which thread that is ([`single_threaded_caller`]).
//! - A caller on a multi-threaded runtime is never waited for. Its task gives no signal when a poll returns, and the
//!   core cannot see its next `await`, so the end of its synchronous stretch cannot be detected; a wait for it would
//!   wait on the caller's progress and deadlock once the caller blocks on something only the core can do. Such a
//!   caller only resumed before the core's next step: its calls after an `await` race with the core's own work
//!   (PORTING.md, "Runtime", the limit for multi-threaded callers).
//! - The runtime polls its local queue (tasks woken on the core thread: the microtasks) before work from other threads
//!   and the drivers (I/O completions, timers: the macrotasks), `global_queue_interval` and `event_interval` set to
//!   their maximum. This is close to JavaScript's split, but no guarantee rests on it: one that spans several tasks
//!   orders them explicitly.
//! - Timers sleep on the runtime the Session was opened on (the shared runtime), and their callbacks run on the core.
//!
//! The thread stops once the Session is dropped or the runtime it was opened on shuts down, as a Session's tasks on
//! that runtime ended with it before; the core's tasks are dropped then. A call into a stopped core blocks no thread:
//! its synchronous part runs on the caller's thread, as nothing else runs on the core any more, and what it would run
//! as a task of the core is dropped, so its result stays pending, as a call into a stopped JavaScript event loop
//! leaves a promise that never settles.

use std::cell::RefCell;
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender};
use std::task::{Context, Poll, Waker};
use std::thread::ThreadId;
#[cfg(test)]
use std::time::Duration;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::runtime::{Builder, Handle, RuntimeFlavor};
use tokio::task::JoinHandle;

/// Stack of the core thread: the futures of a deep task tree are polled on it.
const CORE_STACK_BYTES: usize = 16 * 1024 * 1024;

thread_local! {
    /// The core whose thread this is.
    static CURRENT: RefCell<Option<CoreHandle>> = const { RefCell::new(None) };
    /// The cores this thread holds in its current synchronous stretch ([`Segment`]).
    static SEGMENTS: RefCell<Vec<Segment>> = const { RefCell::new(Vec::new()) };
}

/// The core threads running, by the thread that opened their Session, for tests that check that none is left behind.
#[cfg(feature = "test-hooks")]
static RUNNING: std::sync::LazyLock<Mutex<std::collections::HashMap<ThreadId, usize>>> =
    std::sync::LazyLock::new(Default::default);

/// Rust only, for tests: how many core threads of the Sessions `opener` opened still run. A thread counts from its
/// start until it has dropped its runtime and is about to end.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn running_cores(opener: ThreadId) -> usize {
    RUNNING.lock().get(&opener).copied().unwrap_or(0)
}

/// Counts a core thread in [`RUNNING`] while it lives.
#[cfg(feature = "test-hooks")]
struct Running(ThreadId);

#[cfg(feature = "test-hooks")]
impl Running {
    fn start(opener: ThreadId) -> Running {
        *RUNNING.lock().entry(opener).or_insert(0) += 1;
        Running(opener)
    }
}

#[cfg(feature = "test-hooks")]
impl Drop for Running {
    fn drop(&mut self) {
        let mut running = RUNNING.lock();
        if let Some(count) = running.get_mut(&self.0) {
            *count -= 1;
            if *count == 0 {
                running.remove(&self.0);
            }
        }
    }
}

/// A Session's core thread, owned by the Session: dropping it stops the thread.
pub struct Core {
    handle: CoreHandle,
    _stop: oneshot::Sender<()>,
}

/// A handle to a core thread, for running work on it.
#[derive(Clone)]
pub struct CoreHandle {
    runtime: Handle,
    thread: ThreadId,
    /// The runtime the Session was opened on, where timers sleep; `None` when it was opened outside one.
    shared: Option<Handle>,
    /// The thread the Session was opened on.
    opener: ThreadId,
    inbox: Arc<Inbox>,
}

/// What enters the core from other threads, in the order it was sent.
struct Inbox {
    /// `None` once the core stopped: a message posted then is dropped.
    sender: Mutex<Option<Sender<Message>>>,
    /// Read only on the core thread, by [`pump`] and [`Queue::hold`].
    queue: Mutex<Queue>,
    /// Wakes [`pump`].
    posted: tokio::sync::Notify,
    /// Calls that entered from other threads so far ([`hop`]).
    entered: AtomicU64,
    next_hold: AtomicU64,
    /// What [`flush`] reads to tell whether the core has run everything it can.
    #[cfg(feature = "test-hooks")]
    progress: Progress,
}

/// How far a core got, for [`flush`].
#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct Progress {
    /// Polls of the core's tasks and messages it took from the inbox.
    steps: AtomicU64,
    /// Messages posted to the inbox and not taken yet.
    queued: AtomicU64,
    /// Requests the core sent to SQLite connection threads and has not taken the answer of
    /// (`chord::sqlite::node::track_requests`).
    requests: Arc<std::sync::atomic::AtomicUsize>,
    /// Cleared when the core thread stops.
    running: AtomicBool,
}

#[cfg(feature = "test-hooks")]
impl Progress {
    fn step(&self) {
        self.steps.fetch_add(1, Ordering::SeqCst);
    }

    fn took(&self) {
        self.queued.fetch_sub(1, Ordering::SeqCst);
        self.step();
    }

    /// Whether nothing waits in the inbox or at a SQLite thread.
    fn settled(&self) -> bool {
        self.queued.load(Ordering::SeqCst) == 0 && self.requests.load(Ordering::SeqCst) == 0
    }
}

/// Count a message taken from the inbox, for [`flush`].
fn took(inbox: &Inbox) {
    #[cfg(feature = "test-hooks")]
    inbox.progress.took();
    #[cfg(not(feature = "test-hooks"))]
    let _ = inbox;
}

/// The core's side of the inbox.
struct Queue {
    receiver: Receiver<Message>,
    /// The calls and holds of other threads that came while the core held for one, in the order they came.
    deferred: VecDeque<Message>,
    /// Holds released before they began: a caller's runtime may run the marker that ends its stretch while the hold
    /// that stretch began waits in `deferred`.
    released: HashSet<u64>,
}

enum Message {
    /// A call to run, made on `thread`.
    Entry {
        thread: ThreadId,
        entry: Entry,
    },
    /// Hold the core for the stretch of `thread` until its `Release` comes ([`Queue::hold`]).
    Hold {
        thread: ThreadId,
        id: u64,
    },
    Release(u64),
    /// Wake a task of the core that something on another thread woke ([`Proxied`]).
    Wake(Waker),
}

impl Message {
    /// The thread whose stretch it belongs to; `None` for what the core takes whoever it holds for.
    fn thread(&self) -> Option<ThreadId> {
        match self {
            Message::Entry { thread, .. } | Message::Hold { thread, .. } => Some(*thread),
            Message::Release(_) | Message::Wake(_) => None,
        }
    }
}

/// A call that entered the core from another thread.
type Entry = Box<dyn FnOnce() + Send>;

impl Inbox {
    fn post(&self, message: Message) {
        #[cfg(feature = "test-hooks")]
        self.progress.queued.fetch_add(1, Ordering::SeqCst);
        let refused = {
            let sender = self.sender.lock();
            match &*sender {
                Some(sender) => sender.send(message).err().map(|refused| refused.0),
                None => Some(message),
            }
        };
        match refused {
            // A stopped core takes nothing; an entry dropped here gives its call back to its caller
            // ([`CoreHandle::enter`]). Dropped outside the lock, as the drop may post again.
            Some(refused) => {
                #[cfg(feature = "test-hooks")]
                self.progress.queued.fetch_sub(1, Ordering::SeqCst);
                drop(refused)
            }
            None => self.posted.notify_one(),
        }
    }

    fn hold_id(&self) -> u64 {
        self.next_hold.fetch_add(1, Ordering::SeqCst)
    }

    /// Take nothing more and drop what waits, on the core thread once its runtime stopped.
    fn stop(&self) {
        let sender = self.sender.lock().take();
        drop(sender);
        let waiting: Vec<Message> = {
            let mut queue = self.queue.lock();
            let mut waiting: Vec<Message> = queue.deferred.drain(..).collect();
            waiting.extend(queue.receiver.try_iter());
            waiting
        };
        drop(waiting);
    }
}

/// Run what enters the core while it holds for nobody.
async fn pump(inbox: Arc<Inbox>) {
    loop {
        inbox.posted.notified().await;
        let Some(mut queue) = inbox.queue.try_lock() else {
            continue;
        };
        while let Some(message) = queue.next() {
            took(&inbox);
            match message {
                Message::Entry { entry, .. } => entry(),
                Message::Hold { thread, id } => queue.hold(&inbox, thread, id),
                Message::Release(id) => {
                    queue.released.insert(id);
                }
                Message::Wake(waker) => waker.wake(),
            }
        }
    }
}

impl Queue {
    /// What the core takes next when it holds for nobody: what a hold put off, then what came since.
    fn next(&mut self) -> Option<Message> {
        self.deferred
            .pop_front()
            .or_else(|| self.receiver.try_recv().ok())
    }

    /// Hold the core for the stretch `id` of `thread`: block the core thread, running the calls `thread` makes
    /// meanwhile and putting off those of other threads, until `id` and every hold `thread` began meanwhile are
    /// released.
    fn hold(&mut self, inbox: &Inbox, thread: ThreadId, id: u64) {
        let mut open = Vec::new();
        if !self.released.remove(&id) {
            open.push(id);
        }
        while !open.is_empty() {
            // The holder's messages a hold for another thread put off come first, in the order they came.
            let waiting = self
                .deferred
                .iter()
                .position(|message| message.thread() == Some(thread));
            let message = match waiting {
                Some(at) => self.deferred.remove(at).expect("a deferred message"),
                // The Inbox, and so its sender, lives while the core runs.
                None => match self.receiver.recv() {
                    Ok(message) => message,
                    Err(_) => return,
                },
            };
            if message.thread().is_some_and(|sender| sender != thread) {
                // Still queued for `flush`: it runs once the hold ends.
                self.deferred.push_back(message);
                continue;
            }
            took(inbox);
            match message {
                Message::Entry { entry, .. } => entry(),
                Message::Hold { id, .. } => {
                    if !self.released.remove(&id) {
                        open.push(id);
                    }
                }
                Message::Release(id) => {
                    if let Some(at) = open.iter().position(|open| *open == id) {
                        open.remove(at);
                    } else {
                        self.released.insert(id);
                    }
                }
                // Queued now, run once the hold ends.
                Message::Wake(waker) => waker.wake(),
            }
        }
    }
}

/// Hold the core for the stretch `id` of `thread` ([`Queue::hold`]), from a task of the core, then let [`pump`] run
/// what the hold put off.
fn hold(inbox: &Inbox, thread: ThreadId, id: u64) {
    // The queue is locked only while the pump or a hold runs, both synchronously on this thread and never around a
    // task's poll, so a task finds it free.
    if let Some(mut queue) = inbox.queue.try_lock() {
        queue.hold(inbox, thread, id);
        if !queue.deferred.is_empty() {
            inbox.posted.notify_one();
        }
    }
}

/// Releases hold `id` when dropped: with the task that marks the end of a caller's stretch on a single-threaded
/// runtime, run or dropped with that runtime.
struct Release {
    inbox: Arc<Inbox>,
    id: u64,
    ended: Option<Arc<AtomicBool>>,
}

impl Drop for Release {
    fn drop(&mut self) {
        if let Some(ended) = &self.ended {
            ended.store(true, Ordering::SeqCst);
        }
        self.inbox.post(Message::Release(self.id));
    }
}

/// The thread each single-threaded runtime ran its last task on: the one that drives it. A thread of its blocking pool
/// (`spawn_blocking`) is in its context too, but runs beside it.
static DRIVERS: std::sync::LazyLock<
    Mutex<std::collections::HashMap<tokio::runtime::Id, ThreadId>>,
> = std::sync::LazyLock::new(Default::default);

/// The caller's runtime when it is a single-threaded one that the caller's thread drives: there a task spawned now
/// runs once the caller's task yields and the tasks woken before it ran. A runtime none of whose tasks ran yet counts
/// as driven by the caller.
fn single_threaded_caller() -> Option<Handle> {
    let caller = Handle::try_current()
        .ok()
        .filter(|caller| caller.runtime_flavor() == RuntimeFlavor::CurrentThread)?;
    let driver = DRIVERS.lock().get(&caller.id()).copied();
    match driver {
        Some(driver) if driver != std::thread::current().id() => None,
        _ => Some(caller),
    }
}

/// The end of a caller's stretch on the single-threaded runtime `caller`: releases the hold once the caller's task
/// yields. A runtime that shut down drops the task at once, which releases it too.
fn release_when_yielded(caller: &Handle, release: Release) {
    let runtime = caller.id();
    drop(caller.spawn(async move {
        DRIVERS.lock().insert(runtime, std::thread::current().id());
        drop(release)
    }));
}

impl Core {
    /// Start a core thread. Called once per Session, from the runtime it is opened on.
    pub fn start() -> Core {
        let shared = Handle::try_current().ok();
        let (stop, stopped) = oneshot::channel::<()>();
        // Stops the core when the opening runtime shuts down and drops its tasks.
        let (guard, unguarded) = oneshot::channel::<()>();
        let (ready, started) = std::sync::mpsc::sync_channel::<(Handle, ThreadId)>(1);
        let opener = std::thread::current().id();
        let (sender, receiver) = std::sync::mpsc::channel();
        let inbox = Arc::new(Inbox {
            sender: Mutex::new(Some(sender)),
            queue: Mutex::new(Queue {
                receiver,
                deferred: VecDeque::new(),
                released: HashSet::new(),
            }),
            posted: tokio::sync::Notify::new(),
            entered: AtomicU64::new(0),
            next_hold: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            progress: Progress {
                running: AtomicBool::new(true),
                ..Progress::default()
            },
        });
        let handle_shared = shared.clone();
        let handle_inbox = inbox.clone();
        std::thread::Builder::new()
            .name("pi-durable-core".to_owned())
            .stack_size(CORE_STACK_BYTES)
            .spawn(move || {
                #[cfg(feature = "test-hooks")]
                let _running = Running::start(opener);
                let runtime = Builder::new_current_thread()
                    .enable_all()
                    .global_queue_interval(u32::MAX)
                    .event_interval(u32::MAX)
                    .build()
                    .expect("the core runtime builds");
                let handle = CoreHandle {
                    runtime: runtime.handle().clone(),
                    thread: std::thread::current().id(),
                    shared: handle_shared,
                    opener,
                    inbox: handle_inbox,
                };
                CURRENT.with(|current| *current.borrow_mut() = Some(handle.clone()));
                #[cfg(feature = "test-hooks")]
                chord::sqlite::node::track_requests(Some(handle.inbox.progress.requests.clone()));
                let _ = ready.send((handle.runtime.clone(), handle.thread));
                // Not proxied: the inbox wakes it.
                runtime.spawn(tokio::task::unconstrained(pump(handle.inbox.clone())));
                runtime.block_on(async move {
                    futures::future::select(stopped, unguarded).await;
                });
                // From here on a call runs on its caller's thread ([`CoreHandle::enter`]).
                handle.inbox.stop();
                #[cfg(feature = "test-hooks")]
                let stopped = handle.inbox.clone();
                drop(handle);
                // Dropping the runtime drops the core's tasks, on this thread, with `CURRENT` still set.
                drop(runtime);
                #[cfg(feature = "test-hooks")]
                stopped.progress.running.store(false, Ordering::SeqCst);
                CURRENT.with(|current| current.borrow_mut().take());
            })
            .expect("the core thread starts");
        let (runtime, thread) = started.recv().expect("the core thread starts");
        #[cfg(feature = "test-hooks")]
        if let Some(shared) = &shared {
            CORES
                .lock()
                .push((shared.id(), runtime.clone(), Arc::downgrade(&inbox)));
        }
        if let Some(shared) = &shared {
            // Ends once the core stopped, so a dropped Session leaves no task behind on the shared runtime.
            shared.spawn(async move {
                let mut guard = guard;
                guard.cancellation().await;
            });
        } else {
            // Only the Session's drop stops it.
            std::mem::forget(guard);
        }
        Core {
            handle: CoreHandle {
                runtime,
                thread,
                shared,
                opener,
                inbox,
            },
            _stop: stop,
        }
    }

    pub fn handle(&self) -> &CoreHandle {
        &self.handle
    }
}

impl CoreHandle {
    /// The core whose thread the caller runs on, if it runs on one.
    pub fn current() -> Option<CoreHandle> {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// Whether the caller runs on this core: on its thread, or in a call into it after it stopped
    /// ([`CoreHandle::run_stopped`]), whose calls into the core run inline too.
    pub fn on_core(&self) -> bool {
        std::thread::current().id() == self.thread
            || CURRENT.with(|current| {
                current
                    .borrow()
                    .as_ref()
                    .is_some_and(|current| Arc::ptr_eq(&current.inbox, &self.inbox))
            })
    }

    /// Spawn a task of the core, without tokio's cooperative budget. From the core thread it joins the local queue
    /// behind the tasks woken before it; from another thread it enters once the core has run what it has. On a stopped
    /// core the task is dropped at once.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.runtime.spawn(tokio::task::unconstrained(Proxied {
            future,
            proxy: None,
            inbox: self.inbox.clone(),
        }))
    }

    /// Run host code on the core: `work` is called on the core and the future it returns runs as a task of the core,
    /// so every call it makes into the Session or Harness runs at once and every continuation of its awaits is a task
    /// of the core. It gets every guarantee of PORTING.md, "Ordering guarantees", as upstream's code on the Session's
    /// event loop does, whatever runtime the caller uses. Only the caller's own continuation, after it awaited the
    /// result, runs off the core. On the core, `work` runs as part of the caller.
    pub fn run<R, F, Fut>(&self, work: F) -> BoxFuture<'static, R>
    where
        R: Send + 'static,
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = R> + Send + 'static,
    {
        self.call(move || work().boxed())
    }

    /// Run a call on the core: at once on the core thread; from another thread, its synchronous part `call` runs on the
    /// core as [`CoreHandle::enter`] runs it, and the future it returns as a task of the core, whose result reaches
    /// the caller as [`Deliver::send`] hands it over. A panic in the call resumes in the caller. The call runs whether
    /// or not the result is polled, as a JavaScript promise chain does.
    pub fn call<R: Send + 'static>(
        &self,
        call: impl FnOnce() -> BoxFuture<'static, R> + Send + 'static,
    ) -> BoxFuture<'static, R> {
        if self.on_core() {
            return call();
        }
        let core = self.clone();
        self.enter(move || {
            let (deliver, delivered) = delivery(core.inbox.clone());
            let future = call();
            drop(core.spawn(async move {
                // A core that stops drops `deliver`, and the caller waits forever, as for a promise that never
                // settles.
                let result = AssertUnwindSafe(future).catch_unwind().await;
                // The caller's continuation is a microtask queued at the resolution: the ones queued before it, such
                // as a document sweep the call's end queued, and the chains they go on with, run first.
                microtask().await;
                deliver.send(result);
            }));
            delivered.boxed()
        })
    }

    /// Run a synchronous call on the core and return its result, as [`CoreHandle::enter`] does.
    pub fn call_sync<R: Send + 'static>(&self, call: impl FnOnce() -> R + Send + 'static) -> R {
        self.enter(call)
    }

    /// Run `call` on the core and return its result: at once on the core thread. From another thread, the call
    /// enters the core's inbox and the caller waits while the core runs it, so it ran at the call. A panic in the
    /// call resumes in the caller. Once the core stopped, the call runs on the caller's thread ([`CoreHandle::run_stopped`]).
    ///
    /// A caller on a single-threaded runtime holds the core from its first call until its task yields ([`Segment`]).
    pub fn enter<R: Send + 'static>(&self, call: impl FnOnce() -> R + Send + 'static) -> R {
        if self.on_core() {
            return call();
        }
        self.inbox.entered.fetch_add(1, Ordering::SeqCst);
        Segment::hold(self);
        // The entry takes the call when it runs; one the core drops unrun leaves it here.
        let call = Arc::new(Mutex::new(Some(call)));
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let posted = call.clone();
        self.inbox.post(Message::Entry {
            thread: std::thread::current().id(),
            entry: Box::new(move || {
                let Some(call) = posted.lock().take() else {
                    return;
                };
                let _ = sender.send(catch_unwind(AssertUnwindSafe(call)));
            }),
        });
        match receiver.recv() {
            Ok(Ok(result)) => result,
            Ok(Err(panic)) => resume_unwind(panic),
            Err(_) => {
                let call = call
                    .lock()
                    .take()
                    .expect("a call the core dropped unrun is still there");
                self.run_stopped(call)
            }
        }
    }

    /// Run a call into a stopped core on the caller's thread: nothing else runs on the core any more, so nothing can
    /// interleave with it. The core is the current one meanwhile, so what the call spawns on it is dropped at once, as
    /// a stopped event loop never runs what is queued on it.
    fn run_stopped<R>(&self, call: impl FnOnce() -> R) -> R {
        struct Restore(Option<CoreHandle>);
        impl Drop for Restore {
            fn drop(&mut self) {
                let previous = self.0.take();
                CURRENT.with(|current| *current.borrow_mut() = previous);
            }
        }
        let _restore = Restore(CURRENT.with(|current| current.replace(Some(self.clone()))));
        call()
    }

    /// The runtime timers sleep on: the one the Session was opened on, else the core's own.
    pub fn shared(&self) -> &Handle {
        self.shared.as_ref().unwrap_or(&self.runtime)
    }
}

/// A core held by a caller on a single-threaded runtime for one synchronous stretch of its code: from its first call
/// until its task yields, the core runs the calls of its thread and nothing else, as nothing runs in JavaScript
/// between the calls of one synchronous stretch of code. A task spawned on the caller's runtime at the first call ends
/// it.
struct Segment {
    core: ThreadId,
    ended: Arc<AtomicBool>,
}

impl Segment {
    /// Hold `core` for the caller's current stretch, if it runs on a single-threaded runtime and does not yet.
    fn hold(core: &CoreHandle) {
        let Some(caller) = single_threaded_caller() else {
            return;
        };
        let held = SEGMENTS.with(|segments| {
            let mut segments = segments.borrow_mut();
            segments.retain(|segment| !segment.ended.load(Ordering::SeqCst));
            segments.iter().any(|segment| segment.core == core.thread)
        });
        if held {
            return;
        }
        let id = core.inbox.hold_id();
        let ended = Arc::new(AtomicBool::new(false));
        core.inbox.post(Message::Hold {
            thread: std::thread::current().id(),
            id,
        });
        SEGMENTS.with(|segments| {
            segments.borrow_mut().push(Segment {
                core: core.thread,
                ended: ended.clone(),
            })
        });
        release_when_yielded(
            &caller,
            Release {
                inbox: core.inbox.clone(),
                id,
                ended: Some(ended),
            },
        );
    }
}

/// The result of a call from another thread ([`CoreHandle::call`]): the core sends it, the caller polls it.
struct Slot<R> {
    result: Option<std::thread::Result<R>>,
    waker: Option<Waker>,
    /// The single-threaded runtime of the caller's last poll and the thread it polled on, if it was one.
    caller: Option<(Handle, ThreadId)>,
}

struct Deliver<R> {
    slot: Arc<Mutex<Slot<R>>>,
    inbox: Arc<Inbox>,
}

/// The caller's side of a call's result.
struct Delivered<R> {
    slot: Arc<Mutex<Slot<R>>>,
}

fn delivery<R>(inbox: Arc<Inbox>) -> (Deliver<R>, Delivered<R>) {
    let slot = Arc::new(Mutex::new(Slot {
        result: None,
        waker: None,
        caller: None,
    }));
    (
        Deliver {
            slot: slot.clone(),
            inbox,
        },
        Delivered { slot },
    )
}

impl<R> Deliver<R> {
    /// Hand the result to the caller, on the core, in the task that ran the call. One that waits for it is woken. A
    /// caller on a single-threaded runtime then holds the core until its task yields again ([`Queue::hold`]); one on a
    /// multi-threaded runtime is not waited for (the module header says why).
    fn send(self, result: std::thread::Result<R>) {
        let (waker, caller) = {
            let mut slot = self.slot.lock();
            slot.result = Some(result);
            (slot.waker.take(), slot.caller.take())
        };
        let Some(waker) = waker else { return };
        waker.wake();
        let Some((caller, thread)) = caller else {
            return;
        };
        let id = self.inbox.hold_id();
        // The woken task runs before this marker, as both queue on the caller's runtime from this thread in this order.
        release_when_yielded(
            &caller,
            Release {
                inbox: self.inbox.clone(),
                id,
                ended: None,
            },
        );
        hold(&self.inbox, thread, id);
    }
}

impl<R> Future for Delivered<R> {
    type Output = R;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<R> {
        let mut slot = self.slot.lock();
        if let Some(result) = slot.result.take() {
            drop(slot);
            return match result {
                Ok(result) => Poll::Ready(result),
                Err(panic) => resume_unwind(panic),
            };
        }
        slot.waker = Some(context.waker().clone());
        slot.caller = single_threaded_caller().map(|caller| (caller, std::thread::current().id()));
        Poll::Pending
    }
}

impl<R> Drop for Delivered<R> {
    /// A caller that dropped the result waits for nothing: the core neither wakes nor holds for it.
    fn drop(&mut self) {
        let mut slot = self.slot.lock();
        slot.waker = None;
        slot.caller = None;
    }
}

/// The thread that opened the Session whose core the caller runs on, else the caller's own: what a test's spy is keyed
/// by, so a test's hook reaches only the Sessions it opened.
pub fn opener_thread() -> ThreadId {
    CoreHandle::current().map_or_else(|| std::thread::current().id(), |core| core.opener)
}

/// Run the hook `spies` holds for the thread that opened the caller's Session (`opener_thread`), if any. The hook runs
/// outside the lock, so it may set or clear a spy itself; a hook it set replaces it.
#[cfg(feature = "test-hooks")]
pub fn run_spy<H, R>(
    spies: &parking_lot::Mutex<std::collections::HashMap<ThreadId, H>>,
    run: impl FnOnce(&mut H) -> R,
) -> Option<R> {
    let thread = opener_thread();
    let mut hook = spies.lock().remove(&thread)?;
    let result = run(&mut hook);
    spies.lock().entry(thread).or_insert(hook);
    Some(result)
}

/// Spawn a task of the core the caller runs on, as [`CoreHandle::spawn`]. Off a core thread (a Session used without
/// one, which is a bug) it spawns on the current runtime.
pub fn spawn_on_core<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match CoreHandle::current() {
        Some(core) => core.spawn(future),
        None => {
            debug_assert!(false, "core work ran off its core thread");
            tokio::spawn(tokio::task::unconstrained(future))
        }
    }
}

/// Await a core task as its caller would await the call: a panic resumes in the caller; a task cancelled because the
/// core stopped never resolves, as nothing is left to poll it then.
pub fn join<R: Send + 'static>(handle: JoinHandle<R>) -> BoxFuture<'static, R> {
    async move {
        match handle.await {
            Ok(result) => result,
            Err(error) => match error.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                Err(_) => futures::future::pending().await,
            },
        }
    }
    .boxed()
}

/// Run `future` up to its first wait now, as a JavaScript async function runs up to its first `await` at its call,
/// and return the rest. It is polled once with a waker that does nothing; the caller's first poll registers its own
/// waker, and every future rechecks its state when polled, so no wakeup is lost.
pub fn start_now<'a, T: Send + 'a>(
    future: impl Future<Output = T> + Send + 'a,
) -> BoxFuture<'a, T> {
    let mut future = future.boxed();
    let mut poll_context = Context::from_waker(futures::task::noop_waker_ref());
    match future.as_mut().poll(&mut poll_context) {
        Poll::Ready(value) => futures::future::ready(value).boxed(),
        Poll::Pending => future,
    }
}

/// [`start_now`] for a `'static` future, which then runs on by itself, as a JavaScript async function runs to its end
/// whether or not its caller awaits it: a future still pending after the first poll goes on as a task of the core, and
/// the returned future waits for that task. Off a core thread it returns the rest as [`start_now`] does.
pub fn start_on_core<T: Send + 'static>(
    future: impl Future<Output = T> + Send + 'static,
) -> BoxFuture<'static, T> {
    let mut future = future.boxed();
    let mut poll_context = Context::from_waker(futures::task::noop_waker_ref());
    match future.as_mut().poll(&mut poll_context) {
        Poll::Ready(value) => futures::future::ready(value).boxed(),
        Poll::Pending => match CoreHandle::current() {
            Some(core) => join(core.spawn(future)),
            None => future,
        },
    }
}

/// A task of the core whose wakeups from other threads enter through the inbox ([`Message::Wake`]), so the tasks one
/// event on another thread wakes (such as a promise two handlers await, resolved by a host) join the core's queue
/// together and in order, as the continuations a JavaScript resolution queues do, and after what the core runs now.
struct Proxied<F> {
    future: F,
    proxy: Option<(Arc<WakeProxy>, Waker)>,
    inbox: Arc<Inbox>,
}

struct WakeProxy {
    waker: Mutex<Waker>,
    inbox: Arc<Inbox>,
    core: ThreadId,
}

impl std::task::Wake for WakeProxy {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let waker = self.waker.lock().clone();
        if std::thread::current().id() == self.core {
            waker.wake();
        } else {
            self.inbox.post(Message::Wake(waker));
        }
    }
}

impl<F: Future> Future for Proxied<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        // SAFETY: `future` is never moved out of the pinned `Proxied`; the other fields are not pinned.
        let this = unsafe { self.get_unchecked_mut() };
        let proxied = match &this.proxy {
            Some((proxy, proxied)) => {
                let mut waker = proxy.waker.lock();
                if !waker.will_wake(context.waker()) {
                    *waker = context.waker().clone();
                }
                proxied.clone()
            }
            None => {
                let proxy = Arc::new(WakeProxy {
                    waker: Mutex::new(context.waker().clone()),
                    inbox: this.inbox.clone(),
                    core: std::thread::current().id(),
                });
                let proxied = Waker::from(proxy.clone());
                this.proxy = Some((proxy, proxied.clone()));
                proxied
            }
        };
        #[cfg(feature = "test-hooks")]
        this.inbox.progress.step();
        let mut proxied_context = Context::from_waker(&proxied);
        unsafe { Pin::new_unchecked(&mut this.future) }.poll(&mut proxied_context)
    }
}

/// `await promise` for a promise `future` stands for: a JavaScript `await` resumes a microtask after the promise
/// settled, also when it was settled already, while a Rust future that is ready at its first poll goes on at once.
/// Here the caller yields one microtask in that case; a future that was pending resumes from its wakeup, queued when it
/// settled, as in JavaScript.
pub async fn promise<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let ready = std::future::poll_fn(|context| {
        Poll::Ready(match future.as_mut().poll(context) {
            Poll::Ready(value) => Some(value),
            Poll::Pending => None,
        })
    })
    .await;
    match ready {
        Some(value) => {
            microtask().await;
            value
        }
        None => future.await,
    }
}

/// `await Promise.resolve()`: let the tasks already queued on the core run (the microtasks queued before), then go on,
/// ahead of work from other threads, I/O completions and timers. The task wakes itself once, which puts it at the end
/// of the core's local queue.
pub async fn microtask() {
    struct Once(bool);
    impl std::future::Future for Once {
        type Output = ();
        fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
            if self.0 {
                return Poll::Ready(());
            }
            self.0 = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    }
    Once(false).await;
}

/// `setImmediate`: go on once everything the core can run now has run. Tokio's `yield_now` resumes a task only after
/// the local queue is empty, the calls from other threads have run and the drivers were polled (I/O completions and
/// timers due), which on the core's runtime is everything a macrotask comes after.
pub async fn macrotask() {
    tokio::task::yield_now().await;
}

/// Upstream writer's `hop()`, a macrotask between two publications, so what the first resolves runs before the second
/// is published. The callers of calls it resolved resume within it, as [`Delivered`] hands their results over. A
/// continuation that awaits something else the core resolves (such as a Session's `closed()`) is woken only: on a
/// single-threaded host runtime (the one the Session was opened on) the hop also lets that runtime run what it has
/// queued, and then runs on the core what it called, until a round brings nothing new to the core.
pub async fn hop() {
    let Some(core) = CoreHandle::current() else {
        macrotask().await;
        return;
    };
    let host = core
        .shared
        .clone()
        .filter(|host| host.runtime_flavor() == RuntimeFlavor::CurrentThread);
    loop {
        let entered = core.inbox.entered.load(Ordering::SeqCst);
        macrotask().await;
        let Some(host) = &host else { return };
        let (ran, done) = oneshot::channel::<()>();
        drop(host.spawn(async move {
            let _ = ran.send(());
        }));
        // A host runtime that shut down dropped the marker: nothing more comes from it.
        let _ = done.await;
        macrotask().await;
        if core.inbox.entered.load(Ordering::SeqCst) == entered {
            return;
        }
    }
}

/// `detach` as a caller on any thread may call it: on the core, at once there, else as a call on the core that the
/// caller waits for, so nothing is delivered to what it detached once it returns.
pub fn detach_on_core(core: &CoreHandle, detach: crate::types::Detach) -> crate::types::Detach {
    let core = core.clone();
    std::sync::Arc::new(move || {
        let detach = detach.clone();
        core.call_sync(move || detach());
    })
}

/// [`detach_on_core`] on the core the caller runs on, for a detach the core creates and hands to a host; `detach` itself
/// off a core.
pub fn detach_here(detach: crate::types::Detach) -> crate::types::Detach {
    match CoreHandle::current() {
        Some(core) => detach_on_core(&core, detach),
        None => detach,
    }
}

/// A synchronous listener the core gives a host, which may call it on any thread: on the core it runs at once, from
/// another thread as a call on the core that the caller waits for, so it has run when the host's call returns, as
/// upstream's synchronous listener has.
pub fn listener_on_core(
    core: &CoreHandle,
    listener: std::sync::Arc<dyn Fn() + Send + Sync>,
) -> std::sync::Arc<dyn Fn() + Send + Sync> {
    let core = core.clone();
    std::sync::Arc::new(move || {
        let listener = listener.clone();
        core.call_sync(move || listener());
    })
}

/// The start of a method of the core's public API: when the caller runs on another thread, the rest of the method is a
/// call on `core` ([`CoreHandle::call`]) and the method returns its future. `this` is bound to `owned`, and each name
/// in `[...]` to an owned copy of the reference it names; owned arguments move into the call.
#[macro_export]
macro_rules! off_core {
    ($core:expr, $this:ident = $owned:expr, [$($arg:ident),*] => $call:expr) => {
        let core = $core;
        if !core.on_core() {
            let core = core.clone();
            let $this = $owned;
            $(let $arg = ::std::borrow::ToOwned::to_owned($arg);)*
            return core.call(move || $call);
        }
    };
}

/// [`off_core!`] for a synchronous method: from another thread, the call runs on `core` and the caller waits for it
/// ([`CoreHandle::call_sync`]).
#[macro_export]
macro_rules! off_core_sync {
    ($core:expr, $this:ident = $owned:expr, [$($arg:ident),*] => $call:expr) => {
        let core = $core;
        if !core.on_core() {
            let core = core.clone();
            let $this = $owned;
            $(let $arg = ::std::borrow::ToOwned::to_owned($arg);)*
            return core.call_sync(move || $call);
        }
    };
}

/// The cores started so far: the id of the runtime each Session was opened on, the core's runtime and its inbox, for
/// [`flush`].
#[cfg(feature = "test-hooks")]
#[allow(clippy::type_complexity)]
static CORES: Mutex<Vec<(tokio::runtime::Id, Handle, std::sync::Weak<Inbox>)>> =
    Mutex::new(Vec::new());

/// Rounds of [`flush`] in a row in which no core made progress, after which it resolves.
#[cfg(feature = "test-hooks")]
const FLUSH_QUIET_ROUNDS: usize = 3;

/// Rounds of [`flush`] at most, so a core that never runs out of work fails the test instead of hanging it.
#[cfg(feature = "test-hooks")]
const FLUSH_ROUNDS: usize = 100_000;

/// Upstream tests' `flush()` (`setTimeout(resolve, 0)`), for tests: resolve once the cores of the Sessions opened on
/// the caller's runtime have run everything they can, and the caller's runtime what they handed it. Each round waits
/// until every such core is idle ([`idle`]), then lets the caller's runtime run what is ready (`yield_now`); the flush
/// resolves after [`FLUSH_QUIET_ROUNDS`] rounds in a row in which no core polled a task or took a message. What waits
/// on the test, on a timer that is not due, or on I/O other than SQLite stays pending, as it does across upstream's
/// flush. SQLite requests count as work, as node:sqlite answers them synchronously upstream. The caller's runtime
/// keeps running meanwhile, so a paused clock does not advance. No sleep: the result does not depend on timing.
#[cfg(feature = "test-hooks")]
pub async fn flush() {
    let runtime = Handle::try_current().ok().map(|handle| handle.id());
    let mut quiet = 0;
    for _ in 0..FLUSH_ROUNDS {
        let cores = runtime.map(cores_of).unwrap_or_default();
        for (core, inbox) in &cores {
            idle(core, inbox).await;
        }
        let steps = steps_of(&cores);
        tokio::task::yield_now().await;
        if steps_of(&cores) == steps && cores.iter().all(|(_, inbox)| inbox.progress.settled()) {
            quiet += 1;
            if quiet == FLUSH_QUIET_ROUNDS {
                return;
            }
        } else {
            quiet = 0;
        }
    }
    panic!("flush: a Session core never ran out of work");
}

/// The running cores of the Sessions opened on runtime `id`.
#[cfg(feature = "test-hooks")]
fn cores_of(id: tokio::runtime::Id) -> Vec<(Handle, Arc<Inbox>)> {
    let mut cores = CORES.lock();
    cores.retain(|(_, _, inbox)| {
        inbox
            .upgrade()
            .is_some_and(|inbox| inbox.progress.running.load(Ordering::SeqCst))
    });
    cores
        .iter()
        .filter(|(runtime, _, _)| *runtime == id)
        .filter_map(|(_, core, inbox)| Some((core.clone(), inbox.upgrade()?)))
        .collect()
}

#[cfg(feature = "test-hooks")]
fn steps_of(cores: &[(Handle, Arc<Inbox>)]) -> u64 {
    cores
        .iter()
        .map(|(_, inbox)| inbox.progress.steps.load(Ordering::SeqCst))
        .sum()
}

/// Wait until the core is idle: a full turn of its queue ([`macrotask`]) polled none of its tasks and took no
/// message, and nothing waits in its inbox or at a SQLite thread. The probe is a task of the core's runtime that is not
/// one of the core's tasks, so its own polls do not count. The caller's runtime keeps running meanwhile.
#[cfg(feature = "test-hooks")]
async fn idle(core: &Handle, inbox: &Arc<Inbox>) {
    let (done, finished) = oneshot::channel::<()>();
    let probed = inbox.clone();
    drop(core.spawn(async move {
        loop {
            let steps = probed.progress.steps.load(Ordering::SeqCst);
            macrotask().await;
            if probed.progress.steps.load(Ordering::SeqCst) == steps && probed.progress.settled() {
                break;
            }
        }
        let _ = done.send(());
    }));
    let mut finished = std::pin::pin!(finished);
    // A core that stops drops the probe, which ends the wait too.
    while futures::poll!(finished.as_mut()).is_pending() {
        tokio::task::yield_now().await;
    }
}

/// Wait until `check` holds, for at most 10 s of real time, for what a test awaits that runs on a core: the check
/// runs on the caller's runtime between yields, so the core and the timers due on that runtime go on meanwhile. A
/// paused clock does not advance while it waits.
#[cfg(test)]
#[track_caller]
pub(crate) fn eventually(check: impl Fn() -> bool) -> impl Future<Output = ()> {
    let location = std::panic::Location::caller();
    eventually_at(location, move || futures::future::ready(check()))
}

/// [`eventually`] with an async `check`.
#[cfg(test)]
#[track_caller]
pub(crate) fn eventually_async<F: Future<Output = bool>>(
    check: impl Fn() -> F,
) -> impl Future<Output = ()> {
    eventually_at(std::panic::Location::caller(), check)
}

#[cfg(test)]
async fn eventually_at<F: Future<Output = bool>>(
    location: &'static std::panic::Location<'static>,
    check: impl Fn() -> F,
) {
    let start = std::time::Instant::now();
    while !check().await {
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "condition not reached (eventually at {location})"
        );
        tokio::task::yield_now().await;
    }
}

/// Await `future`, which waits for work on a core, without letting a paused clock advance meanwhile. Tokio advances a
/// paused clock to the next timer whenever the runtime has nothing to run, and the core's work does not count: a test
/// on a paused clock that awaits the core would fire the Session's timers, which sleep on the test's runtime, while
/// the core still runs. Yields to the caller's runtime between polls, which keeps it busy.
#[cfg(test)]
pub(crate) async fn steady<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(value) = futures::poll!(future.as_mut()) {
            return value;
        }
        tokio::task::yield_now().await;
    }
}
