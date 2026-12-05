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
//! - The result of a call from another thread is handed over as soon as the core settles it: the task that ran the
//!   call stores the result and wakes the caller before the core takes its next step ([`Deliver::send`]). That is the
//!   one promise a caller outside the core gets, whatever runtime it uses: it was resumed (its result ready, its task
//!   woken) before the core's next step. When its continuation then runs, and the calls it makes after its `await`,
//!   race with the core's own work. The core never waits for a caller's progress: tokio gives no signal when a task's
//!   poll returns, so such a wait could only end on the caller's next poll or on a timer, and the first stalls the core
//!   for as long as the caller's runtime is not driven while the second makes the order depend on timing. Host code
//!   that needs upstream's order of continuations runs on the core with `run_on_core` (PORTING.md, "Runtime").
//! - SQLite runs at the call: the core waits for the connection thread's answer (`chord::sqlite::node`), as
//!   node:sqlite's synchronous calls block Node's thread, and the operation's future settles in the promise jobs
//!   upstream's does. How far the core got when a commit is stored and published is then the same count of jobs every
//!   time, whatever the speed of the connection thread: with an answer that came whenever the connection thread was
//!   done, crash::nested_tools_park reserved two tasks in one commit about once in 360 runs under load, where upstream
//!   reserves them in two.
//! - The runtime polls its local queue (tasks woken on the core thread: the microtasks) before work from other threads
//!   and the drivers (I/O completions, timers: the macrotasks), `global_queue_interval` and `event_interval` set to
//!   their maximum. This is close to JavaScript's split, but no guarantee rests on it: one that spans several tasks
//!   orders them explicitly.
//! - Timers sleep on the core's own runtime and call back on the core, as upstream's `setTimeout` fires on the event
//!   loop that always runs. Nothing a Session needs runs on the runtime it was opened on: a caller may keep that
//!   runtime idle (a `block_on` that returned) and the Session goes on. That runtime only runs a guard task that ends
//!   the core when the runtime shuts down.
//!
//! The thread stops once the Session is dropped or the runtime it was opened on shuts down, as a Session's tasks on
//! that runtime ended with it before; the core's tasks are dropped then. A call into a stopped core blocks no thread:
//! its synchronous part runs on the caller's thread, as nothing else runs on the core any more, and what it would run
//! as a task of the core is dropped, so its result stays pending, as a call into a stopped JavaScript event loop
//! leaves a promise that never settles.

use std::cell::RefCell;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::Arc;
#[cfg(feature = "test-hooks")]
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
use tokio::runtime::{Builder, Handle};
use tokio::task::JoinHandle;

/// Stack of the core thread: the futures of a deep task tree are polled on it.
const CORE_STACK_BYTES: usize = 16 * 1024 * 1024;

thread_local! {
    /// The core whose thread this is.
    static CURRENT: RefCell<Option<CoreHandle>> = const { RefCell::new(None) };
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
    /// The runtime the Session was opened on, which [`flush`] groups cores by; `None` when it was opened outside one.
    #[cfg(feature = "test-hooks")]
    shared: Option<Handle>,
    /// The thread the Session was opened on.
    opener: ThreadId,
    inbox: Arc<Inbox>,
}

/// What enters the core from other threads, in the order it was sent.
struct Inbox {
    /// `None` once the core stopped: a message posted then is dropped.
    sender: Mutex<Option<Sender<Message>>>,
    /// Read only on the core thread, by [`pump`] and [`Inbox::stop`].
    receiver: Mutex<Receiver<Message>>,
    /// Wakes [`pump`].
    posted: tokio::sync::Notify,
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
    /// SQLite operations the core queued behind a transaction and that have not settled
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

enum Message {
    /// A call to run.
    Entry(Entry),
    /// Wake a task of the core that something on another thread woke ([`Proxied`]).
    Wake(Waker),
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

    /// Take nothing more and drop what waits, on the core thread once its runtime stopped.
    fn stop(&self) {
        let sender = self.sender.lock().take();
        drop(sender);
        let waiting: Vec<Message> = self.receiver.lock().try_iter().collect();
        drop(waiting);
    }
}

/// Run what enters the core from other threads, in the order it came.
async fn pump(inbox: Arc<Inbox>) {
    loop {
        inbox.posted.notified().await;
        // Locked only around the take: a call it runs may post again.
        while let Some(message) = {
            let receiver = inbox.receiver.lock();
            receiver.try_recv().ok()
        } {
            took(&inbox);
            crate::core_trace!(
                "pump {}",
                match &message {
                    Message::Entry(_) => "entry",
                    Message::Wake(_) => "wake",
                }
            );
            match message {
                Message::Entry(entry) => entry(),
                Message::Wake(waker) => waker.wake(),
            }
        }
    }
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
            receiver: Mutex::new(receiver),
            posted: tokio::sync::Notify::new(),
            #[cfg(feature = "test-hooks")]
            progress: Progress {
                running: AtomicBool::new(true),
                ..Progress::default()
            },
        });
        #[cfg(feature = "test-hooks")]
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
                    #[cfg(feature = "test-hooks")]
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
                #[cfg(feature = "test-hooks")]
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

    /// [`CoreHandle::spawn`] as a chord watch's `queueMicrotask` and a tool's `Progress` writer: the watches the core
    /// hands to hosts deliver on the core, and a tool's progress commits start there, whatever thread starts or marks
    /// them, and need no runtime on that thread.
    pub fn watch_spawn(&self) -> chord::watch::Spawn {
        let core = self.clone();
        Arc::new(move |task| drop(core.spawn(task)))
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
            let (deliver, delivered) = delivery();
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
    pub fn enter<R: Send + 'static>(&self, call: impl FnOnce() -> R + Send + 'static) -> R {
        if self.on_core() {
            return call();
        }
        // The entry takes the call when it runs; one the core drops unrun leaves it here.
        let call = Arc::new(Mutex::new(Some(call)));
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let posted = call.clone();
        self.inbox.post(Message::Entry(Box::new(move || {
            let Some(call) = posted.lock().take() else {
                return;
            };
            let _ = sender.send(catch_unwind(AssertUnwindSafe(call)));
        })));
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

    /// The core's own runtime, where its timers sleep ([`crate::timers::native_timer`]): nothing a Session needs runs
    /// on the runtime it was opened on, so a caller that keeps that runtime idle stalls nothing.
    pub fn runtime(&self) -> &Handle {
        &self.runtime
    }

    /// The runtime the Session was opened on, else the core's own: what [`flush`] groups cores by.
    #[cfg(feature = "test-hooks")]
    fn opened_on(&self) -> &Handle {
        self.shared.as_ref().unwrap_or(&self.runtime)
    }
}

/// The result of a call from another thread ([`CoreHandle::call`]): the core sends it, the caller polls it.
struct Slot<R> {
    result: Option<std::thread::Result<R>>,
    waker: Option<Waker>,
}

struct Deliver<R> {
    slot: Arc<Mutex<Slot<R>>>,
}

/// The caller's side of a call's result.
struct Delivered<R> {
    slot: Arc<Mutex<Slot<R>>>,
}

fn delivery<R>() -> (Deliver<R>, Delivered<R>) {
    let slot = Arc::new(Mutex::new(Slot {
        result: None,
        waker: None,
    }));
    (Deliver { slot: slot.clone() }, Delivered { slot })
}

impl<R> Deliver<R> {
    /// Hand the result to the caller, on the core, in the task that ran the call, and wake a caller that waits for it:
    /// it is resumed before the core's next step. The core goes on at once; it never waits for the caller to run (the
    /// module header says why).
    fn send(self, result: std::thread::Result<R>) {
        let waker = {
            let mut slot = self.slot.lock();
            slot.result = Some(result);
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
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
        Poll::Pending
    }
}

impl<R> Drop for Delivered<R> {
    /// A caller that dropped the result is not woken.
    fn drop(&mut self) {
        self.slot.lock().waker = None;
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
    let mut waited = false;
    // A future pending at its first poll returns `Pending` to the executor, so a yield inside it is one.
    let (value, at_once) = std::future::poll_fn(|context| match future.as_mut().poll(context) {
        Poll::Ready(value) => Poll::Ready((value, !waited)),
        Poll::Pending => {
            waited = true;
            Poll::Pending
        }
    })
    .await;
    if at_once {
        microtask().await;
    }
    value
}

/// `await f()` for an async function `f` upstream awaits: the caller resumes a microtask after `f` returned, whether
/// `f` waited or not, where a Rust caller of a nested future goes on in the same poll.
pub async fn returned<F: Future>(future: F) -> F::Output {
    let value = future.await;
    microtask().await;
    value
}

/// `await f()` for an async function `f` that ends with `return promise`, for the `promise` that `future` stands for,
/// awaited as [`promise`] awaits one: `f`'s own promise adopts it a microtask after `f` returned, and settles a
/// microtask after both that and `promise` settled, and the caller resumes a microtask after that. With `f` called in
/// microtask E and an `await promise` that would resume in C, the caller resumes in max(E + 3, C + 1): three microtasks
/// after the call for a promise settled already. The first three polls run a microtask apart, as this future wakes
/// itself until then, so they tell E + 1 and E + 2 from later.
pub async fn adopted<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut polls = 0;
    let value = std::future::poll_fn(|context| {
        polls += 1;
        match future.as_mut().poll(context) {
            Poll::Ready(value) => Poll::Ready(value),
            Poll::Pending => {
                if polls < 3 {
                    context.waker().wake_by_ref();
                }
                Poll::Pending
            }
        }
    })
    .await;
    // Polled in E, E + 1 and E + 2, then once `future` woke it. Ready at poll 2 or 3 is C = E + 1 or E + 2; ready at
    // once is a settled promise, whose `await` resumes in E + 1.
    for _ in 0..(4 - polls.min(3)) {
        microtask().await;
    }
    value
}

/// [`returned`] as a method, for an `await f()` written as a chain of calls.
pub trait Returned: Future + Sized {
    /// `await f()` for the async function call `self`: [`returned`].
    fn returned(self) -> impl Future<Output = Self::Output> {
        returned(self)
    }
}

impl<F: Future> Returned for F {}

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
/// is published. The callers of calls it resolved were woken when their results were handed over ([`Deliver::send`]);
/// the hop never waits for them or for any other runtime to run, as upstream's event loop never waits on a host.
pub async fn hop() {
    macrotask().await;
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

/// Rust only, for finding order bugs: whether `PI_DURABLE_TRACE` is set, read once. [`core_trace!`] prints nothing
/// and formats nothing while it is not.
pub fn trace_on() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("PI_DURABLE_TRACE").is_some())
}

/// Print one trace line to stderr: a process-wide step number, the thread, and the message.
#[doc(hidden)]
pub fn trace(message: std::fmt::Arguments<'_>) {
    static STEP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let step = STEP.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    eprintln!("trace {step} {:?} {message}", std::thread::current().id());
}

/// With `PI_DURABLE_TRACE` set, print a line of the scheduler's, the line's and the writer's order ([`trace`]).
#[macro_export]
macro_rules! core_trace {
    ($($arg:tt)*) => {
        if $crate::session::core_thread::trace_on() {
            $crate::session::core_thread::trace(format_args!($($arg)*));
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
/// flush. SQLite operations queued behind a transaction count as work, as node:sqlite runs them in the jobs after it
/// upstream; the others ran at their call. The caller's runtime keeps running meanwhile, so a paused clock does not
/// advance. No sleep: the result does not depend on timing.
///
/// Called on a core (a test body run with `run_on_core`), it flushes that core and the other cores of the Sessions
/// opened on the runtime that core's Session was opened on ([`flush_on_core`]).
#[cfg(feature = "test-hooks")]
pub async fn flush() {
    if let Some(core) = CoreHandle::current() {
        return flush_on_core(&core).await;
    }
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

/// [`flush`] from a task of `core`: the caller runs among the core's own tasks, so a round is a macrotask of the core
/// itself, after the other cores opened on the same runtime are idle ([`idle`]). The caller's own poll after the
/// macrotask is the one step a quiet round may take. The runtime the Sessions were opened on runs beside the core,
/// driven by the thread that awaits the `run_on_core` call.
#[cfg(feature = "test-hooks")]
async fn flush_on_core(core: &CoreHandle) {
    let mut quiet = 0;
    for _ in 0..FLUSH_ROUNDS {
        let mut cores = cores_of(core.opened_on().id());
        if !cores
            .iter()
            .any(|(_, inbox)| Arc::ptr_eq(inbox, &core.inbox))
        {
            cores.push((core.runtime.clone(), core.inbox.clone()));
        }
        for (other, inbox) in &cores {
            if !Arc::ptr_eq(inbox, &core.inbox) {
                idle(other, inbox).await;
            }
        }
        let steps = steps_of(&cores);
        macrotask().await;
        if steps_of(&cores) <= steps + 1 && cores.iter().all(|(_, inbox)| inbox.progress.settled())
        {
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
