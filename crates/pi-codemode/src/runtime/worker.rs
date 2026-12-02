//! Port of packages/codemode/src/runtime/worker.ts at upstream 0b251093e.
//!
//! Worker thread entry. One worker runs one script inside a fresh QuickJS VM (a separate wasm instance), relays tool
//! calls and output to the host, and reports the result. The host terminates the worker when the script settles,
//! times out, or is aborted; the worker exists so that a spinning script never blocks the host thread.
//!
//! Deviations from upstream:
//! - A Node worker thread is a Rust thread (`spawn`) with a stack large enough for the wasm frames
//!   (`crate::wasm::MAX_WASM_STACK`), and `parentPort` is a channel: the host posts with `Worker::post_message`, the
//!   worker receives in `main`. The worker posts to the host through whatever `post` the launcher gives the VM.
//! - The interrupt `SharedArrayBuffer` is `Interrupt`. Its `set` is both `Atomics.store(interrupt, 0, 1)` and
//!   `worker.terminate()`: QuickJS's interrupt handler sees the flag, and wasm that never polls it stops at the next
//!   epoch tick (`QuickJSOptions::terminate`).
//! - `main` takes the VM's start and delivery as functions, because `startVm` lives in runtime/vm.rs (task
//!   codemode-vm, after this one); upstream's `main` calls `startVm` and `session.deliver` directly.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;

use tokio::sync::watch;

use crate::wasm::{MAX_WASM_STACK, engine};

/// The native stack of an execution thread: wasmtime's limit for wasm frames plus room for the host frames below
/// them.
pub const STACK_SIZE: usize = MAX_WASM_STACK + 8 * 1024 * 1024;

/// One flag the host sets before terminating the worker. The VM's interrupt handler polls it, and a VM created with
/// `QuickJSOptions::terminate` stops at the next epoch tick once it is set, even inside a built-in that never polls.
#[derive(Clone, Debug, Default)]
pub struct Interrupt {
    flag: Arc<AtomicBool>,
}

impl Interrupt {
    pub fn new() -> Self {
        Self::default()
    }

    /// Request the stop. Every running VM sees an epoch tick; only those whose own flag is set stop.
    pub fn set(&self) {
        self.flag.store(true, Ordering::SeqCst);
        engine().increment_epoch();
    }

    pub fn is_set(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }
}

/// How a worker thread ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerExit {
    /// `main` returned: the host closed the channel, or the VM could not start.
    Returned,
    /// The thread panicked, with the panic's message: Node's `error` event.
    Panicked(String),
}

/// What the worker thread gets: the interrupt and the host's messages (`workerData.interrupt` and `parentPort`).
pub struct WorkerContext<M> {
    pub interrupt: Interrupt,
    pub messages: mpsc::Receiver<M>,
}

/// The host's side of a worker thread.
pub struct Worker<M> {
    sender: Option<mpsc::Sender<M>>,
    interrupt: Interrupt,
    exit: watch::Receiver<Option<WorkerExit>>,
    thread: Option<JoinHandle<()>>,
}

/// Start a worker thread named `name` that runs `body`.
pub fn spawn<M, F>(name: &str, body: F) -> std::io::Result<Worker<M>>
where
    M: Send + 'static,
    F: FnOnce(WorkerContext<M>) + Send + 'static,
{
    let (sender, messages) = mpsc::channel();
    let interrupt = Interrupt::new();
    let (exit_sender, exit) = watch::channel(None);
    let context = WorkerContext {
        interrupt: interrupt.clone(),
        messages,
    };
    let thread = std::thread::Builder::new()
        .name(name.to_owned())
        .stack_size(STACK_SIZE)
        .spawn(move || {
            // A panic in the body must not end the thread unseen: the threads waiting on this worker learn it
            // exited, with the panic's message, as they would from an exiting Node worker.
            let exit = match catch_unwind(AssertUnwindSafe(|| body(context))) {
                Ok(()) => WorkerExit::Returned,
                Err(panic) => WorkerExit::Panicked(panic_message(panic.as_ref())),
            };
            exit_sender.send_replace(Some(exit));
        })?;
    Ok(Worker {
        sender: Some(sender),
        interrupt,
        exit,
        thread: Some(thread),
    })
}

fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_owned()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "worker panicked".to_owned()
    }
}

impl<M> Worker<M> {
    /// `worker.postMessage(message)`. A message to a worker that ended is dropped, as Node drops it.
    pub fn post_message(&self, message: M) {
        if let Some(sender) = &self.sender {
            let _ = sender.send(message);
        }
    }

    /// Set the interrupt and close the worker's channel, without waiting for the thread to end: a run stuck in a
    /// non-interruptible built-in must not hold up the result.
    pub fn terminate(&mut self) {
        self.interrupt.set();
        self.sender = None;
    }

    /// The interrupt this worker's VM polls.
    pub fn interrupt(&self) -> &Interrupt {
        &self.interrupt
    }

    /// How the thread ended, once it has: `worker.once("exit")`.
    pub fn exited(&self) -> impl Future<Output = WorkerExit> + Send + 'static {
        let mut exit = self.exit.clone();
        async move {
            match exit.wait_for(Option::is_some).await {
                Ok(exit) => exit.clone().unwrap_or(WorkerExit::Returned),
                // The sender lives until the thread ends.
                Err(_) => WorkerExit::Returned,
            }
        }
    }

    /// Block until the thread ended, for callers outside an async runtime.
    pub fn join(mut self) -> WorkerExit {
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        self.exit.borrow().clone().unwrap_or(WorkerExit::Returned)
    }
}

/// The worker's main: start a VM with an interrupt handler that polls the host's flag, then hand it every message the
/// host posts. The VM lives until the host terminates the worker, so the session is never disposed. A failure to
/// start is reported through `crash` as `${error.name}: ${error.message}`.
pub fn main<M, S>(
    context: WorkerContext<M>,
    start: impl FnOnce(Box<dyn FnMut() -> bool>) -> Result<S, String>,
    mut deliver: impl FnMut(&mut S, M),
    crash: impl FnOnce(String),
) {
    let WorkerContext {
        interrupt,
        messages,
    } = context;
    let should_interrupt = {
        let interrupt = interrupt.clone();
        Box::new(move || interrupt.is_set())
    };
    let mut session = match start(should_interrupt) {
        Ok(session) => session,
        Err(message) => {
            crash(message);
            return;
        }
    };
    // `terminate()` closes the channel, which ends the loop and the thread.
    for message in messages {
        if interrupt.is_set() {
            break;
        }
        deliver(&mut session, message);
    }
}

/// Run `f` on a fresh thread with an execution thread's stack and wait for it, re-raising its panic. For work that
/// enters a VM from a thread whose stack is too small for wasm, such as a test.
pub fn run_on_execution_thread<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    let thread = std::thread::Builder::new()
        .name("codemode-execution".to_owned())
        .stack_size(STACK_SIZE)
        .spawn(f)
        .expect("spawn an execution thread");
    match thread.join() {
        Ok(result) => result,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;
    use std::time::Duration;

    use super::*;
    use crate::runtime::host::{QuickJS, QuickJSError, QuickJSOptions};
    use crate::wasm::load_quickjs_wasm;

    /// The shape of upstream's worker: a VM on the thread, results posted in, replies posted out.
    #[tokio::test]
    async fn runs_a_vm_and_relays_messages() {
        let wasm = load_quickjs_wasm(None).unwrap();
        let (to_host, from_worker) = mpsc::channel::<String>();
        let mut worker = spawn("codemode-worker", move |context: WorkerContext<String>| {
            let crash_post = to_host.clone();
            main(
                context,
                |should_interrupt| {
                    let mut options = QuickJSOptions::new(wasm);
                    options.interrupt_handler = Some(should_interrupt);
                    let mut qjs = QuickJS::create(options).map_err(|error| error.to_string())?;
                    let post = to_host.clone();
                    let mut vm = qjs.vm();
                    let bridge = vm
                        .new_function(
                            "post",
                            Rc::new(move |vm, _, args| {
                                let _ = post.send(args[0].to_string(vm)?);
                                vm.undefined()
                            }),
                        )
                        .map_err(|error| error.to_string())?;
                    vm.global()
                        .and_then(|global| global.set_prop(&mut vm, "post", &bridge))
                        .map_err(|error| error.to_string())?;
                    Ok(qjs)
                },
                |qjs, message| {
                    let mut vm = qjs.vm();
                    let code = format!("post(String({message} * 2))");
                    vm.eval_code(&code, "deliver.js", 0).unwrap();
                },
                move |message| {
                    let _ = crash_post.send(format!("crash {message}"));
                },
            );
        })
        .unwrap();
        worker.post_message("21".to_owned());
        assert_eq!(
            from_worker.recv_timeout(Duration::from_secs(30)).unwrap(),
            "42"
        );
        worker.post_message("5".to_owned());
        assert_eq!(
            from_worker.recv_timeout(Duration::from_secs(30)).unwrap(),
            "10"
        );
        let exited = worker.exited();
        worker.terminate();
        assert_eq!(exited.await, WorkerExit::Returned);
    }

    #[tokio::test]
    async fn terminate_stops_a_spinning_script() {
        let wasm = load_quickjs_wasm(None).unwrap();
        let (to_host, from_worker) = mpsc::channel::<String>();
        let mut worker = spawn("codemode-worker", move |context: WorkerContext<()>| {
            let mut options = QuickJSOptions::new(wasm);
            options.terminate = Some(context.interrupt.clone());
            let mut qjs = QuickJS::create(options).unwrap();
            let _ = to_host.send("started".to_owned());
            // No interrupt handler, so only the epoch stops it.
            let error: QuickJSError = qjs.vm().eval_code("for (;;) {}", "spin.js", 0).unwrap_err();
            let _ = to_host.send(error.to_string());
        })
        .unwrap();
        assert_eq!(
            from_worker.recv_timeout(Duration::from_secs(30)).unwrap(),
            "started"
        );
        let exited = worker.exited();
        worker.terminate();
        assert_eq!(exited.await, WorkerExit::Returned);
        assert_eq!(
            from_worker.recv_timeout(Duration::from_secs(30)).unwrap(),
            "Error: Execution terminated"
        );
    }

    #[test]
    fn reports_a_crash_when_the_vm_cannot_start() {
        let (to_host, from_worker) = mpsc::channel::<String>();
        let worker = spawn("codemode-worker", move |context: WorkerContext<()>| {
            main(
                context,
                |_| Err::<(), _>("Error: Failed to load QuickJS".to_owned()),
                |_, _| unreachable!(),
                move |message| {
                    let _ = to_host.send(message);
                },
            );
        })
        .unwrap();
        assert_eq!(worker.join(), WorkerExit::Returned);
        assert_eq!(from_worker.recv().unwrap(), "Error: Failed to load QuickJS");
    }

    #[test]
    fn a_panic_is_the_exit_reason() {
        let worker = spawn("codemode-worker", |_: WorkerContext<()>| panic!("boom")).unwrap();
        assert_eq!(worker.join(), WorkerExit::Panicked("boom".to_owned()));
    }
}
