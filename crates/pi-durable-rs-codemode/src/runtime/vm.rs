//! Drives one QuickJS VM through one script, independent of the transport that connects it to the host. The worker
//! thread, the in-thread launcher, and the remote server all run the VM through this module, so the bridge between
//! prelude and host exists once.
//!
//! Contract with the caller:
//! - `post` receives every message for the host, synchronously from inside VM callbacks. The caller must not re-enter
//!   the VM from `post` (no `deliver`, no `dispose`); a worker posts to another thread, and the in-thread launcher
//!   defers delivery to a microtask.
//! - `deliver` hands the VM a tool result and runs the script until it waits again. It must only be called while the
//!   VM is idle, which holds for any caller that never re-enters from `post`.
//! - `should_interrupt` is polled by QuickJS while the script runs, and here between batches of promise jobs.
//!   Returning true throws an uncatchable error in the script; the VM then reports `crash` or a failed `done`. The job
//!   batches matter for a script such as `while (true) await null`: every iteration is a separate job that executes
//!   only a few opcodes, so QuickJS's own polling, which counts opcodes, would let it run for a long time between
//!   polls.
//! - The VM never decides on its own when it is finished: after `done` or `crash` it stays alive until the caller
//!   disposes it (or terminates the worker that hosts it).
//!
//! Failures after the VM exists are reported as a `crash` message; `start_vm` only fails when the VM cannot be
//! created at all.
//!
//! Deterministic mode (`data.deterministic`, used by `CodemodeSandboxBase::start()`): a script must make the same
//! calls with the same arguments every time it runs with the same results, so a host can replay it after a restart.
//! The VM is otherwise deterministic, because it only runs when the host delivers something and has no timers. What
//! remains is fixed here:
//! - Time: every WASI clock reads virtual time, `startedAt` and then the `now` of the result being processed, never
//!   going backwards. While the context is created, the realtime clock reads a value derived from the seed instead,
//!   because QuickJS seeds `Math.random()` from the first clock read, and which read comes first is the engine's
//!   business.
//! - Randomness: `random_get` draws from a PRNG over the seed.
//! - Timezone: UTC, not the host's.
//! - Garbage collection: `WeakRef` and `FinalizationRegistry` are not available; collection timing is not.
//! - Delivery order: results carry a `seq` and are applied strictly in that order, buffering early ones, because a
//!   transport (RPC replies) may deliver them in another order than the host sent them.
//!
//! The VM reports `started` with its fingerprint before the script runs, and `idle` with the number of calls issued
//! after each drain, so the host can check a replay step by step.
//!
//! - `startVm` is synchronous (`start_vm`): creating a VM under wasmtime does not wait on anything. It must run on a
//!   thread with an execution thread's stack (`runtime::worker::STACK_SIZE`).
//! - `post` is an `Rc` closure and `should_interrupt` a boxed `FnMut`: the VM lives on one thread.
//! - `StartVmOptions::terminate` reaches `QuickJSOptions::terminate`, which stops wasm that never polls the interrupt
//!   handler, as `worker.terminate()` stops a Node worker.
//! - `VmSession::deliver` and `dispose` take `&mut self`, and `dispose` drops the wasm instance.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::rc::Rc;

use serde_json::json;

use crate::runtime::host::{
    ERRNO_SUCCESS, Intrinsics, JSException, JSValueHandle, MAX_STACK_SIZE, QuickJS, QuickJSError,
    QuickJSOptions, TimezoneOffset, Vm, Wasi, WasiMemory,
};
use crate::runtime::prelude_source::PRELUDE_SOURCE;
use crate::runtime::protocol::{HostToWorkerMessage, VmStartData, WorkerDone, WorkerToHostMessage};
use crate::runtime::worker::Interrupt;
use crate::types::{CodemodeDuring, CodemodeHostCallTarget, CodemodeOutputItem, True};
use crate::wasm::CodemodeWasmModule;

/// Where the VM's messages for the host go.
pub type VmPost = Rc<dyn Fn(WorkerToHostMessage)>;

pub struct StartVmOptions {
    pub data: VmStartData,
    pub wasm: CodemodeWasmModule,
    /// QuickJS's guard on its own stack, which turns deep recursion into a catchable `RangeError`. The wasm frames
    /// also use the host thread's native stack, so the guard must trip before that stack runs out: a host overflow
    /// fails the whole execution instead. Default: `MAX_STACK_SIZE` (512 KiB), which fits an execution thread's
    /// stack.
    pub max_stack_size: Option<u32>,
    /// Interrupt polls this VM may use, if the launcher counts them; part of the fingerprint.
    pub interrupt_budget: Option<u64>,
    pub post: VmPost,
    pub should_interrupt: Box<dyn FnMut() -> bool>,
    /// Stops wasm at the next epoch tick once set (`QuickJSOptions::terminate`).
    pub terminate: Option<Interrupt>,
}

/// Bumped whenever this module or the prelude changes what a deterministic script observes, beyond what the
/// fingerprint's other parts (engine versions, prelude hash, limits) already capture.
const DETERMINISTIC_VERSION: u32 = 1;

/// FNV-1a over UTF-16 code units, as 8 hex digits: identifies the prelude in the fingerprint.
fn fnv1a(text: &str) -> String {
    let mut hash: u32 = 0x811c_9dc5;
    for unit in text.encode_utf16() {
        hash ^= u32::from(unit);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    format!("{hash:08x}")
}

fn prelude_hash() -> &'static str {
    static PRELUDE_HASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PRELUDE_HASH.get_or_init(|| fnv1a(PRELUDE_SOURCE))
}

/// mulberry32: a small, fast PRNG; one 32-bit draw per call.
fn prng(seed: u32) -> impl FnMut() -> u32 {
    let mut state = seed;
    move || {
        state = state.wrapping_add(0x6d2b_79f5);
        let mut value = (state ^ (state >> 15)).wrapping_mul(1 | state);
        value = value.wrapping_add((value ^ (value >> 7)).wrapping_mul(61 | value)) ^ value;
        value ^ (value >> 14)
    }
}

/// The deterministic VM's clock: seed-derived while the context is created, then virtual time.
struct VirtualClock {
    creating: bool,
    started_at: f64,
    now: f64,
    seed: u32,
}

/// WASI clock and random functions for deterministic mode, on top of `DiscardOutput`.
struct DeterministicWasi {
    clock: Rc<RefCell<VirtualClock>>,
    random: Box<dyn FnMut() -> u32>,
}

fn deterministic_wasi(clock: Rc<RefCell<VirtualClock>>) -> DeterministicWasi {
    let seed = clock.borrow().seed;
    DeterministicWasi {
        clock,
        random: Box::new(prng(seed ^ 0x9e37_79b9)),
    }
}

impl Wasi for DeterministicWasi {
    fn fd_write(
        &mut self,
        memory: &mut WasiMemory<'_>,
        fd: u32,
        iovs_ptr: u32,
        iovs_len: u32,
        nwritten_ptr: u32,
    ) -> wasmtime::Result<i32> {
        DiscardOutput.fd_write(memory, fd, iovs_ptr, iovs_len, nwritten_ptr)
    }

    fn clock_time_get(
        &mut self,
        memory: &mut WasiMemory<'_>,
        clock_id: u32,
        _precision: u64,
        result_ptr: u32,
    ) -> wasmtime::Result<i32> {
        let clock = self.clock.borrow();
        // QuickJS seeds Math.random() from this reading in microseconds and turns 0 into 1, so seed s reads s + 1.
        let nanoseconds = if clock.creating {
            if clock_id == 0 {
                (u64::from(clock.seed) + 1) * 1000
            } else {
                0
            }
        } else if clock_id == 0 {
            (clock.now.round() as u64).wrapping_mul(1_000_000)
        } else {
            ((clock.now - clock.started_at).round() as u64).wrapping_mul(1_000_000)
        };
        memory.set_u64(result_ptr, nanoseconds)?;
        Ok(ERRNO_SUCCESS)
    }

    fn random_get(
        &mut self,
        memory: &mut WasiMemory<'_>,
        buf_ptr: u32,
        buf_len: u32,
    ) -> wasmtime::Result<i32> {
        let bytes = memory.bytes(buf_ptr, buf_len)?;
        for chunk in bytes.chunks_mut(4) {
            let value = (self.random)();
            for (byte, slot) in chunk.iter_mut().enumerate() {
                *slot = (value >> (byte * 8)) as u8;
            }
        }
        Ok(ERRNO_SUCCESS)
    }
}

/// QuickJS writes engine diagnostics to fd 1 and 2, which the default shim forwards to the host's stdout and
/// stderr. That output belongs to the host application (for example a TUI), so it is discarded. Reporting every byte
/// as written keeps libc from retrying.
struct DiscardOutput;

impl Wasi for DiscardOutput {
    fn fd_write(
        &mut self,
        memory: &mut WasiMemory<'_>,
        _fd: u32,
        iovs_ptr: u32,
        iovs_len: u32,
        nwritten_ptr: u32,
    ) -> wasmtime::Result<i32> {
        let mut written: u32 = 0;
        for i in 0..iovs_len {
            written = written.wrapping_add(memory.get_u32(iovs_ptr + i * 8 + 4)?);
        }
        memory.set_u32(nwritten_ptr, written)?;
        Ok(ERRNO_SUCCESS)
    }
}

fn describe_exception(error: &JSException) -> String {
    let head = if error.message.is_empty() {
        error.name.clone()
    } else {
        format!("{}: {}", error.name, error.message)
    };
    let stack = error
        .stack
        .as_deref()
        .map(pi_durable_rs_js::trim_end)
        .filter(|stack| !stack.is_empty());
    let stack = match stack {
        Some(stack) => format!("{head}\n{stack}"),
        None => head,
    };
    pi_durable_rs_js::stringify(
        &json!({ "name": error.name, "message": error.message, "stack": stack }),
    )
}

/// Promise jobs run between two `should_interrupt` polls while draining the job queue.
const JOBS_PER_POLL: u32 = 50;

fn crash_message(error: &QuickJSError) -> WorkerToHostMessage {
    WorkerToHostMessage::Crash {
        message: error.to_string(),
    }
}

/// A VM running one script. Hand it results with `deliver`; it lives until `dispose` or until it is dropped.
pub struct VmSession {
    qjs: Option<QuickJS>,
    state: Option<SessionState>,
}

/// What `deliver` needs once the prelude ran.
struct SessionState {
    post: VmPost,
    should_interrupt: Rc<RefCell<Box<dyn FnMut() -> bool>>>,
    clock: Option<Rc<RefCell<VirtualClock>>>,
    /// Calls the script has issued, tools and globals; reported with every `idle`.
    issued: Rc<Cell<u64>>,
    /// Deterministic mode: the next result to apply, and results that arrived before it.
    next_seq: u64,
    /// The result being processed, 0 during the script's first run; reported with `done`.
    current: Rc<Cell<u64>>,
    early: HashMap<u64, HostToWorkerMessage>,
    api: JSValueHandle,
    settle: JSValueHandle,
    stalled: JSValueHandle,
}

impl VmSession {
    pub fn deliver(&mut self, message: HostToWorkerMessage) {
        let (Some(qjs), Some(state)) = (self.qjs.as_mut(), self.state.as_mut()) else {
            return;
        };
        let mut vm = qjs.vm();
        if let Err(error) = state.deliver(&mut vm, message) {
            (state.post)(crash_message(&error));
        }
    }

    /// Releases the VM's wasm instance. The session must not be used afterwards.
    pub fn dispose(&mut self) {
        self.state = None;
        if let Some(qjs) = self.qjs.take() {
            qjs.dispose();
        }
    }
}

impl SessionState {
    fn deliver(
        &mut self,
        vm: &mut Vm<'_>,
        message: HostToWorkerMessage,
    ) -> Result<(), QuickJSError> {
        let Some(clock) = self.clock.clone() else {
            return self.apply(vm, &message);
        };
        let HostToWorkerMessage::Result { id, seq, .. } = &message;
        let valid =
            matches!(seq, Some(seq) if *seq >= self.next_seq && !self.early.contains_key(seq));
        let Some(seq) = seq.filter(|_| valid) else {
            let seq = seq.map_or_else(|| "undefined".to_owned(), |seq| seq.to_string());
            return Err(QuickJSError::error(format!(
                "Result {id} has sequence number {seq}, expected {} or later, once",
                self.next_seq
            )));
        };
        self.early.insert(seq, message);
        while let Some(next) = self.early.remove(&self.next_seq) {
            let HostToWorkerMessage::Result { now, .. } = &next;
            // Never backwards: a resumed host's clock may be behind the one that started the run.
            if let Some(now) = now.filter(|now| now.is_finite()) {
                let mut clock = clock.borrow_mut();
                clock.now = clock.now.max(now);
            }
            self.current.set(self.next_seq);
            self.apply(vm, &next)?;
            (self.post)(WorkerToHostMessage::Idle {
                seq: self.next_seq,
                issued: self.issued.get(),
            });
            self.next_seq += 1;
        }
        Ok(())
    }

    fn apply(&self, vm: &mut Vm<'_>, message: &HostToWorkerMessage) -> Result<(), QuickJSError> {
        let HostToWorkerMessage::Result {
            id,
            ok,
            payload,
            properties,
            ..
        } = message;
        vm.with_scope(|vm| -> Result<(), QuickJSError> {
            let id = vm.new_number(*id as f64)?;
            let ok = if *ok { vm.true_()? } else { vm.false_()? };
            let payload = match payload {
                Some(payload) => vm.new_string(payload)?,
                None => vm.undefined()?,
            };
            let properties = match properties {
                Some(properties) => vm.new_string(properties)?,
                None => vm.undefined()?,
            };
            vm.call_function(&self.settle, &self.api, &[&id, &ok, &payload, &properties])?;
            Ok(())
        })?;
        self.drain(vm)
    }

    /// Run queued jobs, then fail a script that waits on nothing that can ever resume it.
    fn drain(&self, vm: &mut Vm<'_>) -> Result<(), QuickJSError> {
        drain(vm, &self.should_interrupt, &self.api, &self.stalled)
    }
}

/// Runs the VM's pending jobs. `executePendingJobs()` runs the queue to empty without a chance to interrupt, so
/// jobs run one at a time through the (internal, but public) exports; the wasm is pinned to an exact version.
fn drain(
    vm: &mut Vm<'_>,
    should_interrupt: &RefCell<Box<dyn FnMut() -> bool>>,
    api: &JSValueHandle,
    stalled: &JSValueHandle,
) -> Result<(), QuickJSError> {
    let mut jobs: u32 = 0;
    while vm.qjs_is_job_pending()? {
        // A job only fails for uncatchable errors, such as an interrupt.
        if vm.qjs_execute_pending_job()? < 0 {
            return Err(QuickJSError::error("Promise job failed"));
        }
        jobs += 1;
        if jobs.is_multiple_of(JOBS_PER_POLL) && (should_interrupt.borrow_mut())() {
            return Err(QuickJSError::error("Execution interrupted"));
        }
    }
    vm.call_function(stalled, api, &[])?.dispose(vm)
}

/// Whether a bridge argument is missing or `undefined`.
fn is_undefined(vm: &mut Vm<'_>, value: Option<&JSValueHandle>) -> Result<bool, QuickJSError> {
    match value {
        Some(value) => value.is_undefined(vm),
        None => Ok(true),
    }
}

/// A bridge argument as a string; a missing one is `undefined`, as JavaScript passes it.
fn arg_string(vm: &mut Vm<'_>, value: Option<&JSValueHandle>) -> Result<String, QuickJSError> {
    match value {
        Some(value) => value.to_string(vm),
        None => Ok("undefined".to_owned()),
    }
}

pub fn start_vm(options: StartVmOptions) -> Result<VmSession, QuickJSError> {
    let StartVmOptions {
        data,
        wasm,
        max_stack_size,
        interrupt_budget,
        post,
        should_interrupt,
        terminate,
    } = options;
    let max_stack_size = max_stack_size.unwrap_or(MAX_STACK_SIZE);
    let clock = data.deterministic.map(|deterministic| {
        Rc::new(RefCell::new(VirtualClock {
            creating: true,
            started_at: deterministic.started_at,
            now: deterministic.started_at,
            seed: deterministic.seed,
        }))
    });
    let should_interrupt = Rc::new(RefCell::new(should_interrupt));
    let mut quickjs_options = QuickJSOptions::new(wasm);
    quickjs_options.memory_limit = data.memory_limit_bytes.map(|bytes| bytes as f64);
    // Without a guard, deep recursion overflows the wasm stack and traps instead of throwing a catchable RangeError.
    quickjs_options.max_stack_size = Some(max_stack_size);
    quickjs_options.interrupt_handler = Some({
        let should_interrupt = Rc::clone(&should_interrupt);
        Box::new(move || (should_interrupt.borrow_mut())())
    });
    quickjs_options.terminate = terminate;
    match &clock {
        Some(clock) => {
            quickjs_options.wasi = Some(Box::new(deterministic_wasi(Rc::clone(clock))));
            quickjs_options.timezone_offset = TimezoneOffset::Minutes(0.0);
            quickjs_options.intrinsics = Some(Intrinsics::ALL & !Intrinsics::WEAK_REF);
        }
        None => quickjs_options.wasi = Some(Box::new(DiscardOutput)),
    }
    let mut qjs = QuickJS::create(quickjs_options)?;
    if let Some(clock) = &clock {
        clock.borrow_mut().creating = false;
    }
    let issued = Rc::new(Cell::new(0u64));
    let current = Rc::new(Cell::new(0u64));

    let mut vm = qjs.vm();
    let mut state: Option<SessionState> = None;
    let started = (|| -> Result<(), QuickJSError> {
        // Called from the prelude with primitives only.
        let bridge = vm.new_function("bridge", {
            let post = Rc::clone(&post);
            let issued = Rc::clone(&issued);
            let current = Rc::clone(&current);
            let deterministic = clock.is_some();
            Rc::new(move |vm, _this, args| {
                let kind = arg_string(vm, args.first())?;
                let (a, b, c) = (args.get(1), args.get(2), args.get(3));
                match kind.as_str() {
                    "call" | "global" => {
                        issued.set(issued.get() + 1);
                        let id = match a {
                            Some(a) => a.to_number(vm)?,
                            None => f64::NAN,
                        };
                        let name = arg_string(vm, b)?;
                        let args = if is_undefined(vm, c)? {
                            None
                        } else {
                            Some(arg_string(vm, c)?)
                        };
                        post(WorkerToHostMessage::Call {
                            id: id as u64,
                            target: if kind == "call" {
                                CodemodeHostCallTarget::Tool
                            } else {
                                CodemodeHostCallTarget::Global
                            },
                            name,
                            args,
                        });
                    }
                    "output" => {
                        let item_kind = arg_string(vm, a)?;
                        let item = if item_kind == "image" {
                            CodemodeOutputItem::Image {
                                data: arg_string(vm, b)?,
                                mime_type: arg_string(vm, c)?,
                            }
                        } else if item_kind == "console" {
                            CodemodeOutputItem::Text {
                                text: arg_string(vm, b)?,
                                console: Some(True),
                            }
                        } else {
                            CodemodeOutputItem::Text {
                                text: arg_string(vm, b)?,
                                console: None,
                            }
                        };
                        post(WorkerToHostMessage::Output { item });
                    }
                    "done" => {
                        // The host stops the VM on `done`, so the `idle` of this drain never arrives: report its
                        // numbers here.
                        let during = deterministic.then(|| CodemodeDuring {
                            seq: current.get(),
                            issued: issued.get(),
                        });
                        let ok = match a {
                            Some(a) => a.to_boolean(vm)?,
                            None => false,
                        };
                        if ok {
                            let value = if is_undefined(vm, b)? {
                                None
                            } else {
                                Some(arg_string(vm, b)?)
                            };
                            post(WorkerToHostMessage::Done(WorkerDone::Ok {
                                ok: True,
                                value,
                                writes: arg_string(vm, c)?,
                                during,
                            }));
                        } else {
                            post(WorkerToHostMessage::Done(WorkerDone::Err {
                                ok: crate::types::False,
                                error: arg_string(vm, b)?,
                                during,
                            }));
                        }
                    }
                    _ => {}
                }
                vm.undefined()
            })
        })?;

        // These handles live as long as the VM, which the caller disposes as a whole.
        let api = vm.with_scope(|vm| -> Result<JSValueHandle, QuickJSError> {
            let prelude = vm.eval_code(PRELUDE_SOURCE, "codemode-prelude.js", 0)?;
            let undefined = vm.undefined()?;
            let tools =
                vm.new_string(&pi_durable_rs_js::to_string(&data.tools).expect("tools serialize"))?;
            let globals = vm.new_string(
                &pi_durable_rs_js::to_string(&data.globals).expect("globals serialize"),
            )?;
            let store = vm
                .new_string(&pi_durable_rs_js::to_string(&data.store).expect("store serializes"))?;
            let pending = vm.new_string(
                &pi_durable_rs_js::to_string(&data.pending_namespaces)
                    .expect("pending namespaces serialize"),
            )?;
            let api = vm.call_function(
                &prelude,
                &undefined,
                &[&bridge, &tools, &globals, &store, &pending],
            )?;
            Ok(vm.escape(api))
        })?;
        let settle = api.get_prop(&mut vm, "settle")?;
        let run = api.get_prop(&mut vm, "run")?;
        let stalled = api.get_prop(&mut vm, "stalled")?;
        state = Some(SessionState {
            post: Rc::clone(&post),
            should_interrupt: Rc::clone(&should_interrupt),
            clock: clock.clone(),
            issued: Rc::clone(&issued),
            next_seq: 1,
            current: Rc::clone(&current),
            early: HashMap::new(),
            api: api.clone(),
            settle,
            stalled: stalled.clone(),
        });
        if clock.is_some() {
            let versions = vm.versions()?;
            let budget =
                interrupt_budget.map_or_else(|| "none".to_owned(), |budget| budget.to_string());
            let heap = data
                .memory_limit_bytes
                .map_or_else(|| "none".to_owned(), |bytes| bytes.to_string());
            post(WorkerToHostMessage::Started {
                fingerprint: format!(
                    "quickjs-wasi {}, quickjs {}, prelude {}, deterministic {DETERMINISTIC_VERSION}, stack \
                     {max_stack_size}, heap {heap}, budget {budget}",
                    versions.quickjs_wasi,
                    versions.quickjs,
                    prelude_hash(),
                ),
            });
        }

        // The prefix shares the first line with the script so reported line numbers match the script as written.
        let function = match vm.eval_code(
            &format!("(async () => {{{}\n}})", data.code),
            "codemode.js",
            0,
        ) {
            Ok(function) => function,
            Err(QuickJSError::Exception(error)) => {
                post(WorkerToHostMessage::Done(WorkerDone::Err {
                    ok: crate::types::False,
                    error: describe_exception(&error),
                    during: None,
                }));
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        vm.call_function(&run, &api, &[&function])?
            .dispose(&mut vm)?;
        function.dispose(&mut vm)?;
        drain(&mut vm, &should_interrupt, &api, &stalled)?;
        if clock.is_some() {
            post(WorkerToHostMessage::Idle {
                seq: 0,
                issued: issued.get(),
            });
        }
        Ok(())
    })();
    if let Err(error) = started {
        post(crash_message(&error));
    }
    // A session whose prelude failed has no `settle` and ignores deliveries.
    Ok(VmSession {
        qjs: Some(qjs),
        state,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prelude_hash_is_typescripts() {
        assert_eq!(prelude_hash(), "2b8d5cf1");
    }

    #[test]
    fn fingerprint_and_first_run_match_typescript() {
        let messages = crate::runtime::worker::run_on_execution_thread(|| {
            let messages: Rc<RefCell<Vec<WorkerToHostMessage>>> = Rc::default();
            let post: VmPost = {
                let messages = Rc::clone(&messages);
                Rc::new(move |message| messages.borrow_mut().push(message))
            };
            let mut session = start_vm(StartVmOptions {
                data: VmStartData {
                    code: "return [Date.now(), Math.random(), new Date().toISOString()]".to_owned(),
                    tools: Vec::new(),
                    globals: Vec::new(),
                    pending_namespaces: Vec::new(),
                    memory_limit_bytes: Some(64 * 1024 * 1024),
                    store: serde_json::Map::new(),
                    deterministic: Some(crate::runtime::protocol::VmDeterministic {
                        started_at: 1_768_471_200_000.0,
                        seed: 1,
                    }),
                },
                wasm: crate::wasm::load_quickjs_wasm(None).unwrap(),
                max_stack_size: None,
                interrupt_budget: None,
                post,
                should_interrupt: Box::new(|| false),
                terminate: None,
            })
            .unwrap();
            session.dispose();
            serde_json::to_value(&*messages.borrow()).unwrap()
        });
        // Recorded from the TypeScript CodemodeSandbox.start() on Node with the same data.
        assert_eq!(
            messages,
            json!([
                {
                    "type": "started",
                    "fingerprint": "quickjs-wasi 3.6.2, quickjs 0.17.0, prelude 2b8d5cf1, deterministic 1, stack 524288, heap 67108864, budget none"
                },
                {
                    "type": "done",
                    "ok": true,
                    "value": "[1768471200000,0.34227450605335275,\"2026-01-15T10:00:00.000Z\"]",
                    "writes": "[]",
                    "during": { "seq": 0, "issued": 0 }
                },
                { "type": "idle", "seq": 0, "issued": 0 }
            ])
        );
    }

    #[test]
    fn exception_stacks_trim_as_javascript_does() {
        // `String.prototype.trimEnd` strips U+FEFF and keeps U+0085, unlike `str::trim_end`.
        let described = crate::runtime::worker::run_on_execution_thread(|| {
            let options = QuickJSOptions::new(crate::wasm::load_quickjs_wasm(None).unwrap());
            let mut qjs = QuickJS::create(options).unwrap();
            let mut vm = qjs.vm();
            ["at x\\uFEFF ", "\\uFEFF", "at x\\u0085"].map(|stack| {
                let code = format!("throw {{ name: 'E', message: 'm', stack: '{stack}' }}");
                let Err(QuickJSError::Exception(error)) = vm.eval_code(&code, "x.js", 0) else {
                    panic!("expected an exception");
                };
                let described = describe_exception(&error);
                error.dispose(&mut vm).unwrap();
                described
            })
        });
        assert_eq!(
            described,
            [
                r#"{"name":"E","message":"m","stack":"E: m\nat x"}"#,
                r#"{"name":"E","message":"m","stack":"E: m"}"#,
                "{\"name\":\"E\",\"message\":\"m\",\"stack\":\"E: m\\nat x\u{85}\"}",
            ]
        );
    }

    #[test]
    fn mulberry32_matches_javascript() {
        // `prng(1)` of the TypeScript VM, three draws, computed with Node.
        let mut random = prng(1);
        assert_eq!(
            [random(), random(), random()],
            [2_693_262_067, 11_749_833, 2_265_367_787]
        );
    }
}
