//! The TypeScript pi runs `quickjs-wasi`'s `quickjs.wasm` through that package's JavaScript glue (`dist/index.js` and
//! `dist/wasi-shim.js`, 3.6.2) on a Node worker thread. This file is the Rust replacement of that glue: the same wasm
//! (`crate::wasm`) under wasmtime, with the part of the glue's API that codemode uses, under the glue's names in Rust
//! casing (`QuickJS::create`, `evalCode` is `eval_code`, `JSValueHandle`, `JSException`). It implements all 6 host
//! imports (`env.host_*`) and all 6 WASI imports the module has, so the engine, and the VM fingerprint, is the same as
//! the TypeScript pi's. `runtime::worker` is the thread one execution runs on.
//!
//! Where it differs from the glue:
//! - Handles take the VM as an argument (`handle.to_string(vm)`), since a Rust handle cannot hold a reference to a
//!   store that host callbacks also borrow. Inside a host callback the VM is the `Vm` the callback receives.
//! - Strings are Rust strings: a lone surrogate read out of the VM becomes U+FFFD (the glue keeps it as a lone UTF-16
//!   code unit). Strings written into the VM are UTF-8, which is WTF-8 without surrogates, as the glue writes them.
//! - A wasm trap (stack overflow in wasm, `unreachable`, a stopped run) is `QuickJSError::Trap`, with the error name
//!   and message V8 gives the same trap (`RangeError: Maximum call stack size exceeded`). The VM refuses every later
//!   call, as a JavaScript host would have no instance left to call.
//! - `QuickJSOptions::terminate` is a `runtime::worker::Interrupt` whose `set` stops wasm at the next epoch tick, which
//!   is what `worker.terminate()` does to a Node worker that spins in wasm.
//!
//! `default_worker_url`, `worker_launcher` and `CodemodeSandbox` are at the end of the file. A worker is a thread from
//! `runtime::worker`; the worker's `exit` event is the thread's end, `error` its panic, and `workerUrl` is the function
//! the thread runs (`CodemodeWorkerUrl`). Its exit code is 0 when that function returns and 1 when it panics, as Node's
//! is 1 after an uncaught exception. Left out of the glue: snapshots, extensions, the module loader (the module hooks
//! keep the glue's behaviour without one), bytecode, promises, symbols, BigInt, array buffers, property enumeration and
//! `dump`, none of which codemode uses.

use std::cell::Cell;
use std::collections::HashMap;
use std::fmt;
use std::io::Write as _;
use std::rc::Rc;

use wasmtime::{
    AsContextMut, Caller, Instance, Linker, Memory, Store, StoreContextMut, TypedFunc,
    UpdateDeadline, WasmParams, WasmResults,
};

use std::sync::Arc;

use serde_json::Value;

use crate::runtime::execution::{
    CodemodeSandboxBase, CodemodeSandboxError, VmChannel, VmEvents, VmLauncher,
};
use crate::runtime::protocol::{HostToWorkerMessage, VmStartData, WorkerData, WorkerToHostMessage};
use crate::runtime::vm::{StartVmOptions, VmPost, VmSession, start_vm};
use crate::runtime::worker::{Interrupt, WorkerContext, WorkerExit};
use crate::types::{
    CodemodeError, CodemodeErrorKind, CodemodeSandboxOptions, CodemodeWorkerMain,
    CodemodeWorkerPost, CodemodeWorkerUrl,
};
use crate::wasm::{CodemodeWasmModule, load_quickjs_wasm};

// ---- Public types ----

/// The `quickjs-wasi` package version the wasm comes from (`dist/version.js`).
pub const VERSION: &str = "3.6.2";

/// Largest supported QuickJS native stack limit for the shipped WASM binary.
///
/// The binary has a 1 MiB linker-defined stack; reserving half of it leaves headroom for native frames and
/// stack-overflow exception handling.
pub const MAX_STACK_SIZE: u32 = 512 * 1024;

/// Flags for `eval_code()`, matching the QuickJS `JS_EVAL_*` constants.
pub struct EvalFlags;

impl EvalFlags {
    /// Global script mode (default).
    pub const TYPE_GLOBAL: i32 = 0;
    /// Module mode.
    pub const TYPE_MODULE: i32 = 1 << 0;
    /// Force strict mode.
    pub const STRICT: i32 = 1 << 3;
    /// Compile only; do not execute.
    pub const COMPILE_ONLY: i32 = 1 << 5;
    /// Omit stack frames before this eval from Error backtraces.
    pub const BACKTRACE_BARRIER: i32 = 1 << 6;
    /// Allow top-level `await` in global scripts.
    pub const ASYNC: i32 = 1 << 7;
}

/// Intrinsic flags for `QuickJSOptions::intrinsics` controlling which built-in JavaScript features are available in
/// the VM. `BaseObjects` is always included.
pub struct Intrinsics;

impl Intrinsics {
    pub const DATE: u32 = 1 << 0;
    pub const EVAL: u32 = 1 << 1;
    pub const REGEXP: u32 = 1 << 2;
    pub const JSON: u32 = 1 << 3;
    pub const PROXY: u32 = 1 << 4;
    pub const MAP_SET: u32 = 1 << 5;
    pub const TYPED_ARRAYS: u32 = 1 << 6;
    pub const PROMISE: u32 = 1 << 7;
    pub const BIG_INT: u32 = 1 << 8;
    /// `WeakRef` and `FinalizationRegistry`.
    pub const WEAK_REF: u32 = 1 << 9;
    pub const PERFORMANCE: u32 = 1 << 10;
    pub const DOM_EXCEPTION: u32 = 1 << 11;
    pub const ATOB_BTOA: u32 = 1 << 12;
    /// All intrinsics enabled (default).
    pub const ALL: u32 = 0xFFFF_FFFF;
}

/// A host callback, the function behind `new_function`. It gets the VM, `this` and the arguments, all borrowed from
/// the call, and returns the call's value. An error other than a trap is thrown inside the VM as an `Error`.
pub type HostCallback = Rc<
    dyn Fn(&mut Vm<'_>, &JSValueHandle, &[JSValueHandle]) -> Result<JSValueHandle, QuickJSError>,
>;

/// `onUnhandledRejection`: the promise, the reason, and whether the rejection is now handled.
pub type UnhandledRejectionHandler = Rc<dyn Fn(&mut Vm<'_>, &JSValueHandle, &JSValueHandle, bool)>;

/// The VM's timezone, `timezoneOffset`.
pub enum TimezoneOffset {
    /// The host's timezone (default).
    Host,
    /// A fixed offset in minutes, as `Date.prototype.getTimezoneOffset` returns it: positive west of UTC.
    Minutes(f64),
    /// The offset in minutes for a time in seconds since the epoch.
    Function(Box<dyn Fn(f64) -> f64>),
}

/// Options for `QuickJS::create`.
pub struct QuickJSOptions {
    /// The compiled `quickjs.wasm`.
    pub wasm: CodemodeWasmModule,
    /// WASI functions in place of the built-in shim's (`WasiShim`). Unimplemented methods keep the shim's behaviour.
    pub wasi: Option<Box<dyn Wasi>>,
    /// The QuickJS heap limit in bytes.
    pub memory_limit: Option<f64>,
    /// QuickJS's guard on its own stack, at most `MAX_STACK_SIZE`.
    pub max_stack_size: Option<u32>,
    /// Polled by QuickJS while code runs; returning true throws an uncatchable error in the script.
    pub interrupt_handler: Option<Box<dyn FnMut() -> bool>>,
    pub on_unhandled_rejection: Option<UnhandledRejectionHandler>,
    /// A bit mask of `Intrinsics`.
    pub intrinsics: Option<u32>,
    pub timezone_offset: TimezoneOffset,
    /// Not in the glue: once set, wasm stops at the next epoch tick with a trap, wherever it is.
    pub terminate: Option<Interrupt>,
}

impl QuickJSOptions {
    pub fn new(wasm: CodemodeWasmModule) -> Self {
        Self {
            wasm,
            wasi: None,
            memory_limit: None,
            max_stack_size: None,
            interrupt_handler: None,
            on_unhandled_rejection: None,
            intrinsics: None,
            timezone_offset: TimezoneOffset::Host,
            terminate: None,
        }
    }
}

/// The engine versions, `vm.versions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Versions {
    /// The npm package version, `versions["quickjs-wasi"]`.
    pub quickjs_wasi: String,
    /// The QuickJS engine version, `versions.quickjs`.
    pub quickjs: String,
}

/// What a call into the VM failed with.
#[derive(Debug, Clone)]
pub enum QuickJSError {
    /// The script threw.
    Exception(JSException),
    /// The host failed, as the glue's `throw new Error(message)` (or a `RangeError` for bad options).
    Error { name: String, message: String },
    /// The wasm trapped; the VM is unusable afterwards.
    Trap { name: String, message: String },
}

impl QuickJSError {
    pub(crate) fn error(message: impl Into<String>) -> Self {
        QuickJSError::Error {
            name: "Error".to_owned(),
            message: message.into(),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            QuickJSError::Exception(exception) => &exception.name,
            QuickJSError::Error { name, .. } | QuickJSError::Trap { name, .. } => name,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            QuickJSError::Exception(exception) => &exception.message,
            QuickJSError::Error { message, .. } | QuickJSError::Trap { message, .. } => message,
        }
    }

    pub fn is_trap(&self) -> bool {
        matches!(self, QuickJSError::Trap { .. })
    }
}

/// `${error.name}: ${error.message}`, as codemode reports a host error.
impl fmt::Display for QuickJSError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name(), self.message())
    }
}

impl std::error::Error for QuickJSError {}

/// A wasm trap as V8 reports it, so codemode's crash messages read the same as on Node.
fn trap_error(error: &wasmtime::Error) -> QuickJSError {
    let (name, message) = match error.downcast_ref::<wasmtime::Trap>() {
        Some(wasmtime::Trap::StackOverflow) => {
            ("RangeError", "Maximum call stack size exceeded".to_owned())
        }
        Some(wasmtime::Trap::Interrupt) => ("Error", "Execution terminated".to_owned()),
        Some(wasmtime::Trap::UnreachableCodeReached) => ("RuntimeError", "unreachable".to_owned()),
        Some(wasmtime::Trap::MemoryOutOfBounds) => {
            ("RuntimeError", "memory access out of bounds".to_owned())
        }
        Some(wasmtime::Trap::IntegerDivisionByZero) => {
            ("RuntimeError", "divide by zero".to_owned())
        }
        Some(wasmtime::Trap::IntegerOverflow) => {
            ("RuntimeError", "divide result unrepresentable".to_owned())
        }
        Some(wasmtime::Trap::BadConversionToInteger) => (
            "RuntimeError",
            "float unrepresentable in integer range".to_owned(),
        ),
        Some(wasmtime::Trap::TableOutOfBounds) => {
            ("RuntimeError", "table index is out of bounds".to_owned())
        }
        Some(wasmtime::Trap::IndirectCallToNull) | Some(wasmtime::Trap::BadSignature) => (
            "RuntimeError",
            "null function or function signature mismatch".to_owned(),
        ),
        Some(trap) => ("RuntimeError", trap.to_string()),
        None => ("Error", format!("{error:#}")),
    };
    QuickJSError::Trap {
        name: name.to_owned(),
        message,
    }
}

/// JavaScript's ToInt32, which a number passed to an `i32` wasm parameter goes through.
fn to_int32(value: f64) -> i32 {
    if !value.is_finite() {
        return 0;
    }
    let truncated = value.trunc();
    let modulo = truncated.rem_euclid(4_294_967_296.0);
    modulo as u32 as i32
}

// ---- WASI (dist/wasi-shim.js) ----

/// WASI error codes.
pub const ERRNO_SUCCESS: i32 = 0;
pub const ERRNO_BADF: i32 = 8;
pub const ERRNO_NOSYS: i32 = 52;
/// Clock IDs.
pub const CLOCK_REALTIME: u32 = 0;
pub const CLOCK_MONOTONIC: u32 = 1;

/// Reads and writes of little-endian values in linear memory for WASI functions, failing outside the memory as a
/// JavaScript `DataView` does.
pub struct WasiMemory<'a>(pub &'a mut [u8]);

impl WasiMemory<'_> {
    fn range(&self, ptr: u32, len: usize) -> wasmtime::Result<std::ops::Range<usize>> {
        let start = ptr as usize;
        match start.checked_add(len) {
            Some(end) if end <= self.0.len() => Ok(start..end),
            _ => Err(wasmtime::Error::msg(
                "Offset is outside the bounds of the DataView",
            )),
        }
    }

    pub fn bytes(&mut self, ptr: u32, len: u32) -> wasmtime::Result<&mut [u8]> {
        let range = self.range(ptr, len as usize)?;
        Ok(&mut self.0[range])
    }

    pub fn get_u32(&self, ptr: u32) -> wasmtime::Result<u32> {
        let range = self.range(ptr, 4)?;
        Ok(u32::from_le_bytes(
            self.0[range].try_into().expect("4 bytes"),
        ))
    }

    pub fn set_u8(&mut self, ptr: u32, value: u8) -> wasmtime::Result<()> {
        let range = self.range(ptr, 1)?;
        self.0[range.start] = value;
        Ok(())
    }

    pub fn set_u16(&mut self, ptr: u32, value: u16) -> wasmtime::Result<()> {
        let range = self.range(ptr, 2)?;
        self.0[range].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    pub fn set_u32(&mut self, ptr: u32, value: u32) -> wasmtime::Result<()> {
        let range = self.range(ptr, 4)?;
        self.0[range].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    pub fn set_u64(&mut self, ptr: u32, value: u64) -> wasmtime::Result<()> {
        let range = self.range(ptr, 8)?;
        self.0[range].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }
}

/// The subset of WASI snapshot_preview1 that QuickJS needs. Every method defaults to the glue's built-in shim
/// (`createWasiShim`); an implementation overrides the ones it replaces, as the glue's `wasi` option does. An `Err`
/// traps, as a JavaScript exception thrown by an import does.
pub trait Wasi {
    /// For `Date.now()` and the seeding of `Math.random()`.
    fn clock_time_get(
        &mut self,
        memory: &mut WasiMemory<'_>,
        clock_id: u32,
        precision: u64,
        result_ptr: u32,
    ) -> wasmtime::Result<i32> {
        let _ = precision;
        if clock_id == CLOCK_REALTIME || clock_id == CLOCK_MONOTONIC {
            // `BigInt(Date.now()) * 1000000n`: milliseconds.
            let millis = pi_durable_rs_js::globals::date_now() as u64;
            memory.set_u64(result_ptr, millis * 1_000_000)?;
            return Ok(ERRNO_SUCCESS);
        }
        Ok(ERRNO_NOSYS)
    }

    /// QuickJS's diagnostics. The shim forwards fd 1 and 2 to the host's stdout and stderr.
    fn fd_write(
        &mut self,
        memory: &mut WasiMemory<'_>,
        fd: u32,
        iovs_ptr: u32,
        iovs_len: u32,
        nwritten_ptr: u32,
    ) -> wasmtime::Result<i32> {
        if fd != 1 && fd != 2 {
            return Ok(ERRNO_BADF);
        }
        let mut total_written: u32 = 0;
        for i in 0..iovs_len {
            let buf_ptr = memory.get_u32(iovs_ptr + i * 8)?;
            let buf_len = memory.get_u32(iovs_ptr + i * 8 + 4)?;
            let text = String::from_utf8_lossy(memory.bytes(buf_ptr, buf_len)?).into_owned();
            if fd == 1 {
                let _ = std::io::stdout().write_all(text.as_bytes());
            } else {
                let _ = std::io::stderr().write_all(text.as_bytes());
            }
            total_written = total_written.wrapping_add(buf_len);
        }
        memory.set_u32(nwritten_ptr, total_written)?;
        Ok(ERRNO_SUCCESS)
    }

    fn fd_close(&mut self, fd: u32) -> wasmtime::Result<i32> {
        let _ = fd;
        Ok(ERRNO_NOSYS)
    }

    fn fd_fdstat_get(
        &mut self,
        memory: &mut WasiMemory<'_>,
        fd: u32,
        stat_ptr: u32,
    ) -> wasmtime::Result<i32> {
        if fd == 1 || fd == 2 {
            memory.set_u8(stat_ptr, 2)?; // fs_filetype = CHARACTER_DEVICE
            memory.set_u16(stat_ptr + 2, 0)?; // fs_flags
            memory.set_u64(stat_ptr + 8, 0)?; // fs_rights_base
            memory.set_u64(stat_ptr + 16, 0)?; // fs_rights_inheriting
            return Ok(ERRNO_SUCCESS);
        }
        Ok(ERRNO_BADF)
    }

    fn fd_seek(
        &mut self,
        fd: u32,
        offset: i64,
        whence: u32,
        result_ptr: u32,
    ) -> wasmtime::Result<i32> {
        let _ = (fd, offset, whence, result_ptr);
        Ok(ERRNO_NOSYS)
    }

    /// For WASI libc's initialization and the crypto extension.
    fn random_get(
        &mut self,
        memory: &mut WasiMemory<'_>,
        buf_ptr: u32,
        buf_len: u32,
    ) -> wasmtime::Result<i32> {
        pi_durable_rs_js::globals::get_random_values(memory.bytes(buf_ptr, buf_len)?);
        Ok(ERRNO_SUCCESS)
    }
}

/// The built-in shim, `createWasiShim()`.
pub struct WasiShim;

impl Wasi for WasiShim {}

/// The host's UTC offset in seconds (positive east of UTC) at `time_secs`, as `-new Date(t).getTimezoneOffset() * 60`.
#[cfg(unix)]
fn host_timezone_offset(time_secs: f64) -> f64 {
    let time = time_secs as libc::time_t;
    // SAFETY: localtime_r only writes the `tm` it is given.
    unsafe {
        let mut tm: libc::tm = std::mem::zeroed();
        if libc::localtime_r(&time, &mut tm).is_null() {
            return 0.0;
        }
        // getTimezoneOffset is in whole minutes.
        ((tm.tm_gmtoff as f64) / 60.0).round() * 60.0
    }
}

/// The host's UTC offset in seconds (positive east of UTC) at `time_secs`, as `-new Date(t).getTimezoneOffset() * 60`.
/// Windows has no `tm_gmtoff`, so chrono asks the system for the offset.
#[cfg(not(unix))]
fn host_timezone_offset(time_secs: f64) -> f64 {
    use chrono::{Offset as _, TimeZone as _};
    let Some(local) = chrono::Local.timestamp_opt(time_secs as i64, 0).earliest() else {
        return 0.0;
    };
    // getTimezoneOffset is in whole minutes.
    (f64::from(local.offset().fix().local_minus_utc()) / 60.0).round() * 60.0
}

// ---- QuickJS VM ----

/// The module's exports the glue calls.
struct Exports {
    memory: Memory,
    _initialize: TypedFunc<(), ()>,
    qjs_get_quickjs_version: TypedFunc<(), i32>,
    qjs_init: TypedFunc<(), i32>,
    qjs_init2: TypedFunc<i32, i32>,
    qjs_set_interrupt_handler: TypedFunc<i32, ()>,
    qjs_set_promise_rejection_handler: TypedFunc<i32, ()>,
    qjs_set_memory_limit: TypedFunc<i32, ()>,
    qjs_set_max_stack_size: TypedFunc<i32, ()>,
    qjs_run_gc: TypedFunc<(), ()>,
    qjs_eval: TypedFunc<(i32, i32, i32, i32), i32>,
    qjs_new_string: TypedFunc<(i32, i32), i32>,
    qjs_new_number: TypedFunc<f64, i32>,
    qjs_new_object: TypedFunc<(), i32>,
    qjs_get_undefined: TypedFunc<(), i32>,
    qjs_get_null: TypedFunc<(), i32>,
    qjs_get_true: TypedFunc<(), i32>,
    qjs_get_false: TypedFunc<(), i32>,
    qjs_get_global: TypedFunc<(), i32>,
    qjs_get_float64: TypedFunc<i32, f64>,
    qjs_get_string_len: TypedFunc<(i32, i32), i32>,
    qjs_free_cstring: TypedFunc<i32, ()>,
    qjs_is_exception: TypedFunc<i32, i32>,
    qjs_is_undefined: TypedFunc<i32, i32>,
    qjs_is_null: TypedFunc<i32, i32>,
    qjs_is_number: TypedFunc<i32, i32>,
    qjs_is_string: TypedFunc<i32, i32>,
    qjs_is_object: TypedFunc<i32, i32>,
    qjs_is_function: TypedFunc<i32, i32>,
    qjs_is_error: TypedFunc<i32, i32>,
    qjs_get_bool: TypedFunc<i32, i32>,
    qjs_dup_value: TypedFunc<i32, i32>,
    qjs_free_value: TypedFunc<i32, ()>,
    qjs_get_prop_string: TypedFunc<(i32, i32), i32>,
    qjs_set_prop_string: TypedFunc<(i32, i32, i32), i32>,
    qjs_get_prop_value: TypedFunc<(i32, i32), i32>,
    qjs_set_prop_value: TypedFunc<(i32, i32, i32), i32>,
    qjs_call: TypedFunc<(i32, i32, i32, i32), i32>,
    qjs_new_host_function: TypedFunc<(i32, i32, i32), i32>,
    qjs_is_job_pending: TypedFunc<(), i32>,
    qjs_execute_pending_job: TypedFunc<(), i32>,
    qjs_get_exception: TypedFunc<(), i32>,
    qjs_throw: TypedFunc<i32, i32>,
    qjs_new_error: TypedFunc<(), i32>,
    wasm_malloc: TypedFunc<i32, i32>,
    wasm_free: TypedFunc<i32, ()>,
}

impl Exports {
    fn new(instance: &Instance, mut store: impl AsContextMut) -> wasmtime::Result<Self> {
        let mut store = store.as_context_mut();
        macro_rules! func {
            ($name:ident) => {
                instance.get_typed_func(&mut store, stringify!($name))?
            };
        }
        Ok(Self {
            memory: instance
                .get_memory(&mut store, "memory")
                .ok_or_else(|| wasmtime::Error::msg("quickjs.wasm exports no memory"))?,
            _initialize: func!(_initialize),
            qjs_get_quickjs_version: func!(qjs_get_quickjs_version),
            qjs_init: func!(qjs_init),
            qjs_init2: func!(qjs_init2),
            qjs_set_interrupt_handler: func!(qjs_set_interrupt_handler),
            qjs_set_promise_rejection_handler: func!(qjs_set_promise_rejection_handler),
            qjs_set_memory_limit: func!(qjs_set_memory_limit),
            qjs_set_max_stack_size: func!(qjs_set_max_stack_size),
            qjs_run_gc: func!(qjs_run_gc),
            qjs_eval: func!(qjs_eval),
            qjs_new_string: func!(qjs_new_string),
            qjs_new_number: func!(qjs_new_number),
            qjs_new_object: func!(qjs_new_object),
            qjs_get_undefined: func!(qjs_get_undefined),
            qjs_get_null: func!(qjs_get_null),
            qjs_get_true: func!(qjs_get_true),
            qjs_get_false: func!(qjs_get_false),
            qjs_get_global: func!(qjs_get_global),
            qjs_get_float64: func!(qjs_get_float64),
            qjs_get_string_len: func!(qjs_get_string_len),
            qjs_free_cstring: func!(qjs_free_cstring),
            qjs_is_exception: func!(qjs_is_exception),
            qjs_is_undefined: func!(qjs_is_undefined),
            qjs_is_null: func!(qjs_is_null),
            qjs_is_number: func!(qjs_is_number),
            qjs_is_string: func!(qjs_is_string),
            qjs_is_object: func!(qjs_is_object),
            qjs_is_function: func!(qjs_is_function),
            qjs_is_error: func!(qjs_is_error),
            qjs_get_bool: func!(qjs_get_bool),
            qjs_dup_value: func!(qjs_dup_value),
            qjs_free_value: func!(qjs_free_value),
            qjs_get_prop_string: func!(qjs_get_prop_string),
            qjs_set_prop_string: func!(qjs_set_prop_string),
            qjs_get_prop_value: func!(qjs_get_prop_value),
            qjs_set_prop_value: func!(qjs_set_prop_value),
            qjs_call: func!(qjs_call),
            qjs_new_host_function: func!(qjs_new_host_function),
            qjs_is_job_pending: func!(qjs_is_job_pending),
            qjs_execute_pending_job: func!(qjs_execute_pending_job),
            qjs_get_exception: func!(qjs_get_exception),
            qjs_throw: func!(qjs_throw),
            qjs_new_error: func!(qjs_new_error),
            wasm_malloc: func!(wasm_malloc),
            wasm_free: func!(wasm_free),
        })
    }
}

/// A handle registered with a `with_scope` batch: its pointer and its `disposed` flag.
type Tracked = (u32, Rc<Cell<bool>>);

/// The store's data: what the glue keeps on its `QuickJS` object.
struct HostState {
    exports: Option<Rc<Exports>>,
    /// Registry of host callbacks, keyed by function name.
    host_callbacks: HashMap<String, HostCallback>,
    interrupt_handler: Option<Box<dyn FnMut() -> bool>>,
    unhandled_rejection_handler: Option<UnhandledRejectionHandler>,
    /// Returns the UTC offset in seconds, positive east of UTC.
    timezone_offset_handler: Option<Box<dyn Fn(f64) -> f64>>,
    wasi: Box<dyn Wasi>,
    // Cached singleton handles.
    global: Option<u32>,
    undefined: Option<u32>,
    null: Option<u32>,
    true_: Option<u32>,
    false_: Option<u32>,
    versions: Option<Versions>,
    /// The active `with_scope()` batches, innermost last.
    scopes: Vec<Vec<Tracked>>,
    /// Set by the first trap; every later call fails with it.
    trapped: Option<QuickJSError>,
}

/// One QuickJS VM: a fresh instance of `quickjs.wasm` in its own wasmtime store. It is not `Send`: it lives on the
/// thread that created it, as a VM lives in its Node worker.
pub struct QuickJS {
    store: Store<HostState>,
}

impl QuickJS {
    /// Create a fresh QuickJS VM instance.
    pub fn create(options: QuickJSOptions) -> Result<QuickJS, QuickJSError> {
        // normalizeOptions
        if let Some(max_stack_size) = options.max_stack_size
            && max_stack_size > MAX_STACK_SIZE
        {
            return Err(QuickJSError::Error {
                name: "RangeError".to_owned(),
                message: format!("maxStackSize must be an integer between 0 and {MAX_STACK_SIZE}"),
            });
        }
        let QuickJSOptions {
            wasm,
            wasi,
            memory_limit,
            max_stack_size,
            interrupt_handler,
            on_unhandled_rejection,
            intrinsics,
            timezone_offset,
            terminate,
        } = options;
        let engine = wasm.engine();
        let mut store = Store::new(
            engine,
            HostState {
                exports: None,
                host_callbacks: HashMap::new(),
                interrupt_handler: None,
                unhandled_rejection_handler: None,
                timezone_offset_handler: None,
                wasi: wasi.unwrap_or_else(|| Box::new(WasiShim)),
                global: None,
                undefined: None,
                null: None,
                true_: None,
                false_: None,
                versions: None,
                scopes: Vec::new(),
                trapped: None,
            },
        );
        // Every `Interrupt::set` ticks the shared engine's epoch; a store stops only for its own.
        store.set_epoch_deadline(1);
        match terminate {
            Some(terminate) => store.epoch_deadline_callback(move |_| {
                Ok(if terminate.is_set() {
                    UpdateDeadline::Interrupt
                } else {
                    UpdateDeadline::Continue(1)
                })
            }),
            None => store.epoch_deadline_callback(|_| Ok(UpdateDeadline::Continue(1))),
        }
        let instance = instantiate(&mut store, &wasm).map_err(|error| trap_error(&error))?;
        let exports = Exports::new(&instance, &mut store).map_err(|error| trap_error(&error))?;
        store.data_mut().exports = Some(Rc::new(exports));
        let mut vm = QuickJS { store };
        {
            let mut cx = vm.vm();
            // Initialize the WASI reactor
            let ex = cx.ex();
            cx.run(&ex._initialize, ())?;
            // Initialize QuickJS runtime and context
            let result = match intrinsics {
                Some(intrinsics) => cx.run(&ex.qjs_init2, intrinsics as i32)?,
                None => cx.run(&ex.qjs_init, ())?,
            };
            if result != 0 {
                return Err(QuickJSError::error("Failed to initialize QuickJS runtime"));
            }
            // applyLimits
            if let Some(memory_limit) = memory_limit {
                cx.run(&ex.qjs_set_memory_limit, to_int32(memory_limit))?;
            }
            if let Some(max_stack_size) = max_stack_size {
                cx.run(&ex.qjs_set_max_stack_size, max_stack_size as i32)?;
            }
            if let Some(interrupt_handler) = interrupt_handler {
                cx.cx.data_mut().interrupt_handler = Some(interrupt_handler);
                cx.run(&ex.qjs_set_interrupt_handler, 1)?;
            }
            if let Some(handler) = on_unhandled_rejection {
                cx.cx.data_mut().unhandled_rejection_handler = Some(handler);
                cx.run(&ex.qjs_set_promise_rejection_handler, 1)?;
            }
            // The internal handler always returns the UTC offset in *seconds* (positive east of UTC), which is what
            // libc's __secs_to_zone expects.
            let handler: Box<dyn Fn(f64) -> f64> = match timezone_offset {
                // User callback returns minutes (getTimezoneOffset convention: positive west of UTC).
                TimezoneOffset::Function(tz) => Box::new(move |time_secs| -tz(time_secs) * 60.0),
                TimezoneOffset::Minutes(minutes) => {
                    let offset_secs = -minutes * 60.0;
                    Box::new(move |_| offset_secs)
                }
                TimezoneOffset::Host => Box::new(host_timezone_offset),
            };
            cx.cx.data_mut().timezone_offset_handler = Some(handler);
        }
        Ok(vm)
    }

    /// The VM, for every operation on it.
    pub fn vm(&mut self) -> Vm<'_> {
        Vm {
            cx: self.store.as_context_mut(),
        }
    }

    /// Dispose the VM, releasing its wasm instance and linear memory.
    pub fn dispose(self) {}
}

fn instantiate(
    store: &mut Store<HostState>,
    wasm: &CodemodeWasmModule,
) -> wasmtime::Result<Instance> {
    let mut linker: Linker<HostState> = Linker::new(wasm.engine());
    linker.func_wrap(
        "env",
        "host_call",
        |mut caller: Caller<'_, HostState>,
         name_ptr: i32,
         name_len: i32,
         this_ptr: i32,
         argc: i32,
         argv_ptr: i32|
         -> wasmtime::Result<i32> {
            let mut vm = Vm {
                cx: caller.as_context_mut(),
            };
            vm.handle_host_call(
                name_ptr as u32,
                name_len as u32,
                this_ptr as u32,
                argc as u32,
                argv_ptr as u32,
            )
        },
    )?;
    linker.func_wrap(
        "env",
        "host_interrupt",
        |mut caller: Caller<'_, HostState>| -> i32 {
            match caller.data_mut().interrupt_handler.as_mut() {
                Some(handler) => i32::from(handler()),
                None => 0,
            }
        },
    )?;
    linker.func_wrap(
        "env",
        "host_promise_rejection",
        |mut caller: Caller<'_, HostState>,
         promise_ptr: i32,
         reason_ptr: i32,
         is_handled: i32|
         -> wasmtime::Result<()> {
            let mut vm = Vm {
                cx: caller.as_context_mut(),
            };
            let Some(handler) = vm.cx.data().unhandled_rejection_handler.clone() else {
                // No handler registered; free the heap-allocated values
                let ex = vm.ex();
                vm.run_in_import(&ex.qjs_free_value, promise_ptr)?;
                vm.run_in_import(&ex.qjs_free_value, reason_ptr)?;
                return Ok(());
            };
            let promise = vm.handle(promise_ptr as u32);
            let reason = vm.handle(reason_ptr as u32);
            handler(&mut vm, &promise, &reason, is_handled != 0);
            promise.dispose(&mut vm).map_err(import_error)?;
            reason.dispose(&mut vm).map_err(import_error)?;
            Ok(())
        },
    )?;
    // Module normalizer without a normalize handler: a copy of the specifier as-is.
    linker.func_wrap(
        "env",
        "host_module_normalize",
        |mut caller: Caller<'_, HostState>,
         _base_name_ptr: i32,
         name_ptr: i32|
         -> wasmtime::Result<i32> {
            let mut vm = Vm {
                cx: caller.as_context_mut(),
            };
            let name = vm.read_c_string(name_ptr as u32).map_err(import_error)?;
            let (ptr, _) = vm.write_string(&name).map_err(import_error)?;
            Ok(ptr as i32)
        },
    )?;
    // Module loader without a load handler: no module source.
    linker.func_wrap(
        "env",
        "host_module_load",
        |_caller: Caller<'_, HostState>, _name_ptr: i32, _out_len_ptr: i32| -> i32 { 0 },
    )?;
    // host_get_timezone_offset receives time as split i32 (hi, lo) and returns the UTC offset in seconds.
    linker.func_wrap(
        "env",
        "host_get_timezone_offset",
        |caller: Caller<'_, HostState>, hi: i32, lo: i32| -> i32 {
            let time_secs = ((i64::from(hi)) << 32) | i64::from(lo as u32);
            match caller.data().timezone_offset_handler.as_ref() {
                Some(handler) => to_int32(handler(time_secs as f64)),
                None => 0,
            }
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "clock_time_get",
        |mut caller: Caller<'_, HostState>,
         clock_id: i32,
         precision: i64,
         result_ptr: i32|
         -> wasmtime::Result<i32> {
            with_wasi(&mut caller, |wasi, memory| {
                wasi.clock_time_get(memory, clock_id as u32, precision as u64, result_ptr as u32)
            })
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "fd_close",
        |mut caller: Caller<'_, HostState>, fd: i32| -> wasmtime::Result<i32> {
            caller.data_mut().wasi.fd_close(fd as u32)
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "fd_fdstat_get",
        |mut caller: Caller<'_, HostState>, fd: i32, stat_ptr: i32| -> wasmtime::Result<i32> {
            with_wasi(&mut caller, |wasi, memory| {
                wasi.fd_fdstat_get(memory, fd as u32, stat_ptr as u32)
            })
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "fd_seek",
        |mut caller: Caller<'_, HostState>,
         fd: i32,
         offset: i64,
         whence: i32,
         result_ptr: i32|
         -> wasmtime::Result<i32> {
            caller
                .data_mut()
                .wasi
                .fd_seek(fd as u32, offset, whence as u32, result_ptr as u32)
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "fd_write",
        |mut caller: Caller<'_, HostState>,
         fd: i32,
         iovs_ptr: i32,
         iovs_len: i32,
         nwritten_ptr: i32|
         -> wasmtime::Result<i32> {
            with_wasi(&mut caller, |wasi, memory| {
                wasi.fd_write(
                    memory,
                    fd as u32,
                    iovs_ptr as u32,
                    iovs_len as u32,
                    nwritten_ptr as u32,
                )
            })
        },
    )?;
    linker.func_wrap(
        "wasi_snapshot_preview1",
        "random_get",
        |mut caller: Caller<'_, HostState>, buf_ptr: i32, buf_len: i32| -> wasmtime::Result<i32> {
            with_wasi(&mut caller, |wasi, memory| {
                wasi.random_get(memory, buf_ptr as u32, buf_len as u32)
            })
        },
    )?;
    linker.instantiate(store, wasm.module())
}

/// Calls a WASI method with the linear memory.
fn with_wasi(
    caller: &mut Caller<'_, HostState>,
    f: impl FnOnce(&mut dyn Wasi, &mut WasiMemory<'_>) -> wasmtime::Result<i32>,
) -> wasmtime::Result<i32> {
    let memory = match caller.data().exports.as_ref() {
        Some(exports) => exports.memory,
        None => return Err(wasmtime::Error::msg("WASI call before the instance exists")),
    };
    let (bytes, state) = memory.data_and_store_mut(caller);
    f(state.wasi.as_mut(), &mut WasiMemory(bytes))
}

/// A host error inside an import is a trap; a trap already recorded keeps its own description.
fn import_error(error: QuickJSError) -> wasmtime::Error {
    wasmtime::Error::msg(error.to_string())
}

/// The VM's operations, on the VM's store: `QuickJS::vm()` from the host, or the `Vm` a host callback receives while
/// the VM is calling it.
pub struct Vm<'a> {
    cx: StoreContextMut<'a, HostState>,
}

impl Vm<'_> {
    fn ex(&self) -> Rc<Exports> {
        Rc::clone(
            self.cx
                .data()
                .exports
                .as_ref()
                .expect("the instance exists before any call"),
        )
    }

    /// Calls an export. A trap marks the VM unusable.
    fn run<P: WasmParams, R: WasmResults>(
        &mut self,
        func: &TypedFunc<P, R>,
        params: P,
    ) -> Result<R, QuickJSError> {
        if let Some(trapped) = &self.cx.data().trapped {
            return Err(trapped.clone());
        }
        match func.call(&mut self.cx, params) {
            Ok(result) => Ok(result),
            Err(error) => {
                // A trap in a nested call (inside a host callback) was recorded first; keep it.
                let error = self
                    .cx
                    .data()
                    .trapped
                    .clone()
                    .unwrap_or_else(|| trap_error(&error));
                self.cx.data_mut().trapped = Some(error.clone());
                Err(error)
            }
        }
    }

    /// `run` from inside an import, where a failure propagates as a trap.
    fn run_in_import<P: WasmParams, R: WasmResults>(
        &mut self,
        func: &TypedFunc<P, R>,
        params: P,
    ) -> wasmtime::Result<R> {
        self.run(func, params).map_err(import_error)
    }

    fn memory(&self) -> &[u8] {
        self.ex().memory.data(&self.cx)
    }

    fn memory_mut(&mut self) -> &mut [u8] {
        let memory = self.ex().memory;
        memory.data_mut(&mut self.cx)
    }

    fn read_u32(&self, ptr: u32) -> Result<u32, QuickJSError> {
        let start = ptr as usize;
        self.memory()
            .get(start..start + 4)
            .map(|bytes| u32::from_le_bytes(bytes.try_into().expect("4 bytes")))
            .ok_or_else(|| QuickJSError::error("Offset is outside the bounds of the DataView"))
    }

    fn write_u32(&mut self, ptr: u32, value: u32) -> Result<(), QuickJSError> {
        let start = ptr as usize;
        match self.memory_mut().get_mut(start..start + 4) {
            Some(bytes) => {
                bytes.copy_from_slice(&value.to_le_bytes());
                Ok(())
            }
            None => Err(QuickJSError::error(
                "Offset is outside the bounds of the DataView",
            )),
        }
    }

    /// A handle that owns `ptr`, registered with the innermost `with_scope()` batch.
    fn handle(&mut self, ptr: u32) -> JSValueHandle {
        let handle = JSValueHandle::new(ptr, HandleKind::Owned);
        if let Some(scope) = self.cx.data_mut().scopes.last_mut() {
            scope.push((ptr, Rc::clone(&handle.disposed)));
        }
        handle
    }

    fn singleton(&mut self, ptr: u32) -> JSValueHandle {
        JSValueHandle::new(ptr, HandleKind::Singleton)
    }

    /// Called from wasm when a host function is invoked from QuickJS code.
    fn handle_host_call(
        &mut self,
        name_ptr: u32,
        name_len: u32,
        this_ptr: u32,
        argc: u32,
        argv_ptr: u32,
    ) -> wasmtime::Result<i32> {
        let start = name_ptr as usize;
        let name = match self.memory().get(start..start + name_len as usize) {
            Some(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            None => return Err(wasmtime::Error::msg("host_call name is outside memory")),
        };
        let ex = self.ex();
        let Some(callback) = self.cx.data().host_callbacks.get(&name).cloned() else {
            // Throw inside the guest: guest code can catch this like any other error.
            let err_handle = self
                .new_error(NewError::Message(&format!(
                    "Host callback \"{name}\" is not registered: it was unregistered, its ephemeral function handle \
                     was disposed, or it was never re-registered after a snapshot restore."
                )))
                .map_err(import_error)?;
            self.run_in_import(&ex.qjs_throw, err_handle.ptr as i32)?;
            err_handle.dispose(self).map_err(import_error)?;
            return Ok(0);
        };
        // `this_ptr` and the argv entries are owned by the C trampoline, which frees them after this call returns.
        let this_handle = JSValueHandle::new(this_ptr, HandleKind::Borrowed);
        let mut args = Vec::with_capacity(argc as usize);
        if argc > 0 && argv_ptr != 0 {
            for i in 0..argc {
                let arg_ptr = self.read_u32(argv_ptr + i * 4).map_err(import_error)?;
                args.push(JSValueHandle::new(arg_ptr, HandleKind::Borrowed));
            }
        }
        match callback(self, &this_handle, &args) {
            Ok(result) => self.run_in_import(&ex.qjs_dup_value, result.ptr as i32),
            Err(error) if error.is_trap() => Err(import_error(error)),
            Err(error) => {
                // Throw an exception inside QuickJS and return NULL to signal to the C trampoline that an exception
                // was thrown.
                let err_handle = self
                    .new_error(NewError::from(&error))
                    .map_err(import_error)?;
                self.run_in_import(&ex.qjs_throw, err_handle.ptr as i32)?;
                err_handle.dispose(self).map_err(import_error)?;
                Ok(0)
            }
        }
    }

    // ---- String helpers ----

    /// Write a string into wasm memory, NUL-terminated, returning the pointer and the length without the NUL. The
    /// caller must free it.
    fn write_string(&mut self, s: &str) -> Result<(u32, u32), QuickJSError> {
        let encoded = s.as_bytes();
        let ex = self.ex();
        let ptr = self.run(&ex.wasm_malloc, (encoded.len() + 1) as i32)? as u32;
        if ptr == 0 {
            return Err(QuickJSError::error("wasm_malloc failed"));
        }
        let start = ptr as usize;
        let memory = self.memory_mut();
        memory[start..start + encoded.len()].copy_from_slice(encoded);
        memory[start + encoded.len()] = 0;
        Ok((ptr, encoded.len() as u32))
    }

    /// Read a NUL-terminated C string from wasm memory.
    fn read_c_string(&self, ptr: u32) -> Result<String, QuickJSError> {
        let memory = self.memory();
        let start = ptr as usize;
        let tail = memory
            .get(start..)
            .ok_or_else(|| QuickJSError::error("C string is outside memory"))?;
        let end = tail
            .iter()
            .position(|&byte| byte == 0)
            .unwrap_or(tail.len());
        Ok(String::from_utf8_lossy(&tail[..end]).into_owned())
    }

    // ---- Cached property accessors ----

    /// Version information for the runtime.
    pub fn versions(&mut self) -> Result<Versions, QuickJSError> {
        if let Some(versions) = &self.cx.data().versions {
            return Ok(versions.clone());
        }
        let ex = self.ex();
        let ptr = self.run(&ex.qjs_get_quickjs_version, ())? as u32;
        let versions = Versions {
            quickjs_wasi: VERSION.to_owned(),
            quickjs: self.read_c_string(ptr)?,
        };
        self.cx.data_mut().versions = Some(versions.clone());
        Ok(versions)
    }

    /// The global object. Cached; disposing it does nothing.
    pub fn global(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ptr = match self.cx.data().global {
            Some(ptr) => ptr,
            None => {
                let ex = self.ex();
                let ptr = self.run(&ex.qjs_get_global, ())? as u32;
                self.cx.data_mut().global = Some(ptr);
                ptr
            }
        };
        Ok(self.singleton(ptr))
    }

    /// The undefined value. Cached; disposing it does nothing.
    pub fn undefined(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ptr = match self.cx.data().undefined {
            Some(ptr) => ptr,
            None => {
                let ex = self.ex();
                let ptr = self.run(&ex.qjs_get_undefined, ())? as u32;
                self.cx.data_mut().undefined = Some(ptr);
                ptr
            }
        };
        Ok(self.singleton(ptr))
    }

    /// The null value. Cached; disposing it does nothing.
    pub fn null(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ptr = match self.cx.data().null {
            Some(ptr) => ptr,
            None => {
                let ex = self.ex();
                let ptr = self.run(&ex.qjs_get_null, ())? as u32;
                self.cx.data_mut().null = Some(ptr);
                ptr
            }
        };
        Ok(self.singleton(ptr))
    }

    /// The true value. Cached; disposing it does nothing.
    pub fn true_(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ptr = match self.cx.data().true_ {
            Some(ptr) => ptr,
            None => {
                let ex = self.ex();
                let ptr = self.run(&ex.qjs_get_true, ())? as u32;
                self.cx.data_mut().true_ = Some(ptr);
                ptr
            }
        };
        Ok(self.singleton(ptr))
    }

    /// The false value. Cached; disposing it does nothing.
    pub fn false_(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ptr = match self.cx.data().false_ {
            Some(ptr) => ptr,
            None => {
                let ex = self.ex();
                let ptr = self.run(&ex.qjs_get_false, ())? as u32;
                self.cx.data_mut().false_ = Some(ptr);
                ptr
            }
        };
        Ok(self.singleton(ptr))
    }

    // ---- Public API ----

    /// Check if a result handle is an exception and fail with a `JSException` if so.
    fn throw_if_exception(&mut self, result: JSValueHandle) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        if self.run(&ex.qjs_is_exception, result.ptr as i32)? != 0 {
            let exc = self.get_exception()?;
            result.dispose(self)?;
            return Err(QuickJSError::Exception(JSException::new(self, exc)?));
        }
        Ok(result)
    }

    /// Evaluate JavaScript code and return the result as a handle. If the code throws, the error is
    /// `QuickJSError::Exception`.
    pub fn eval_code(
        &mut self,
        code: &str,
        filename: &str,
        flags: i32,
    ) -> Result<JSValueHandle, QuickJSError> {
        let (code_ptr, code_len) = self.write_string(code)?;
        let (fn_ptr, _) = self.write_string(filename)?;
        let ex = self.ex();
        let result_ptr = self.run(
            &ex.qjs_eval,
            (code_ptr as i32, code_len as i32, fn_ptr as i32, flags),
        )? as u32;
        self.run(&ex.wasm_free, code_ptr as i32)?;
        self.run(&ex.wasm_free, fn_ptr as i32)?;
        let result = self.handle(result_ptr);
        self.throw_if_exception(result)
    }

    /// Execute all pending microtask jobs (promise reactions, etc.). Returns the number of jobs executed.
    pub fn execute_pending_jobs(&mut self) -> Result<u32, QuickJSError> {
        let ex = self.ex();
        let mut count = 0;
        while self.run(&ex.qjs_is_job_pending, ())? != 0 {
            let result = self.run(&ex.qjs_execute_pending_job, ())?;
            if result < 0 {
                let exc = self.get_exception()?;
                let text = exc.to_string(self)?;
                return Err(QuickJSError::error(format!("Job execution error: {text}")));
            }
            count += 1;
        }
        Ok(count)
    }

    /// Explicitly trigger garbage collection.
    pub fn run_gc(&mut self) -> Result<(), QuickJSError> {
        let ex = self.ex();
        self.run(&ex.qjs_run_gc, ())
    }

    /// Create a new QuickJS string value.
    pub fn new_string(&mut self, s: &str) -> Result<JSValueHandle, QuickJSError> {
        let (ptr, len) = self.write_string(s)?;
        let ex = self.ex();
        let result_ptr = self.run(&ex.qjs_new_string, (ptr as i32, len as i32))? as u32;
        self.run(&ex.wasm_free, ptr as i32)?;
        Ok(self.handle(result_ptr))
    }

    /// Create a new QuickJS number value.
    pub fn new_number(&mut self, num: f64) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let ptr = self.run(&ex.qjs_new_number, num)? as u32;
        Ok(self.handle(ptr))
    }

    /// Create a new QuickJS object value.
    pub fn new_object(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let ptr = self.run(&ex.qjs_new_object, ())? as u32;
        Ok(self.handle(ptr))
    }

    /// Create a new QuickJS function backed by a host callback.
    pub fn new_function(
        &mut self,
        name: &str,
        callback: HostCallback,
    ) -> Result<JSValueHandle, QuickJSError> {
        if self.cx.data().host_callbacks.contains_key(name) {
            return Err(QuickJSError::error(format!(
                "Host callback with name \"{name}\" is already registered"
            )));
        }
        self.cx
            .data_mut()
            .host_callbacks
            .insert(name.to_owned(), callback);
        let (name_ptr, name_len) = self.write_string(name)?;
        let ex = self.ex();
        let result_ptr = self.run(
            &ex.qjs_new_host_function,
            (name_ptr as i32, name_len as i32, 0),
        )? as u32;
        self.run(&ex.wasm_free, name_ptr as i32)?;
        Ok(self.handle(result_ptr))
    }

    /// Run `f` with a handle scope: every handle created during the call is disposed when it returns, except those
    /// passed to `escape()`. Scopes nest: `escape()` hands the handle to the enclosing scope when there is one.
    pub fn with_scope<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        self.cx.data_mut().scopes.push(Vec::new());
        let result = f(self);
        let tracked = self.cx.data_mut().scopes.pop().unwrap_or_default();
        for (ptr, disposed) in tracked {
            if !disposed.get() {
                disposed.set(true);
                let ex = self.ex();
                // A trapped VM frees nothing; it is gone as a whole.
                let _ = self.run(&ex.qjs_free_value, ptr as i32);
            }
        }
        result
    }

    /// Keep `handle` past the innermost `with_scope()`, `scope.escape(handle)`.
    pub fn escape(&mut self, handle: JSValueHandle) -> JSValueHandle {
        let scopes = &mut self.cx.data_mut().scopes;
        if let Some(innermost) = scopes.last_mut()
            && let Some(index) = innermost
                .iter()
                .position(|(_, disposed)| Rc::ptr_eq(disposed, &handle.disposed))
        {
            let tracked = innermost.remove(index);
            let depth = scopes.len();
            if depth >= 2 {
                scopes[depth - 2].push(tracked);
            }
        }
        handle
    }

    /// Call a QuickJS function. If the function throws, the error is `QuickJSError::Exception`.
    pub fn call_function(
        &mut self,
        func: &JSValueHandle,
        this_val: &JSValueHandle,
        args: &[&JSValueHandle],
    ) -> Result<JSValueHandle, QuickJSError> {
        let result = self.call_function_raw(func, this_val, args)?;
        self.throw_if_exception(result)
    }

    /// Call a QuickJS function without checking for an exception.
    pub fn call_function_raw(
        &mut self,
        func: &JSValueHandle,
        this_val: &JSValueHandle,
        args: &[&JSValueHandle],
    ) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let argc = args.len() as u32;
        let mut argv_ptr = 0;
        if argc > 0 {
            argv_ptr = self.run(&ex.wasm_malloc, (argc * 4) as i32)? as u32;
            for (i, arg) in args.iter().enumerate() {
                self.write_u32(argv_ptr + i as u32 * 4, arg.ptr)?;
            }
        }
        let result_ptr = self.run(
            &ex.qjs_call,
            (
                func.ptr as i32,
                this_val.ptr as i32,
                argc as i32,
                argv_ptr as i32,
            ),
        )? as u32;
        if argv_ptr != 0 {
            self.run(&ex.wasm_free, argv_ptr as i32)?;
        }
        Ok(self.handle(result_ptr))
    }

    /// Set a property on an object, with a value as the key.
    pub fn set_prop(
        &mut self,
        obj: &JSValueHandle,
        key: &JSValueHandle,
        value: &JSValueHandle,
    ) -> Result<(), QuickJSError> {
        let ex = self.ex();
        self.run(
            &ex.qjs_set_prop_value,
            (obj.ptr as i32, key.ptr as i32, value.ptr as i32),
        )?;
        Ok(())
    }

    /// Get a property from an object, with a value as the key.
    pub fn get_prop(
        &mut self,
        obj: &JSValueHandle,
        key: &JSValueHandle,
    ) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let ptr = self.run(&ex.qjs_get_prop_value, (obj.ptr as i32, key.ptr as i32))? as u32;
        Ok(self.handle(ptr))
    }

    /// Get the current exception, if any.
    pub fn get_exception(&mut self) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let ptr = self.run(&ex.qjs_get_exception, ())? as u32;
        Ok(self.handle(ptr))
    }

    /// Create a new QuickJS Error object from a message or a host error.
    pub fn new_error(&mut self, error: NewError<'_>) -> Result<JSValueHandle, QuickJSError> {
        let ex = self.ex();
        let err_ptr = self.run(&ex.qjs_new_error, ())? as u32;
        let err_handle = self.handle(err_ptr);
        match error {
            NewError::Message(message) => {
                let msg_handle = self.new_string(message)?;
                err_handle.set_prop(self, "message", &msg_handle)?;
                msg_handle.dispose(self)?;
            }
            NewError::Error {
                name,
                message,
                stack,
            } => {
                let msg_handle = self.new_string(message)?;
                err_handle.set_prop(self, "message", &msg_handle)?;
                msg_handle.dispose(self)?;
                if !name.is_empty() {
                    let name_handle = self.new_string(name)?;
                    err_handle.set_prop(self, "name", &name_handle)?;
                    name_handle.dispose(self)?;
                }
                if let Some(stack) = stack.filter(|stack| !stack.is_empty()) {
                    let stack_handle = self.new_string(stack)?;
                    err_handle.set_prop(self, "stack", &stack_handle)?;
                    stack_handle.dispose(self)?;
                }
            }
        }
        Ok(err_handle)
    }

    // ---- Internal exports (`vm._getExports()`) ----

    /// `qjs_is_job_pending()`: whether a promise job waits.
    pub fn qjs_is_job_pending(&mut self) -> Result<bool, QuickJSError> {
        let ex = self.ex();
        Ok(self.run(&ex.qjs_is_job_pending, ())? != 0)
    }

    /// `qjs_execute_pending_job()`: runs one job; negative when it failed.
    pub fn qjs_execute_pending_job(&mut self) -> Result<i32, QuickJSError> {
        let ex = self.ex();
        self.run(&ex.qjs_execute_pending_job, ())
    }
}

/// The argument of `new_error`: a string message, or an `Error` whose name, message and stack are copied.
#[derive(Debug, Clone, Copy)]
pub enum NewError<'a> {
    Message(&'a str),
    Error {
        name: &'a str,
        message: &'a str,
        stack: Option<&'a str>,
    },
}

impl<'a> From<&'a QuickJSError> for NewError<'a> {
    fn from(error: &'a QuickJSError) -> Self {
        match error {
            QuickJSError::Exception(exception) => NewError::Error {
                name: &exception.name,
                message: &exception.message,
                stack: exception.stack.as_deref(),
            },
            QuickJSError::Error { name, message } | QuickJSError::Trap { name, message } => {
                NewError::Error {
                    name,
                    message,
                    stack: None,
                }
            }
        }
    }
}

// ---- lossless string helpers ----

/// Decode the WTF-8 bytes `JS_ToCStringLen2` writes. A surrogate code point (a 3-byte sequence `ED A0..BF xx`) has no
/// Rust `char`: a pair becomes its character, a lone one U+FFFD.
fn decode_wtf8(bytes: &[u8]) -> String {
    let has_surrogate_sequence = bytes
        .windows(2)
        .any(|pair| pair[0] == 0xed && (0xa0..=0xbf).contains(&pair[1]));
    if !has_surrogate_sequence {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let mut units: Vec<u16> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    let byte = |index: usize| u32::from(bytes.get(index).copied().unwrap_or(0));
    while i < bytes.len() {
        let b0 = byte(i);
        if b0 < 0x80 {
            units.push(b0 as u16);
            i += 1;
        } else if b0 < 0xe0 {
            units.push((((b0 & 0x1f) << 6) | (byte(i + 1) & 0x3f)) as u16);
            i += 2;
        } else if b0 < 0xf0 {
            units.push(
                (((b0 & 0x0f) << 12) | ((byte(i + 1) & 0x3f) << 6) | (byte(i + 2) & 0x3f)) as u16,
            );
            i += 3;
        } else {
            let cp = ((b0 & 0x07) << 18)
                | ((byte(i + 1) & 0x3f) << 12)
                | ((byte(i + 2) & 0x3f) << 6)
                | (byte(i + 3) & 0x3f);
            let mut buffer = [0u16; 2];
            units.extend_from_slice(
                char::from_u32(cp)
                    .unwrap_or('\u{fffd}')
                    .encode_utf16(&mut buffer),
            );
            i += 4;
        }
    }
    String::from_utf16_lossy(&units)
}

// ---- JSException ----

/// An exception thrown from QuickJS code, with the error's name, message and stack read when it was caught, and a
/// live handle to the thrown value.
#[derive(Clone)]
pub struct JSException {
    /// A live handle to the QuickJS exception value.
    pub handle: JSValueHandle,
    pub name: String,
    pub message: String,
    pub stack: Option<String>,
}

impl fmt::Debug for JSException {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JSException")
            .field("name", &self.name)
            .field("message", &self.message)
            .field("stack", &self.stack)
            .finish()
    }
}

impl JSException {
    fn new(vm: &mut Vm<'_>, handle: JSValueHandle) -> Result<Self, QuickJSError> {
        // The same reads in the same order as the glue: `toString` may run guest code.
        let msg_handle = handle.get_prop(vm, "message")?;
        let name_handle = handle.get_prop(vm, "name")?;
        let name = if name_handle.is_undefined(vm)? {
            "Error".to_owned()
        } else {
            name_handle.to_string(vm)?
        };
        name_handle.dispose(vm)?;
        let message = if msg_handle.is_undefined(vm)? {
            handle.to_string(vm)?
        } else {
            msg_handle.to_string(vm)?
        };
        let stack_handle = handle.get_prop(vm, "stack")?;
        let stack = if stack_handle.is_undefined(vm)? {
            None
        } else {
            Some(stack_handle.to_string(vm)?)
        };
        stack_handle.dispose(vm)?;
        msg_handle.dispose(vm)?;
        Ok(Self {
            handle,
            name,
            message,
            stack,
        })
    }

    pub fn dispose(self, vm: &mut Vm<'_>) -> Result<(), QuickJSError> {
        self.handle.dispose(vm)
    }
}

// ---- JSValue Handle ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HandleKind {
    Owned,
    /// A cached singleton (`undefined`, `null`, `true`, `false`, the global object): `dispose()` does nothing.
    Singleton,
    /// The `this`/argument values of a host callback, owned by the C trampoline: `dispose()` does nothing and no scope
    /// tracks them. A callback that keeps one past its call takes `dup()`.
    Borrowed,
}

/// A handle to a JSValue inside the QuickJS wasm instance: a pointer to a heap box in linear memory. Clones share the
/// handle, as JavaScript references to one handle object do.
#[derive(Debug, Clone)]
pub struct JSValueHandle {
    ptr: u32,
    kind: HandleKind,
    disposed: Rc<Cell<bool>>,
}

impl JSValueHandle {
    fn new(ptr: u32, kind: HandleKind) -> Self {
        Self {
            ptr,
            kind,
            disposed: Rc::new(Cell::new(false)),
        }
    }

    /// The pointer to the value's box in linear memory.
    pub fn ptr(&self) -> u32 {
        self.ptr
    }

    /// Whether `dispose()` has been called on this handle, here or through its `with_scope()`.
    pub fn disposed(&self) -> bool {
        self.disposed.get()
    }

    fn check(vm: &mut Vm<'_>, func: &TypedFunc<i32, i32>, ptr: u32) -> Result<bool, QuickJSError> {
        Ok(vm.run(func, ptr as i32)? != 0)
    }

    pub fn is_undefined(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_undefined, self.ptr)
    }

    pub fn is_null(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_null, self.ptr)
    }

    pub fn is_number(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_number, self.ptr)
    }

    pub fn is_string(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_string, self.ptr)
    }

    pub fn is_object(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_object, self.ptr)
    }

    pub fn is_function(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_function, self.ptr)
    }

    pub fn is_error(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_is_error, self.ptr)
    }

    /// Extract the value as a boolean, applying JavaScript truthiness.
    pub fn to_boolean(&self, vm: &mut Vm<'_>) -> Result<bool, QuickJSError> {
        let ex = vm.ex();
        Self::check(vm, &ex.qjs_get_bool, self.ptr)
    }

    /// Get a property by name.
    pub fn get_prop(&self, vm: &mut Vm<'_>, name: &str) -> Result<JSValueHandle, QuickJSError> {
        if name.contains('\0') {
            // A NUL in the key cannot cross the C-string API; go through a length-aware guest string key instead.
            let key_handle = vm.new_string(name)?;
            let result = vm.get_prop(self, &key_handle);
            key_handle.dispose(vm)?;
            return result;
        }
        let (name_ptr, _) = vm.write_string(name)?;
        let ex = vm.ex();
        let result_ptr =
            vm.run(&ex.qjs_get_prop_string, (self.ptr as i32, name_ptr as i32))? as u32;
        vm.run(&ex.wasm_free, name_ptr as i32)?;
        Ok(vm.handle(result_ptr))
    }

    /// Set a property by name.
    pub fn set_prop(
        &self,
        vm: &mut Vm<'_>,
        name: &str,
        value: &JSValueHandle,
    ) -> Result<(), QuickJSError> {
        if name.contains('\0') {
            let key_handle = vm.new_string(name)?;
            let result = vm.set_prop(self, &key_handle, value);
            key_handle.dispose(vm)?;
            return result;
        }
        let (name_ptr, _) = vm.write_string(name)?;
        let ex = vm.ex();
        vm.run(
            &ex.qjs_set_prop_string,
            (self.ptr as i32, name_ptr as i32, value.ptr as i32),
        )?;
        vm.run(&ex.wasm_free, name_ptr as i32)?;
        Ok(())
    }

    /// Extract the value as a number.
    pub fn to_number(&self, vm: &mut Vm<'_>) -> Result<f64, QuickJSError> {
        let ex = vm.ex();
        vm.run(&ex.qjs_get_float64, self.ptr as i32)
    }

    /// Extract the value as a string. For values that are not strings this runs the JavaScript string conversion,
    /// which may run guest code.
    pub fn to_string(&self, vm: &mut Vm<'_>) -> Result<String, QuickJSError> {
        let ex = vm.ex();
        let len_ptr = vm.run(&ex.wasm_malloc, 4)? as u32;
        if len_ptr == 0 {
            return Err(QuickJSError::error("wasm_malloc failed"));
        }
        let result = (|| {
            let cstr_ptr =
                vm.run(&ex.qjs_get_string_len, (self.ptr as i32, len_ptr as i32))? as u32;
            if cstr_ptr == 0 {
                return Ok("<null>".to_owned());
            }
            let len = vm.read_u32(len_ptr)? as usize;
            let start = cstr_ptr as usize;
            let s = match vm.memory().get(start..start + len) {
                Some(bytes) => decode_wtf8(bytes),
                None => return Err(QuickJSError::error("string is outside memory")),
            };
            vm.run(&ex.qjs_free_cstring, cstr_ptr as i32)?;
            Ok(s)
        })();
        let freed = vm.run(&ex.wasm_free, len_ptr as i32);
        let s = result?;
        freed?;
        Ok(s)
    }

    /// Duplicate this handle (increment refcount).
    pub fn dup(&self, vm: &mut Vm<'_>) -> Result<JSValueHandle, QuickJSError> {
        let ex = vm.ex();
        let ptr = vm.run(&ex.qjs_dup_value, self.ptr as i32)? as u32;
        Ok(vm.handle(ptr))
    }

    /// Dispose this handle, freeing the heap-allocated JSValue. Disposing twice frees once.
    pub fn dispose(&self, vm: &mut Vm<'_>) -> Result<(), QuickJSError> {
        if self.kind != HandleKind::Owned {
            return Ok(());
        }
        if !self.disposed.get() {
            self.disposed.set(true);
            let ex = vm.ex();
            vm.run(&ex.qjs_free_value, self.ptr as i32)?;
        }
        Ok(())
    }
}

// ---- workerLauncher and CodemodeSandbox ----

/// `defaultWorkerUrl()`: this crate's own worker (runtime/worker.rs), which starts a VM (runtime/vm.rs) with the
/// worker's data and hands it the host's messages.
pub fn default_worker_url() -> CodemodeWorkerUrl {
    Arc::new(|| {
        let main: CodemodeWorkerMain = Box::new(
            |data: WorkerData,
             context: WorkerContext<HostToWorkerMessage>,
             post: CodemodeWorkerPost| {
                let post: VmPost = Rc::new(move |message: WorkerToHostMessage| {
                    post(serde_json::to_value(message).expect("protocol messages serialize"))
                });
                let crash = Rc::clone(&post);
                let WorkerData {
                    data,
                    wasm,
                    interrupt,
                } = data;
                crate::runtime::worker::main(
                    context,
                    |should_interrupt| {
                        start_vm(StartVmOptions {
                            data,
                            wasm,
                            max_stack_size: None,
                            interrupt_budget: None,
                            post,
                            should_interrupt,
                            terminate: Some(interrupt),
                        })
                        .map_err(|error| error.to_string())
                    },
                    |session: &mut VmSession, message| session.deliver(message),
                    move |message| crash(WorkerToHostMessage::Crash { message }),
                );
            },
        );
        Ok(main)
    })
}

/// The host's side of one worker: messages go to its thread, and `stop` terminates it.
struct WorkerChannel {
    worker: std::sync::Mutex<crate::runtime::worker::Worker<HostToWorkerMessage>>,
}

impl VmChannel for WorkerChannel {
    fn post(&self, message: HostToWorkerMessage) {
        self.worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .post_message(message);
    }

    fn stop(&self) -> futures::future::BoxFuture<'static, Result<(), String>> {
        // A non-interruptible built-in can delay the thread's end until it returns. Do not hold up the result while
        // that worker exits.
        self.worker
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .terminate();
        Box::pin(async { Ok(()) })
    }
}

/// Whether a message is one of the dependency reports Node 24/26 `--watch` leaks onto the worker channel
/// (nodejs/node#65044). Rust workers never post them, but a worker main a host passes may.
fn is_watch_notification(message: &Value) -> bool {
    message.as_object().is_some_and(|message| {
        message.contains_key("watch:import") || message.contains_key("watch:require")
    })
}

/// Each execution gets its own worker thread and QuickJS VM. A fresh worker per run keeps termination simple: a
/// runaway script, including one that only spins the microtask queue, is killed with `terminate()` and cannot poison
/// a later run. Before terminating, the host sets a shared interrupt flag that the VM polls, and wasm that does not
/// poll it stops at the next epoch tick. Stopping requests termination without waiting for exit: some built-ins do not
/// poll the flag, so a worker can outlive the script's result.
fn worker_launcher(options: CodemodeSandboxOptions) -> VmLauncher {
    Arc::new(move |data: VmStartData, events: VmEvents| {
        let options = options.clone();
        Box::pin(async move {
            let module = match &options.wasm {
                Some(wasm) => wasm.get().await,
                None => tokio::task::spawn_blocking(|| load_quickjs_wasm(None))
                    .await
                    .map_err(|error| error.to_string())
                    .and_then(|loaded| loaded.map_err(|error| error.to_string())),
            }
            .map_err(|error| format!("Failed to load QuickJS: {error}"))?;
            let release = match &options.acquire_worker {
                Some(acquire_worker) => Some(acquire_worker()?),
                None => None,
            };
            let worker_url = options
                .worker_url
                .clone()
                .unwrap_or_else(default_worker_url);
            let post: CodemodeWorkerPost = {
                let message = Arc::clone(&events.message);
                Arc::new(move |value: Value| {
                    if is_watch_notification(&value) {
                        return;
                    }
                    message(value);
                })
            };
            let spawned = worker_url().and_then(|main| {
                crate::runtime::worker::spawn(
                    "codemode-worker",
                    move |context: WorkerContext<HostToWorkerMessage>| {
                        let data = WorkerData {
                            data,
                            wasm: module,
                            interrupt: context.interrupt.clone(),
                        };
                        main(data, context, post);
                    },
                )
                .map_err(|error| error.to_string())
            });
            let worker = match spawned {
                Ok(worker) => worker,
                Err(error) => {
                    if let Some(release) = release {
                        release();
                    }
                    return Err(format!("Failed to start worker: {error}"));
                }
            };
            let exited = worker.exited();
            // `onWorkerStarted`'s promise resolves after the release.
            let (reported_exit, started_exited) = tokio::sync::oneshot::channel::<()>();
            tokio::spawn(async move {
                let exit = exited.await;
                let code = match exit {
                    WorkerExit::Returned => 0,
                    WorkerExit::Panicked(message) => {
                        (events.failure)(CodemodeError {
                            kind: CodemodeErrorKind::Sandbox,
                            name: Some("Error".to_owned()),
                            message,
                            stack: None,
                        });
                        1
                    }
                };
                (events.failure)(CodemodeError {
                    kind: CodemodeErrorKind::Sandbox,
                    name: None,
                    message: format!("Worker exited with code {code} before the script settled"),
                    stack: None,
                });
                if let Some(release) = release {
                    release();
                }
                let _ = reported_exit.send(());
            });
            let channel = Arc::new(WorkerChannel {
                worker: std::sync::Mutex::new(worker),
            });
            if let Some(on_worker_started) = &options.on_worker_started
                && let Err(error) = on_worker_started(Box::pin(async move {
                    let _ = started_exited.await;
                }))
            {
                let _ = channel.stop().await;
                return Err(error);
            }
            Ok(channel as Arc<dyn VmChannel>)
        })
    })
}

/// Runs JavaScript in a QuickJS VM (a separate wasm instance) inside a worker thread. The worker keeps script
/// execution off the host's threads: QuickJS runs synchronously, so a spinning script would block them.
pub struct CodemodeSandbox {
    base: CodemodeSandboxBase,
}

impl CodemodeSandbox {
    pub fn new(options: CodemodeSandboxOptions) -> Result<CodemodeSandbox, CodemodeSandboxError> {
        let base = options.base.clone();
        Ok(CodemodeSandbox {
            base: CodemodeSandboxBase::new(base, worker_launcher(options))?,
        })
    }
}

impl std::ops::Deref for CodemodeSandbox {
    type Target = CodemodeSandboxBase;

    fn deref(&self) -> &CodemodeSandboxBase {
        &self.base
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;
    use crate::runtime::worker::run_on_execution_thread;
    use crate::wasm::load_quickjs_wasm;

    fn create(configure: impl FnOnce(&mut QuickJSOptions)) -> QuickJS {
        let mut options = QuickJSOptions::new(load_quickjs_wasm(None).unwrap());
        configure(&mut options);
        QuickJS::create(options).unwrap()
    }

    fn eval_string(vm: &mut Vm<'_>, code: &str) -> Result<String, QuickJSError> {
        let handle = vm.eval_code(code, "test.js", 0)?;
        let text = handle.to_string(vm)?;
        handle.dispose(vm)?;
        Ok(text)
    }

    #[test]
    fn evaluates_code() {
        run_on_execution_thread(|| {
            let mut qjs = create(|_| {});
            let mut vm = qjs.vm();
            let result = vm.eval_code("1 + 2", "<eval>", 0).unwrap();
            assert_eq!(result.to_number(&mut vm).unwrap(), 3.0);
            result.dispose(&mut vm).unwrap();
            assert_eq!(
                eval_string(
                    &mut vm,
                    "JSON.stringify({ a: [1, 'x\\u0000y', null], b: 'héllo 🌍' })"
                )
                .unwrap(),
                r#"{"a":[1,"x\u0000y",null],"b":"héllo 🌍"}"#
            );
            assert_eq!(eval_string(&mut vm, "'a\\u0000b'").unwrap(), "a\0b");
            // A lone surrogate has no Rust char.
            assert_eq!(eval_string(&mut vm, "'x\\ud800y'").unwrap(), "x\u{fffd}y");
            let versions = vm.versions().unwrap();
            assert_eq!(versions.quickjs_wasi, "3.6.2");
            assert_eq!(versions.quickjs, "0.17.0");
        });
    }

    #[test]
    fn reports_exceptions() {
        run_on_execution_thread(|| {
            let mut qjs = create(|_| {});
            let mut vm = qjs.vm();
            let Err(QuickJSError::Exception(error)) = vm.eval_code(
                "function fail() { throw new TypeError('bad ' + 'input'); }\nfail();",
                "codemode.js",
                0,
            ) else {
                panic!("expected an exception");
            };
            assert_eq!(error.name, "TypeError");
            assert_eq!(error.message, "bad input");
            let stack = error.stack.clone().unwrap();
            assert!(stack.contains("at fail (codemode.js:1"), "{stack}");
            error.dispose(&mut vm).unwrap();
            let Err(QuickJSError::Exception(error)) = vm.eval_code("throw 42", "x.js", 0) else {
                panic!("expected an exception");
            };
            assert_eq!(
                (
                    error.name.as_str(),
                    error.message.as_str(),
                    error.stack.as_deref()
                ),
                ("Error", "42", None)
            );
            let Err(QuickJSError::Exception(error)) = vm.eval_code("let = ;", "x.js", 0) else {
                panic!("expected a syntax error");
            };
            assert_eq!(error.name, "SyntaxError");
            // The VM is still usable.
            assert_eq!(eval_string(&mut vm, "'ok'").unwrap(), "ok");
        });
    }

    #[test]
    fn host_call_round_trip() {
        run_on_execution_thread(|| {
            let mut qjs = create(|_| {});
            let mut vm = qjs.vm();
            let calls: Rc<RefCell<Vec<(String, f64)>>> = Rc::default();
            let seen = Rc::clone(&calls);
            let bridge = vm
                .new_function(
                    "bridge",
                    Rc::new(move |vm, _this, args| {
                        let kind = args[0].to_string(vm)?;
                        if kind == "fail" {
                            return Err(QuickJSError::error("host said no"));
                        }
                        let number = args[1].to_number(vm)?;
                        seen.borrow_mut().push((kind.clone(), number));
                        vm.new_string(&format!("{kind}:{}", number * 2.0))
                    }),
                )
                .unwrap();
            let global = vm.global().unwrap();
            global.set_prop(&mut vm, "bridge", &bridge).unwrap();
            assert_eq!(
                eval_string(&mut vm, "bridge('double', 21) + '!'").unwrap(),
                "double:42!"
            );
            assert_eq!(
                eval_string(
                    &mut vm,
                    "try { bridge('fail', 0) } catch (e) { `${e instanceof Error} ${e.name}: ${e.message}` }"
                )
                .unwrap(),
                "true Error: host said no"
            );
            assert_eq!(calls.borrow().as_slice(), &[("double".to_owned(), 21.0)]);
            // Calling a function value from the host, with arguments and `this`.
            let func = vm
                .eval_code("(function (a, b) { return this.base + a + b; })", "f.js", 0)
                .unwrap();
            let this = vm.eval_code("({ base: 'x' })", "t.js", 0).unwrap();
            let a = vm.new_string("y").unwrap();
            let b = vm.new_number(1.5).unwrap();
            let result = vm.call_function(&func, &this, &[&a, &b]).unwrap();
            assert_eq!(result.to_string(&mut vm).unwrap(), "xy1.5");
            assert!(matches!(
                vm.new_function("bridge", Rc::new(|vm, _, _| vm.undefined())),
                Err(QuickJSError::Error { .. })
            ));
        });
    }

    #[test]
    fn runs_promise_jobs() {
        run_on_execution_thread(|| {
            let mut qjs = create(|_| {});
            let mut vm = qjs.vm();
            let global = vm.global().unwrap();
            let out = vm
                .new_function("out", Rc::new(|vm, _, _| vm.undefined()))
                .unwrap();
            global.set_prop(&mut vm, "out", &out).unwrap();
            vm.eval_code(
                "globalThis.log = []; (async () => { log.push(1); await null; log.push(2); await null; log.push(3); })()",
                "p.js",
                0,
            )
            .unwrap();
            assert_eq!(eval_string(&mut vm, "log.join()").unwrap(), "1");
            let mut jobs = 0;
            while vm.qjs_is_job_pending().unwrap() {
                assert!(vm.qjs_execute_pending_job().unwrap() >= 0);
                jobs += 1;
            }
            assert!(jobs >= 2);
            assert_eq!(eval_string(&mut vm, "log.join()").unwrap(), "1,2,3");
            vm.eval_code("Promise.resolve().then(() => log.push(4))", "p.js", 0)
                .unwrap();
            assert_eq!(vm.execute_pending_jobs().unwrap(), 1);
            assert_eq!(eval_string(&mut vm, "log.join()").unwrap(), "1,2,3,4");
        });
    }

    #[test]
    fn scopes_free_handles_except_escaped_ones() {
        run_on_execution_thread(|| {
            let mut qjs = create(|_| {});
            let mut vm = qjs.vm();
            let (inner, kept) = vm.with_scope(|vm| {
                let inner = vm.new_string("temporary").unwrap();
                let kept = vm.new_string("kept").unwrap();
                let kept = vm.escape(kept);
                (inner, kept)
            });
            assert!(inner.disposed());
            assert!(!kept.disposed());
            assert_eq!(kept.to_string(&mut vm).unwrap(), "kept");
            // Disposing again does nothing.
            inner.dispose(&mut vm).unwrap();
            kept.dispose(&mut vm).unwrap();
            assert!(kept.disposed());
        });
    }

    #[test]
    fn interrupt_handler_stops_a_spinning_script() {
        run_on_execution_thread(|| {
            let polls = Rc::new(Cell::new(0u32));
            let counter = Rc::clone(&polls);
            let mut qjs = create(|options| {
                options.interrupt_handler = Some(Box::new(move || {
                    counter.set(counter.get() + 1);
                    counter.get() > 3
                }));
            });
            let mut vm = qjs.vm();
            let Err(QuickJSError::Exception(error)) = vm.eval_code(
                "try { while (true) {} } catch (e) { 'caught' }",
                "spin.js",
                0,
            ) else {
                panic!("expected the interrupt");
            };
            assert_eq!(
                (error.name.as_str(), error.message.as_str()),
                ("InternalError", "interrupted")
            );
            assert!(polls.get() > 3);
        });
    }

    #[test]
    fn terminate_stops_wasm_that_never_polls() {
        let interrupt = Interrupt::new();
        let stopper = interrupt.clone();
        run_on_execution_thread(move || {
            let mut qjs = create(|options| options.terminate = Some(interrupt));
            let mut vm = qjs.vm();
            // The stop is set once the VM exists: set during a slow `create`, it would fail the create instead.
            let thread = std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(200));
                stopper.set();
            });
            // No interrupt handler: QuickJS's own polling never stops it.
            let error = vm.eval_code("while (true) {}", "spin.js", 0).unwrap_err();
            assert!(error.is_trap(), "{error}");
            assert_eq!(error.to_string(), "Error: Execution terminated");
            // The VM refuses every later call.
            assert!(vm.eval_code("1", "x.js", 0).unwrap_err().is_trap());
            thread.join().unwrap();
        });
    }

    #[test]
    fn terminating_one_vm_leaves_others_running() {
        let other = Interrupt::new();
        other.set();
        run_on_execution_thread(move || {
            let mut qjs = create(|options| options.terminate = Some(Interrupt::new()));
            let mut vm = qjs.vm();
            other.set();
            assert_eq!(
                eval_string(
                    &mut vm,
                    "let n = 0; for (let i = 0; i < 1e6; i++) n += i; String(n)"
                )
                .unwrap(),
                "499999500000"
            );
        });
    }

    #[test]
    fn memory_limit_throws_out_of_memory() {
        run_on_execution_thread(|| {
            let mut qjs = create(|options| options.memory_limit = Some(4.0 * 1024.0 * 1024.0));
            let mut vm = qjs.vm();
            let Err(QuickJSError::Exception(error)) = vm.eval_code(
                "const parts = []; while (true) parts.push('x'.repeat(1024) + parts.length);",
                "oom.js",
                0,
            ) else {
                panic!("expected out of memory");
            };
            assert_eq!(error.name, "InternalError");
            assert_eq!(error.message, "out of memory");
            // Within the limit the VM still works.
            assert_eq!(
                eval_string(&mut vm, "'still ' + 'alive'").unwrap(),
                "still alive"
            );
            let mut unlimited = create(|_| {});
            let mut vm = unlimited.vm();
            assert_eq!(
                eval_string(&mut vm, "const p = []; for (let i = 0; i < 8192; i++) p.push('x'.repeat(1024) + i); String(p.length)")
                    .unwrap(),
                "8192"
            );
        });
    }

    #[test]
    fn deep_recursion_is_a_catchable_range_error() {
        run_on_execution_thread(|| {
            let mut qjs = create(|options| options.max_stack_size = Some(MAX_STACK_SIZE));
            let mut vm = qjs.vm();
            assert_eq!(
                eval_string(
                    &mut vm,
                    "function f(n) { return f(n + 1) + 1; } try { f(0) } catch (e) { `${e.name}: ${e.message}` }"
                )
                .unwrap(),
                "RangeError: Maximum call stack size exceeded"
            );
            // The depth QuickJS reaches is its own (512 KiB of linear memory), the same as on Node.
            assert_eq!(
                eval_string(
                    &mut vm,
                    "let d = 0; function f() { d++; f(); } try { f() } catch (e) {} \
                     let d2 = 0; function g(a,b,c) { d2++; return [1,2,3].map(() => g(a,b,c)); } \
                     try { g(1,2,3) } catch (e) {} JSON.stringify([d, d2])"
                )
                .unwrap(),
                "[2182,606]"
            );
        });
        assert!(matches!(
            QuickJS::create({
                let mut options = QuickJSOptions::new(load_quickjs_wasm(None).unwrap());
                options.max_stack_size = Some(MAX_STACK_SIZE + 1);
                options
            }),
            Err(QuickJSError::Error { ref name, .. }) if name == "RangeError"
        ));
    }

    #[test]
    fn fixed_timezone_offset() {
        run_on_execution_thread(|| {
            let mut qjs =
                create(|options| options.timezone_offset = TimezoneOffset::Minutes(-120.0));
            let mut vm = qjs.vm();
            assert_eq!(
                eval_string(
                    &mut vm,
                    "const d = new Date(0); `${d.getTimezoneOffset()} ${d.getHours()}`"
                )
                .unwrap(),
                "-120 2"
            );
        });
    }

    /// The deterministic WASI of runtime/vm.rs: the clock reads a seed-derived value while the context is created, then
    /// virtual time; randomness is mulberry32 over the seed.
    struct DeterministicWasi {
        clock: Rc<RefCell<VirtualClock>>,
        state: u32,
    }

    struct VirtualClock {
        creating: bool,
        started_at: f64,
        now: f64,
        seed: u32,
    }

    impl DeterministicWasi {
        fn next(&mut self) -> u32 {
            self.state = self.state.wrapping_add(0x6d2b_79f5);
            let state = self.state;
            let mut value = (state ^ (state >> 15)).wrapping_mul(1 | state);
            value = value.wrapping_add((value ^ (value >> 7)).wrapping_mul(61 | value)) ^ value;
            value ^ (value >> 14)
        }
    }

    impl Wasi for DeterministicWasi {
        fn clock_time_get(
            &mut self,
            memory: &mut WasiMemory<'_>,
            clock_id: u32,
            _precision: u64,
            result_ptr: u32,
        ) -> wasmtime::Result<i32> {
            let clock = self.clock.borrow();
            let nanoseconds = if clock.creating {
                if clock_id == 0 {
                    (u64::from(clock.seed) + 1) * 1000
                } else {
                    0
                }
            } else if clock_id == 0 {
                (clock.now.round() as u64) * 1_000_000
            } else {
                ((clock.now - clock.started_at).round() as u64) * 1_000_000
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
            let mut values = Vec::with_capacity(buf_len as usize);
            for _ in (0..buf_len).step_by(4) {
                values.push(self.next());
            }
            let bytes = memory.bytes(buf_ptr, buf_len)?;
            for (index, byte) in bytes.iter_mut().enumerate() {
                *byte = (values[index / 4] >> ((index % 4) * 8)) as u8;
            }
            Ok(ERRNO_SUCCESS)
        }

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

    const DETERMINISTIC_PROBE: &str = "JSON.stringify([Date.now(), new Date().toISOString(), performance.now(), \
        Math.random(), Math.random(), Math.random(), new Date(0).getTimezoneOffset(), typeof WeakRef])";

    fn deterministic_run(seed: u32, started_at: f64, later: f64) -> (String, String) {
        let clock = Rc::new(RefCell::new(VirtualClock {
            creating: true,
            started_at,
            now: started_at,
            seed,
        }));
        let mut qjs = create(|options| {
            options.wasi = Some(Box::new(DeterministicWasi {
                clock: Rc::clone(&clock),
                state: seed ^ 0x9e37_79b9,
            }));
            options.timezone_offset = TimezoneOffset::Minutes(0.0);
            options.intrinsics = Some(Intrinsics::ALL & !Intrinsics::WEAK_REF);
        });
        clock.borrow_mut().creating = false;
        let mut vm = qjs.vm();
        let first = eval_string(&mut vm, DETERMINISTIC_PROBE).unwrap();
        clock.borrow_mut().now = later;
        let second = eval_string(&mut vm, DETERMINISTIC_PROBE).unwrap();
        (first, second)
    }

    #[test]
    fn deterministic_date_and_math_random() {
        run_on_execution_thread(|| {
            let (first, second) = deterministic_run(42, 1_700_000_000_000.0, 1_700_000_001_500.0);
            // Recorded from quickjs-wasi 3.6.2 on Node with the same WASI functions.
            assert_eq!(first, DETERMINISTIC_SEED_42_FIRST);
            assert_eq!(second, DETERMINISTIC_SEED_42_SECOND);
            // The same seed reproduces the run; another seed draws other numbers at the same times.
            assert_eq!(
                deterministic_run(42, 1_700_000_000_000.0, 1_700_000_001_500.0),
                (first.clone(), second)
            );
            let (other, _) = deterministic_run(7, 1_700_000_000_000.0, 1_700_000_001_500.0);
            assert_eq!(other, DETERMINISTIC_SEED_7_FIRST);
        });
    }

    const DETERMINISTIC_SEED_42_FIRST: &str = r#"[1700000000000,"2023-11-14T22:13:20.000Z",0,0.4533931009466008,0.11400837718187384,0.5437365654549804,0,"undefined"]"#;
    const DETERMINISTIC_SEED_42_SECOND: &str = r#"[1700000001500,"2023-11-14T22:13:21.500Z",1500,0.799366647593488,0.4526337612073097,0.10251014395387381,0,"undefined"]"#;
    const DETERMINISTIC_SEED_7_FIRST: &str = r#"[1700000000000,"2023-11-14T22:13:20.000Z",0,0.3898226593579639,0.11240668117012764,0.6958873859761419,0,"undefined"]"#;

    #[test]
    fn decodes_wtf8() {
        assert_eq!(decode_wtf8("héllo 🌍".as_bytes()), "héllo 🌍");
        assert_eq!(decode_wtf8(&[b'a', 0xed, 0xa0, 0x80, b'b']), "a\u{fffd}b");
        assert_eq!(decode_wtf8(&[0xed, 0xa0, 0xbd, 0xed, 0xb8, 0x80]), "😀");
    }

    #[test]
    fn to_int32_wraps_like_javascript() {
        assert_eq!(to_int32(4_294_967_296.0 + 5.0), 5);
        assert_eq!(to_int32(-1.0), -1);
        assert_eq!(to_int32(f64::NAN), 0);
        assert_eq!(to_int32(2_147_483_648.0), i32::MIN);
    }
}
