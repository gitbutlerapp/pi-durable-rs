//! Port of packages/durable/src/images/pi-images/processor.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The library is `pi-images.wasm` of `@earendil-works/pi-images` 0.1.1, the file upstream loads, embedded byte for
//!   byte (`crates/pi-durable/wasm/SOURCE.md`) and run under wasmtime. The module upstream compiles is an
//!   [`ImageModule`] here, [`WasmImageModule`] for the compiled wasm, and `openImageJob` is [`ImageModule::open`].
//!   `compileImages`, `openImageJob`, `ImageJob` and `FittedImage` come from the library's JavaScript wrapper
//!   (`js/index.ts` of pi-images 0.1.1), which has no task: [`compile_images`], [`WasmImageModule::open`] and
//!   [`ImageJob`] are the minimum this file needs, at the end of it. A job's calls return `Err` where upstream's
//!   throw, a trap as a [`RuntimeError`] with V8's message.
//! - Each job is a wasmtime `Store` with one instance. The module declares its memory's maximum, 8192 pages (512 MiB),
//!   and wasmtime enforces it as V8 does: an allocation past it fails inside the module, which traps. A trap closes
//!   the job, and closing it drops the store and its memory.
//! - Images on one job run one at a time, as on JavaScript's one thread: an image holds the job's lock while it is
//!   prepared. [`ImageThread`] says where: on the calling thread, as upstream does, or with `spawn_blocking`, which
//!   is what the Node entry's worker thread becomes (`node.rs`).
//! - Timers are tokio tasks, which never keep a runtime alive; `setTimeout(onDropped, 0)` is a spawned task.

// The pi-images processor behind `createPiImages` and the Node entries: one library instance per burst of images, and
// the policy every processor shares (`encode.ts`) on top of the library's job.

use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::images::encode::{
    ImageEncoder, ImageSize, encode_to_fit, may_return_as_is, within_limits,
};
use crate::images::exif::exif_orientation;
use crate::tools::image::image_dimensions;
use crate::tools::image_processor::{ImageLimits, ImageProcessor, PreparedImage, to_base64};

/// How long a processor keeps its instance after the last image: `idle`, `ms` after it (the next image opens a new
/// one); `thread`, as long as the worker thread it runs in lives, whose host's idle exit is then the one clock. Either
/// way a failed image drops it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum InstanceLifetime {
    Idle { ms: f64 },
    Thread,
}

/// How long an idle lifetime keeps the instance after the last image unless told otherwise: a burst's gaps.
pub const DEFAULT_IDLE_MS: f64 = 1000.0;

/// Where a processor prepares its images: on the thread that calls `prepare`, blocking it for the time an image
/// takes, or on tokio's blocking threads (`spawn_blocking`), leaving the caller's runtime free.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageThread {
    Calling,
    Blocking,
}

/// `FittedImage` of pi-images 0.1.1 (`js/index.ts`, `dist/index.d.ts` in the package): a fitted image's upright size,
/// and the upright size of its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FittedImage {
    pub width: u32,
    pub height: u32,
    pub from: ImageSize,
}

/// `ImageJob` of pi-images 0.1.1 (`js/index.ts`): one instance of the library: decodes, keeps one fitted image,
/// encodes it. A call that traps closes the job and fails with a [`RuntimeError`]; every call on a closed job fails.
pub trait ImageJob: ImageEncoder + Send {
    /// Decodes `bytes` (PNG, JPEG, GIF, WebP or BMP, read from the bytes) to check them, keeping nothing: their size as
    /// stored, or `None` when they do not decode.
    fn check(&mut self, bytes: &[u8]) -> Result<Option<ImageSize>, AbortReason>;
    /// Decodes `bytes` into the largest size within `max_width` x `max_height` once turned upright by EXIF
    /// `orientation` (1 to 8; any other value is upright), never larger, and keeps it for `shrink` and the encoders;
    /// `None` when they do not decode.
    fn fit(
        &mut self,
        bytes: &[u8],
        max_width: u32,
        max_height: u32,
        orientation: u32,
    ) -> Result<Option<FittedImage>, AbortReason>;
    /// Drops the instance.
    fn close(&mut self);
}

/// What jobs open from: upstream's compiled `pi-images.wasm`.
#[async_trait]
pub trait ImageModule: Send + Sync {
    /// `openImageJob(module)`: a new job, a fresh instance.
    async fn open(&self) -> Result<Box<dyn ImageJob>, AbortReason>;
}

/// A module, or a promise of one: what `createPiImages` takes.
#[derive(Clone)]
pub enum ImageModuleSource {
    Module(Arc<dyn ImageModule>),
    Promise(Shared<BoxFuture<'static, Arc<dyn ImageModule>>>),
}

impl ImageModuleSource {
    /// A module that `module` resolves to.
    pub fn promise(module: impl Future<Output = Arc<dyn ImageModule>> + Send + 'static) -> Self {
        Self::Promise(module.boxed().shared())
    }

    async fn resolve(self) -> Arc<dyn ImageModule> {
        match self {
            Self::Module(module) => module,
            Self::Promise(module) => module.await,
        }
    }
}

impl From<Arc<dyn ImageModule>> for ImageModuleSource {
    fn from(module: Arc<dyn ImageModule>) -> Self {
        Self::Module(module)
    }
}

/// `WebAssembly.RuntimeError`: the library trapped, out of memory or on a panic. The message is V8's for the trap.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct RuntimeError(pub String);

/// What a call on a closed job throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("The image job is closed")]
pub struct ImageJobClosed;

type OpenJob = Arc<tokio::sync::Mutex<Box<dyn ImageJob>>>;
type Opening = Shared<BoxFuture<'static, Result<OpenJob, AbortReason>>>;

/// What a processor holds between images.
struct State {
    /// The burst's job, while images are prepared and as long as its lifetime says after the last one, with the
    /// number that tells its opening from the next one's (upstream compares the promises).
    job: Option<(u64, Opening)>,
    /// The number of the next opening.
    openings: u64,
    /// Images in progress.
    active: usize,
    /// The timer that drops the job after the last image, with its number.
    drop: Option<(u64, tokio::task::AbortHandle)>,
    /// The number of the last timer.
    timers: u64,
}

impl State {
    /// Counts an image in and clears the job's drop timer, as `clearTimeout` does.
    fn start_image(&mut self) {
        self.active += 1;
        if let Some((_, timer)) = self.drop.take() {
            timer.abort();
        }
    }
}

/// The pi-images processor: one job (instance) per burst of images, as `create_pi_images` describes.
pub struct PiImages {
    module: ImageModuleSource,
    lifetime: InstanceLifetime,
    thread: ImageThread,
    state: Arc<Mutex<State>>,
    /// Called once each time an instance is dropped, as `PiImagesOptions.on_dropped` says.
    on_dropped: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl PiImages {
    pub fn new(
        module: ImageModuleSource,
        lifetime: InstanceLifetime,
        thread: ImageThread,
        on_dropped: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self {
            module,
            lifetime,
            thread,
            state: Arc::new(Mutex::new(State {
                job: None,
                openings: 0,
                active: 0,
                drop: None,
                timers: 0,
            })),
            on_dropped,
        }
    }

    async fn prepare_counted(
        &self,
        bytes: Vec<u8>,
        mime_type: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, AbortReason> {
        let (id, mut guard) = loop {
            let (id, opening) = {
                let mut state = self.state.lock();
                let module = self.module.clone();
                if state.job.is_none() {
                    state.openings += 1;
                    let opening: Opening = async move {
                        let job = module.resolve().await.open().await?;
                        Ok(Arc::new(tokio::sync::Mutex::new(job)))
                    }
                    .boxed()
                    .shared();
                    state.job = Some((state.openings, opening));
                }
                state.job.clone().expect("a job is opening")
            };
            let job = self.opened(id, opening).await?;
            let guard = job.lock_owned().await;
            // Another image's trap dropped this job while it opened or ran: take the next one.
            if self.is_current(id) {
                break (id, guard);
            }
        };
        let mime_type = mime_type.to_owned();
        let (mut guard, result) = match self.thread {
            ImageThread::Calling => {
                let result = prepare(&mut **guard, &bytes, &mime_type, &limits);
                (guard, result)
            }
            ImageThread::Blocking => {
                let ran = tokio::task::spawn_blocking(move || {
                    let result = prepare(&mut **guard, &bytes, &mime_type, &limits);
                    (guard, result)
                })
                .await;
                match ran {
                    Ok(ran) => ran,
                    Err(error) => {
                        // A panic in the policy's code lost the job with its lock.
                        self.forget(id);
                        return Err(AbortReason::error(RuntimeError(error.to_string())));
                    }
                }
            }
        };
        match result {
            Ok(prepared) => Ok(prepared),
            Err(error) => {
                // The job is dropped: the next image, also one waiting, opens a new one. A failure in the library
                // closed it already, one in the policy's code did not. A trap (out of memory) is the image's: it
                // cannot be prepared. Anything else is a bug, not an image.
                self.forget(id);
                guard.close();
                drop(guard);
                // Told in a task of its own, as upstream does once the failure unwound.
                if let Some(on_dropped) = self.on_dropped.clone() {
                    tokio::spawn(async move { on_dropped() });
                }
                if error.downcast_ref::<RuntimeError>().is_some() {
                    return Ok(None);
                }
                Err(error)
            }
        }
    }

    /// Whether the opening numbered `id` is the processor's job.
    fn is_current(&self, id: u64) -> bool {
        matches!(&self.state.lock().job, Some((current, _)) if *current == id)
    }

    /// Forgets the job numbered `id`, if it is still the processor's.
    fn forget(&self, id: u64) {
        let mut state = self.state.lock();
        if matches!(&state.job, Some((current, _)) if *current == id) {
            state.job = None;
        }
    }

    /// The job `opening` gives; a failed open is forgotten, so the next image tries again.
    async fn opened(&self, id: u64, opening: Opening) -> Result<OpenJob, AbortReason> {
        let opened = opening.await;
        if opened.is_err() {
            self.forget(id);
        }
        opened
    }

    /// Drops the job its idle time from now (in a thread, never: the thread's exit does); the next image clears the
    /// timer first, so a job in use is never dropped.
    fn schedule_drop(&self, state: &mut State) {
        let Some((id, job)) = state.job.clone() else {
            return;
        };
        let InstanceLifetime::Idle { ms } = self.lifetime else {
            return;
        };
        let shared = Arc::clone(&self.state);
        let on_dropped = self.on_dropped.clone();
        state.timers += 1;
        let timer_id = state.timers;
        let timer = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs_f64(ms.max(0.0) / 1000.0)).await;
            {
                let mut state = shared.lock();
                // The next image cleared this timer after its sleep ended, while it waited for the lock: it stops
                // here, as a timer `clearTimeout` stopped before it ran. Its abort ends it only at an await.
                if !matches!(&state.drop, Some((current, _)) if *current == timer_id) {
                    return;
                }
                // From here on no image can clear the timer, so nothing aborts it before the job is closed.
                state.drop = None;
                if matches!(&state.job, Some((current, _)) if *current == id) {
                    state.job = None;
                }
            }
            if let Ok(dropped) = job.await {
                // Closed first: the instance is then unreachable.
                dropped.lock().await.close();
                drop(dropped);
                if let Some(on_dropped) = on_dropped {
                    on_dropped();
                }
            }
        });
        state.drop = Some((timer_id, timer.abort_handle()));
    }
}

#[async_trait]
impl ImageProcessor for PiImages {
    async fn prepare(
        &self,
        bytes: Vec<u8>,
        mime_type: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, AbortReason> {
        self.state.lock().start_image();
        // Counted down however the image ends, a dropped future too.
        let _active = Active(self);
        self.prepare_counted(bytes, mime_type, limits).await
    }
}

/// An image in progress; once the last ends, the job's drop is scheduled.
struct Active<'a>(&'a PiImages);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock();
        state.active -= 1;
        if state.active == 0 {
            self.0.schedule_drop(&mut state);
        }
    }
}

/// `bytes` prepared with `job`, as `create_pi_images` describes.
fn prepare(
    job: &mut dyn ImageJob,
    bytes: &[u8],
    mime_type: &str,
    limits: &ImageLimits,
) -> Result<Option<PreparedImage>, AbortReason> {
    let orientation = exif_orientation(bytes);
    if may_return_as_is(bytes, mime_type, orientation, limits) {
        // The header's size, read without decoding: an image it puts past the limits needs fitting, so it decodes
        // once, in `fit`, instead of a check first.
        let declared = image_dimensions(bytes, mime_type);
        if declared.is_none_or(|declared| within_limits(declared, limits)) {
            // Decoded even when it is returned as it is: a damaged file is an error, not an image the provider rejects.
            let Some(stored) = job.check(bytes)? else {
                return Ok(None);
            };
            if within_limits(stored, limits) {
                return Ok(Some(PreparedImage {
                    data: to_base64(bytes),
                    mime_type: mime_type.to_owned(),
                    resized: None,
                    converted_from: None,
                }));
            }
        }
    }
    let Some(fitted) = job.fit(
        bytes,
        js_to_uint32(limits.max_width),
        js_to_uint32(limits.max_height),
        orientation,
    )?
    else {
        return Ok(None);
    };
    let size = ImageSize {
        width: fitted.width,
        height: fitted.height,
    };
    encode_to_fit(job, fitted.from, size, mime_type, limits.max_bytes)
}

/// A JavaScript number passed to a WebAssembly `i32` parameter, read back as the library's `u32`.
fn js_to_uint32(value: f64) -> u32 {
    if !value.is_finite() {
        return 0;
    }
    value.trunc().rem_euclid(4_294_967_296.0) as u32
}

// ---- The library's wrapper (pi-images 0.1.1 `js/index.ts`) ----

/// `pi-images.wasm` of `@earendil-works/pi-images` 0.1.1, byte for byte (`crates/pi-durable/wasm/SOURCE.md`).
pub const PI_IMAGES_WASM: &[u8] = include_bytes!("../../../wasm/pi-images.wasm");

/// The engine every pi-images module is compiled on and every job runs in: wasmtime's defaults, as the module has no
/// imports and runs nothing that needs interrupting.
fn engine() -> &'static wasmtime::Engine {
    static ENGINE: OnceLock<wasmtime::Engine> = OnceLock::new();
    ENGINE.get_or_init(wasmtime::Engine::default)
}

/// `compileImages` of pi-images 0.1.1, as `compileImages(bytes)`: `pi-images.wasm` compiled. It takes about a second of CPU, so a caller on an async runtime
/// runs it with `spawn_blocking`.
pub fn compile_images(bytes: &[u8]) -> Result<WasmImageModule, AbortReason> {
    let module = wasmtime::Module::new(engine(), bytes)
        .map_err(|error| AbortReason::error(CompileError(format!("{error:#}"))))?;
    Ok(WasmImageModule { module })
}

/// `WebAssembly.CompileError`: the bytes are not a module wasmtime can compile.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct CompileError(pub String);

/// A compiled `pi-images.wasm`, upstream's `WebAssembly.Module`. Cheap to clone; clones share the compiled code.
#[derive(Clone)]
pub struct WasmImageModule {
    module: wasmtime::Module,
}

impl std::fmt::Debug for WasmImageModule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmImageModule").finish_non_exhaustive()
    }
}

#[async_trait]
impl ImageModule for WasmImageModule {
    /// `openImageJob` of pi-images 0.1.1, as `openImageJob(module)`: a new job, a fresh instance with its own memory.
    async fn open(&self) -> Result<Box<dyn ImageJob>, AbortReason> {
        let exports = Exports::instantiate(&self.module).map_err(runtime_error)?;
        Ok(Box::new(Job {
            exports: Some(exports),
        }))
    }
}

/// The module's exports, as pi-images' `src/lib.rs` declares them, with the store that holds the instance.
struct Exports {
    store: wasmtime::Store<()>,
    memory: wasmtime::Memory,
    alloc: wasmtime::TypedFunc<i32, i32>,
    check: wasmtime::TypedFunc<(i32, i32), i32>,
    dealloc: wasmtime::TypedFunc<(i32, i32), ()>,
    encode_jpeg: wasmtime::TypedFunc<i32, i32>,
    encode_png: wasmtime::TypedFunc<(), i32>,
    fit: wasmtime::TypedFunc<(i32, i32, i32, i32, i32), i32>,
    image_height: wasmtime::TypedFunc<(), i32>,
    image_width: wasmtime::TypedFunc<(), i32>,
    output_ptr: wasmtime::TypedFunc<(), i32>,
    release: wasmtime::TypedFunc<(), ()>,
    shrink: wasmtime::TypedFunc<(i32, i32), ()>,
    source_height: wasmtime::TypedFunc<(), i32>,
    source_width: wasmtime::TypedFunc<(), i32>,
}

impl Exports {
    /// `WebAssembly.instantiate(module, {})`: a store with one instance of `module`.
    fn instantiate(module: &wasmtime::Module) -> wasmtime::Result<Self> {
        let mut store = wasmtime::Store::new(module.engine(), ());
        let instance = wasmtime::Instance::new(&mut store, module, &[])?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| wasmtime::Error::msg("pi-images.wasm exports no memory"))?;
        Ok(Self {
            memory,
            alloc: instance.get_typed_func(&mut store, "alloc")?,
            check: instance.get_typed_func(&mut store, "check")?,
            dealloc: instance.get_typed_func(&mut store, "dealloc")?,
            encode_jpeg: instance.get_typed_func(&mut store, "encode_jpeg")?,
            encode_png: instance.get_typed_func(&mut store, "encode_png")?,
            fit: instance.get_typed_func(&mut store, "fit")?,
            image_height: instance.get_typed_func(&mut store, "image_height")?,
            image_width: instance.get_typed_func(&mut store, "image_width")?,
            output_ptr: instance.get_typed_func(&mut store, "output_ptr")?,
            release: instance.get_typed_func(&mut store, "release")?,
            shrink: instance.get_typed_func(&mut store, "shrink")?,
            source_height: instance.get_typed_func(&mut store, "source_height")?,
            source_width: instance.get_typed_func(&mut store, "source_width")?,
            store,
        })
    }

    /// A `u32` export's value, which JavaScript reads as the `i32` the ABI returns.
    fn get(&mut self, export: fn(&Self) -> &wasmtime::TypedFunc<(), i32>) -> wasmtime::Result<u32> {
        let export = export(self).clone();
        Ok(export.call(&mut self.store, ())? as u32)
    }

    /// `use` with `bytes` copied into the instance, freed after it returns.
    fn with_input<T>(
        &mut self,
        bytes: &[u8],
        r#use: impl FnOnce(&mut Self, i32) -> wasmtime::Result<T>,
    ) -> wasmtime::Result<T> {
        // The previous image and encoding go first: the input then reuses their memory instead of growing it.
        self.release.call(&mut self.store, ())?;
        // A JavaScript length passed to an `i32` parameter.
        let length = bytes.len() as i32;
        let pointer = self.alloc.call(&mut self.store, length)?;
        // The memory as it is after `alloc`, which may have grown it.
        let start = pointer as u32 as usize;
        let Some(input) = self
            .memory
            .data_mut(&mut self.store)
            .get_mut(start..start + bytes.len())
        else {
            return Err(wasmtime::Error::new(InvalidTypedArrayLength));
        };
        input.copy_from_slice(bytes);
        let result = r#use(self, pointer)?;
        // Freed at once: shrinking and encoding never need the input, so they reuse its memory.
        self.dealloc.call(&mut self.store, (pointer, length))?;
        Ok(result)
    }

    /// The encoding of `length` bytes just made, or `None` for a negative length.
    fn output(&mut self, length: i32) -> wasmtime::Result<Option<Vec<u8>>> {
        if length < 0 {
            return Ok(None);
        }
        let start = self.output_ptr.call(&mut self.store, ())? as u32 as usize;
        match self
            .memory
            .data(&self.store)
            .get(start..start + length as usize)
        {
            Some(output) => Ok(Some(output.to_vec())),
            None => Err(wasmtime::Error::new(InvalidTypedArrayLength)),
        }
    }
}

/// The `RangeError` a `Uint8Array` view outside the instance's memory throws.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Invalid typed array length")]
pub struct InvalidTypedArrayLength;

/// What a call into the instance threw, as V8 reports it: a trap is a [`RuntimeError`], a stack overflow V8's
/// `RangeError`, which is not one.
fn runtime_error(error: wasmtime::Error) -> AbortReason {
    let message = match error.downcast_ref::<wasmtime::Trap>() {
        Some(wasmtime::Trap::StackOverflow) => {
            return AbortReason::error(StackOverflow);
        }
        Some(wasmtime::Trap::UnreachableCodeReached) => "unreachable".to_owned(),
        Some(wasmtime::Trap::MemoryOutOfBounds) => "memory access out of bounds".to_owned(),
        Some(wasmtime::Trap::IntegerDivisionByZero) => "divide by zero".to_owned(),
        Some(wasmtime::Trap::IntegerOverflow) => "divide result unrepresentable".to_owned(),
        Some(wasmtime::Trap::BadConversionToInteger) => {
            "float unrepresentable in integer range".to_owned()
        }
        Some(wasmtime::Trap::TableOutOfBounds) => "table index is out of bounds".to_owned(),
        Some(wasmtime::Trap::IndirectCallToNull | wasmtime::Trap::BadSignature) => {
            "null function or function signature mismatch".to_owned()
        }
        Some(trap) => trap.to_string(),
        None => match error.downcast::<InvalidTypedArrayLength>() {
            Ok(range) => return AbortReason::error(range),
            Err(error) => format!("{error:#}"),
        },
    };
    AbortReason::error(RuntimeError(message))
}

/// V8's `RangeError` for a stack overflow inside the instance.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Maximum call stack size exceeded")]
pub struct StackOverflow;

/// A job on one instance of the library (pi-images' `Job`). A call that traps closes it, since the instance's state
/// is then undefined; closing drops the instance and its memory.
struct Job {
    exports: Option<Exports>,
}

impl Job {
    /// Runs `work` on the instance; a trap closes the job.
    fn run<T>(
        &mut self,
        work: impl FnOnce(&mut Exports) -> wasmtime::Result<T>,
    ) -> Result<T, AbortReason> {
        let Some(exports) = self.exports.as_mut() else {
            return Err(AbortReason::error(ImageJobClosed));
        };
        match work(exports) {
            Ok(result) => Ok(result),
            Err(error) => {
                self.close();
                Err(runtime_error(error))
            }
        }
    }
}

impl ImageEncoder for Job {
    fn shrink(&mut self, size: ImageSize) -> Result<(), AbortReason> {
        self.run(|x| {
            x.shrink
                .call(&mut x.store, (size.width as i32, size.height as i32))
        })
    }

    fn png(&mut self) -> Result<Option<Vec<u8>>, AbortReason> {
        self.run(|x| {
            let length = x.encode_png.call(&mut x.store, ())?;
            x.output(length)
        })
    }

    fn jpeg(&mut self, quality: u32) -> Result<Option<Vec<u8>>, AbortReason> {
        self.run(|x| {
            let length = x.encode_jpeg.call(&mut x.store, quality as i32)?;
            x.output(length)
        })
    }
}

impl ImageJob for Job {
    fn check(&mut self, bytes: &[u8]) -> Result<Option<ImageSize>, AbortReason> {
        self.run(|x| {
            x.with_input(bytes, |x, pointer| {
                if x.check.call(&mut x.store, (pointer, bytes.len() as i32))? != 0 {
                    return Ok(None);
                }
                Ok(Some(ImageSize {
                    width: x.get(|x| &x.source_width)?,
                    height: x.get(|x| &x.source_height)?,
                }))
            })
        })
    }

    fn fit(
        &mut self,
        bytes: &[u8],
        max_width: u32,
        max_height: u32,
        orientation: u32,
    ) -> Result<Option<FittedImage>, AbortReason> {
        self.run(|x| {
            x.with_input(bytes, |x, pointer| {
                let args = (
                    pointer,
                    bytes.len() as i32,
                    max_width as i32,
                    max_height as i32,
                    orientation as i32,
                );
                if x.fit.call(&mut x.store, args)? != 0 {
                    return Ok(None);
                }
                Ok(Some(FittedImage {
                    from: ImageSize {
                        width: x.get(|x| &x.source_width)?,
                        height: x.get(|x| &x.source_height)?,
                    },
                    width: x.get(|x| &x.image_width)?,
                    height: x.get(|x| &x.image_height)?,
                }))
            })
        })
    }

    fn close(&mut self) {
        self.exports = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::images::pi_images::node::installed_images;
    use sha2::{Digest, Sha256};

    #[test]
    fn embedded_wasm_is_the_pi_images_0_1_1_file() {
        assert_eq!(PI_IMAGES_WASM.len(), 560_566);
        assert_eq!(
            hex::encode(Sha256::digest(PI_IMAGES_WASM)),
            "6c11f3c933d8888b09388d7ab1e5255bdcf2b3b834f662f2a4abb375b94bab70"
        );
    }

    /// The CRC-32 of PNG chunks.
    fn crc32(bytes: &[u8]) -> u32 {
        let mut crc = 0xffff_ffffu32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 == 1 {
                    (crc >> 1) ^ 0xedb8_8320
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    /// A `width` by `height` RGBA PNG whose one IDAT holds 64 zero bytes (a stored zlib block): its header alone says
    /// how much the decoder needs.
    fn png_header(width: u32, height: u32, interlaced: bool) -> Vec<u8> {
        fn chunk(out: &mut Vec<u8>, kind: &[u8], data: &[u8]) {
            out.extend_from_slice(&(data.len() as u32).to_be_bytes());
            let start = out.len();
            out.extend_from_slice(kind);
            out.extend_from_slice(data);
            let crc = crc32(&out[start..]);
            out.extend_from_slice(&crc.to_be_bytes());
        }
        let mut ihdr = Vec::new();
        ihdr.extend_from_slice(&width.to_be_bytes());
        ihdr.extend_from_slice(&height.to_be_bytes());
        ihdr.extend_from_slice(&[8, 6, 0, 0, u8::from(interlaced)]);
        // zlib, one stored block of 64 zeros, Adler-32 (b = 64, a = 1).
        let mut idat = vec![0x78, 0x01, 0x01, 64, 0, !64, 0xff];
        idat.extend_from_slice(&[0; 64]);
        idat.extend_from_slice(&[0x00, 0x40, 0x00, 0x01]);
        let mut out = vec![137, 80, 78, 71, 13, 10, 26, 10];
        chunk(&mut out, b"IHDR", &ihdr);
        chunk(&mut out, b"IDAT", &idat);
        chunk(&mut out, b"IEND", &[]);
        out
    }

    /// A 24-bit BMP header for `width` by `height` with 64 bytes of pixels.
    fn bmp_header(width: i32, height: i32) -> Vec<u8> {
        let mut bytes = vec![0u8; 54 + 64];
        let length = bytes.len() as u32;
        bytes[0..2].copy_from_slice(b"BM");
        bytes[2..6].copy_from_slice(&length.to_le_bytes());
        bytes[10..14].copy_from_slice(&54u32.to_le_bytes());
        bytes[14..18].copy_from_slice(&40u32.to_le_bytes());
        bytes[18..22].copy_from_slice(&width.to_le_bytes());
        bytes[22..26].copy_from_slice(&height.to_le_bytes());
        bytes[26..28].copy_from_slice(&1u16.to_le_bytes());
        bytes[28..30].copy_from_slice(&24u16.to_le_bytes());
        bytes
    }

    /// A 1x1 GIF on a `width` by `height` screen (`gif()` of the upstream fixtures).
    fn gif_screen(width: u16, height: u16) -> Vec<u8> {
        let mut bytes = vec![
            0x47, 0x49, 0x46, 0x38, 0x39, 0x61, 0x01, 0x00, 0x01, 0x00, 0x80, 0x00, 0x00, 0x00,
            0x00, 0x00, 0xff, 0xff, 0xff, 0x21, 0xf9, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, 0x2c,
            0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x02, 0x01, 0x44, 0x00, 0x3b,
        ];
        bytes[6..8].copy_from_slice(&width.to_le_bytes());
        bytes[8..10].copy_from_slice(&height.to_le_bytes());
        bytes
    }

    /// A progressive grayscale JPEG whose frame says `width` by `height`: a quantization table, a one-code DC Huffman
    /// table and a DC scan of zeros. A progressive decode keeps every coefficient of the image while it runs.
    fn progressive_jpeg(width: u16, height: u16) -> Vec<u8> {
        fn segment(out: &mut Vec<u8>, marker: u8, data: &[u8]) {
            out.extend_from_slice(&[0xff, marker]);
            out.extend_from_slice(&(data.len() as u16 + 2).to_be_bytes());
            out.extend_from_slice(data);
        }
        let mut out = vec![0xff, 0xd8];
        let mut dqt = vec![0];
        dqt.extend_from_slice(&[1; 64]);
        segment(&mut out, 0xdb, &dqt);
        let [h1, h0] = height.to_be_bytes();
        let [w1, w0] = width.to_be_bytes();
        segment(&mut out, 0xc2, &[8, h1, h0, w1, w0, 1, 1, 0x11, 0]);
        let mut dht = vec![0x00, 1];
        dht.extend_from_slice(&[0; 15]);
        dht.push(0);
        segment(&mut out, 0xc4, &dht);
        segment(&mut out, 0xda, &[1, 1, 0x00, 0, 0, 0]);
        out.extend_from_slice(&[0; 16]);
        out.extend_from_slice(&[0xff, 0xd9]);
        out
    }

    /// An image whose decode needs more than the module's 512 MiB.
    struct PastTheCeiling {
        name: &'static str,
        mime_type: &'static str,
        bytes: Vec<u8>,
        /// What `check` gives, which decodes without the buffer `fit` needs, where it does not trap.
        checked: Option<ImageSize>,
    }

    /// The images past the ceiling, by format. Each was run once through upstream's `pi-images.wasm` in Node with
    /// `openImageJob`: `fit` throws `RuntimeError: unreachable` for all of them, and so does `check` but for the GIF,
    /// whose check reads the frame without its screen and gives 16000x16000.
    fn past_the_ceiling() -> Vec<PastTheCeiling> {
        let image = |name, mime_type, bytes| PastTheCeiling {
            name,
            mime_type,
            bytes,
            checked: None,
        };
        vec![
            // Streamed rows: one row of 150 million RGBA pixels is 600 MB.
            image("png rows", "image/png", png_header(150_000_000, 1, false)),
            // Adam7 decodes whole: 16000x16000 RGBA is 1 GB.
            image(
                "png interlaced",
                "image/png",
                png_header(16_000, 16_000, true),
            ),
            // 8.6 GB of coefficients.
            image("jpeg", "image/jpeg", progressive_jpeg(65_535, 65_535)),
            // A 1x1 frame on a 16000x16000 screen, 1 GB of RGBA.
            PastTheCeiling {
                checked: Some(ImageSize {
                    width: 16_000,
                    height: 16_000,
                }),
                ..image("gif", "image/gif", gif_screen(16_000, 16_000))
            },
            // 768 MB of RGB.
            image("bmp", "image/bmp", bmp_header(16_000, 16_000)),
        ]
    }

    async fn job() -> Box<dyn ImageJob> {
        installed_images().open().await.unwrap()
    }

    #[tokio::test]
    async fn an_image_past_the_memory_ceiling_traps_closes_its_job_and_leaves_other_jobs_working() {
        for image in past_the_ceiling() {
            let name = image.name;
            for fit in [false, true] {
                let mut other = job().await;
                let mut trapping = job().await;
                if !fit && let Some(checked) = image.checked {
                    assert_eq!(
                        trapping.check(&image.bytes).unwrap(),
                        Some(checked),
                        "{name}"
                    );
                    continue;
                }
                let trapped = if fit {
                    trapping.fit(&image.bytes, 2000, 2000, 1).unwrap_err()
                } else {
                    trapping.check(&image.bytes).unwrap_err()
                };
                assert_eq!(
                    trapped.downcast_ref::<RuntimeError>(),
                    Some(&RuntimeError("unreachable".to_owned())),
                    "{name}, fit {fit}"
                );
                let closed = trapping.check(&png()).unwrap_err();
                assert!(closed.downcast_ref::<ImageJobClosed>().is_some(), "{name}");
                // The trap lost only its instance.
                assert_eq!(
                    other.check(&png()).unwrap(),
                    Some(ImageSize {
                        width: 1,
                        height: 1
                    })
                );
                let fitted = job().await.fit(&png(), 10, 10, 1).unwrap().unwrap();
                assert_eq!((fitted.width, fitted.height), (1, 1));
            }
        }
        assert_eq!(js_to_uint32(2000.0), 2000);
    }

    #[tokio::test]
    async fn the_processor_answers_none_for_an_image_past_the_ceiling_and_prepares_the_next_on_a_new_instance()
     {
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&dropped);
        let images = PiImages::new(
            ImageModuleSource::Module(Arc::new(installed_images())),
            InstanceLifetime::Idle { ms: 60_000.0 },
            ImageThread::Calling,
            Some(Arc::new(move || {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })),
        );
        for (count, image) in past_the_ceiling().into_iter().enumerate() {
            let name = image.name;
            let prepared = images
                .prepare(image.bytes, image.mime_type, LIMITS)
                .await
                .unwrap();
            assert_eq!(prepared, None, "{name}");
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(
                dropped.load(std::sync::atomic::Ordering::SeqCst),
                count + 1,
                "{name}"
            );
            let next = images.prepare(png(), "image/png", LIMITS).await.unwrap();
            assert_eq!(
                next.map(|next| next.mime_type).as_deref(),
                Some("image/png")
            );
        }
    }

    /// A `width` by `height` gradient, the same bytes on every run.
    fn gradient(width: u32, height: u32) -> image::RgbaImage {
        image::RgbaImage::from_fn(width, height, |x, y| {
            image::Rgba([
                (x * 255 / width) as u8,
                (y * 255 / height) as u8,
                ((x + y) % 256) as u8,
                255,
            ])
        })
    }

    #[tokio::test]
    async fn encodes_the_bytes_upstream_s_instance_encodes() {
        let mut png = Vec::new();
        gradient(300, 200)
            .write_to(&mut std::io::Cursor::new(&mut png), image::ImageFormat::Png)
            .unwrap();
        let mut jpeg = Vec::new();
        image::codecs::jpeg::JpegEncoder::new_with_quality(&mut jpeg, 95)
            .encode_image(&image::DynamicImage::ImageRgba8(gradient(300, 200)).to_rgb8())
            .unwrap();
        let mut job = job().await;
        let mut digests = Vec::new();
        for bytes in [&png, &jpeg] {
            let fitted = job.fit(bytes, 120, 120, 6).unwrap().unwrap();
            digests.push(format!("{}x{}", fitted.width, fitted.height));
            digests.push(hex::encode(Sha256::digest(job.png().unwrap().unwrap())));
            digests.push(hex::encode(Sha256::digest(job.jpeg(80).unwrap().unwrap())));
            job.shrink(ImageSize {
                width: 40,
                height: 50,
            })
            .unwrap();
            digests.push(hex::encode(Sha256::digest(job.png().unwrap().unwrap())));
        }
        // Upstream's `pi-images.wasm` in Node, given the same two files: `fit(bytes, 120, 120, 6)`, `png()`,
        // `jpeg(80)`, `shrink({ width: 40, height: 50 })`, `png()`.
        assert_eq!(
            digests,
            [
                "80x120",
                "89e31f66ad1a725fe68fe3fbb0a99bd18c8f9e7b01234785674d4104bb1e2e60",
                "6faf75228d4c2370c4871077bbd3c2e012b76ad4996ba5519fafdc4272f5825a",
                "a31619a9fbe0d90ac71655ea627d55f130df0c3bdd4dd671fb715fcd67fe2b5b",
                "80x120",
                "eee608caea378a7fb968554f4570af4786f3de934810c6c93949fe6b70e1f5d7",
                "4900c4121187f4dff78bdf1fca5366176f3058071ef9bc163a6b73d8076c4c14",
                "ecf0f1eaa2abe4e1662543eb9412bf4aba9ee9aef6e3ece04a76f2a6606fb045",
            ]
        );
    }

    /// A 1 by 1 PNG.
    fn png() -> Vec<u8> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        image::RgbaImage::new(1, 1)
            .write_to(&mut bytes, image::ImageFormat::Png)
            .unwrap();
        bytes.into_inner()
    }

    const LIMITS: ImageLimits = crate::tools::image_processor::DEFAULT_IMAGE_LIMITS;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_image_that_clears_the_drop_timer_after_its_sleep_keeps_the_job() {
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&dropped);
        let images = PiImages::new(
            ImageModuleSource::Module(Arc::new(installed_images())),
            InstanceLifetime::Idle { ms: 20.0 },
            ImageThread::Calling,
            Some(Arc::new(move || {
                counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })),
        );
        images.prepare(png(), "image/png", LIMITS).await.unwrap();
        let first = images.state.lock().job.as_ref().map(|(id, _)| *id);
        {
            // Held past the timer's 20 ms: the timer wakes on a worker and waits for the lock, then the next image
            // clears it, as `prepare` does first.
            let mut state = images.state.lock();
            std::thread::sleep(Duration::from_millis(100));
            state.start_image();
        }
        let active = Active(&images);
        images
            .prepare_counted(png(), "image/png", LIMITS)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(images.state.lock().job.as_ref().map(|(id, _)| *id), first);
        // The last image ends: its own timer drops the job, once.
        drop(active);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(images.state.lock().job.is_none());
    }
}
