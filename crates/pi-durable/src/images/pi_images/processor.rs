//! Port of packages/durable/src/images/pi-images/processor.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The library is the `pi-images` crate linked natively, not `pi-images.wasm` in an instance. The module upstream
//!   compiles is an [`ImageModule`] here, [`NativeImageModule`] for the crate, and `openImageJob` is
//!   [`ImageModule::open`]. `ImageJob` and `FittedImage` come from the library's JavaScript wrapper (`js/index.ts` of
//!   pi-images 0.1.1), which Rust does not have: [`ImageJob`] is the minimum this file needs. A job's calls return
//!   `Err` where upstream's throw, a trap as a [`RuntimeError`].
//! - A native job has no memory of its own: the library keeps its image in the calling thread's state, so the host
//!   calls [`ImageJob::release`] once an image is done, and a dropped job frees nothing more. The idle lifetime,
//!   `onDropped`, and the trap handling are ported as they are, so a host sees the same jobs open and drop.
//! - The 512 MiB memory ceiling of the WebAssembly module is checked before a decode: an image the library decodes
//!   whole (GIF's screen, WebP, BMP, interlaced PNG) whose RGBA buffer and input pass it traps, as the module would.
//!   Streamed PNG rows and JPEG decoded at a reduced size are not limited, nor are the decoders' smaller buffers. A
//!   panic in the library aborts the process: its exports are `extern "C"`, so there is no other trap.
//! - Images on one job run one at a time, as on JavaScript's one thread: an image holds the job's lock while it is
//!   prepared. [`ImageThread`] says where: on the calling thread, as upstream does, or with `spawn_blocking`, which
//!   is what the Node entry's worker thread becomes (`node.rs`).
//! - Timers are tokio tasks, which never keep a runtime alive; `setTimeout(onDropped, 0)` is a spawned task.

// The pi-images processor behind `createPiImages` and the Node entries: one library instance per burst of images, and
// the policy every processor shares (`encode.ts`) on top of the library's job.

use std::sync::Arc;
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
use crate::tools::image::{detect_supported_image_mime_type, image_dimensions};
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

/// A fitted image's upright size, and the upright size of its source (pi-images `js/index.ts`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FittedImage {
    pub width: u32,
    pub height: u32,
    pub from: ImageSize,
}

/// One instance of the library: decodes, keeps one fitted image, encodes it (pi-images `js/index.ts`). A call that
/// traps closes the job and fails with a [`RuntimeError`]; every call on a closed job fails.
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
    /// Frees the kept image and the last encoding, once an image is done.
    fn release(&mut self);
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

/// `WebAssembly.RuntimeError`: the library trapped, out of memory or on a panic.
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
                guard.release();
                (guard, result)
            }
            ImageThread::Blocking => {
                let ran = tokio::task::spawn_blocking(move || {
                    let result = prepare(&mut **guard, &bytes, &mime_type, &limits);
                    guard.release();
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

/// The `pi-images` crate linked into this binary, in place of a compiled `pi-images.wasm`.
#[derive(Debug, Clone, Copy, Default)]
pub struct NativeImageModule;

#[async_trait]
impl ImageModule for NativeImageModule {
    async fn open(&self) -> Result<Box<dyn ImageJob>, AbortReason> {
        Ok(Box::new(NativeJob { closed: false }))
    }
}

/// The WebAssembly module's memory ceiling (pi-images `.cargo/config.toml`).
const MEMORY_CEILING: u64 = 512 * 1024 * 1024;

/// A job on the native library, whose state is the calling thread's.
struct NativeJob {
    closed: bool,
}

impl NativeJob {
    /// Runs `work` on the library; fails on a closed job.
    fn run<T>(&mut self, work: impl FnOnce() -> T) -> Result<T, AbortReason> {
        if self.closed {
            return Err(AbortReason::error(ImageJobClosed));
        }
        Ok(work())
    }

    /// Traps, closing the job, when decoding `bytes` would pass the module's memory ceiling.
    fn within_ceiling(&mut self, bytes: &[u8]) -> Result<(), AbortReason> {
        if self.closed {
            return Err(AbortReason::error(ImageJobClosed));
        }
        if bytes.len() as u64 + decoded_whole_bytes(bytes) > MEMORY_CEILING {
            self.closed = true;
            return Err(AbortReason::error(RuntimeError("unreachable".to_owned())));
        }
        Ok(())
    }

    /// The last encoding, of `length` bytes, or `None` for -1.
    fn output(length: i32) -> Option<Vec<u8>> {
        let length = usize::try_from(length).ok()?;
        let pointer = pi_images::output_ptr();
        // SAFETY: the library's last encoding is `length` bytes at `output_ptr()`, on this thread, until its next call.
        Some(unsafe { std::slice::from_raw_parts(pointer, length) }.to_vec())
    }
}

impl ImageEncoder for NativeJob {
    fn shrink(&mut self, size: ImageSize) -> Result<(), AbortReason> {
        self.run(|| pi_images::shrink(size.width, size.height))
    }

    fn png(&mut self) -> Result<Option<Vec<u8>>, AbortReason> {
        self.run(|| Self::output(pi_images::encode_png()))
    }

    fn jpeg(&mut self, quality: u32) -> Result<Option<Vec<u8>>, AbortReason> {
        self.run(|| Self::output(pi_images::encode_jpeg(quality)))
    }
}

impl ImageJob for NativeJob {
    fn check(&mut self, bytes: &[u8]) -> Result<Option<ImageSize>, AbortReason> {
        self.within_ceiling(bytes)?;
        self.run(|| {
            // SAFETY: `bytes` is a live slice the library reads during the call only.
            let decoded = unsafe { pi_images::check(bytes.as_ptr(), bytes.len()) };
            (decoded == 0).then(|| ImageSize {
                width: pi_images::source_width(),
                height: pi_images::source_height(),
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
        self.within_ceiling(bytes)?;
        self.run(|| {
            // SAFETY: `bytes` is a live slice the library reads during the call only.
            let decoded = unsafe {
                pi_images::fit(
                    bytes.as_ptr(),
                    bytes.len(),
                    max_width,
                    max_height,
                    orientation,
                )
            };
            (decoded == 0).then(|| FittedImage {
                from: ImageSize {
                    width: pi_images::source_width(),
                    height: pi_images::source_height(),
                },
                width: pi_images::image_width(),
                height: pi_images::image_height(),
            })
        })
    }

    fn release(&mut self) {
        pi_images::release();
    }

    fn close(&mut self) {
        self.closed = true;
    }
}

/// The bytes of the buffer the library decodes `bytes` into whole, RGBA at most: GIF's logical screen, WebP, BMP and
/// interlaced PNG. 0 for the formats it streams or decodes at a reduced size.
fn decoded_whole_bytes(bytes: &[u8]) -> u64 {
    let area = |size: ImageSize| u64::from(size.width) * u64::from(size.height) * 4;
    match detect_supported_image_mime_type(bytes) {
        Some(mime_type @ ("image/gif" | "image/webp")) => {
            image_dimensions(bytes, mime_type).map_or(0, area)
        }
        // IHDR's interlace method, 1 for Adam7.
        Some("image/png") if bytes.get(28) == Some(&1) => {
            image_dimensions(bytes, "image/png").map_or(0, area)
        }
        Some("image/bmp") if bytes.len() >= 26 => {
            let side = |at: usize| {
                i32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
                    .unsigned_abs()
            };
            area(ImageSize {
                width: side(18),
                height: side(22),
            })
        }
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_gif_screen_past_the_memory_ceiling_traps_and_closes_the_job() {
        let mut gif = vec![
            0x47, 0x49, 0x46, 0x38, 0x39, 0x61, 0x80, 0x3e, 0x80, 0x3e, 0x80, 0, 0,
        ];
        gif.resize(40, 0);
        let mut job = NativeJob { closed: false };
        let trapped = job.fit(&gif, 2000, 2000, 1).unwrap_err();
        assert!(trapped.downcast_ref::<RuntimeError>().is_some());
        let closed = job.check(&gif).unwrap_err();
        assert!(closed.downcast_ref::<ImageJobClosed>().is_some());
        assert_eq!(js_to_uint32(2000.0), 2000);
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
            ImageModuleSource::Module(Arc::new(NativeImageModule)),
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
