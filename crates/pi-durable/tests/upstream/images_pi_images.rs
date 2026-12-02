//! Port of packages/durable/test/images-pi-images.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Upstream counts instances by replacing `WebAssembly.instantiate`; here a [`Counting`] module wraps the native one
//!   and keeps each job weakly, and fails, slows or breaks the opens a test asks it to. "Collected" is a dropped job:
//!   Rust frees it when the processor lets go, without a collection.
//! - The Node entry's tests pass the [`Counting`] module to `create_node_pi_images_with`, which is
//!   `create_node_pi_images` with the module given.
//! - "never keeps a Node process alive": a runtime with a pending hour-long drop shuts down at once.
//! - The worker-thread tests (`threadedImages`, images/thread.ts, not ported) run a `PiImages` on `spawn_blocking`
//!   with the thread's idle time, which is what the Node entry's worker becomes (node.rs).
//! - An error in the policy's own code (upstream breaks `btoa`) is a job whose next PNG encoding fails with a plain
//!   error, leaving the job open: Rust's `to_base64` cannot fail.
//! - Photon's processor is not ported: "the same sizes as Photon's processor" checks the size the shared policy
//!   (`fitted_size`, which Photon's processor uses) gives, and the format Photon's processor returned.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parking_lot::Mutex;
use pi_durable::images::encode::{ImageEncoder, ImageSize, fitted_size};
use pi_durable::images::pi_images::node::{NodePiImagesOptions, create_node_pi_images_with};
use pi_durable::images::pi_images::processor::{
    FittedImage, ImageJob, ImageModule, ImageModuleSource, ImageThread, InstanceLifetime,
    NativeImageModule, PiImages,
};
use pi_durable::images::pi_images::{PiImagesOptions, create_pi_images};
use pi_durable::tools::image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, ImageProcessor, PreparedImage, to_base64,
};
use pi_js::AbortReason;

use crate::image_fixtures::{Format, encode, gif, init_photon, oriented, tiny_gif};

/// How a [`Counting`] module's opens and jobs behave.
#[derive(Default)]
struct Behaviour {
    /// Opens that fail, from the first.
    failing_opens: Vec<AbortReason>,
    /// Every open fails with this.
    always_fail: Option<AbortReason>,
    /// How long each open takes.
    open_delay: Option<Duration>,
    /// The first job's `fit` fails with this, a bug in the library's code; the job is closed then.
    first_fit_bug: Option<AbortReason>,
}

/// The native module, counting the jobs it opens and keeping each weakly.
#[derive(Default)]
struct Counting {
    made: Mutex<Vec<Weak<()>>>,
    opens: Mutex<usize>,
    behaviour: Mutex<Behaviour>,
    /// The next PNG encoding of any of its jobs fails with this, a bug in the policy's code; the job stays open.
    png_bug: Arc<Mutex<Option<AbortReason>>>,
}

impl Counting {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn made(&self) -> usize {
        self.made.lock().len()
    }

    /// Whether the `index`th job is still alive.
    fn alive(&self, index: usize) -> bool {
        self.made.lock()[index].upgrade().is_some()
    }

    fn source(self: &Arc<Self>) -> ImageModuleSource {
        ImageModuleSource::Module(self.clone())
    }
}

#[async_trait]
impl ImageModule for Counting {
    async fn open(&self) -> Result<Box<dyn ImageJob>, AbortReason> {
        let delay = self.behaviour.lock().open_delay;
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let first = {
            let mut opens = self.opens.lock();
            *opens += 1;
            *opens == 1
        };
        {
            let mut behaviour = self.behaviour.lock();
            if let Some(failure) = behaviour.always_fail.clone() {
                return Err(failure);
            }
            if !behaviour.failing_opens.is_empty() {
                return Err(behaviour.failing_opens.remove(0));
            }
        }
        let job = NativeImageModule.open().await?;
        let token = Arc::new(());
        self.made.lock().push(Arc::downgrade(&token));
        let fit_bug = if first {
            self.behaviour.lock().first_fit_bug.clone()
        } else {
            None
        };
        let png_bug = self.png_bug.clone();
        Ok(Box::new(CountedJob {
            job,
            _token: token,
            fit_bug,
            png_bug,
        }))
    }
}

/// A native job that lives as long as `_token`.
struct CountedJob {
    job: Box<dyn ImageJob>,
    _token: Arc<()>,
    fit_bug: Option<AbortReason>,
    png_bug: Arc<Mutex<Option<AbortReason>>>,
}

impl ImageEncoder for CountedJob {
    fn shrink(&mut self, size: ImageSize) -> Result<(), AbortReason> {
        self.job.shrink(size)
    }
    fn png(&mut self) -> Result<Option<Vec<u8>>, AbortReason> {
        if let Some(bug) = self.png_bug.lock().take() {
            return Err(bug);
        }
        self.job.png()
    }
    fn jpeg(&mut self, quality: u32) -> Result<Option<Vec<u8>>, AbortReason> {
        self.job.jpeg(quality)
    }
}

impl ImageJob for CountedJob {
    fn check(&mut self, bytes: &[u8]) -> Result<Option<ImageSize>, AbortReason> {
        self.job.check(bytes)
    }
    fn fit(
        &mut self,
        bytes: &[u8],
        max_width: u32,
        max_height: u32,
        orientation: u32,
    ) -> Result<Option<FittedImage>, AbortReason> {
        if let Some(bug) = self.fit_bug.clone() {
            // A call that throws closes the job, as the library's wrapper does.
            self.job.close();
            return Err(bug);
        }
        self.job.fit(bytes, max_width, max_height, orientation)
    }
    fn release(&mut self) {
        self.job.release();
    }
    fn close(&mut self) {
        self.job.close();
    }
}

/// A plain error, as JavaScript's `Error` with a message.
fn error(message: &str) -> AbortReason {
    AbortReason::error(std::io::Error::other(message.to_owned()))
}

fn png() -> Vec<u8> {
    init_photon();
    encode(400, 100, Format::Png)
}

const LIMITS: ImageLimits = ImageLimits {
    max_width: 200.0,
    ..DEFAULT_IMAGE_LIMITS
};

fn idle(ms: f64) -> PiImagesOptions {
    PiImagesOptions {
        idle_ms: Some(ms),
        on_dropped: None,
    }
}

/// An `on_dropped` counting its calls.
fn counter() -> (Arc<Mutex<usize>>, Arc<dyn Fn() + Send + Sync>) {
    let count = Arc::new(Mutex::new(0));
    let on_dropped = {
        let count = count.clone();
        Arc::new(move || *count.lock() += 1) as Arc<dyn Fn() + Send + Sync>
    };
    (count, on_dropped)
}

async fn delay(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

async fn prepare(
    images: &dyn ImageProcessor,
    bytes: Vec<u8>,
    mime_type: &str,
    limits: ImageLimits,
) -> Option<PreparedImage> {
    images.prepare(bytes, mime_type, limits).await.unwrap()
}

fn resized_to(prepared: Option<PreparedImage>) -> Option<ImageSize> {
    prepared?.resized.map(|resized| resized.to)
}

const W200_H50: Option<ImageSize> = Some(ImageSize {
    width: 200,
    height: 50,
});

mod one_instance_per_burst {
    use super::*;

    #[tokio::test]
    async fn shares_one_instance_between_images_in_a_row_and_at_once_and_opens_a_new_one_after_idlems()
     {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(50.0));
        prepare(&*images, png(), "image/png", LIMITS).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        tokio::join!(
            prepare(&*images, png(), "image/png", LIMITS),
            prepare(&*images, png(), "image/png", LIMITS)
        );
        // A task apart, within idleMs: still the burst's instance.
        delay(10).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 1);
        delay(100).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 2);
    }

    #[tokio::test]
    async fn restarts_the_idle_time_with_each_image() {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(150.0));
        // 100 ms apart, three times: each within 150 ms of the last, though the third is 200 ms after the first.
        for _ in 0..3 {
            prepare(&*images, png(), "image/png", LIMITS).await;
            delay(100).await;
        }
        assert_eq!(module.made(), 1);
    }

    #[tokio::test]
    async fn on_the_node_entry_s_calling_thread_drops_the_instance_idlems_after_the_last_image_too()
    {
        let module = Counting::new();
        let images = create_node_pi_images_with(
            module.source(),
            NodePiImagesOptions::CallingThread {
                idle_ms: Some(20.0),
                on_dropped: None,
            },
        );
        prepare(&*images, png(), "image/png", LIMITS).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 1);
        delay(100).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 2);
    }

    #[tokio::test]
    async fn with_idlems_0_shares_it_between_images_prepared_one_after_another_and_drops_it_at_the_next_macrotask()
     {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(0.0));
        for _ in 0..3 {
            prepare(&*images, png(), "image/png", LIMITS).await;
        }
        assert_eq!(module.made(), 1);
        delay(10).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 2);
    }

    #[test]
    fn never_keeps_a_node_process_alive_while_it_waits_to_drop_the_instance() {
        // A runtime that prepared an image with an hour's idleMs shuts down at once.
        let started = Instant::now();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mime_type = runtime.block_on(async {
            let images = create_pi_images(
                ImageModuleSource::Module(Arc::new(NativeImageModule)),
                idle(3_600_000.0),
            );
            let limits = ImageLimits {
                max_width: 10.0,
                max_height: 10.0,
                max_bytes: 1000.0,
            };
            prepare(&*images, tiny_gif(), "image/gif", limits)
                .await
                .map(|prepared| prepared.mime_type)
        });
        drop(runtime);
        assert_eq!(mime_type.as_deref(), Some("image/gif"));
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[tokio::test]
    async fn lets_the_dropped_instance_be_collected() {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(0.0));
        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(10).await;
        for _ in 0..20 {
            if !module.alive(0) {
                break;
            }
            delay(10).await;
        }
        assert!(!module.alive(0));
    }
}

mod traps {
    use super::*;

    #[tokio::test]
    async fn answers_undefined_for_an_image_past_the_library_s_memory_ceiling_and_the_next_image_gets_a_new_instance()
     {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(60_000.0));
        // A 1x1 GIF on a 16000x16000 screen: its canvas, 1 GB, is past the 512 MiB ceiling.
        assert_eq!(
            prepare(
                &*images,
                gif(16_000, 16_000),
                "image/gif",
                DEFAULT_IMAGE_LIMITS
            )
            .await,
            None
        );
        let after = prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(resized_to(after), W200_H50);
        assert_eq!(module.made(), 2);
    }

    #[tokio::test]
    async fn gives_an_image_that_waited_for_the_instance_a_trap_lost_a_new_one() {
        let module = Counting::new();
        let images = create_pi_images(module.source(), idle(60_000.0));
        // Both wait for the instance to open; the first traps on it, the second must not run on the closed one.
        let (bomb, after) = tokio::join!(
            prepare(
                &*images,
                gif(16_000, 16_000),
                "image/gif",
                DEFAULT_IMAGE_LIMITS
            ),
            prepare(&*images, png(), "image/png", LIMITS)
        );
        assert_eq!(bomb, None);
        assert_eq!(resized_to(after), W200_H50);
        assert_eq!(module.made(), 2);
    }

    #[tokio::test]
    async fn rejects_on_an_error_that_is_not_a_trap_a_bug_not_an_image_the_next_image_gets_a_new_instance()
     {
        let bug = error("a bug in the wrapper");
        let module = Counting::new();
        // Only the first instance has the bug.
        module.behaviour.lock().first_fit_bug = Some(bug.clone());
        let images = create_pi_images(module.source(), idle(60_000.0));
        // The second waits for the same instance while the first fails on it.
        let (failed, waiting) = tokio::join!(
            images.prepare(png(), "image/png", LIMITS),
            images.prepare(png(), "image/png", LIMITS)
        );
        assert!(failed.unwrap_err().ptr_eq(&bug));
        assert_eq!(resized_to(waiting.unwrap()), W200_H50);
        assert_eq!(
            resized_to(prepare(&*images, png(), "image/png", LIMITS).await),
            W200_H50
        );
        assert_eq!(module.made(), 2);
    }

    #[tokio::test]
    async fn rejects_when_the_module_cannot_be_instantiated_and_opens_it_again_for_the_next_image()
    {
        let failure = error("instantiate failed");
        let module = Counting::new();
        module.behaviour.lock().failing_opens = vec![failure.clone()];
        let images = create_pi_images(module.source(), PiImagesOptions::default());
        let rejected = images
            .prepare(png(), "image/png", LIMITS)
            .await
            .unwrap_err();
        assert!(rejected.ptr_eq(&failure));
        assert_eq!(
            prepare(&*images, png(), "image/png", LIMITS)
                .await
                .map(|prepared| prepared.mime_type)
                .as_deref(),
            Some("image/png")
        );
    }
}

mod ondropped {
    use super::*;

    #[tokio::test]
    async fn is_called_once_each_time_an_instance_is_dropped_after_its_idle_time_never_while_one_is_in_use()
     {
        let (dropped, on_dropped) = counter();
        let images = create_pi_images(
            ImageModuleSource::Module(Arc::new(NativeImageModule)),
            PiImagesOptions {
                idle_ms: Some(50.0),
                on_dropped: Some(on_dropped),
            },
        );
        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(10).await;
        prepare(&*images, png(), "image/png", LIMITS).await;
        assert_eq!(*dropped.lock(), 0);
        delay(100).await;
        assert_eq!(*dropped.lock(), 1);
        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(100).await;
        assert_eq!(*dropped.lock(), 2);
    }

    #[tokio::test]
    async fn is_called_for_the_instance_an_image_failed_on_not_for_an_open_that_failed() {
        let (dropped, on_dropped) = counter();
        let trapping = create_pi_images(
            ImageModuleSource::Module(Arc::new(NativeImageModule)),
            PiImagesOptions {
                idle_ms: Some(60_000.0),
                on_dropped: Some(on_dropped),
            },
        );
        assert_eq!(
            prepare(
                &*trapping,
                gif(16_000, 16_000),
                "image/gif",
                DEFAULT_IMAGE_LIMITS
            )
            .await,
            None
        );
        // Not before the failure unwound: in a task of its own.
        assert_eq!(*dropped.lock(), 0);
        delay(10).await;
        assert_eq!(*dropped.lock(), 1);
        // The next image's instance is kept for its idle time: no second call.
        prepare(&*trapping, png(), "image/png", LIMITS).await;
        delay(10).await;
        assert_eq!(*dropped.lock(), 1);

        let failure = error("instantiate failed");
        let module = Counting::new();
        module.behaviour.lock().always_fail = Some(failure.clone());
        let (unopened, on_dropped) = counter();
        let failing = create_pi_images(
            module.source(),
            PiImagesOptions {
                idle_ms: Some(0.0),
                on_dropped: Some(on_dropped),
            },
        );
        let rejected = failing
            .prepare(png(), "image/png", LIMITS)
            .await
            .unwrap_err();
        assert!(rejected.ptr_eq(&failure));
        delay(10).await;
        assert_eq!(*unopened.lock(), 0);
    }

    #[tokio::test]
    async fn on_the_node_entry_s_calling_thread_lets_a_collection_it_starts_free_the_dropped_instance_at_once()
     {
        let module = Counting::new();
        let (dropped, on_dropped) = counter();
        let images = create_node_pi_images_with(
            module.source(),
            NodePiImagesOptions::CallingThread {
                idle_ms: Some(0.0),
                on_dropped: Some(on_dropped),
            },
        );
        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(10).await;
        assert_eq!(*dropped.lock(), 1);
        assert!(!module.alive(0));
    }

    #[tokio::test]
    async fn after_a_failed_image_lets_a_collection_it_starts_free_the_instance_the_image_failed_on()
     {
        let module = Counting::new();
        let (dropped, on_dropped) = counter();
        let images = create_pi_images(
            module.source(),
            PiImagesOptions {
                idle_ms: Some(60_000.0),
                on_dropped: Some(on_dropped),
            },
        );
        // Each failure on an instance an image used before: the drop that image armed (and the next one cleared) must
        // not keep it either.
        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(10).await;
        // A trap in the library, which closes the job: past the memory ceiling.
        assert_eq!(
            prepare(
                &*images,
                gif(16_000, 16_000),
                "image/gif",
                DEFAULT_IMAGE_LIMITS
            )
            .await,
            None
        );
        delay(10).await;
        assert_eq!(*dropped.lock(), 1);
        assert!(!module.alive(0));

        prepare(&*images, png(), "image/png", LIMITS).await;
        delay(10).await;
        // An error in the policy's own code, outside the library's calls, which leaves the job open; two images wait
        // for the same job meanwhile, and hold it until their new one opened: a slow open, past the hook's task.
        let bug = error("a bug in the policy's code");
        {
            let mut behaviour = module.behaviour.lock();
            behaviour.open_delay = Some(Duration::from_millis(50));
        }
        let first = module.made() - 1;
        // `btoa` throws once: the next PNG encoding, on whichever job, fails.
        *module.png_bug.lock() = Some(bug.clone());
        let (failed, second, third) = tokio::join!(
            images.prepare(png(), "image/png", LIMITS),
            images.prepare(png(), "image/png", LIMITS),
            images.prepare(png(), "image/png", LIMITS)
        );
        assert!(failed.unwrap_err().ptr_eq(&bug));
        assert!(second.is_ok() && third.is_ok());
        assert_eq!(*dropped.lock(), 2);
        assert!(!module.alive(first));
    }
}

mod in_a_thread {
    use super::*;

    #[tokio::test]
    async fn keeps_its_instance_as_long_as_the_thread_lives_not_a_shorter_time_of_its_own() {
        // Thread idleMs 5 s; images 1.2 s apart: the thread and its one instance serve both.
        let module = Counting::new();
        let images = PiImages::new(
            module.source(),
            InstanceLifetime::Idle { ms: 5000.0 },
            ImageThread::Blocking,
            None,
        );
        prepare(&images, png(), "image/png", LIMITS).await;
        delay(1200).await;
        prepare(&images, png(), "image/png", LIMITS).await;
        assert_eq!(module.made(), 1);
    }
}

mod one_idle_clock_for_a_thread {
    use super::*;

    #[tokio::test]
    async fn keeps_the_thread_s_instance_while_the_host_still_sends_images_however_long_it_takes_to_send_the_next()
     {
        // Thread idleMs 100; the host is busy 350 ms between two requests it sends without waiting for the first.
        let module = Counting::new();
        let images: Arc<dyn ImageProcessor> = Arc::new(PiImages::new(
            module.source(),
            InstanceLifetime::Idle { ms: 100.0 },
            ImageThread::Blocking,
            None,
        ));
        prepare(&*images, png(), "image/png", LIMITS).await;
        let first = tokio::spawn({
            let images = images.clone();
            async move { images.prepare(png(), "image/png", LIMITS).await }
        });
        std::thread::sleep(Duration::from_millis(350));
        let second = tokio::spawn({
            let images = images.clone();
            async move { images.prepare(png(), "image/png", LIMITS).await }
        });
        assert!(first.await.unwrap().unwrap().is_some());
        assert!(second.await.unwrap().unwrap().is_some());
        assert_eq!(module.made(), 1);
    }
}

mod createpiimages {
    use super::*;

    #[tokio::test]
    async fn takes_a_compiled_module_or_a_promise_of_one() {
        let tiny = tiny_gif();
        let from_module = prepare(
            &*create_pi_images(
                ImageModuleSource::Module(Arc::new(NativeImageModule)),
                PiImagesOptions::default(),
            ),
            tiny.clone(),
            "image/gif",
            DEFAULT_IMAGE_LIMITS,
        )
        .await;
        let from_promise = prepare(
            &*create_pi_images(
                ImageModuleSource::promise(async {
                    Arc::new(NativeImageModule) as Arc<dyn ImageModule>
                }),
                PiImagesOptions::default(),
            ),
            tiny.clone(),
            "image/gif",
            DEFAULT_IMAGE_LIMITS,
        )
        .await;
        assert_eq!(
            from_module,
            Some(PreparedImage {
                data: to_base64(&tiny),
                mime_type: "image/gif".to_owned(),
                resized: None,
                converted_from: None,
            })
        );
        assert_eq!(from_promise, from_module);
    }

    #[tokio::test]
    async fn reads_the_format_from_the_bytes_and_says_the_declared_one_changed() {
        let prepared = prepare(
            &*create_pi_images(
                ImageModuleSource::Module(Arc::new(NativeImageModule)),
                PiImagesOptions::default(),
            ),
            png(),
            "image/webp",
            LIMITS,
        )
        .await
        .unwrap();
        assert_eq!(prepared.mime_type, "image/png");
        assert_eq!(prepared.converted_from.as_deref(), Some("image/webp"));
    }
}

mod the_same_sizes_as_photon_s_processor {
    use super::*;

    /// `bytes`, upright at `upright`, prepared to the size the shared policy gives and the format Photon gave.
    async fn same_resized_size_and_format(
        bytes: Vec<u8>,
        r#type: &str,
        upright: ImageSize,
        mime_type: &str,
    ) {
        let ours = prepare(
            &*create_pi_images(
                ImageModuleSource::Module(Arc::new(NativeImageModule)),
                PiImagesOptions::default(),
            ),
            bytes,
            r#type,
            DEFAULT_IMAGE_LIMITS,
        )
        .await
        .unwrap();
        let resized = ours.resized.unwrap();
        assert_eq!(resized.from, upright);
        assert_eq!(resized.to, fitted_size(upright, &DEFAULT_IMAGE_LIMITS));
        assert_eq!(ours.mime_type, mime_type);
    }

    fn size(width: u32, height: u32) -> ImageSize {
        ImageSize { width, height }
    }

    #[tokio::test]
    async fn t_4000x1000_png_the_same_resized_size_and_format() {
        same_resized_size_and_format(
            encode(4000, 1000, Format::Png),
            "image/png",
            size(4000, 1000),
            "image/png",
        )
        .await;
    }

    #[tokio::test]
    async fn t_3001x2001_png_the_same_resized_size_and_format() {
        same_resized_size_and_format(
            encode(3001, 2001, Format::Png),
            "image/png",
            size(3001, 2001),
            "image/png",
        )
        .await;
    }

    #[tokio::test]
    async fn t_6000x2_png_the_same_resized_size_and_format() {
        same_resized_size_and_format(
            encode(6000, 2, Format::Png),
            "image/png",
            size(6000, 2),
            "image/png",
        )
        .await;
    }

    #[tokio::test]
    async fn t_7x5000_png_the_same_resized_size_and_format() {
        same_resized_size_and_format(
            encode(7, 5000, Format::Png),
            "image/png",
            size(7, 5000),
            "image/png",
        )
        .await;
    }

    async fn jpeg(orientation: u16, upright: ImageSize) {
        let bytes = oriented(&encode(2999, 1001, Format::Jpeg), orientation);
        same_resized_size_and_format(bytes, "image/jpeg", upright, "image/jpeg").await;
    }

    #[tokio::test]
    async fn t_2999x1001_jpeg_orientation_1_the_same_resized_size_and_format() {
        jpeg(1, size(2999, 1001)).await;
    }

    #[tokio::test]
    async fn t_2999x1001_jpeg_orientation_3_the_same_resized_size_and_format() {
        jpeg(3, size(2999, 1001)).await;
    }

    #[tokio::test]
    async fn t_2999x1001_jpeg_orientation_6_the_same_resized_size_and_format() {
        jpeg(6, size(1001, 2999)).await;
    }

    #[tokio::test]
    async fn t_2999x1001_jpeg_orientation_8_the_same_resized_size_and_format() {
        jpeg(8, size(1001, 2999)).await;
    }
}
