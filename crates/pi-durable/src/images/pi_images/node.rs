//! Port of packages/durable/src/images/pi-images/node.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the worker thread (`images/thread.ts`, not ported) is tokio's `spawn_blocking`, and the
//! instance it holds until it exits is a processor whose idle time is the thread's. `installedPiImages`
//! (`pi-images/installed.ts`, not ported: it resolves the installed package's file) is [`installed_images`], the
//! embedded `pi-images.wasm` compiled on the first image and kept for the next. A blocking thread always starts, so
//! there is no fallback to the calling thread.

// `@earendil-works/pi-durable/images/pi-images/node`: `createPiImages()` for a host, on the calling thread or in a
// worker thread.

use std::sync::{Arc, OnceLock};

use crate::images::pi_images::processor::{
    DEFAULT_IDLE_MS, ImageModule, ImageModuleSource, ImageThread, InstanceLifetime, PI_IMAGES_WASM,
    PiImages, WasmImageModule, compile_images,
};
use crate::tools::image_processor::ImageProcessor;

/// How long the worker thread stays after its last image unless told otherwise.
const DEFAULT_WORKER_IDLE_MS: f64 = 30_000.0;

/// Where `create_node_pi_images` prepares images, and how long it keeps what it holds for them. `Worker` (the default)
/// prepares them in a worker thread, so a large photo does not block the caller for the 0.2 to 0.8 s it takes; the
/// thread's instance goes `idle_ms` after its last image (default 30 s). `CallingThread` prepares them on the calling
/// thread, with no thread to start or keep: the instance goes `idle_ms` after the last image (default 1 s), and
/// `on_dropped` is called each time it does (`PiImagesOptions.on_dropped`).
#[derive(Clone)]
pub enum NodePiImagesOptions {
    Worker {
        idle_ms: Option<f64>,
    },
    CallingThread {
        idle_ms: Option<f64>,
        on_dropped: Option<Arc<dyn Fn() + Send + Sync>>,
    },
}

impl Default for NodePiImagesOptions {
    fn default() -> Self {
        Self::Worker { idle_ms: None }
    }
}

/// `create_pi_images()` for a host, by default in a worker thread.
pub async fn create_node_pi_images(options: NodePiImagesOptions) -> Arc<dyn ImageProcessor> {
    // Nothing of the library loads before the first image: the future compiles it when that image awaits it.
    let module = ImageModuleSource::promise(async {
        let module = tokio::task::spawn_blocking(installed_images)
            .await
            .expect("compiling pi-images.wasm does not panic");
        Arc::new(module) as Arc<dyn ImageModule>
    });
    node_pi_images(module, options)
}

/// The embedded `pi-images.wasm` compiled, once per process (`installedPiImages`, `pi-images/installed.ts`, which
/// keeps the compiled module for the next bursts). Blocking: the first call compiles, about a second of CPU.
pub fn installed_images() -> WasmImageModule {
    static INSTALLED: OnceLock<WasmImageModule> = OnceLock::new();
    INSTALLED
        .get_or_init(|| {
            compile_images(PI_IMAGES_WASM).expect("the embedded pi-images.wasm compiles")
        })
        .clone()
}

/// [`create_node_pi_images`] with `module` for the library's, where upstream's tests replace
/// `WebAssembly.instantiate` to count the instances the Node entry makes. Only tests call it, so it exists only with
/// the `test-hooks` feature.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn create_node_pi_images_with(
    module: ImageModuleSource,
    options: NodePiImagesOptions,
) -> Arc<dyn ImageProcessor> {
    node_pi_images(module, options)
}

/// The processor `create_node_pi_images` returns, preparing images from `module`.
fn node_pi_images(
    module: ImageModuleSource,
    options: NodePiImagesOptions,
) -> Arc<dyn ImageProcessor> {
    match options {
        NodePiImagesOptions::CallingThread {
            idle_ms,
            on_dropped,
        } => Arc::new(PiImages::new(
            module,
            InstanceLifetime::Idle {
                ms: idle_ms.unwrap_or(DEFAULT_IDLE_MS),
            },
            ImageThread::Calling,
            on_dropped,
        )),
        NodePiImagesOptions::Worker { idle_ms } => Arc::new(PiImages::new(
            module,
            InstanceLifetime::Idle {
                ms: idle_ms.unwrap_or(DEFAULT_WORKER_IDLE_MS),
            },
            ImageThread::Blocking,
            None,
        )),
    }
}
