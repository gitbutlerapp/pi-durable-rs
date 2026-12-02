//! Port of packages/durable/src/images/pi-images/index.ts at upstream 0b251093e.
//!
//! Deviations from upstream: `module` is an [`ImageModuleSource`] (an [`ImageModule`] or a future of one), usually
//! a [`WasmImageModule`], `pi-images.wasm` compiled for wasmtime (`processor.rs`; `node::installed_images` is the
//! embedded file). `on_dropped` is a shared callback.

// `@earendil-works/pi-durable/images/pi-images`: an `ImageProcessor` on `@earendil-works/pi-images`, a small
// image library that streams PNG rows and decodes JPEG at a reduced size into an area filter, so a 12-megapixel photo
// fits into 2000x2000 with an 18 MiB peak; its memory goes with the instance, which is kept for a burst of images and
// dropped after it.

pub mod node;
pub mod processor;

use std::sync::Arc;

use crate::tools::image_processor::ImageProcessor;
use processor::{DEFAULT_IDLE_MS, ImageThread, InstanceLifetime, PiImages};
pub use processor::{ImageModule, ImageModuleSource, WasmImageModule, compile_images};

/// How `create_pi_images` keeps its instance.
#[derive(Clone, Default)]
pub struct PiImagesOptions {
    /// How long the instance (and its memory) stays after its last image, so a burst of images shares one; the next
    /// image after that opens a fresh one. 0 drops it at the next task: images prepared one after another without
    /// waiting on I/O still share it. Default 1 s, a tokio task, which never keeps a runtime alive.
    pub idle_ms: Option<f64>,
    /// Called once each time the processor drops an instance (after its idle time; after an image failed on it, in a
    /// task of its own), once nothing of the processor's holds it any more.
    pub on_dropped: Option<Arc<dyn Fn() + Send + Sync>>,
}

/// An `ImageProcessor` on pi-images, for `create_coding_tools(images)` and `images::fit`. `module` is
/// `pi-images.wasm` compiled ([`compile_images`], or `node::installed_images` for the embedded file), or a future of
/// it.
///
/// It prepares as Photon's processor does (`encode.rs` holds the policy both follow): an image already upright, in a
/// format providers take inline that its bytes are, and within the limits is returned as it is once it decodes;
/// otherwise it is decoded into the maximum width and height turned upright by its EXIF orientation, and encoded as PNG
/// or JPEG at falling qualities (JPEG first for JPEG sources), then 3/4 smaller at a time, until the base64 fits. The
/// format is read from the bytes; one providers do not take inline (BMP) becomes PNG. Scaling averages the area each
/// pixel covers.
///
/// The work runs on the calling thread: about 0.2 s for a 12-megapixel JPEG, 0.3 s for a 6-megapixel PNG. A trap (the
/// library's 512 MiB memory ceiling, a panic) answers `None`, any other error is `Err`, and either loses only that
/// instance.
pub fn create_pi_images(
    module: impl Into<ImageModuleSource>,
    options: PiImagesOptions,
) -> Arc<dyn ImageProcessor> {
    Arc::new(PiImages::new(
        module.into(),
        InstanceLifetime::Idle {
            ms: options.idle_ms.unwrap_or(DEFAULT_IDLE_MS),
        },
        ImageThread::Calling,
        options.on_dropped,
    ))
}
