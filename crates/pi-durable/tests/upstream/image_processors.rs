//! Port of packages/durable/test/image-processors.ts at upstream 0b251093e.
//!
//! Deviations from upstream: Photon's processor is not ported (PLAN.md, "Images"), so the list holds pi-images
//! only. `create`'s options are the Node entry's: `worker: Some(false)` prepares on the calling thread.

// The image processors Durable's image tests run against, each through its Node entry.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable::images::pi_images::node::{NodePiImagesOptions, create_node_pi_images};
use pi_durable::tools::image_processor::ImageProcessor;

/// The options a test passes to a processor's Node entry.
#[derive(Debug, Clone, Copy, Default)]
pub struct CreateOptions {
    pub worker: Option<bool>,
    pub idle_ms: Option<f64>,
}

/// A processor's Node entry, by its name in test titles.
pub struct ProcessorEntry {
    pub name: &'static str,
    pub create: fn(CreateOptions) -> BoxFuture<'static, Arc<dyn ImageProcessor>>,
}

fn create_pi_images_entry(options: CreateOptions) -> BoxFuture<'static, Arc<dyn ImageProcessor>> {
    let options = if options.worker == Some(false) {
        NodePiImagesOptions::CallingThread {
            idle_ms: options.idle_ms,
            on_dropped: None,
        }
    } else {
        NodePiImagesOptions::Worker {
            idle_ms: options.idle_ms,
        }
    };
    create_node_pi_images(options).boxed()
}

pub const PROCESSORS: &[ProcessorEntry] = &[ProcessorEntry {
    name: "pi-images",
    create: create_pi_images_entry,
}];

/// The pi-images entry, the one processor `describe.each(PROCESSORS)` runs here.
pub fn pi_images_entry() -> &'static ProcessorEntry {
    &PROCESSORS[0]
}
