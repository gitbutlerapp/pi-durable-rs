//! Port of packages/durable/src/tools/index.ts at upstream 0b251093e.
//!
//! Deviations from upstream: `CodingTools` is the lazily built [`CODING_TOOLS`].

pub mod bash;
pub mod edit;
pub mod edit_diff;
pub mod env;
pub mod file_mutation_queue;
pub mod image;
pub mod image_processor;
pub mod path_utils;
pub mod read;
pub mod write;

use std::sync::{Arc, LazyLock};

use crate::harness::define::define_extension;
use crate::harness::types::Extension;

pub use bash::{
    BashExecution, BashPrepare, BashToolInput, BashToolOptions, PowerShellToolInput,
    PowerShellToolOptions, create_bash_tool, create_power_shell_tool,
};
pub use edit::{EditToolDetails, EditToolInput, create_edit_tool};
pub use image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, ImageProcessor, PreparedImage, image_limits,
};
pub use read::{ReadToolDetails, ReadToolInput, ReadToolOptions, create_read_tool};
pub use write::{WriteToolInput, create_write_tool};

/// The `coding-tools` extension: `read`, `write`, `edit`, and `bash`; nothing installs it automatically.
/// `create_power_shell_tool()` adds `powershell`. `images` prepares the images `read` returns (see `ReadToolOptions`).
pub fn create_coding_tools(options: ReadToolOptions) -> Extension {
    define_extension(Extension {
        tools: Some(vec![
            create_read_tool(options),
            create_write_tool(),
            create_edit_tool(),
            create_bash_tool(None),
        ]),
        ..Extension::new("coding-tools")
    })
}

/// `create_coding_tools()` without an image processor.
pub static CODING_TOOLS: LazyLock<Arc<Extension>> =
    LazyLock::new(|| Arc::new(create_coding_tools(ReadToolOptions::default())));
