//! Port of packages/durable/src/images/fit.ts at upstream 0b251093e.
//!
//! Deviations from upstream: `fit_image` takes the bytes by value, as `ImageProcessor::prepare` does; a processor's
//! `Err` is upstream's rejected promise. The agent document is read through `HookApi`'s `DocumentReader`.

// `@earendil-works/pi-durable/images/fit`: images entering a conversation, fitted to its model's limits by any
// `ImageProcessor` before they are stored, so the transcript (and the provider's prompt cache) never changes later: a
// host's input before it is submitted (`fitImage`, `fitImages`), and the results of the model's tool calls
// (`createFitImagesExtension`). Photon is not loaded from here; pass a processor.

use std::sync::Arc;

use chord::context::Context;
use futures::FutureExt;
use pi_ai::types::{ImageContent, TextOrImageContent};
use pi_js::AbortReason;

use crate::errors::error_message;
use crate::harness::agent::AGENT_DOC;
use crate::harness::define::{define_extension, hook};
use crate::harness::tool::TOOL_TASK;
use crate::harness::types::{
    AgentState, Extension, HookApi, ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionResult,
    ToolHookCall, ToolHooks,
};
use crate::tools::image::detect_supported_image_mime_type;
use crate::tools::image_processor::{
    ImageLimits, ImageProcessor, from_base64, image_limits, prepared_notes,
};
use crate::types::DocArgs;

/// One image fitted by `fit_image`, with notes for the model saying what changed; or why it was left out.
#[derive(Debug, Clone, PartialEq)]
pub enum FittedImage {
    Fitted {
        image: ImageContent,
        notes: Vec<String>,
    },
    Omitted {
        note: String,
    },
}

/// What `fit_images` did: nothing, or the content with its images fitted and notes for the model.
#[derive(Debug, Clone, PartialEq)]
pub enum FittedImages {
    Unchanged,
    Fitted {
        content: Vec<TextOrImageContent>,
        notes: Vec<String>,
    },
}

/// The image in `bytes`, declared as `mime_type`, prepared by `processor` to fit `limits`. Every image is decoded, as
/// the coding agent's are: one the provider would reject (damaged, or too large) never reaches the transcript, where it
/// would fail every later request. Its type is read from its bytes, since providers reject a declared type that
/// differs. An image the processor cannot prepare, or fails on, is left out with a note.
pub async fn fit_image(
    bytes: Vec<u8>,
    mime_type: &str,
    limits: ImageLimits,
    processor: &dyn ImageProcessor,
) -> FittedImage {
    let detected = detect_supported_image_mime_type(&bytes).unwrap_or(mime_type);
    let detected = detected.to_owned();
    let prepared = match processor.prepare(bytes, &detected, limits).await {
        Ok(prepared) => prepared,
        // The image is known to need preparing: keeping it would commit what the provider rejects. The note carries
        // the failure into the transcript.
        Err(error) => return omitted(mime_type, &format!(": {}", error_message(&error))),
    };
    let Some(prepared) = prepared else {
        return omitted(mime_type, "");
    };
    let image = ImageContent::new(prepared.data.clone(), prepared.mime_type.clone());
    FittedImage::Fitted {
        image,
        notes: prepared_notes(&prepared),
    }
}

fn omitted(mime_type: &str, reason: &str) -> FittedImage {
    FittedImage::Omitted {
        note: format!(
            "An image ({mime_type}) cannot be prepared for the model and was left out{reason}."
        ),
    }
}

/// `content` with each image fitted by `fit_image` (malformed base64 is left out as an image that cannot be
/// prepared); text stays where it is. `Unchanged` when every image came back as it was.
pub async fn fit_images(
    content: &[TextOrImageContent],
    limits: ImageLimits,
    processor: &dyn ImageProcessor,
) -> FittedImages {
    let mut fitted = Vec::new();
    let mut notes = Vec::new();
    let mut changed = false;
    for item in content {
        let TextOrImageContent::Image(image) = item else {
            fitted.push(item.clone());
            continue;
        };
        match fit_base64(image, limits, processor).await {
            FittedImage::Omitted { note } => {
                changed = true;
                notes.push(note);
            }
            FittedImage::Fitted {
                image: result,
                notes: result_notes,
            } => {
                if result.data == image.data && result.mime_type == image.mime_type {
                    fitted.push(item.clone());
                } else {
                    changed = true;
                    fitted.push(TextOrImageContent::Image(result));
                    notes.extend(result_notes);
                }
            }
        }
    }
    if changed {
        FittedImages::Fitted {
            content: fitted,
            notes,
        }
    } else {
        FittedImages::Unchanged
    }
}

async fn fit_base64(
    image: &ImageContent,
    limits: ImageLimits,
    processor: &dyn ImageProcessor,
) -> FittedImage {
    // `atob(undefined)` decodes the string "undefined", which is not base64, and throws.
    let bytes = match from_base64(image.data.as_deref().unwrap_or("undefined")) {
        Ok(bytes) => bytes,
        // Wire input: a tool's base64 may be malformed.
        Err(error) => return omitted(&image.mime_type, &format!(": {error}")),
    };
    fit_image(bytes, &image.mime_type, limits, processor).await
}

/// The `fit-images` extension: an `afterTool` hook that fits the images of every result the model gets to the
/// conversation model's current limits (`fit_images`) before it is committed, whichever tool made them (an MCP tool,
/// code mode's `image()`), and says what changed in an `info` diagnostic (code `image`). Hooks of extensions installed
/// before it see the images unfitted. Nested calls' results are left as they are: the program that made the call gets
/// them, not the model.
pub fn create_fit_images_extension(processor: Arc<dyn ImageProcessor>) -> Extension {
    let hooks = ToolHooks {
        after_tool: Some(Arc::new(move |call, result, api, context| {
            let processor = Arc::clone(&processor);
            async move { fit_result(call, result, processor, api, context).await }.boxed()
        })),
        ..ToolHooks::default()
    };
    let mut extension = Extension::new("fit-images");
    extension.hooks = Some(vec![hook(&TOOL_TASK, hooks)]);
    define_extension(extension)
}

async fn fit_result(
    call: ToolHookCall,
    result: ToolExecutionResult,
    processor: Arc<dyn ImageProcessor>,
    api: Arc<dyn HookApi>,
    context: Context,
) -> Result<Option<ToolExecutionResult>, AbortReason> {
    let has_image = result.output.as_ref().is_some_and(|output| {
        output
            .iter()
            .any(|item| matches!(item, TextOrImageContent::Image(_)))
    });
    if call.parent.is_some() || !has_image {
        return Ok(None);
    }
    let agent = api
        .snapshot(
            &AGENT_DOC.erased(),
            DocArgs::owned(api.conversation_id()),
            &context,
        )
        .await?;
    let reference = match agent {
        Some(agent) => {
            pi_js::from_value::<AgentState>(agent.to_value())
                .map_err(AbortReason::error)?
                .model
        }
        None => None,
    };
    let model = reference.and_then(|reference| {
        api.models()
            .get_model(&reference.provider, &reference.model_id)
    });
    let output = result.output.as_deref().map_or(&[][..], Vec::as_slice);
    let fitted = fit_images(output, image_limits(model.as_ref()), &*processor).await;
    let FittedImages::Fitted { content, notes } = fitted else {
        return Ok(None);
    };
    if notes.is_empty() {
        return Ok(Some(ToolExecutionResult {
            output: Some(content.into()),
            ..result
        }));
    }
    let note = ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Info,
        code: Some("image".to_owned()),
        message: notes.join(" "),
        key_order: Default::default(),
    };
    let mut diagnostics = result.diagnostics.clone().unwrap_or_default();
    diagnostics.push(note);
    Ok(Some(ToolExecutionResult {
        output: Some(content.into()),
        diagnostics: Some(diagnostics),
        ..result
    }))
}
