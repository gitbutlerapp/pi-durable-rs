//! Port of packages/durable/src/tools/image-processor.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ImageProcessor` is an `async_trait` trait. `prepare` takes the bytes by value, so a processor can move them to a
//!   blocking thread, and returns `Err` where upstream's promise rejects.
//! - Image sizes are `u32`, the range the headers that declare them can hold. Limits stay JavaScript numbers (`f64`).
//! - `INLINE_IMAGE_TYPES` is a slice; `toBase64` and `fromBase64` use the `base64` crate. `fromBase64` decodes like
//!   `atob` (ASCII whitespace ignored, padding optional, trailing bits ignored) and returns [`InvalidCharacterError`]
//!   where `atob` throws.
//! - `PreparedImage` declares `converted_from` before `resized`, where the type declares them the other way round: the
//!   object `encodeToFit` builds (`{ ...encoded, ...converted, ...resized }`) has them in this order, so
//!   `JSON.stringify` of a prepared image, which the agent app writes, gives the same text.

use async_trait::async_trait;
use base64::Engine;
use base64::engine::DecodePaddingMode;
use base64::engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig, STANDARD};
use pi_ai::types::Model;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

/// Limits an image the model sees must keep; the defaults below are the coding agent's.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageLimits {
    /// Pixels. Default 2000.
    pub max_width: f64,
    /// Pixels. Default 2000.
    pub max_height: f64,
    /// Bytes of base64. Default 4.5 MiB, below Anthropic's 5 MB.
    pub max_bytes: f64,
}

pub const DEFAULT_IMAGE_LIMITS: ImageLimits = ImageLimits {
    max_width: 2000.0,
    max_height: 2000.0,
    max_bytes: 4.5 * 1024.0 * 1024.0,
};

/// The limits of images sent to `model`: its `inputLimits.images.resize`, each absent one `DEFAULT_IMAGE_LIMITS`'s.
pub fn image_limits(model: Option<&Model>) -> ImageLimits {
    let resize = model
        .and_then(|model| model.input_limits.as_ref())
        .and_then(|limits| limits.images.as_ref())
        .and_then(|images| images.resize.as_ref());
    ImageLimits {
        max_width: resize
            .and_then(|resize| resize.max_width)
            .unwrap_or(DEFAULT_IMAGE_LIMITS.max_width),
        max_height: resize
            .and_then(|resize| resize.max_height)
            .unwrap_or(DEFAULT_IMAGE_LIMITS.max_height),
        max_bytes: resize
            .and_then(|resize| resize.max_bytes)
            .unwrap_or(DEFAULT_IMAGE_LIMITS.max_bytes),
    }
}

/// A width and a height in pixels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImageSize {
    pub width: u32,
    pub height: u32,
}

/// Set when the image was resized: its size before and after.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resized {
    pub from: ImageSize,
    pub to: ImageSize,
}

/// An image the model can take: a supported format, within the limits, as base64.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreparedImage {
    pub data: String,
    pub mime_type: String,
    /// The original format, set when it differs from `mimeType`: BMP becomes PNG, a large PNG may become JPEG.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub converted_from: Option<String>,
    /// Set when the image was resized: its size before and after, for the model to map coordinates back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resized: Option<Resized>,
}

/// Decodes, orients, resizes, and re-encodes images so the model can take them. `read` uses one when given; without
/// one, it passes supported images within the byte limit through as they are. `pi_durable::images` provides one.
#[async_trait]
pub trait ImageProcessor: Send + Sync {
    /// The image, prepared to fit `limits`, or `None` when it cannot be decoded or made to fit. Async, so a processor
    /// can do the work off the calling thread.
    async fn prepare(
        &self,
        bytes: Vec<u8>,
        mime_type: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, AbortReason>;
}

/// What preparing changed, for the model: the format, and the size with the factor that maps coordinates back.
pub fn prepared_notes(image: &PreparedImage) -> Vec<String> {
    let mut notes = Vec::new();
    if let Some(converted_from) = &image.converted_from {
        notes.push(format!(
            "Converted from {converted_from} to {}.",
            image.mime_type
        ));
    }
    if let Some(Resized { from, to }) = image.resized {
        let scale = pi_js::number_to_fixed(f64::from(from.width) / f64::from(to.width), 2);
        notes.push(format!(
            "Resized from {}x{} to {}x{}. Multiply coordinates by {scale} to map them to the original.",
            from.width, from.height, to.width, to.height
        ));
    }
    notes
}

/// Formats every provider takes inline; others, such as BMP, need converting.
pub const INLINE_IMAGE_TYPES: &[&str] = &["image/png", "image/jpeg", "image/gif", "image/webp"];

/// Standard base64 of `bytes`.
pub fn to_base64(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

/// What `atob` throws on input that is not base64.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Invalid character")]
pub struct InvalidCharacterError;

const FORGIVING: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new()
        .with_decode_padding_mode(DecodePaddingMode::RequireNone)
        .with_decode_allow_trailing_bits(true),
);

/// The bytes of standard base64 `data`.
pub fn from_base64(data: &str) -> Result<Vec<u8>, InvalidCharacterError> {
    // atob's forgiving-base64 decode: drop ASCII whitespace, then at most two `=` when the length is a multiple of 4.
    let mut text: String = data
        .chars()
        .filter(|char| !matches!(char, '\t' | '\n' | '\u{c}' | '\r' | ' '))
        .collect();
    if text.len().is_multiple_of(4) {
        for _ in 0..2 {
            if text.ends_with('=') {
                text.pop();
            }
        }
    }
    if text.len() % 4 == 1 {
        return Err(InvalidCharacterError);
    }
    FORGIVING
        .decode(text.as_bytes())
        .map_err(|_| InvalidCharacterError)
}

/// The length of the base64 of `byte_length` bytes.
pub fn base64_length(byte_length: u64) -> u64 {
    byte_length.div_ceil(3) * 4
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prepared_image_serializes_its_keys_in_the_order_encode_to_fit_builds_them() {
        let image = PreparedImage {
            data: "AA==".to_owned(),
            mime_type: "image/png".to_owned(),
            converted_from: Some("image/bmp".to_owned()),
            resized: Some(Resized {
                from: ImageSize {
                    width: 4,
                    height: 2,
                },
                to: ImageSize {
                    width: 2,
                    height: 1,
                },
            }),
        };
        assert_eq!(
            pi_js::stringify(&serde_json::to_value(&image).unwrap()),
            r#"{"data":"AA==","mimeType":"image/png","convertedFrom":"image/bmp","resized":{"from":{"width":4,"height":2},"to":{"width":2,"height":1}}}"#
        );
    }

    #[test]
    fn base64_round_trips_and_decodes_like_atob() {
        let bytes = [0u8, 1, 2, 250, 251, 252, 253];
        let encoded = to_base64(&bytes);
        assert_eq!(encoded, "AAEC+vv8/Q==");
        assert_eq!(from_base64(&encoded).unwrap(), bytes);
        assert_eq!(from_base64("AAEC +vv8\n/Q").unwrap(), bytes);
        assert_eq!(from_base64("A"), Err(InvalidCharacterError));
        assert_eq!(from_base64("A!=="), Err(InvalidCharacterError));
        assert_eq!(base64_length(0), 0);
        assert_eq!(base64_length(4), 8);
    }

    #[test]
    fn notes_say_what_preparing_changed() {
        let image = PreparedImage {
            data: String::new(),
            mime_type: "image/png".to_owned(),
            resized: Some(Resized {
                from: ImageSize {
                    width: 3000,
                    height: 1500,
                },
                to: ImageSize {
                    width: 2000,
                    height: 1000,
                },
            }),
            converted_from: Some("image/bmp".to_owned()),
        };
        assert_eq!(
            prepared_notes(&image),
            [
                "Converted from image/bmp to image/png.",
                "Resized from 3000x1500 to 2000x1000. Multiply coordinates by 1.50 to map them to the original."
            ]
        );
        assert_eq!(image_limits(None), DEFAULT_IMAGE_LIMITS);
    }
}
