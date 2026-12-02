//! Port of packages/durable/src/images/encode.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `ImageSize` is `tools::image_processor::ImageSize` (`u32` sides), the same shape as encode.ts's own type.
//! - `ImageEncoder` is a trait whose encodings return owned bytes; upstream's are views read before the next call. Its
//!   calls return `Err` where upstream's throw (a processor's trap or bug), and `encode_to_fit` passes the error on.
//! - Base64 lengths are compared with the limit as JavaScript numbers (`f64`).

// The policy every image processor shares, so their behaviour cannot drift: when an image goes back as it is, the
// size it is fitted to, and the encode loop (PNG, then JPEG at falling qualities, JPEG first for a JPEG source; then
// 3/4 smaller each round, down to 1x1, until the base64 fits). The processors bring the mechanics: decoding, turning
// upright, resizing, encoding.

use pi_js::AbortReason;

use crate::tools::image::detect_supported_image_mime_type;
use crate::tools::image_processor::{
    INLINE_IMAGE_TYPES, ImageLimits, PreparedImage, Resized, base64_length, to_base64,
};

/// A width and height in pixels.
pub use crate::tools::image_processor::ImageSize;

/// A processor's upright image, starting at the fitted size, encoded at the sizes `encode_to_fit` asks for.
pub trait ImageEncoder {
    /// Scales the image down to `size`, smaller than its current one, for the next encodings.
    fn shrink(&mut self, size: ImageSize) -> Result<(), AbortReason>;
    /// The image as PNG; `None` when it cannot be encoded.
    fn png(&mut self) -> Result<Option<Vec<u8>>, AbortReason>;
    /// The image as JPEG at `quality`, as `png()` returns it.
    fn jpeg(&mut self, quality: u32) -> Result<Option<Vec<u8>>, AbortReason>;
}

/// JPEG qualities tried in order.
const JPEG_QUALITIES: [u32; 4] = [80, 70, 55, 40];

/// Whether an image may go back as it is, its size aside: a type providers take inline that its bytes are (an image
/// declared as another type goes back re-encoded, never under the wrong type), already upright (EXIF `orientation` 1),
/// and its base64 within the byte limit.
pub fn may_return_as_is(
    bytes: &[u8],
    mime_type: &str,
    orientation: u32,
    limits: &ImageLimits,
) -> bool {
    INLINE_IMAGE_TYPES.contains(&mime_type)
        && detect_supported_image_mime_type(bytes) == Some(mime_type)
        && orientation == 1
        && base64_length(bytes.len() as u64) as f64 <= limits.max_bytes
}

/// Whether `size` is within the limits' width and height.
pub fn within_limits(size: ImageSize, limits: &ImageLimits) -> bool {
    f64::from(size.width) <= limits.max_width && f64::from(size.height) <= limits.max_height
}

/// The largest size within the limits' width and height with `size`'s aspect, never larger, at least 1x1.
pub fn fitted_size(size: ImageSize, limits: &ImageLimits) -> ImageSize {
    let width = f64::from(size.width);
    let height = f64::from(size.height);
    let scale = 1f64
        .min(limits.max_width / width)
        .min(limits.max_height / height);
    ImageSize {
        width: js_round(width * scale).max(1.0) as u32,
        height: js_round(height * scale).max(1.0) as u32,
    }
}

/// `Math.round`: halves round up.
fn js_round(value: f64) -> f64 {
    (value + 0.5).floor()
}

/// `encoder`'s image, upright at `from` before resizing, as the first encoding whose base64 fits `max_bytes`: at
/// `first`, the encoder's starting size, then 3/4 smaller each round, down to 1x1; `None` when not even that fits.
/// `resized` is set when the size changed, `converted_from` when the format differs from `mime_type`, the source's
/// declared type.
pub fn encode_to_fit<E: ImageEncoder + ?Sized>(
    encoder: &mut E,
    from: ImageSize,
    first: ImageSize,
    mime_type: &str,
    max_bytes: f64,
) -> Result<Option<PreparedImage>, AbortReason> {
    let jpeg_first = mime_type == "image/jpeg";
    let mut size = first;
    let mut at_first = true;
    loop {
        if !at_first {
            encoder.shrink(size)?;
        }
        if let Some((data, encoded_type)) = encode_within(encoder, max_bytes, jpeg_first)? {
            let resized = (size != from).then_some(Resized { from, to: size });
            let converted_from = (encoded_type != mime_type).then(|| mime_type.to_owned());
            return Ok(Some(PreparedImage {
                data,
                mime_type: encoded_type.to_owned(),
                resized,
                converted_from,
            }));
        }
        if size.width == 1 && size.height == 1 {
            return Ok(None);
        }
        size = smaller(size);
        at_first = false;
    }
}

/// `size` scaled to 3/4, at least 1x1.
fn smaller(size: ImageSize) -> ImageSize {
    ImageSize {
        width: ((f64::from(size.width) * 0.75).floor() as u32).max(1),
        height: ((f64::from(size.height) * 0.75).floor() as u32).max(1),
    }
}

/// The image at its current size in the first encoding whose base64 fits `max_bytes`, as its base64 and type: PNG,
/// then JPEG at falling qualities, or the JPEG qualities first when `jpeg_first`; `None` if none fits.
fn encode_within<E: ImageEncoder + ?Sized>(
    encoder: &mut E,
    max_bytes: f64,
    jpeg_first: bool,
) -> Result<Option<(String, &'static str)>, AbortReason> {
    let png = [None];
    let jpegs = JPEG_QUALITIES.map(Some);
    let candidates: Vec<Option<u32>> = if jpeg_first {
        jpegs.into_iter().chain(png).collect()
    } else {
        png.into_iter().chain(jpegs).collect()
    };
    for candidate in candidates {
        let (bytes, mime_type) = match candidate {
            None => (encoder.png()?, "image/png"),
            Some(quality) => (encoder.jpeg(quality)?, "image/jpeg"),
        };
        if let Some(bytes) = bytes
            && base64_length(bytes.len() as u64) as f64 <= max_bytes
        {
            return Ok(Some((to_base64(&bytes), mime_type)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rounds_halves_up_like_math_round() {
        assert_eq!(js_round(2.5), 3.0);
        assert_eq!(js_round(1.4999), 1.0);
        assert_eq!(
            smaller(ImageSize {
                width: 1,
                height: 4
            }),
            ImageSize {
                width: 1,
                height: 3
            }
        );
    }
}
