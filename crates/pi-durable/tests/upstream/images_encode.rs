//! Port of packages/durable/test/images-encode.test.ts at upstream 0b251093e.

// The policy every image processor shares (src/images/encode.ts): when an image goes back as it is, the size it is
// fitted to, and the encode loop, driven here by an encoder whose output size is a function of the image size.

use pi_durable::images::encode::{
    ImageEncoder, ImageSize, encode_to_fit, fitted_size, may_return_as_is, within_limits,
};
use pi_durable::tools::image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, Resized, base64_length, from_base64,
};
use pi_js::AbortReason;

use crate::image_fixtures::{
    Format, bmp, encode, init_photon, noisy_png, tiny_gif, webp_with_orientation,
};

fn size(width: u32, height: u32) -> ImageSize {
    ImageSize { width, height }
}

mod returning_an_image_as_it_is {
    use super::*;

    const LIMITS: ImageLimits = ImageLimits {
        max_width: 100.0,
        max_height: 50.0,
        max_bytes: 4000.0,
    };

    fn samples() -> Vec<(&'static str, Vec<u8>)> {
        init_photon();
        vec![
            ("image/png", encode(4, 4, Format::Png)),
            ("image/jpeg", encode(4, 4, Format::Jpeg)),
            ("image/gif", tiny_gif()),
            ("image/webp", webp_with_orientation(1, false)),
        ]
    }

    #[test]
    fn may_for_an_inline_type_its_bytes_are_upright_within_the_byte_limit() {
        for (r#type, bytes) in samples() {
            assert!(may_return_as_is(&bytes, r#type, 1, &LIMITS), "{type}");
        }
    }

    #[test]
    fn may_not_for_a_type_providers_do_not_take_inline_a_turned_image_or_base64_past_the_byte_limit()
     {
        assert!(!may_return_as_is(&bmp(4, 4), "image/bmp", 1, &LIMITS));
        assert!(!may_return_as_is(
            &encode(4, 4, Format::Jpeg),
            "image/jpeg",
            6,
            &LIMITS
        ));
        assert!(!may_return_as_is(
            &noisy_png(40, 40),
            "image/png",
            1,
            &LIMITS
        ));
    }

    #[test]
    fn may_not_under_a_type_its_bytes_are_not_a_bmp_declared_webp_a_png_declared_jpeg() {
        assert!(!may_return_as_is(&bmp(4, 4), "image/webp", 1, &LIMITS));
        assert!(!may_return_as_is(
            &encode(4, 4, Format::Png),
            "image/jpeg",
            1,
            &LIMITS
        ));
    }

    #[test]
    fn needs_the_size_within_the_width_and_height() {
        assert!(within_limits(size(100, 50), &LIMITS));
        assert!(!within_limits(size(101, 50), &LIMITS));
        assert!(!within_limits(size(100, 51), &LIMITS));
    }
}

mod fittedsize {
    use super::*;

    #[test]
    fn fits_within_the_width_and_height_keeping_the_aspect_rounding_half_up() {
        assert_eq!(
            fitted_size(size(4000, 3000), &DEFAULT_IMAGE_LIMITS),
            size(2000, 1500)
        );
        assert_eq!(
            fitted_size(size(3000, 4000), &DEFAULT_IMAGE_LIMITS),
            size(1500, 2000)
        );
        assert_eq!(
            fitted_size(
                size(4, 3),
                &ImageLimits {
                    max_width: 2.0,
                    ..DEFAULT_IMAGE_LIMITS
                }
            ),
            size(2, 2)
        );
        assert_eq!(
            fitted_size(
                size(3, 4),
                &ImageLimits {
                    max_height: 2.0,
                    ..DEFAULT_IMAGE_LIMITS
                }
            ),
            size(2, 2)
        );
    }

    #[test]
    fn never_enlarges_and_keeps_one_pixel_per_side() {
        assert_eq!(
            fitted_size(size(300, 200), &DEFAULT_IMAGE_LIMITS),
            size(300, 200)
        );
        assert_eq!(
            fitted_size(size(6000, 2), &DEFAULT_IMAGE_LIMITS),
            size(2000, 1)
        );
    }
}

/// One call an encoder got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Shrink(ImageSize),
    Png,
    Jpeg(u32),
}

/// An encoder starting at `start`, whose PNG is `png` bytes per pixel and JPEG `jpeg(quality)` bytes per pixel
/// (`None`: it cannot encode), recording its calls; each encoding's first byte names it.
struct Encoder {
    calls: Vec<Call>,
    size: ImageSize,
    png: Option<f64>,
    jpeg: Box<dyn Fn(u32) -> Option<f64>>,
}

fn encoder(
    start: ImageSize,
    png: Option<f64>,
    jpeg: impl Fn(u32) -> Option<f64> + 'static,
) -> Encoder {
    Encoder {
        calls: Vec::new(),
        size: start,
        png,
        jpeg: Box::new(jpeg),
    }
}

impl Encoder {
    fn bytes(&self, per_pixel: Option<f64>, tag: u8) -> Option<Vec<u8>> {
        let per_pixel = per_pixel?;
        let length = (f64::from(self.size.width) * f64::from(self.size.height) * per_pixel).ceil();
        Some(vec![tag; length as usize])
    }

    fn sizes(&self) -> Vec<ImageSize> {
        self.calls
            .iter()
            .filter_map(|call| match call {
                Call::Shrink(size) => Some(*size),
                _ => None,
            })
            .collect()
    }
}

impl ImageEncoder for Encoder {
    fn shrink(&mut self, size: ImageSize) -> Result<(), AbortReason> {
        self.calls.push(Call::Shrink(size));
        self.size = size;
        Ok(())
    }

    fn png(&mut self) -> Result<Option<Vec<u8>>, AbortReason> {
        self.calls.push(Call::Png);
        Ok(self.bytes(self.png, 1))
    }

    fn jpeg(&mut self, quality: u32) -> Result<Option<Vec<u8>>, AbortReason> {
        self.calls.push(Call::Jpeg(quality));
        Ok(self.bytes((self.jpeg)(quality), quality as u8))
    }
}

const FROM: ImageSize = ImageSize {
    width: 400,
    height: 200,
};

mod encodetofit {
    use super::*;

    #[test]
    fn tries_png_then_jpeg_at_80_70_55_and_40_and_takes_the_first_whose_base64_fits() {
        // JPEG at 55 is the first under the limit: 100x50 pixels at 0.1 byte each, 500 bytes, 668 of base64.
        let mut images = encoder(size(100, 50), Some(1.0), |quality| {
            Some(if quality > 55 { 1.0 } else { 0.1 })
        });
        let prepared = encode_to_fit(&mut images, FROM, size(100, 50), "image/png", 700.0).unwrap();
        // The encoder starts at the first size: no shrink to it.
        assert_eq!(
            images.calls,
            [Call::Png, Call::Jpeg(80), Call::Jpeg(70), Call::Jpeg(55)]
        );
        let prepared = prepared.unwrap();
        assert_eq!(prepared.mime_type, "image/jpeg");
        assert_eq!(from_base64(&prepared.data).unwrap()[0], 55);
        assert_eq!(prepared.converted_from.as_deref(), Some("image/png"));
        assert_eq!(
            prepared.resized,
            Some(Resized {
                from: FROM,
                to: size(100, 50)
            })
        );
    }

    #[test]
    fn tries_the_jpeg_qualities_first_for_a_jpeg_source_png_last() {
        let mut images = encoder(FROM, Some(0.01), |_| Some(1.0));
        // PNG at 0.01 byte per pixel is 800 bytes, 1,068 of base64.
        let prepared = encode_to_fit(&mut images, FROM, FROM, "image/jpeg", 1100.0)
            .unwrap()
            .unwrap();
        let calls: Vec<Call> = images
            .calls
            .iter()
            .copied()
            .filter(|call| !matches!(call, Call::Shrink(_)))
            .collect();
        assert_eq!(
            calls,
            [
                Call::Jpeg(80),
                Call::Jpeg(70),
                Call::Jpeg(55),
                Call::Jpeg(40),
                Call::Png
            ]
        );
        assert_eq!(prepared.mime_type, "image/png");
        assert_eq!(prepared.converted_from.as_deref(), Some("image/jpeg"));
    }

    #[test]
    fn sets_neither_resized_nor_convertedfrom_when_the_size_and_the_format_stay() {
        let mut images = encoder(FROM, Some(1.0), |_| Some(1.0));
        let prepared = encode_to_fit(&mut images, FROM, FROM, "image/png", 1_000_000.0)
            .unwrap()
            .unwrap();
        assert_eq!(prepared.mime_type, "image/png");
        assert!(!prepared.data.is_empty());
        assert_eq!(prepared.resized, None);
        assert_eq!(prepared.converted_from, None);
    }

    #[test]
    fn goes_3_4_smaller_each_round_until_an_encoding_fits_shrinking_the_encoder_from_its_first_size()
     {
        // Only JPEG at 40 fits, once at 149x74: 5,513 bytes at 0.5 per pixel, 7,352 of base64, against 7,500.
        let mut images = encoder(size(266, 133), None, |quality| {
            Some(if quality == 40 { 0.5 } else { 10.0 })
        });
        let prepared = encode_to_fit(
            &mut images,
            FROM,
            size(266, 133),
            "image/png",
            base64_length((150.0 * 75.0 * 0.5) as u64) as f64,
        )
        .unwrap();
        assert_eq!(images.sizes(), [size(199, 99), size(149, 74)]);
        assert_eq!(
            prepared.unwrap().resized,
            Some(Resized {
                from: FROM,
                to: size(149, 74)
            })
        );
    }

    #[test]
    fn skips_an_encoding_the_encoder_cannot_make() {
        let mut images = encoder(FROM, None, |quality| (quality == 70).then_some(0.01));
        let prepared = encode_to_fit(&mut images, FROM, FROM, "image/png", 1_000_000.0).unwrap();
        assert_eq!(prepared.unwrap().mime_type, "image/jpeg");
    }

    #[test]
    fn gives_up_after_1x1_keeping_one_pixel_per_side_on_the_way() {
        let mut images = encoder(size(8, 1), Some(1000.0), |_| Some(1000.0));
        assert_eq!(
            encode_to_fit(&mut images, size(8, 1), size(8, 1), "image/png", 10.0).unwrap(),
            None
        );
        assert_eq!(
            images.sizes(),
            [size(6, 1), size(4, 1), size(3, 1), size(2, 1), size(1, 1)]
        );
    }
}
