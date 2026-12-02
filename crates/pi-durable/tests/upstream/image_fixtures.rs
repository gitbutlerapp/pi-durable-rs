//! Port of packages/durable/test/image-fixtures.ts at upstream 0b251093e.
//!
//! Deviations from upstream: the fixtures are encoded and `decoded_image` decodes with the `image` crate, the library
//! Photon wraps, instead of Photon; `init_photon()` has nothing to load. A fixture's bytes may differ from Photon's
//! encoder's; the tests check sizes, formats and colours, not bytes.

// Images for the image tests, and the EXIF orientation fixtures.

use std::io::Cursor;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use image::codecs::jpeg::JpegEncoder;
use image::{DynamicImage, ImageFormat, RgbaImage};

/// Photon's WebAssembly needs loading on each thread; the `image` crate does not.
pub fn init_photon() {}

pub type Rgb = [u8; 3];

/// An image's RGBA pixels with its size.
pub struct Pixels {
    pub rgba: Vec<u8>,
    pub width: u32,
    pub height: u32,
}

/// A `width` by `height` image of `block`-pixel squares coloured row by row from `colors`.
pub fn blocks(colors: &[Vec<Rgb>], block: u32) -> Pixels {
    let width = colors[0].len() as u32 * block;
    let height = colors.len() as u32 * block;
    let mut rgba = vec![0u8; (width * height * 4) as usize];
    for y in 0..height {
        for x in 0..width {
            let [r, g, b] = colors[(y / block) as usize][(x / block) as usize];
            let at = ((y * width + x) * 4) as usize;
            rgba[at..at + 4].copy_from_slice(&[r, g, b, 255]);
        }
    }
    Pixels {
        rgba,
        width,
        height,
    }
}

/// RGBA pixels of a `width` by `height` image: red, with a green top-left pixel.
pub fn pixels(width: u32, height: u32) -> Vec<u8> {
    let mut rgba = Vec::with_capacity((width * height * 4) as usize);
    for _ in 0..width * height {
        rgba.extend_from_slice(&[255, 0, 0, 255]);
    }
    rgba[..4].copy_from_slice(&[0, 255, 0, 255]);
    rgba
}

/// The encodings the fixtures use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Png,
    Jpeg,
}

pub fn encode_rgba(rgba: &[u8], width: u32, height: u32, format: Format) -> Vec<u8> {
    let image = DynamicImage::ImageRgba8(
        RgbaImage::from_raw(width, height, rgba.to_vec()).expect("pixels of the size"),
    );
    let mut out = Vec::new();
    match format {
        Format::Png => image
            .write_to(&mut Cursor::new(&mut out), ImageFormat::Png)
            .expect("a PNG"),
        // Photon's `get_bytes_jpeg(95)`: RGB at quality 95.
        Format::Jpeg => JpegEncoder::new_with_quality(&mut out, 95)
            .encode_image(&DynamicImage::ImageRgb8(image.to_rgb8()))
            .expect("a JPEG"),
    }
    out
}

pub fn encode(width: u32, height: u32, format: Format) -> Vec<u8> {
    encode_rgba(&pixels(width, height), width, height, format)
}

/// Noise, which neither PNG nor JPEG compresses well, so the byte limit decides. Xorshift: a linear congruential
/// generator's bytes are predictable enough for PNG's filters, which shrank its "noise" 30 times.
pub fn noisy_png(width: u32, height: u32) -> Vec<u8> {
    let mut rgba = vec![0u8; (width * height * 4) as usize];
    let mut seed: u32 = 0x9e37_79b9;
    for (index, byte) in rgba.iter_mut().enumerate() {
        seed ^= seed << 13;
        seed ^= seed >> 17;
        seed ^= seed << 5;
        *byte = if index % 4 == 3 {
            255
        } else {
            (seed >> 24) as u8
        };
    }
    encode_rgba(&rgba, width, height, Format::Png)
}

/// A 24-bit BMP, which providers do not take inline.
pub fn bmp(width: u32, height: u32) -> Vec<u8> {
    let row = (width * 3).div_ceil(4) * 4;
    let mut bytes = vec![0u8; (54 + row * height) as usize];
    let length = bytes.len() as u32;
    bytes[0..2].copy_from_slice(&[0x42, 0x4d]);
    bytes[2..6].copy_from_slice(&length.to_le_bytes());
    bytes[10..14].copy_from_slice(&54u32.to_le_bytes());
    bytes[14..18].copy_from_slice(&40u32.to_le_bytes());
    bytes[18..22].copy_from_slice(&(width as i32).to_le_bytes());
    bytes[22..26].copy_from_slice(&(height as i32).to_le_bytes());
    bytes[26..28].copy_from_slice(&1u16.to_le_bytes());
    bytes[28..30].copy_from_slice(&24u16.to_le_bytes());
    bytes[34..38].copy_from_slice(&(row * height).to_le_bytes());
    for y in 0..height {
        for x in 0..width {
            let at = (54 + y * row + x * 3) as usize;
            bytes[at..at + 3].copy_from_slice(&[0, 0, 255]);
        }
    }
    bytes
}

/// A 1x1 GIF with its logical screen size set to `width` by `height`.
pub fn gif(width: u16, height: u16) -> Vec<u8> {
    let mut bytes = STANDARD
        .decode("R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7")
        .expect("base64");
    bytes[6..8].copy_from_slice(&width.to_le_bytes());
    bytes[8..10].copy_from_slice(&height.to_le_bytes());
    bytes
}

/// `gif()`'s default: a 1x1 screen.
pub fn tiny_gif() -> Vec<u8> {
    gif(1, 1)
}

/// A TIFF header whose first directory holds only Orientation = `orientation`.
pub fn tiff(orientation: u16, little_endian: bool) -> Vec<u8> {
    let u16_bytes = |value: u16| {
        if little_endian {
            value.to_le_bytes()
        } else {
            value.to_be_bytes()
        }
    };
    let u32_bytes = |value: u32| {
        if little_endian {
            value.to_le_bytes()
        } else {
            value.to_be_bytes()
        }
    };
    let mut bytes = vec![0u8; 26];
    bytes[0..2].copy_from_slice(if little_endian { b"II" } else { b"MM" });
    bytes[2..4].copy_from_slice(&u16_bytes(42));
    bytes[4..8].copy_from_slice(&u32_bytes(8));
    bytes[8..10].copy_from_slice(&u16_bytes(1));
    bytes[10..12].copy_from_slice(&u16_bytes(0x0112));
    bytes[12..14].copy_from_slice(&u16_bytes(3));
    bytes[14..18].copy_from_slice(&u32_bytes(1));
    bytes[18..20].copy_from_slice(&u16_bytes(orientation));
    bytes
}

pub const EXIF_HEADER: [u8; 6] = [0x45, 0x78, 0x69, 0x66, 0, 0];

/// The options of [`with_orientation`].
#[derive(Debug, Clone, Copy, Default)]
pub struct OrientationOptions {
    pub little: bool,
    pub app0: bool,
}

/// `jpeg` with an APP1 segment whose EXIF says `orientation`, after an APP0 segment when `app0`.
pub fn with_orientation(jpeg: &[u8], orientation: u16, options: OrientationOptions) -> Vec<u8> {
    let mut exif = EXIF_HEADER.to_vec();
    exif.extend(tiff(orientation, options.little));
    let length = exif.len() + 2;
    let mut app1 = vec![0xff, 0xe1, (length >> 8) as u8, (length & 0xff) as u8];
    app1.extend(exif);
    let app0: Vec<u8> = if options.app0 {
        vec![
            0xff, 0xe0, 0, 16, 0x4a, 0x46, 0x49, 0x46, 0, 1, 1, 0, 0, 1, 0, 1, 0, 0,
        ]
    } else {
        Vec::new()
    };
    let mut bytes = jpeg[..2].to_vec();
    bytes.extend(app0);
    bytes.extend(app1);
    bytes.extend_from_slice(&jpeg[2..]);
    bytes
}

/// `with_orientation` with the default options: big-endian, no APP0.
pub fn oriented(jpeg: &[u8], orientation: u16) -> Vec<u8> {
    with_orientation(jpeg, orientation, OrientationOptions::default())
}

/// A RIFF WebP with a dummy `VP8 ` chunk and an `EXIF` chunk saying `orientation`, its TIFF data bare or prefixed.
pub fn webp_with_orientation(orientation: u16, prefixed: bool) -> Vec<u8> {
    let chunk = |r#type: &str, data: &[u8]| -> Vec<u8> {
        let size = data.len();
        let mut bytes = r#type.as_bytes().to_vec();
        bytes.extend([(size & 0xff) as u8, ((size >> 8) & 0xff) as u8, 0, 0]);
        bytes.extend_from_slice(data);
        if size % 2 == 1 {
            bytes.push(0);
        }
        bytes
    };
    let mut exif = if prefixed {
        EXIF_HEADER.to_vec()
    } else {
        Vec::new()
    };
    exif.extend(tiff(orientation, true));
    let mut body = b"WEBP".to_vec();
    body.extend(chunk("VP8 ", &[1, 2, 3]));
    body.extend(chunk("EXIF", &exif));
    let mut bytes = b"RIFF".to_vec();
    bytes.extend([
        (body.len() & 0xff) as u8,
        ((body.len() >> 8) & 0xff) as u8,
        0,
        0,
    ]);
    bytes.extend(body);
    bytes
}

/// A decoded image: its size and RGBA pixels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decoded {
    pub width: u32,
    pub height: u32,
    pub rgba: Vec<u8>,
}

pub fn decoded_image(data: &str) -> Decoded {
    let bytes = STANDARD.decode(data).expect("base64");
    let image = image::load_from_memory(&bytes).expect("an image");
    Decoded {
        width: image.width(),
        height: image.height(),
        rgba: image.to_rgba8().into_raw(),
    }
}
