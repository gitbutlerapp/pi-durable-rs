//! The port's pi-images processor against Node's `createNodePiImages()` at the pin, byte for byte.
//!
//! Every test runs once per [`Host`]: the default options, the worker (Node's worker thread, Rust's `spawn_blocking`),
//! and `{ worker: false }`, the agent app's own call (`server/src/imageShrinkingChild.ts`), on the calling thread.
//! Each test takes one fixture of `fixtures/images/` (README.md there says what each is and how `generate.py` made it)
//! and prepares it as the app's read tool does, `prepare(bytes, detected type, limits)` written with `JSON.stringify`,
//! under every set of limits in [`limit_sets`]. A second call declares the type wrongly, as a caller may, and a last
//! one prepares [`NEXT_IMAGE`] on the same processor, as the app's next image would be after this one, after a trap
//! too. The `fit` tests run `images/fit`'s `fitImages` on the same fixtures. TypeScript runs through `oracle/adapters/pi-images.mjs`; Rust builds the same JSON text from its results,
//! so the image bytes, the type, the sizes in `resized`, `convertedFrom`, the notes, the key order and the error text
//! all compare.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_ai::types::{ImageContent, TextContent, TextOrImageContent};
use pi_durable::errors::error_message;
use pi_durable::images::fit::{FittedImages, fit_images};
use pi_durable::images::pi_images::node::{NodePiImagesOptions, create_node_pi_images};
use pi_durable::images::pi_images::processor::PI_IMAGES_WASM;
use pi_durable::tools::image::detect_supported_image_mime_type;
use pi_durable::tools::image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, ImageProcessor, base64_length, prepared_notes, to_base64,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const ADAPTER: &str = "./adapters/pi-images.mjs";

/// The image each prepare test prepares last on the same processor, under 48x40 so that it is resized.
const NEXT_IMAGE: &str = "png-rgb.png";

/// The fixtures run one at a time, Rust's and Node's work alike, to keep the machine's load down.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/images")
}

fn limits(max_width: f64, max_height: f64, max_bytes: f64) -> ImageLimits {
    ImageLimits {
        max_width,
        max_height,
        max_bytes,
    }
}

/// The limits each fixture is prepared under, by name: every model's (the defaults, as all of pi-ai's catalog has
/// them), ones that make a 96x64 fixture shrink, ones that make every encoding too large until it is small, ones
/// nothing fits, the fixture's own base64 length exactly and one byte less, 1x1, and fractions, which the library's
/// `u32` parameters truncate.
fn limit_sets(bytes: &[u8]) -> Vec<(&'static str, ImageLimits)> {
    let exact = base64_length(bytes.len() as u64) as f64;
    vec![
        ("default", DEFAULT_IMAGE_LIMITS),
        ("48x40", limits(48.0, 40.0, DEFAULT_IMAGE_LIMITS.max_bytes)),
        ("2000 bytes", limits(2000.0, 2000.0, 2000.0)),
        ("50 bytes", limits(2000.0, 2000.0, 50.0)),
        ("exact bytes", limits(2000.0, 2000.0, exact)),
        ("one byte less", limits(2000.0, 2000.0, exact - 1.0)),
        ("1x1", limits(1.0, 1.0, DEFAULT_IMAGE_LIMITS.max_bytes)),
        ("fractional", limits(60.7, 33.2, 20_000.5)),
    ]
}

fn limits_json(limits: &ImageLimits) -> Value {
    serde_json::to_value(limits).unwrap()
}

/// What the read tool would pass: the type the bytes are, or, for bytes of no supported type, which the read tool
/// reads as text, `application/octet-stream`, as the adapter declares them.
fn detected(bytes: &[u8]) -> &'static str {
    detect_supported_image_mime_type(bytes).unwrap_or("application/octet-stream")
}

/// A type the bytes are not.
fn wrong_type(bytes: &[u8]) -> &'static str {
    if detect_supported_image_mime_type(bytes) == Some("image/png") {
        "image/jpeg"
    } else {
        "image/png"
    }
}

fn node(export: &str, args: &[Value]) -> String {
    let reply = pi_oracle::Oracle::shared()
        .call(ADAPTER, export, args)
        .unwrap_or_else(|error| panic!("{export}: {error}"));
    reply
        .as_str()
        .expect("the adapter returns JSON text")
        .to_owned()
}

/// The adapter's `prepare` in Rust.
async fn rust_prepare(
    images: &dyn ImageProcessor,
    bytes: &[u8],
    mime_type: &str,
    limits: ImageLimits,
) -> String {
    let result = match images.prepare(bytes.to_vec(), mime_type, limits).await {
        Ok(prepared) => json!({
            "mimeType": mime_type,
            "prepared": prepared.as_ref().map(|prepared| serde_json::to_value(prepared).unwrap()),
            "notes": prepared.as_ref().map(prepared_notes).unwrap_or_default(),
        }),
        Err(error) => json!({ "mimeType": mime_type, "error": error_message(&error) }),
    };
    pi_js::stringify(&result)
}

/// One image block of the adapter's `fit`: a fixture's base64, or base64 as it is.
enum FitItem {
    File(&'static str, &'static str),
    Data(&'static str, &'static str),
}

/// The adapter's `fit` in Rust.
async fn rust_fit(images: &dyn ImageProcessor, items: &[FitItem], limits: ImageLimits) -> String {
    let mut content = vec![TextOrImageContent::Text(TextContent::new("before"))];
    for item in items {
        let (data, mime_type) = match item {
            FitItem::File(name, mime_type) => (
                to_base64(&std::fs::read(fixtures().join(name)).unwrap()),
                *mime_type,
            ),
            FitItem::Data(data, mime_type) => ((*data).to_owned(), *mime_type),
        };
        content.push(TextOrImageContent::Image(ImageContent::new(
            data, mime_type,
        )));
    }
    let result = match fit_images(&content, limits, images).await {
        FittedImages::Unchanged => json!({ "kind": "unchanged" }),
        FittedImages::Fitted { content, notes } => json!({
            "kind": "fitted",
            "content": content.iter().map(|item| serde_json::to_value(item).unwrap()).collect::<Vec<_>>(),
            "notes": notes,
        }),
    };
    pi_js::stringify(&result)
}

fn fit_items_json(items: &[FitItem]) -> Value {
    Value::Array(
        items
            .iter()
            .map(|item| match item {
                FitItem::File(name, mime_type) => json!({
                    "path": fixtures().join(name).to_str().unwrap(),
                    "mimeType": mime_type,
                }),
                FitItem::Data(data, mime_type) => json!({ "data": data, "mimeType": mime_type }),
            })
            .collect(),
    )
}

/// `text` with each `data` string replaced by its length and SHA-256, for a readable report.
fn digested(text: &str) -> String {
    fn walk(value: &mut Value) {
        match value {
            Value::Object(map) => {
                for (key, item) in map.iter_mut() {
                    if key == "data"
                        && let Value::String(data) = item
                    {
                        let digest = hex::encode(Sha256::digest(data.as_bytes()));
                        *item = Value::String(format!(
                            "<{} chars, sha256 {}>",
                            data.len(),
                            &digest[..16]
                        ));
                    } else {
                        walk(item);
                    }
                }
            }
            Value::Array(items) => items.iter_mut().for_each(walk),
            _ => {}
        }
    }
    let mut value: Value = serde_json::from_str(text).unwrap();
    walk(&mut value);
    pi_js::stringify(&value)
}

/// What one comparison found, for the report: the case, whether the two sides agree, and the TypeScript result.
struct Compared {
    case: String,
    typescript: String,
    rust: String,
}

impl Compared {
    fn same(&self) -> bool {
        self.typescript == self.rust
    }
}

/// Prints one line per case and fails with every difference.
fn report(fixture: &str, compared: &[Compared]) {
    let mut differences = Vec::new();
    for item in compared {
        let outcome = if item.same() { "same" } else { "DIFFERENT" };
        eprintln!(
            "{fixture} [{}]: {outcome}: {}",
            item.case,
            digested(&item.typescript)
        );
        if !item.same() {
            differences.push(format!(
                "{fixture} [{}]\n  typescript: {}\n  rust:       {}",
                item.case,
                digested(&item.typescript),
                digested(&item.rust)
            ));
        }
    }
    assert!(
        differences.is_empty(),
        "Rust differs from Node's createNodePiImages:\n{}",
        differences.join("\n")
    );
}

/// Where each side prepares images.
#[derive(Clone, Copy, Debug)]
enum Host {
    /// The default options: Node's worker thread, Rust's `spawn_blocking`.
    Worker,
    /// `{ worker: false }`, the agent app's call: the calling thread on both sides, with the default idle time.
    CallingThread,
}

impl Host {
    /// The options the adapter passes to `createNodePiImages`.
    fn node_options(self) -> Value {
        match self {
            Host::Worker => json!({}),
            Host::CallingThread => json!({ "worker": false }),
        }
    }

    /// The same options in Rust.
    fn rust_options(self) -> NodePiImagesOptions {
        match self {
            Host::Worker => NodePiImagesOptions::default(),
            Host::CallingThread => NodePiImagesOptions::CallingThread {
                idle_ms: None,
                on_dropped: None,
            },
        }
    }
}

/// A new Rust processor per test. The adapter keeps one Node processor per set of options for the oracle process, and
/// the tests run one at a time, so Node's processor has prepared this test's images just before too.
async fn rust_images(host: Host) -> Arc<dyn ImageProcessor> {
    create_node_pi_images(host.rust_options()).await
}

/// The `pi-images.wasm` the port embeds is the file the oracle build installed with `@earendil-works/pi-images`
/// 0.1.1, which Node's `createNodePiImages()` loads.
#[test]
fn the_embedded_wasm_is_the_installed_package_s_file() {
    let package = pi_oracle::Oracle::shared()
        .cache()
        .join("node_modules/@earendil-works/pi-images");
    let manifest: Value =
        serde_json::from_str(&std::fs::read_to_string(package.join("package.json")).unwrap())
            .unwrap();
    assert_eq!(manifest["version"], "0.1.1");
    let installed = std::fs::read(package.join("pi-images.wasm")).unwrap();
    assert_eq!(
        hex::encode(Sha256::digest(PI_IMAGES_WASM)),
        hex::encode(Sha256::digest(&installed))
    );
    assert_eq!(PI_IMAGES_WASM, &installed[..]);
}

/// Prepares `name` under every limit set with its detected type, and with a wrong type under the default limits, then
/// [`NEXT_IMAGE`] on the same processor, in both implementations.
async fn check_prepare(host: Host, name: &str) {
    let _one = ONE_AT_A_TIME.lock().await;
    let path = fixtures().join(name);
    let bytes = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let next_path = fixtures().join(NEXT_IMAGE);
    let next_bytes = std::fs::read(&next_path).unwrap();
    let images = rust_images(host).await;
    // The file, its bytes, the declared type or `None` for the type each side detects, and the limits.
    let mut cases = Vec::new();
    for (label, limits) in limit_sets(&bytes) {
        cases.push((label.to_owned(), &path, &bytes, None, limits));
    }
    let wrong = wrong_type(&bytes);
    cases.push((
        format!("default, declared {wrong}"),
        &path,
        &bytes,
        Some(wrong),
        DEFAULT_IMAGE_LIMITS,
    ));
    cases.push((
        format!("then {NEXT_IMAGE}, 48x40"),
        &next_path,
        &next_bytes,
        None,
        limits(48.0, 40.0, DEFAULT_IMAGE_LIMITS.max_bytes),
    ));
    let mut compared = Vec::new();
    for (case, path, bytes, declared, limits) in cases {
        let typescript = node(
            "prepare",
            &[
                json!(path.to_str().unwrap()),
                json!(declared),
                limits_json(&limits),
                host.node_options(),
            ],
        );
        let mime_type = declared.unwrap_or_else(|| detected(bytes));
        let rust = rust_prepare(&*images, bytes, mime_type, limits).await;
        compared.push(Compared {
            case,
            typescript,
            rust,
        });
    }
    report(&format!("{name} ({host:?})"), &compared);
}

macro_rules! prepare_tests {
    ($($test:ident => $file:literal,)*) => {
        mod prepare {
            prepare_tests!(@host worker, Worker; $($test => $file,)*);
            prepare_tests!(@host calling_thread, CallingThread; $($test => $file,)*);
        }
    };
    (@host $module:ident, $host:ident; $($test:ident => $file:literal,)*) => {
        mod $module {
            $(
                #[tokio::test]
                async fn $test() {
                    crate::pi_images::check_prepare(crate::pi_images::Host::$host, $file).await;
                }
            )*
        }
    };
}

prepare_tests! {
    png_rgb => "png-rgb.png",
    png_rgba => "png-rgba.png",
    png_palette => "png-palette.png",
    png_rgb16 => "png-rgb16.png",
    png_gray => "png-gray.png",
    png_interlaced => "png-interlaced.png",
    png_1x1 => "png-1x1.png",
    png_2000x2000 => "png-2000x2000.png",
    png_2001x1000 => "png-2001x1000.png",
    png_truncated => "png-truncated.png",
    png_signature_only => "png-signature-only.png",
    png_past_the_memory_ceiling => "png-past-the-memory-ceiling.png",
    jpeg_baseline => "jpeg-baseline.jpg",
    jpeg_progressive => "jpeg-progressive.jpg",
    jpeg_gray => "jpeg-gray.jpg",
    jpeg_1x1 => "jpeg-1x1.jpg",
    jpeg_exif_1 => "jpeg-exif-1.jpg",
    jpeg_exif_2 => "jpeg-exif-2.jpg",
    jpeg_exif_3 => "jpeg-exif-3.jpg",
    jpeg_exif_4 => "jpeg-exif-4.jpg",
    jpeg_exif_5 => "jpeg-exif-5.jpg",
    jpeg_exif_6 => "jpeg-exif-6.jpg",
    jpeg_exif_7 => "jpeg-exif-7.jpg",
    jpeg_exif_8 => "jpeg-exif-8.jpg",
    jpeg_exif_ii_6 => "jpeg-exif-ii-6.jpg",
    jpeg_truncated => "jpeg-truncated.jpg",
    photo_6000x4000 => "photo-6000x4000.jpg",
    bmp_rgb => "bmp-rgb.bmp",
    gif => "gif.gif",
    gif_animated => "gif-animated.gif",
    webp_lossy => "webp-lossy.webp",
    webp_lossless => "webp-lossless.webp",
    webp_exif_6 => "webp-exif-6.webp",
    text => "text.txt",
}

/// `fitImages` on `items` under the default limits and under 48x40 with 2000 bytes, in both implementations.
async fn check_fit(host: Host, name: &str, items: &[FitItem]) {
    let _one = ONE_AT_A_TIME.lock().await;
    let images = rust_images(host).await;
    let mut compared = Vec::new();
    for (label, limits) in [
        ("default", DEFAULT_IMAGE_LIMITS),
        ("48x40, 2000 bytes", limits(48.0, 40.0, 2000.0)),
    ] {
        let typescript = node(
            "fit",
            &[
                fit_items_json(items),
                limits_json(&limits),
                host.node_options(),
            ],
        );
        let rust = rust_fit(&*images, items, limits).await;
        compared.push(Compared {
            case: label.to_owned(),
            typescript,
            rust,
        });
    }
    report(&format!("{name} ({host:?})"), &compared);
}

/// The fit tests, once per [`Host`].
macro_rules! fit_tests {
    ($module:ident, $host:ident) => {
        mod $module {
            use crate::pi_images::FitItem::{Data, File};
            use crate::pi_images::Host;

            async fn check_fit(name: &str, items: &[crate::pi_images::FitItem]) {
                crate::pi_images::check_fit(Host::$host, name, items).await;
            }

            #[tokio::test]
            async fn images_already_within_the_limits() {
                check_fit(
                    "fit within",
                    &[
                        File("png-rgb.png", "image/png"),
                        File("jpeg-baseline.jpg", "image/jpeg"),
                    ],
                )
                .await;
            }

            #[tokio::test]
            async fn a_rotated_jpeg_a_bmp_and_a_webp() {
                check_fit(
                    "fit converted",
                    &[
                        File("jpeg-exif-6.jpg", "image/jpeg"),
                        File("bmp-rgb.bmp", "image/bmp"),
                        File("webp-exif-6.webp", "image/webp"),
                    ],
                )
                .await;
            }

            #[tokio::test]
            async fn a_declared_type_that_differs_from_the_bytes() {
                check_fit(
                    "fit declared",
                    &[
                        File("png-rgba.png", "image/jpeg"),
                        File("gif.gif", "image/png"),
                    ],
                )
                .await;
            }

            #[tokio::test]
            async fn the_oversized_photo() {
                check_fit("fit photo", &[File("photo-6000x4000.jpg", "image/jpeg")]).await;
            }

            #[tokio::test]
            async fn damaged_files_and_malformed_base64() {
                check_fit(
                    "fit damaged",
                    &[
                        File("png-truncated.png", "image/png"),
                        File("jpeg-truncated.jpg", "image/jpeg"),
                        File("text.txt", "image/png"),
                        Data("not base64!", "image/png"),
                        Data("", "image/gif"),
                    ],
                )
                .await;
            }
        }
    };
}

mod fit {
    fit_tests!(worker, Worker);
    fit_tests!(calling_thread, CallingThread);
}
