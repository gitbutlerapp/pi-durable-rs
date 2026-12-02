//! Port of packages/durable/test/tools-images.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Photon's processor is not ported (PLAN.md, "Images"): the processor-less tests that use one to resize use the
//!   pi-images Node entry, and `describe.each(PROCESSORS)` runs pi-images only.
//! - The fake execution API is `tools.rs`'s `FakeApi` with a model; the conversation's model is a faux provider's.
//! - Upstream's `readEnv` replaces `openBinaryReader` on a `NodeExecutionEnv`; here a `HookEnv` (tools.rs) does.
//! - Each test has its own temporary directory.
//! - The Node entry's "event loop" is the test's current-thread tokio runtime, measured by a ticking task.
//! - "keeps the caller's bytes whatever holds them": Rust's `prepare` takes the bytes by value, so the caller's copies
//!   are what is checked; there are no pooled Buffers.
//! - "encodes a 3 MiB image within a 128 MB heap" checks the encoding of a 3 MiB image; the V8 heap limit has no Rust
//!   counterpart.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use chord::context::{BACKGROUND_CONTEXT, Context};
use parking_lot::Mutex;
use pi_ai::models::create_models;
use pi_ai::providers::faux::{FauxModelDefinition, RegisterFauxProviderOptions, faux_provider};
use pi_ai::types::{ModelInputModality, TextOrImageContent};
use pi_durable::env::node::NodeExecutionEnv;
use pi_durable::env::{
    BinaryReader, ExecutionEnv, FileError, FileInfo, FileSystem, LineScan, OpenBinaryReaderOptions,
    ScanLinesOptions,
};
use pi_durable::harness::types::{ModelRef, ToolExecutionResult, ToolRegistration, ToolReturn};
use pi_durable::images::exif::exif_orientation;
use pi_durable::tools::image::image_dimensions;
use pi_durable::tools::image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, ImageProcessor, ImageSize, Resized, to_base64,
};
use pi_durable::tools::{ReadToolOptions, create_coding_tools, create_read_tool};
use pi_js::AbortReason;
use serde_json::json;

use crate::image_fixtures::{
    Format, OrientationOptions, Rgb, blocks, bmp, decoded_image, encode, encode_rgba, gif,
    init_photon, noisy_png, oriented, tiny_gif, webp_with_orientation, with_orientation,
};
use crate::image_processors::{CreateOptions, pi_images_entry};
use crate::tools::{FakeApi, HookEnv, Hooks, fake_api, node_env};

/// A temporary directory for a test's files, removed with it.
struct Directory(tempfile::TempDir);

impl Directory {
    fn new() -> Self {
        Self(
            tempfile::Builder::new()
                .prefix("pi-durable-images-")
                .tempdir()
                .unwrap(),
        )
    }

    fn path(&self) -> String {
        self.0.path().to_string_lossy().into_owned()
    }

    fn join(&self, name: &str) -> std::path::PathBuf {
        self.0.path().join(name)
    }
}

/// The processor upstream's `beforeAll` makes for the tests without one of their own: in its worker thread.
async fn processor() -> Arc<dyn ImageProcessor> {
    init_photon();
    (pi_images_entry().create)(CreateOptions::default()).await
}

/// What `read_env` records: the largest read so far.
#[derive(Default)]
struct Reads {
    largest: Mutex<f64>,
}

type OnRead = Arc<dyn Fn(f64, f64) + Send + Sync>;

/// The hooks of a `read_env`: each positional read of an opened file is recorded, then shown to `on_read`.
struct ReadHooks {
    reads: Arc<Reads>,
    on_read: Option<OnRead>,
}

#[async_trait]
impl Hooks for ReadHooks {
    async fn open_binary_reader(
        &self,
        env: &NodeExecutionEnv,
        path: &str,
        options: Option<OpenBinaryReaderOptions>,
        context: &Context,
    ) -> Result<Box<dyn BinaryReader>, FileError> {
        let reader = env.open_binary_reader(path, options, context).await?;
        Ok(Box::new(RecordingReader {
            reader,
            reads: self.reads.clone(),
            on_read: self.on_read.clone(),
        }))
    }
}

struct RecordingReader {
    reader: Box<dyn BinaryReader>,
    reads: Arc<Reads>,
    on_read: Option<OnRead>,
}

#[async_trait]
impl BinaryReader for RecordingReader {
    async fn info(&self, context: &Context) -> Result<FileInfo, FileError> {
        self.reader.info(context).await
    }
    async fn read(
        &self,
        offset: f64,
        length: f64,
        context: &Context,
    ) -> Result<Vec<u8>, FileError> {
        {
            let mut largest = self.reads.largest.lock();
            *largest = largest.max(length);
        }
        let result = self.reader.read(offset, length, context).await;
        if let Some(on_read) = &self.on_read {
            on_read(offset, length);
        }
        result
    }
    async fn scan_lines(
        &self,
        options: ScanLinesOptions,
        context: &Context,
    ) -> Result<LineScan, FileError> {
        self.reader.scan_lines(options, context).await
    }
    async fn close(&self, context: &Context) {
        self.reader.close(context).await
    }
}

/// The environment of a `read` call, with `on_read` seeing each positional read of an opened file, and the largest
/// read so far in `reads.largest`.
fn read_env(directory: &Directory, on_read: Option<OnRead>) -> (Arc<dyn ExecutionEnv>, Arc<Reads>) {
    let reads = Arc::new(Reads::default());
    let env = HookEnv::new(
        &directory.path(),
        ReadHooks {
            reads: reads.clone(),
            on_read,
        },
    );
    (env, reads)
}

/// The options of [`read`].
#[derive(Default)]
struct ReadOptions {
    images: Option<Arc<dyn ImageProcessor>>,
    input: Option<Vec<ModelInputModality>>,
    resize: Option<serde_json::Value>,
    env: Option<Arc<dyn ExecutionEnv>>,
    tool: Option<ToolRegistration>,
}

/// Run `read` on `bytes` written to `name`, for a conversation whose model takes `input`.
async fn read(
    directory: &Directory,
    name: &str,
    bytes: &[u8],
    options: ReadOptions,
) -> Result<ToolExecutionResult, AbortReason> {
    std::fs::write(directory.join(name), bytes).unwrap();
    let mut model = FauxModelDefinition::new("test");
    model.input = Some(
        options
            .input
            .unwrap_or(vec![ModelInputModality::Text, ModelInputModality::Image]),
    );
    if let Some(resize) = options.resize {
        model.input_limits =
            Some(serde_json::from_value(json!({ "images": { "resize": resize } })).unwrap());
    }
    let faux = faux_provider(RegisterFauxProviderOptions {
        models: Some(vec![model]),
        ..RegisterFauxProviderOptions::default()
    });
    let models = create_models(None);
    models.set_provider(faux.provider.clone());
    let reference = ModelRef {
        provider: faux.models[0].provider.clone(),
        model_id: "test".to_owned(),
    };
    let env = options
        .env
        .unwrap_or_else(|| Arc::new(node_env(&directory.path())) as Arc<dyn ExecutionEnv>);
    let api: Arc<FakeApi> = Arc::new(FakeApi {
        model: Some((reference, models)),
        ..Arc::into_inner(fake_api(Some(env))).unwrap()
    });
    let tool = options.tool.unwrap_or_else(|| {
        create_read_tool(ReadToolOptions {
            images: options.images,
        })
    });
    // `read` never parks.
    match (tool.execute)(json!({ "path": name }), api, BACKGROUND_CONTEXT.clone()).await? {
        ToolReturn::Result(result) => Ok(result),
        _ => panic!("read never parks"),
    }
}

fn messages(result: &ToolExecutionResult) -> Vec<String> {
    result
        .diagnostics
        .iter()
        .flatten()
        .map(|diagnostic| diagnostic.message.clone())
        .collect()
}

/// The one image of a result: its data and type.
fn only_image(result: &ToolExecutionResult) -> (String, String) {
    let output = result.output.as_ref().expect("output");
    assert_eq!(output.len(), 1);
    match &output[0] {
        TextOrImageContent::Image(image) => (image.data.clone().unwrap(), image.mime_type.clone()),
        other => panic!("not an image: {other:?}"),
    }
}

fn image_output(data: String, mime_type: &str) -> Vec<TextOrImageContent> {
    vec![TextOrImageContent::Image(pi_ai::types::ImageContent::new(
        data, mime_type,
    ))]
}

fn is_error_without_output(result: &ToolExecutionResult) -> bool {
    result.output.as_deref().is_some_and(Vec::is_empty) && result.is_error == Some(true)
}

fn decoded_size(data: &str) -> (u32, u32) {
    let image = decoded_image(data);
    (image.width, image.height)
}

mod read_of_images_without_an_image_processor {
    use super::*;

    #[tokio::test]
    async fn returns_a_supported_image_within_the_limits_as_it_is() {
        let directory = Directory::new();
        let png = encode(8, 6, Format::Png);
        let result = read(&directory, "a.png", &png, ReadOptions::default())
            .await
            .unwrap();
        assert_eq!(
            result.output,
            Some(image_output(to_base64(&png), "image/png").into())
        );
        assert_eq!(messages(&result), ["Read image file [image/png]."]);
        let tiny = read(&directory, "a.gif", &tiny_gif(), ReadOptions::default())
            .await
            .unwrap();
        assert_eq!(
            only_image(&tiny),
            (to_base64(&tiny_gif()), "image/gif".to_owned())
        );
    }

    #[tokio::test]
    async fn refuses_an_image_too_large_to_send_without_reading_it() {
        let directory = Directory::new();
        let (env, reads) = read_env(&directory, None);
        let result = read(
            &directory,
            "big.png",
            &noisy_png(1100, 1100),
            ReadOptions {
                env: Some(env),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(is_error_without_output(&result));
        let message = &messages(&result)[0];
        assert!(
            message.starts_with("big.png is an image (image/png) of ")
                && message.contains(", too large to send"),
            "{message}"
        );
        // Only the header and the chunk walk, in blocks of at most 64 KiB.
        assert!(*reads.largest.lock() <= 64.0 * 1024.0);
    }

    #[tokio::test]
    async fn refuses_an_image_wider_or_taller_than_the_limits_by_its_header() {
        let directory = Directory::new();
        let wide = read(
            &directory,
            "wide.png",
            &encode(2001, 2, Format::Png),
            ReadOptions::default(),
        )
        .await
        .unwrap();
        assert!(is_error_without_output(&wide));
        assert_eq!(
            messages(&wide),
            [
                "wide.png is an image (image/png) of 2001x2, larger than 2000x2000, and no image processor is configured to shrink it"
            ]
        );
        let tall = read(
            &directory,
            "tall.gif",
            &gif(1, 3000),
            ReadOptions::default(),
        )
        .await
        .unwrap();
        assert!(
            messages(&tall)[0]
                .starts_with("tall.gif is an image (image/gif) of 1x3000, larger than 2000x2000")
        );
    }

    #[tokio::test]
    async fn refuses_a_format_that_needs_converting() {
        let directory = Directory::new();
        let result = read(&directory, "a.bmp", &bmp(4, 4), ReadOptions::default())
            .await
            .unwrap();
        assert!(is_error_without_output(&result));
        assert_eq!(
            messages(&result),
            [
                "a.bmp is an image (image/bmp) that needs converting, and no image processor is configured"
            ]
        );
    }

    #[tokio::test]
    async fn names_a_text_only_model_in_details_for_uis_not_in_what_the_model_gets() {
        let directory = Directory::new();
        let result = read(
            &directory,
            "a.png",
            &encode(4, 4, Format::Png),
            ReadOptions {
                input: Some(vec![ModelInputModality::Text]),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        // The result is replayed after a switch to a vision model, so it keeps the image and no note that the model
        // cannot see it; pi-ai replaces the image per request instead (#12131).
        assert_eq!(only_image(&result).1, "image/png");
        assert_eq!(messages(&result), ["Read image file [image/png]."]);
        assert_eq!(
            result.details,
            Some(json!({ "imageUnsupportedByModel": "test" }))
        );
        let vision = read(
            &directory,
            "a.png",
            &encode(4, 4, Format::Png),
            ReadOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(vision.details, None);
    }

    #[tokio::test]
    async fn applies_the_model_s_image_limits_instead_of_the_defaults() {
        let directory = Directory::new();
        let png = encode(8, 6, Format::Png);
        let refused = read(
            &directory,
            "a.png",
            &png,
            ReadOptions {
                resize: Some(json!({ "maxWidth": 4 })),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(messages(&refused)[0].contains("of 8x6, larger than 4x2000,"));
        let resized = read(
            &directory,
            "a.png",
            &png,
            ReadOptions {
                resize: Some(json!({ "maxWidth": 4 })),
                images: Some(processor().await),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(decoded_size(&only_image(&resized).0), (4, 3));
    }

    #[tokio::test]
    async fn lists_bmp_in_the_description_only_with_a_processor() {
        assert!(
            create_read_tool(ReadToolOptions::default())
                .description
                .contains("(jpg, png, gif, webp)")
        );
        assert!(
            create_read_tool(ReadToolOptions {
                images: Some(processor().await)
            })
            .description
            .contains("(jpg, png, gif, webp, bmp)")
        );
    }
}

mod read_of_an_image_that_changes_while_it_is_read {
    use super::*;

    #[tokio::test]
    async fn reads_it_again_rather_than_return_a_cut_off_image_even_when_it_grew() {
        let directory = Directory::new();
        let png = encode(8, 6, Format::Png);
        let length = png.len() as f64;
        let whole_reads = Arc::new(Mutex::new(Vec::<f64>::new()));
        let path = directory.join("growing.png");
        let on_read: OnRead = {
            let whole_reads = whole_reads.clone();
            Arc::new(move |offset, read_length| {
                // A writer appends during the first read of the whole file; the second read sees it all.
                if offset != 0.0 || read_length < length {
                    return;
                }
                let mut reads = whole_reads.lock();
                reads.push(read_length);
                if reads.len() == 1 {
                    use std::io::Write;
                    let mut file = std::fs::OpenOptions::new()
                        .append(true)
                        .open(&path)
                        .unwrap();
                    file.write_all(&[0; 16]).unwrap();
                }
            })
        };
        let (env, _) = read_env(&directory, Some(on_read));
        let result = read(
            &directory,
            "growing.png",
            &png,
            ReadOptions {
                env: Some(env),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(*whole_reads.lock(), [length, length + 16.0]);
        let mut after = png.clone();
        after.extend([0; 16]);
        assert_eq!(only_image(&result).0, to_base64(&after));
    }

    #[tokio::test]
    async fn fails_when_it_changes_during_the_second_read_too() {
        let directory = Directory::new();
        let png = encode(8, 6, Format::Png);
        let length = png.len() as f64;
        let path = directory.join("busy.png");
        let on_read: OnRead = Arc::new(move |offset, read_length| {
            if offset == 0.0 && read_length >= length {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .append(true)
                    .open(&path)
                    .unwrap();
                file.write_all(&[0]).unwrap();
            }
        });
        let (env, _) = read_env(&directory, Some(on_read));
        let error = read(
            &directory,
            "busy.png",
            &png,
            ReadOptions {
                env: Some(env),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap_err();
        assert!(
            crate_error_message(&error).contains("busy.png changed while it was read"),
            "{error:?}"
        );
    }
}

fn crate_error_message(error: &AbortReason) -> String {
    pi_durable::errors::error_message(error)
}

mod read_of_images_with_the_pi_images_image_processor {
    use super::*;

    async fn images() -> Arc<dyn ImageProcessor> {
        (pi_images_entry().create)(CreateOptions::default()).await
    }

    #[tokio::test]
    async fn passes_an_image_that_needs_no_change_through_untouched() {
        let directory = Directory::new();
        let images = images().await;
        let png = encode(8, 6, Format::Png);
        let result = read(
            &directory,
            "a.png",
            &png,
            ReadOptions {
                images: Some(images.clone()),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            result.output,
            Some(image_output(to_base64(&png), "image/png").into())
        );
        let tiny = read(
            &directory,
            "a.gif",
            &tiny_gif(),
            ReadOptions {
                images: Some(images),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(only_image(&tiny).1, "image/gif");
    }

    #[tokio::test]
    async fn scales_an_image_down_to_the_maximum_size_and_says_how_to_map_coordinates_back() {
        let directory = Directory::new();
        let result = read(
            &directory,
            "wide.png",
            &encode(4000, 1000, Format::Png),
            ReadOptions {
                images: Some(images().await),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        let (data, mime_type) = only_image(&result);
        assert_eq!(decoded_size(&data), (2000, 500));
        assert_eq!(
            messages(&result),
            [format!(
                "Read image file [{mime_type}]. Resized from 4000x1000 to 2000x500. Multiply coordinates by 2.00 to map them to the original."
            )]
        );
    }

    #[tokio::test]
    async fn re_encodes_a_png_too_large_for_the_byte_limit_as_jpeg_at_its_size_and_shrinks_it_when_that_is_not_enough()
     {
        let directory = Directory::new();
        let images = images().await;
        let result = read(
            &directory,
            "big.png",
            &noisy_png(1100, 1100),
            ReadOptions {
                images: Some(images.clone()),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        let (data, mime_type) = only_image(&result);
        assert_eq!(mime_type, "image/jpeg");
        assert_eq!(
            messages(&result),
            ["Read image file [image/jpeg]. Converted from image/png to image/jpeg."]
        );
        assert!(data.len() as f64 <= DEFAULT_IMAGE_LIMITS.max_bytes);
        assert_eq!(decoded_size(&data), (1100, 1100));
        let tight = ImageLimits {
            max_bytes: 200_000.0,
            ..DEFAULT_IMAGE_LIMITS
        };
        let shrunk = images
            .prepare(noisy_png(2000, 2000), "image/png", tight)
            .await
            .unwrap()
            .unwrap();
        assert!(shrunk.data.len() as f64 <= tight.max_bytes);
        let resized = shrunk.resized.unwrap();
        assert_eq!(
            resized.from,
            ImageSize {
                width: 2000,
                height: 2000
            }
        );
        assert!(resized.to.width < 2000);
    }

    #[tokio::test]
    async fn keeps_at_least_one_pixel_on_each_side_of_an_extreme_aspect_ratio() {
        let result = images()
            .await
            .prepare(
                encode(6000, 2, Format::Png),
                "image/png",
                DEFAULT_IMAGE_LIMITS,
            )
            .await
            .unwrap();
        assert_eq!(
            result.unwrap().resized,
            Some(Resized {
                from: ImageSize {
                    width: 6000,
                    height: 2
                },
                to: ImageSize {
                    width: 2000,
                    height: 1
                }
            })
        );
    }

    #[tokio::test]
    async fn gives_up_when_not_even_one_pixel_fits_the_byte_limit() {
        let limits = ImageLimits {
            max_bytes: 8.0,
            ..DEFAULT_IMAGE_LIMITS
        };
        let result = images()
            .await
            .prepare(encode(4, 4, Format::Png), "image/png", limits)
            .await
            .unwrap();
        assert_eq!(result, None);
    }

    #[tokio::test]
    async fn keeps_a_jpeg_that_must_be_re_encoded_a_jpeg() {
        let result = images()
            .await
            .prepare(
                oriented(&encode(40, 30, Format::Jpeg), 3),
                "image/jpeg",
                DEFAULT_IMAGE_LIMITS,
            )
            .await
            .unwrap();
        assert_eq!(result.unwrap().mime_type, "image/jpeg");
    }

    #[tokio::test]
    async fn returns_bytes_unchanged_only_under_the_type_they_are_a_bmp_declared_webp_becomes_png()
    {
        let images = images().await;
        // Both processors returned such bytes unchanged under the declared type before; providers reject them.
        let prepared = images
            .prepare(bmp(4, 4), "image/webp", DEFAULT_IMAGE_LIMITS)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(prepared.mime_type, "image/png");
        assert_eq!(prepared.converted_from.as_deref(), Some("image/webp"));
        // A JPEG declared PNG is re-encoded: as PNG, the declared type, first in the loop, and truly PNG now.
        let declared_png = images
            .prepare(
                encode(8, 6, Format::Jpeg),
                "image/png",
                DEFAULT_IMAGE_LIMITS,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(declared_png.mime_type, "image/png");
        assert_eq!(
            STANDARD.decode(&declared_png.data).unwrap()[..4],
            [0x89, 0x50, 0x4e, 0x47]
        );
    }

    #[tokio::test]
    async fn converts_a_format_providers_do_not_take_inline_to_png() {
        let directory = Directory::new();
        let result = read(
            &directory,
            "a.bmp",
            &bmp(4, 4),
            ReadOptions {
                images: Some(images().await),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(only_image(&result).1, "image/png");
        assert_eq!(
            messages(&result),
            ["Read image file [image/png]. Converted from image/bmp to image/png."]
        );
    }

    #[tokio::test]
    async fn reports_bytes_it_cannot_decode_as_an_error() {
        let directory = Directory::new();
        let broken = encode(4, 4, Format::Png)[..40].to_vec();
        let result = read(
            &directory,
            "broken.png",
            &broken,
            ReadOptions {
                images: Some(images().await),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert!(is_error_without_output(&result));
        assert_eq!(
            messages(&result),
            ["broken.png is an image (image/png) that cannot be prepared for the model"]
        );
    }

    #[tokio::test]
    async fn is_what_createcodingtools_images_gives_read() {
        let directory = Directory::new();
        let tool = create_coding_tools(ReadToolOptions {
            images: Some(images().await),
        })
        .tools
        .unwrap()
        .into_iter()
        .find(|candidate| candidate.name == "read")
        .unwrap();
        let result = read(
            &directory,
            "b.bmp",
            &bmp(4, 4),
            ReadOptions {
                tool: Some(tool),
                ..ReadOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(only_image(&result).1, "image/png");
    }
}

mod exif_orientation {
    use super::*;

    const R: Rgb = [255, 0, 0];
    const G: Rgb = [0, 255, 0];
    const B: Rgb = [0, 0, 255];
    const W: Rgb = [255, 255, 255];
    const K: Rgb = [0, 0, 0];
    const Y: Rgb = [255, 255, 0];

    type Grid = Vec<Vec<Rgb>>;

    fn stored() -> Grid {
        vec![vec![R, G, B], vec![W, K, Y]]
    }

    fn mirror(grid: &Grid) -> Grid {
        grid.iter()
            .map(|row| row.iter().rev().copied().collect())
            .collect()
    }

    // A quarter turn clockwise: the left column, read bottom to top, becomes the top row.
    fn turn(grid: &Grid) -> Grid {
        (0..grid[0].len())
            .map(|x| grid.iter().rev().map(|row| row[x]).collect())
            .collect()
    }

    // What each orientation shows, from its EXIF definition: mirror, then turn clockwise.
    fn upright(orientation: u16) -> Grid {
        let stored = stored();
        match orientation {
            1 => stored,
            2 => mirror(&stored),
            3 => turn(&turn(&stored)),
            4 => turn(&turn(&mirror(&stored))),
            5 => turn(&turn(&turn(&mirror(&stored)))),
            6 => turn(&stored),
            7 => turn(&mirror(&stored)),
            8 => turn(&turn(&turn(&stored))),
            _ => unreachable!(),
        }
    }

    mod with_the_pi_images_image_processor {
        use super::*;

        async fn turns_upright(orientation: u16) {
            let images = (pi_images_entry().create)(CreateOptions::default()).await;
            let pixels = blocks(&stored(), 16);
            let jpeg = oriented(
                &encode_rgba(&pixels.rgba, pixels.width, pixels.height, Format::Jpeg),
                orientation,
            );
            let prepared = images
                .prepare(jpeg, "image/jpeg", DEFAULT_IMAGE_LIMITS)
                .await
                .unwrap()
                .unwrap();
            let image = decoded_image(&prepared.data);
            let expected = upright(orientation);
            assert_eq!(
                (image.width, image.height),
                (expected[0].len() as u32 * 16, expected.len() as u32 * 16)
            );
            // The colour at the centre of each block, rounded to full channels against JPEG noise.
            let seen: Grid = expected
                .iter()
                .enumerate()
                .map(|(by, row)| {
                    (0..row.len())
                        .map(|bx| {
                            let at = (((by * 16 + 8) * image.width as usize) + bx * 16 + 8) * 4;
                            let channel = |value: u8| if value > 127 { 255 } else { 0 };
                            [
                                channel(image.rgba[at]),
                                channel(image.rgba[at + 1]),
                                channel(image.rgba[at + 2]),
                            ]
                        })
                        .collect()
                })
                .collect();
            assert_eq!(seen, expected);
        }

        #[tokio::test]
        async fn turns_orientation_1_upright() {
            turns_upright(1).await;
        }

        #[tokio::test]
        async fn turns_orientation_2_upright() {
            turns_upright(2).await;
        }

        #[tokio::test]
        async fn turns_orientation_3_upright() {
            turns_upright(3).await;
        }

        #[tokio::test]
        async fn turns_orientation_4_upright() {
            turns_upright(4).await;
        }

        #[tokio::test]
        async fn turns_orientation_5_upright() {
            turns_upright(5).await;
        }

        #[tokio::test]
        async fn turns_orientation_6_upright() {
            turns_upright(6).await;
        }

        #[tokio::test]
        async fn turns_orientation_7_upright() {
            turns_upright(7).await;
        }

        #[tokio::test]
        async fn turns_orientation_8_upright() {
            turns_upright(8).await;
        }
    }

    #[test]
    fn reads_big_and_little_endian_jpeg_exif_after_an_app0_segment_and_1_when_absent_or_out_of_range()
     {
        let jpeg = encode(2, 2, Format::Jpeg);
        assert_eq!(exif_orientation(&oriented(&jpeg, 6)), 6);
        assert_eq!(
            exif_orientation(&with_orientation(
                &jpeg,
                8,
                OrientationOptions {
                    little: true,
                    ..OrientationOptions::default()
                }
            )),
            8
        );
        assert_eq!(
            exif_orientation(&with_orientation(
                &jpeg,
                5,
                OrientationOptions {
                    app0: true,
                    ..OrientationOptions::default()
                }
            )),
            5
        );
        assert_eq!(exif_orientation(&oriented(&jpeg, 9)), 1);
        assert_eq!(exif_orientation(&jpeg), 1);
        assert_eq!(exif_orientation(&encode(2, 2, Format::Png)), 1);
    }

    #[test]
    fn reads_webp_exif_chunks_with_and_without_the_exif_prefix() {
        assert_eq!(exif_orientation(&webp_with_orientation(6, false)), 6);
        assert_eq!(exif_orientation(&webp_with_orientation(3, true)), 3);
    }
}

mod imagedimensions {
    use super::*;

    fn size(width: u32, height: u32) -> Option<ImageSize> {
        Some(ImageSize { width, height })
    }

    #[test]
    fn reads_the_size_each_format_declares_in_its_header() {
        assert_eq!(
            image_dimensions(&encode(7, 5, Format::Png), "image/png"),
            size(7, 5)
        );
        assert_eq!(
            image_dimensions(&encode(7, 5, Format::Jpeg), "image/jpeg"),
            size(7, 5)
        );
        assert_eq!(
            image_dimensions(
                &with_orientation(
                    &encode(7, 5, Format::Jpeg),
                    6,
                    OrientationOptions {
                        app0: true,
                        ..OrientationOptions::default()
                    }
                ),
                "image/jpeg"
            ),
            size(7, 5)
        );
        assert_eq!(
            image_dimensions(&gif(300, 200), "image/gif"),
            size(300, 200)
        );
        let webp = |r#type: &str, data: &[u8]| -> Vec<u8> {
            let mut bytes = b"RIFF".to_vec();
            bytes.extend([0, 0, 0, 0]);
            bytes.extend_from_slice(b"WEBP");
            bytes.extend_from_slice(r#type.as_bytes());
            bytes.extend([0, 0, 0, 0]);
            bytes.extend_from_slice(data);
            bytes.extend([0; 16]);
            bytes
        };
        // VP8: frame tag, start code, then 14-bit width and height.
        assert_eq!(
            image_dimensions(
                &webp("VP8 ", &[0, 0, 0, 0x9d, 0x01, 0x2a, 0x2c, 0x01, 0xc8, 0x00]),
                "image/webp"
            ),
            size(300, 200)
        );
        // VP8L: signature, then width - 1 and height - 1 in 14 bits each.
        let bits: u32 = 299 | (199 << 14);
        assert_eq!(
            image_dimensions(
                &webp(
                    "VP8L",
                    &[
                        0x2f,
                        (bits & 0xff) as u8,
                        ((bits >> 8) & 0xff) as u8,
                        ((bits >> 16) & 0xff) as u8,
                        (bits >> 24) as u8
                    ]
                ),
                "image/webp"
            ),
            size(300, 200)
        );
        // VP8X: flags, then width - 1 and height - 1 in 24 bits each.
        assert_eq!(
            image_dimensions(
                &webp("VP8X", &[0, 0, 0, 0, 0x2b, 0x01, 0, 0xc7, 0, 0]),
                "image/webp"
            ),
            size(300, 200)
        );
        assert_eq!(image_dimensions(&[0xff, 0xd8, 0xff], "image/jpeg"), None);
    }
}

mod tobase64 {
    use super::*;

    #[test]
    fn matches_buffer_for_every_remainder_length() {
        for length in [0, 1, 2, 3, 4, 5, 8191, 8192, 8193, 10_000, 16_385] {
            let bytes: Vec<u8> = (0..length)
                .map(|index| ((index * 37) % 256) as u8)
                .collect();
            assert_eq!(to_base64(&bytes), STANDARD.encode(&bytes));
        }
    }

    // #10923: building the output a character at a time took 138 MB of heap for a 3 MiB image.
    #[test]
    fn encodes_a_3_mib_image_within_a_128_mb_heap() {
        let bytes: Vec<u8> = (0..3_147_295usize)
            .map(|index| ((index * 37) % 256) as u8)
            .collect();
        assert_eq!(to_base64(&bytes), STANDARD.encode(&bytes));
    }
}

mod the_pi_images_node_entry {
    use super::*;

    async fn create(options: CreateOptions) -> Arc<dyn ImageProcessor> {
        (pi_images_entry().create)(options).await
    }

    fn calling_thread() -> CreateOptions {
        CreateOptions {
            worker: Some(false),
            idle_ms: None,
        }
    }

    /// The longest gap between ticks of a 5 ms timer while `images` prepares `photo`: the time the runtime was
    /// blocked.
    async fn prepare_on(images: Arc<dyn ImageProcessor>, photo: &[u8]) -> Duration {
        let longest = Arc::new(Mutex::new(Duration::ZERO));
        let last = Arc::new(Mutex::new(Instant::now()));
        let ticks = tokio::spawn({
            let (longest, last) = (longest.clone(), last.clone());
            async move {
                let mut interval = tokio::time::interval(Duration::from_millis(5));
                loop {
                    interval.tick().await;
                    let now = Instant::now();
                    let mut last = last.lock();
                    let mut longest = longest.lock();
                    *longest = (*longest).max(now - *last);
                    *last = now;
                }
            }
        });
        // Let the ticker start.
        tokio::time::sleep(Duration::from_millis(20)).await;
        *longest.lock() = Duration::ZERO;
        *last.lock() = Instant::now();
        let prepared = images
            .prepare(photo.to_vec(), "image/png", DEFAULT_IMAGE_LIMITS)
            .await
            .unwrap();
        assert!(prepared.is_some());
        // Counted until the result arrived, including the gap the last tick did not see.
        let gap = Instant::now() - *last.lock();
        ticks.abort();
        let longest = *longest.lock();
        longest.max(gap)
    }

    #[tokio::test]
    async fn prepares_in_a_worker_thread_leaving_the_event_loop_free() {
        let photo = noisy_png(3000, 2000);
        let in_thread = create(CreateOptions::default()).await;
        let inline = prepare_on(create(calling_thread()).await, &photo).await;
        let threaded = prepare_on(in_thread, &photo).await;
        // pi-images takes about 0.2 s for it: the thread's gap is a fraction of that.
        assert!(inline > Duration::from_millis(100), "{inline:?}");
        assert!(threaded < inline / 2, "{threaded:?} against {inline:?}");
    }

    #[tokio::test]
    async fn keeps_the_caller_s_bytes_whatever_holds_them_a_buffer_a_pooled_buffer_a_uint8array() {
        let in_thread = create(CreateOptions::default()).await;
        let png = encode(8, 6, Format::Png);
        let inputs = [png.clone(), png[..].to_vec(), png.clone()];
        for input in inputs {
            let prepared = in_thread
                .prepare(input.clone(), "image/png", DEFAULT_IMAGE_LIMITS)
                .await
                .unwrap();
            assert_eq!(prepared.unwrap().mime_type, "image/png");
            assert_eq!(input, png);
        }
    }

    #[tokio::test]
    async fn gives_the_same_result_as_the_calling_thread_and_keeps_the_caller_s_bytes() {
        let in_thread = create(CreateOptions::default()).await;
        let png = noisy_png(1100, 1100);
        let copy = png.clone();
        let threaded = in_thread
            .prepare(png.clone(), "image/png", DEFAULT_IMAGE_LIMITS)
            .await
            .unwrap();
        let inline = create(calling_thread())
            .await
            .prepare(png.clone(), "image/png", DEFAULT_IMAGE_LIMITS)
            .await
            .unwrap();
        assert_eq!(threaded, inline);
        assert_eq!(png, copy);
    }

    #[tokio::test]
    async fn prepares_concurrent_images_and_starts_a_new_worker_after_the_idle_one_exited() {
        let images = create(CreateOptions {
            worker: None,
            idle_ms: Some(10.0),
        })
        .await;
        let (first, second, third) = tokio::join!(
            images.prepare(bmp(4, 4), "image/bmp", DEFAULT_IMAGE_LIMITS),
            images.prepare(
                encode(4000, 1000, Format::Png),
                "image/png",
                DEFAULT_IMAGE_LIMITS
            ),
            images.prepare(vec![1, 2, 3], "image/png", DEFAULT_IMAGE_LIMITS),
        );
        assert_eq!(first.unwrap().unwrap().mime_type, "image/png");
        assert_eq!(
            second.unwrap().unwrap().resized.map(|resized| resized.to),
            Some(ImageSize {
                width: 2000,
                height: 500
            })
        );
        assert_eq!(third.unwrap(), None);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let after = images
            .prepare(bmp(2, 2), "image/bmp", DEFAULT_IMAGE_LIMITS)
            .await
            .unwrap();
        assert_eq!(after.unwrap().mime_type, "image/png");
    }
}
