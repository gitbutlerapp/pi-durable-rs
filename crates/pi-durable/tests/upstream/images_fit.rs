//! Port of packages/durable/test/images-fit.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `describe.each(PROCESSORS)` runs pi-images only (image_processors.rs); each test creates the processor upstream's
//!   `beforeAll` sets.
//! - `toBe(text)` on the text block compares it by value: Rust content is a value, not an object with an identity.
//! - The empty `{} as HookApi` of the nested-call test is a `HookApi` whose every method panics.

use std::sync::Arc;

use async_trait::async_trait;
use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::Mutex;
use pi_ai::models::Models;
use pi_ai::providers::faux::{
    FauxAssistantMessageOptions, FauxContentBlock, FauxModelDefinition, FauxToolCallOptions,
    RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
};
use pi_ai::types::{
    ImageContent, Message, ModelInputModality, StopReason, TextContent, TextOrImageContent,
};
use pi_durable::documents::AnyDocToken;
use pi_durable::entries::TOOL_RESULT_ENTRY;
use pi_durable::harness::define::define_tool;
use pi_durable::harness::tool::TOOL_TASK;
use pi_durable::harness::types::{
    HookApi, SubmissionDraft, ToolDiagnostic, ToolDiagnosticSeverity, ToolExecutionResult,
    ToolHookCall, ToolHooks, ToolRegistration, ToolReturn,
};
use pi_durable::images::fit::{
    FittedImage, FittedImages, create_fit_images_extension, fit_image, fit_images,
};
use pi_durable::signals::{SignalState, SignalToken};
use pi_durable::storage::memory::MemoryStorage;
use pi_durable::tools::image_processor::{
    DEFAULT_IMAGE_LIMITS, ImageLimits, ImageProcessor, PreparedImage, to_base64,
};
use pi_durable::types::{
    ConversationId, Cursor, DocArgs, DocumentReader, EntryId, EntryQuery, EntryRecord, JsonObject,
    Page, TaskId,
};
use pi_js::AbortReason;
use pi_schema::builders::{Property, obj};
use serde_json::json;

use crate::chat_support::{OpenChatOptions, all_entries, chat_setup, open_chat};
use crate::harness_support::add_tool;
use crate::image_fixtures::{Format, bmp, decoded_image, encode, init_photon, noisy_png, oriented};
use crate::image_processors::{CreateOptions, pi_images_entry};
use crate::session_support::context;

/// The processor of the suite running, as its `beforeAll` sets it.
async fn images() -> Arc<dyn ImageProcessor> {
    // The fixtures are encoded with the `image` crate, which needs no loading.
    init_photon();
    (pi_images_entry().create)(CreateOptions::default()).await
}

/// `images`, with the type of every `prepare` call recorded.
struct Recorded {
    images: Arc<dyn ImageProcessor>,
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl ImageProcessor for Recorded {
    async fn prepare(
        &self,
        bytes: Vec<u8>,
        mime_type: &str,
        limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, AbortReason> {
        self.calls.lock().push(mime_type.to_owned());
        self.images.prepare(bytes, mime_type, limits).await
    }
}

/// A processor that always fails, as a worker that exited does.
struct Failing;

#[async_trait]
impl ImageProcessor for Failing {
    async fn prepare(
        &self,
        _bytes: Vec<u8>,
        _mime_type: &str,
        _limits: ImageLimits,
    ) -> Result<Option<PreparedImage>, AbortReason> {
        Err(AbortReason::error(std::io::Error::other("worker exited")))
    }
}

fn image(bytes: &[u8], mime_type: &str) -> ImageContent {
    ImageContent::new(to_base64(bytes), mime_type)
}

fn text(text: &str) -> TextOrImageContent {
    TextOrImageContent::Text(TextContent::new(text))
}

/// The single image `fit_images` made of `item`, with its notes.
async fn fit_one(
    item: ImageContent,
    limits: ImageLimits,
    images: &dyn ImageProcessor,
) -> (Option<ImageContent>, Vec<String>) {
    let FittedImages::Fitted { content, notes } =
        fit_images(&[TextOrImageContent::Image(item)], limits, images).await
    else {
        panic!("the image was not changed");
    };
    let image = content.into_iter().next().map(|item| match item {
        TextOrImageContent::Image(image) => image,
        other => panic!("not an image: {other:?}"),
    });
    (image, notes)
}

fn image_of(item: &TextOrImageContent) -> &ImageContent {
    match item {
        TextOrImageContent::Image(image) => image,
        other => panic!("not an image: {other:?}"),
    }
}

mod with_the_pi_images_processor {
    use super::*;

    mod fitimage {
        use super::*;

        #[tokio::test]
        async fn prepares_an_image_from_its_bytes_as_base64_for_the_model() {
            let images = images().await;
            let png = encode(8, 6, Format::Png);
            assert_eq!(
                fit_image(png.clone(), "image/png", DEFAULT_IMAGE_LIMITS, &*images).await,
                FittedImage::Fitted {
                    image: image(&png, "image/png"),
                    notes: Vec::new()
                }
            );
        }

        #[tokio::test]
        async fn leaves_out_an_image_the_processor_fails_on_with_the_failure_in_its_note() {
            assert_eq!(
                fit_image(
                    encode(8, 6, Format::Png),
                    "image/png",
                    DEFAULT_IMAGE_LIMITS,
                    &Failing
                )
                .await,
                FittedImage::Omitted {
                    note: "An image (image/png) cannot be prepared for the model and was left out: worker exited."
                        .to_owned()
                }
            );
        }
    }

    mod fitimages {
        use super::*;

        #[tokio::test]
        async fn is_unchanged_when_every_image_comes_back_as_it_was_and_asks_the_processor_only_about_images()
         {
            let processor = Recorded {
                images: images().await,
                calls: Mutex::new(Vec::new()),
            };
            let content = [
                text("a"),
                TextOrImageContent::Image(image(&encode(8, 6, Format::Png), "image/png")),
            ];
            assert_eq!(
                fit_images(&content, DEFAULT_IMAGE_LIMITS, &processor).await,
                FittedImages::Unchanged
            );
            assert_eq!(*processor.calls.lock(), ["image/png"]);
            assert_eq!(
                fit_images(&[text("only text")], DEFAULT_IMAGE_LIMITS, &processor).await,
                FittedImages::Unchanged
            );
            assert_eq!(*processor.calls.lock(), ["image/png"]);
        }

        #[tokio::test]
        async fn scales_an_image_beyond_the_limits_down_keeps_the_text_in_place_and_says_how_to_map_coordinates_back()
         {
            let images = images().await;
            let before = text("before");
            let fitted = fit_images(
                &[
                    before.clone(),
                    TextOrImageContent::Image(image(&encode(400, 100, Format::Png), "image/png")),
                    text("after"),
                ],
                ImageLimits {
                    max_width: 200.0,
                    ..DEFAULT_IMAGE_LIMITS
                },
                &*images,
            )
            .await;
            let FittedImages::Fitted { content, notes } = fitted else {
                panic!("expected fitted");
            };
            let types: Vec<&str> = content
                .iter()
                .map(|item| match item {
                    TextOrImageContent::Text(_) => "text",
                    TextOrImageContent::Image(_) => "image",
                    TextOrImageContent::Unknown(_) => "unknown",
                })
                .collect();
            assert_eq!(types, ["text", "image", "text"]);
            assert_eq!(content[0], before);
            let decoded = decoded_image(image_of(&content[1]).data.as_deref().unwrap());
            assert_eq!((decoded.width, decoded.height), (200, 50));
            assert_eq!(
                notes,
                [
                    "Resized from 400x100 to 200x50. Multiply coordinates by 2.00 to map them to the original."
                ]
            );
        }

        #[tokio::test]
        async fn re_encodes_an_image_within_the_dimensions_but_over_the_byte_limit() {
            let images = images().await;
            let limits = ImageLimits {
                max_bytes: 8_000.0,
                ..DEFAULT_IMAGE_LIMITS
            };
            let (fitted, notes) =
                fit_one(image(&noisy_png(64, 64), "image/png"), limits, &*images).await;
            assert!(fitted.unwrap().data.as_deref().unwrap().len() as f64 <= limits.max_bytes);
            assert!(!notes.is_empty());
        }

        #[tokio::test]
        async fn turns_an_image_upright_that_fits_but_carries_an_exif_orientation() {
            let images = images().await;
            let (fitted, _) = fit_one(
                image(&oriented(&encode(40, 30, Format::Jpeg), 6), "image/jpeg"),
                DEFAULT_IMAGE_LIMITS,
                &*images,
            )
            .await;
            let decoded = decoded_image(fitted.unwrap().data.as_deref().unwrap());
            assert_eq!((decoded.width, decoded.height), (30, 40));
        }

        #[tokio::test]
        async fn converts_a_format_providers_do_not_take_inline_to_png() {
            let images = images().await;
            let (fitted, notes) = fit_one(
                image(&bmp(4, 4), "image/bmp"),
                DEFAULT_IMAGE_LIMITS,
                &*images,
            )
            .await;
            assert_eq!(fitted.unwrap().mime_type, "image/png");
            assert_eq!(notes, ["Converted from image/bmp to image/png."]);
        }

        #[tokio::test]
        async fn corrects_a_declared_type_the_bytes_contradict_without_a_note() {
            let images = images().await;
            let jpeg = encode(8, 6, Format::Jpeg);
            assert_eq!(
                fit_one(image(&jpeg, "image/png"), DEFAULT_IMAGE_LIMITS, &*images).await,
                (Some(image(&jpeg, "image/jpeg")), Vec::new())
            );
        }

        #[tokio::test]
        async fn leaves_out_what_cannot_be_prepared_with_a_note_damaged_images_other_bytes_malformed_base64()
         {
            let images = images().await;
            let note = "An image (image/png) cannot be prepared for the model and was left out.";
            let damaged = encode(4, 4, Format::Png)[..40].to_vec();
            assert_eq!(
                fit_images(
                    &[
                        text("a"),
                        TextOrImageContent::Image(image(&damaged, "image/png"))
                    ],
                    DEFAULT_IMAGE_LIMITS,
                    &*images
                )
                .await,
                FittedImages::Fitted {
                    content: vec![text("a")],
                    notes: vec![note.to_owned()]
                }
            );
            let other = b"not an image at all, though it says so";
            assert_eq!(
                fit_one(image(other, "image/png"), DEFAULT_IMAGE_LIMITS, &*images).await,
                (None, vec![note.to_owned()])
            );
            let malformed = fit_one(
                ImageContent::new("%%%", "image/png"),
                DEFAULT_IMAGE_LIMITS,
                &*images,
            )
            .await;
            assert_eq!(malformed.0, None);
            assert!(malformed.1[0].starts_with(
                "An image (image/png) cannot be prepared for the model and was left out: "
            ));
        }
    }

    mod the_fit_images_extension {
        use super::*;

        fn picture(small: ImageContent) -> ToolRegistration {
            define_tool(ToolRegistration {
                name: "picture".to_owned(),
                description: "A picture".to_owned(),
                parameters: obj(Vec::<(String, Property)>::new()).into_value(),
                constrained_sampling: None,
                replay: None,
                execution_mode: None,
                prepare_arguments: None,
                structured_output_schema: None,
                callers: None,
                deferred: false,
                output_limits: None,
                execute: Arc::new(move |_args, api, _context| {
                    let small = small.clone();
                    async move {
                        if api.call_id() == "small" {
                            return Ok(ToolReturn::Result(ToolExecutionResult {
                                output: Some(vec![TextOrImageContent::Image(small)].into()),
                                ..ToolExecutionResult::default()
                            }));
                        }
                        Ok(ToolReturn::Result(ToolExecutionResult {
                            output: Some(
                                vec![
                                    text("here"),
                                    TextOrImageContent::Image(image(
                                        &encode(400, 100, Format::Png),
                                        "image/png",
                                    )),
                                ]
                                .into(),
                            ),
                            diagnostics: Some(vec![ToolDiagnostic {
                                severity: ToolDiagnosticSeverity::Info,
                                code: None,
                                message: "the tool's own".to_owned(),
                                key_order: Default::default(),
                            }]),
                            ..ToolExecutionResult::default()
                        }))
                    }
                    .boxed()
                }),
                cancel: None,
            })
        }

        #[tokio::test]
        async fn fits_a_tool_result_s_images_to_the_conversation_model_s_limits_before_it_is_committed()
         {
            let images = images().await;
            let mut model = FauxModelDefinition::new("faux-1");
            model.input = Some(vec![ModelInputModality::Text, ModelInputModality::Image]);
            model.input_limits = Some(
                serde_json::from_value(json!({ "images": { "resize": { "maxWidth": 100 } } }))
                    .unwrap(),
            );
            let setup = chat_setup(RegisterFauxProviderOptions {
                models: Some(vec![model]),
                ..RegisterFauxProviderOptions::default()
            });
            setup
                .registry
                .install(Arc::new(create_fit_images_extension(images)))
                .unwrap();
            let small = image(&encode(8, 6, Format::Png), "image/png");
            add_tool(&setup.registry, picture(small.clone()), None);
            let call = |id: &str| {
                faux_tool_call(
                    "picture",
                    Default::default(),
                    FauxToolCallOptions {
                        id: Some(id.to_owned()),
                    },
                )
            };
            setup.faux.set_responses(vec![
                faux_assistant_message(
                    vec![FauxContentBlock::from(call("wide")), call("small").into()],
                    FauxAssistantMessageOptions {
                        stop_reason: Some(StopReason::ToolUse),
                        ..Default::default()
                    },
                )
                .into(),
                faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default())
                    .into(),
            ]);
            let opened = open_chat(
                Arc::new(MemoryStorage::new()),
                &setup,
                OpenChatOptions::default(),
            )
            .await
            .unwrap();
            opened.harness.resume().unwrap();
            let input: SubmissionDraft =
                serde_json::from_value(json!({ "type": "input", "content": "show" })).unwrap();
            opened
                .root
                .submit(input, &context())
                .await
                .unwrap()
                .wait(&context())
                .await
                .unwrap();
            let stored: Vec<(String, Vec<TextOrImageContent>)> =
                all_entries(opened.root.as_ref(), None)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|each| TOOL_RESULT_ENTRY.is(Some(each)))
                    .map(|each| match each.model.unwrap().remove(0) {
                        Message::ToolResult(message) => (message.tool_call_id, message.content),
                        other => panic!("not a tool result: {other:?}"),
                    })
                    .collect();
            let get = |id: &str| {
                stored
                    .iter()
                    .find(|(call_id, _)| call_id == id)
                    .map(|(_, content)| content.clone())
                    .unwrap()
            };
            let wide = get("wide");
            assert_eq!(wide[0], text("here"));
            let decoded = decoded_image(image_of(&wide[1]).data.as_deref().unwrap());
            assert_eq!((decoded.width, decoded.height), (100, 25));
            assert_eq!(
                wide[2],
                text(
                    "<harness>\n[info] the tool's own\n[info] Resized from 400x100 to 100x25. Multiply coordinates by 4.00 to map them to the original.\n</harness>"
                )
            );
            // An image that fits is stored as the tool made it, without a note.
            assert_eq!(get("small"), [TextOrImageContent::Image(small)]);
            opened.harness.close(&context()).await.unwrap();
        }

        #[tokio::test]
        async fn leaves_nested_calls_results_to_the_program_that_made_them() {
            let extension = create_fit_images_extension(images().await);
            let registration = &extension.hooks.as_ref().unwrap()[0];
            assert_eq!(registration.task, TOOL_TASK.definition.name);
            // The handlers of a `ToolTask` hook registration.
            let handlers = registration
                .handlers
                .clone()
                .downcast::<ToolHooks>()
                .unwrap();
            let after_tool = handlers.after_tool.clone().unwrap();
            let result = ToolExecutionResult {
                output: Some(
                    vec![TextOrImageContent::Image(image(
                        &encode(4000, 10, Format::Png),
                        "image/png",
                    ))]
                    .into(),
                ),
                ..ToolExecutionResult::default()
            };
            let call: ToolHookCall = serde_json::from_value(json!({
                "type": "toolCall",
                "id": "n",
                "name": "picture",
                "arguments": {},
                "parent": { "taskId": 1, "callId": "c" },
            }))
            .unwrap();
            // A nested result is not looked at: the hook API, empty here, is never touched.
            let decided = after_tool(call, result, Arc::new(EmptyHookApi), context())
                .await
                .unwrap();
            assert_eq!(decided, None);
        }
    }
}

/// `{} as HookApi`: every method panics.
struct EmptyHookApi;

impl DocumentReader for EmptyHookApi {
    fn snapshot(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
    fn snapshot_as_of(
        &self,
        _token: &AnyDocToken,
        _args: DocArgs,
        _at: EntryId,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
}

impl HookApi for EmptyHookApi {
    fn task_id(&self) -> TaskId {
        unreachable!("the hook API is empty")
    }
    fn conversation_id(&self) -> ConversationId {
        unreachable!("the hook API is empty")
    }
    fn models(&self) -> Arc<dyn Models> {
        unreachable!("the hook API is empty")
    }
    fn memo(
        &self,
        _name: &str,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<JsonValue>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
    fn memo_or(
        &self,
        _name: &str,
        _candidate: JsonValue,
        _context: &Context,
    ) -> BoxFuture<'static, Result<JsonValue, AbortReason>> {
        unreachable!("the hook API is empty")
    }
    fn read_signal(
        &self,
        _token: &SignalToken,
        _key: &str,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<SignalState>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
    fn now(&self) -> Result<f64, AbortReason> {
        unreachable!("the hook API is empty")
    }
    fn entry(
        &self,
        _id: EntryId,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Option<EntryRecord>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
    fn entries(
        &self,
        _query: EntryQuery,
        _limit: usize,
        _cursor: Option<Cursor>,
        _context: &Context,
    ) -> BoxFuture<'static, Result<Page<EntryRecord, Cursor>, AbortReason>> {
        unreachable!("the hook API is empty")
    }
}
