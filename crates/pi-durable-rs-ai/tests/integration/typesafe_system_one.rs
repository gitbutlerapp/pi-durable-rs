//! - `vi.fn(fetch)` is a [`FetchFunction`] that records each request's URL, JSON body and headers, and answers with
//!   `Response.json(...)`. Assertions on a request run on the recorded request after the call.
//! - `new Headers(init.headers)` is the request's `HeaderMap`, whose names are lower case as `Headers` reads them.
//! - `fetch` takes no signal (json_request.rs): each attempt races the request against its own timeout signal.
//!   "reports request timeouts separately from caller cancellation" answers with a request that never settles.
//!   "creates a fresh timeout for every retry attempt" cannot compare the attempts' signals, so it checks what a
//!   fresh signal does: on a paused clock each attempt takes 600 ms of the 1000 ms timeout, which a timeout shared by
//!   both attempts would cut off.
//! - `toEqual` and `toMatchObject` compare JSON values with numbers compared by value, as JavaScript has one number
//!   type.

use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable_rs_ai::api::typesafe_system_one::classify;
use pi_durable_rs_ai::types::{
    ClassifierContext, ClassifierModel, ClassifierOptions, ClassifierResult, ClassifierStopReason,
    FetchFunction, ProviderHeaders,
};
use serde_json::{Map, Value, json};

fn model_json() -> Value {
    json!({
        "type": "classifier",
        "id": "jev-latest",
        "name": "Jev",
        "api": "typesafe-system-one",
        "provider": "typesafe",
        "baseUrl": "https://api.typesafe.ai/v1/",
        "input": ["text"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 64000,
    })
}

fn model() -> ClassifierModel {
    serde_json::from_value(model_json()).unwrap()
}

/// `{ ...model, ...overrides }`.
fn model_with(overrides: Value) -> ClassifierModel {
    let mut model = model_json();
    for (key, value) in overrides.as_object().unwrap() {
        model[key] = value.clone();
    }
    serde_json::from_value(model).unwrap()
}

fn context_json() -> Value {
    json!({
        "state": { "text": "The deployment succeeded, thank you." },
        "questions": {
            "category": {
                "type": "choice",
                "instructions": "Classify the message",
                "criteria": { "success": "Successful", "failure": "Failed" },
            },
            "satisfaction": {
                "type": "score",
                "instructions": "Score satisfaction",
                "criteria": ["low", "neutral", "high"],
            },
            "approved": {
                "type": "bool",
                "instructions": "Does the user approve?",
                "criteria": { "true": "Approval", "false": "No approval" },
            },
        },
    })
}

fn context() -> ClassifierContext {
    serde_json::from_value(context_json()).unwrap()
}

/// `{ ...context, images }`.
fn context_with_images(images: Value) -> ClassifierContext {
    let mut context = context_json();
    context["images"] = images;
    serde_json::from_value(context).unwrap()
}

fn wire_answers() -> Value {
    json!({
        "category": {
            "type": "choice",
            "choice": "success",
            "probabilities": { "success": 0.9, "failure": 0.1 },
            "confidence": 0.8,
        },
        "satisfaction": { "type": "score", "score": 2, "confidence": 0.7 },
        "approved": { "type": "noul", "noul": 0.95 },
    })
}

/// `Response.json(body)`.
fn json_response(body: &Value) -> reqwest::Response {
    http::Response::builder()
        .status(200)
        .header("content-type", "application/json")
        .body(pi_durable_rs_js::stringify(body))
        .unwrap()
        .into()
}

/// What the service received.
#[derive(Clone, Debug)]
struct Request {
    url: String,
    body: Value,
    headers: http::HeaderMap,
}

/// `vi.fn(async () => Response.json(body))`: answers every request with `body` and records it.
fn recording_fetch(body: Value) -> (FetchFunction, Arc<Mutex<Vec<Request>>>) {
    let requests: Arc<Mutex<Vec<Request>>> = Arc::default();
    let recorded = requests.clone();
    let fetch: FetchFunction = Arc::new(move |request: reqwest::Request| {
        let body_json = request
            .body()
            .and_then(reqwest::Body::as_bytes)
            .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
            .unwrap_or(Value::Null);
        recorded.lock().push(Request {
            url: request.url().to_string(),
            body: body_json,
            headers: request.headers().clone(),
        });
        let response = json_response(&body);
        async move { Ok(response) }.boxed()
    });
    (fetch, requests)
}

/// `async () => Response.json(body)`.
fn respond(body: Value) -> FetchFunction {
    recording_fetch(body).0
}

fn options(fetch: FetchFunction) -> ClassifierOptions {
    let mut options = ClassifierOptions::default();
    options.base.api_key = Some("secret".to_owned());
    options.base.fetch = Some(fetch);
    options
}

async fn run(
    model: &ClassifierModel,
    context: &ClassifierContext,
    options: ClassifierOptions,
) -> ClassifierResult {
    classify(model, context, Some(options)).await.unwrap()
}

fn to_json<T: serde::Serialize>(value: &T) -> Value {
    serde_json::to_value(value).unwrap()
}

/// `toEqual`: the same JSON, numbers compared by value.
fn equals(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            actual.len() == expected.len()
                && expected.iter().all(|(key, expected)| {
                    actual
                        .get(key)
                        .is_some_and(|actual| equals(actual, expected))
                })
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| equals(actual, expected))
        }
        (Value::Number(actual), Value::Number(expected)) => actual.as_f64() == expected.as_f64(),
        _ => actual == expected,
    }
}

/// `toMatchObject`: the expected keys, numbers compared by value.
fn matches_object(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => {
            expected.iter().all(|(key, expected)| {
                actual
                    .get(key)
                    .is_some_and(|actual| matches_object(actual, expected))
            })
        }
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches_object(actual, expected))
        }
        (Value::Number(actual), Value::Number(expected)) => actual.as_f64() == expected.as_f64(),
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_equal(actual: &Value, expected: Value) {
    assert!(
        equals(actual, &expected),
        "{actual:#} does not equal {expected:#}"
    );
}

#[track_caller]
fn assert_match_object(actual: &Value, expected: Value) {
    assert!(
        matches_object(actual, &expected),
        "{actual:#} does not match {expected:#}"
    );
}

/// `toBeCloseTo(expected, digits)`.
#[track_caller]
fn assert_close_to(actual: f64, expected: f64, digits: i32) {
    assert!(
        (actual - expected).abs() < 10f64.powi(-digits) / 2.0,
        "{actual} is not close to {expected}"
    );
}

fn usage_json(result: &ClassifierResult) -> Value {
    result.usage.as_ref().map(to_json).unwrap_or(Value::Null)
}

fn image_png() -> Value {
    json!([{ "type": "image", "data": "cG5n", "mimeType": "image/png" }])
}

mod typesafe_system_one {
    use super::*;

    #[tokio::test]
    async fn maps_public_bool_questions_and_answers_to_typesafe_noul_values() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));

        let mut first = options(fetch);
        first.temperature = Some(1.5);
        let result = run(&model(), &context(), first).await;
        let mut priced_model = model();
        priced_model.cost.input = 0.042;
        let priced_result = run(
            &priced_model,
            &context(),
            options(respond(json!({
                "answers": wire_answers(),
                "usage": { "input_tokens": 308, "output_tokens": 23 },
            }))),
        )
        .await;

        let requests = requests.lock().clone();
        assert_eq!(requests.len(), 1);
        let payload = &requests[0].body;
        assert_eq!(payload["model"], json!("jev-latest"));
        assert_eq!(payload["questions"]["category"]["type"], json!("choice"));
        assert_eq!(payload["questions"]["satisfaction"]["type"], json!("score"));
        assert_eq!(payload["questions"]["approved"]["type"], json!("noul"));
        // System One has no temperature field; the option is ignored.
        assert!(payload.get("temperature").is_none());
        assert_eq!(
            requests[0].headers.get("authorization").unwrap(),
            "Bearer secret"
        );
        assert_eq!(requests[0].url, "https://api.typesafe.ai/v1/systemone");
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_equal(
            &to_json(&result.answers["approved"]),
            json!({ "type": "bool", "probability": 0.95 }),
        );
        assert_match_object(
            &to_json(&result.answers["category"]),
            json!({ "type": "choice", "choice": "success" }),
        );
        assert_equal(
            &to_json(&result.answers["satisfaction"]),
            json!({ "type": "score", "score": 2, "confidence": 0.7 }),
        );
        assert!(result.usage.is_none());
        assert_match_object(
            &usage_json(&priced_result),
            json!({ "input": 308, "output": 23, "totalTokens": 331 }),
        );
        assert_close_to(
            priced_result.usage.as_ref().unwrap().cost.total,
            0.000012936,
            12,
        );
    }

    #[tokio::test]
    async fn posts_openrouter_system_one_requests_to_its_typesafe_compatible_endpoint() {
        // Response shape observed from the live OpenRouter endpoint.
        let (fetch, requests) = recording_fetch(json!({
            "model": "typesafe/jev-1.14-20261014",
            "answers": wire_answers(),
            "usage": {
                "input_tokens": 304,
                "output_tokens": 20,
                "cost": 0.000012768,
                "is_byok": false,
                "cost_details": {
                    "upstream_inference_cost": 0.000012768,
                    "upstream_inference_prompt_cost": 0.000012768,
                    "upstream_inference_completions_cost": 0,
                },
            },
            "id": "gen-dec-1795523851-QIfD0w71U1hnQQndirYC",
            "provider": "TypeSafe",
        }));
        let mut open_router_model = model_with(json!({
            "id": "typesafe/jev-1.13",
            "provider": "openrouter",
            "baseUrl": "https://openrouter.ai/api/v1",
        }));
        open_router_model.cost.input = 0.042;

        let result = run(&open_router_model, &context(), options(fetch)).await;

        let requests = requests.lock().clone();
        assert_match_object(
            &requests[0].body,
            json!({ "model": "typesafe/jev-1.13", "state": context_json()["state"] }),
        );
        assert_eq!(requests[0].url, "https://openrouter.ai/api/v1/systemone");
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_equal(
            &to_json(&result.answers["approved"]),
            json!({ "type": "bool", "probability": 0.95 }),
        );
        assert_eq!(
            result.response_id.as_deref(),
            Some("gen-dec-1795523851-QIfD0w71U1hnQQndirYC")
        );
        assert_match_object(
            &usage_json(&result),
            json!({ "input": 304, "output": 20, "totalTokens": 324 }),
        );
        assert_match_object(
            &usage_json(&result)["cost"],
            json!({ "total": 0.000012768, "totalFromProvider": true }),
        );
    }

    #[tokio::test]
    async fn trusts_openrouter_s_system_one_cost_only_with_its_byok_accounting_like_chat_usage() {
        let mut open_router_model = model_with(json!({
            "id": "typesafe/jev-1.13",
            "provider": "openrouter",
            "baseUrl": "https://openrouter.ai/api/v1",
        }));
        open_router_model.cost.input = 0.042;
        let respond = |usage: Value| {
            respond(json!({
                "id": "gen-dec-2",
                "provider": "TypeSafe",
                "answers": wire_answers(),
                "usage": usage,
            }))
        };

        let billed = run(
            &open_router_model,
            &context(),
            options(respond(json!({
                "input_tokens": 308,
                "output_tokens": 23,
                "cost": 0.00002,
                "is_byok": false,
            }))),
        )
        .await;
        // Synthetic: without `is_byok`, the cost could be OpenRouter's fee alone.
        let bare_cost = run(
            &open_router_model,
            &context(),
            options(respond(
                json!({ "input_tokens": 308, "output_tokens": 23, "cost": 0.00002 }),
            )),
        )
        .await;
        let byok = run(
            &open_router_model,
            &context(),
            options(respond(json!({
                "input_tokens": 308,
                "output_tokens": 23,
                "cost": 0.000001,
                "is_byok": true,
                "cost_details": {
                    "upstream_inference_cost": 0.00002,
                    "upstream_inference_prompt_cost": 0.00002,
                    "upstream_inference_completions_cost": 0,
                },
            }))),
        )
        .await;
        let native = run(
            &model(),
            &context(),
            options(respond(json!({
                "input_tokens": 308,
                "output_tokens": 23,
                "cost": 0.00002,
                "is_byok": false,
            }))),
        )
        .await;

        assert_match_object(
            &usage_json(&billed)["cost"],
            json!({ "total": 0.00002, "totalFromProvider": true }),
        );
        assert_close_to(billed.usage.as_ref().unwrap().cost.input, 0.000012936, 12);
        let bare_cost = bare_cost.usage.unwrap().cost;
        assert_close_to(bare_cost.total, 0.000012936, 12);
        assert_eq!(bare_cost.total_from_provider, Some(false));
        let byok = byok.usage.unwrap().cost;
        assert_close_to(byok.total, 0.000021, 12);
        assert_eq!(byok.total_from_provider, Some(true));
        // Only OpenRouter's accounting fields are trusted as a bill.
        assert_eq!(
            native.usage.as_ref().unwrap().cost.total_from_provider,
            Some(false)
        );
        assert_eq!(native.response_id.as_deref(), Some("gen-dec-2"));
    }

    #[tokio::test]
    async fn rejects_models_for_other_classifier_apis() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let result = run(
            &model_with(json!({ "api": "cloudflare-workers-ai-system-one" })),
            &context(),
            options(fetch),
        )
        .await;

        assert!(requests.lock().is_empty());
        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        let message = result.error_message.unwrap();
        assert!(
            message.contains("Unsupported classifier API: cloudflare-workers-ai-system-one"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn rejects_image_input_for_text_only_models_before_sending() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let result = run(
            &model(),
            &context_with_images(
                json!([{ "type": "image", "data": "aW1hZ2U=", "mimeType": "image/png" }]),
            ),
            options(fetch),
        )
        .await;

        assert!(requests.lock().is_empty());
        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("System One API does not support image input for jev-latest")
        );
    }

    #[tokio::test]
    async fn sends_images_to_typesafe_as_assets_with_the_opt_in_header() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let image_model = model_with(json!({ "input": ["text", "image"] }));

        let result = run(
            &image_model,
            &context_with_images(json!([
                { "type": "image", "data": "cG5n", "mimeType": "image/png" },
                { "type": "image", "data": "anBlZw==", "mimeType": "image/jpeg" },
            ])),
            options(fetch.clone()),
        )
        .await;
        let without_images = run(&image_model, &context(), options(fetch)).await;

        let requests = requests.lock().clone();
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_match_object(
            &requests[0].body,
            json!({
                "state": ["<image-1>", "<image-2>", context_json()["state"]],
                "assets": {
                    "<image-1>": { "type": "image", "format": "png", "data_base64": "cG5n" },
                    "<image-2>": { "type": "image", "format": "jpeg", "data_base64": "anBlZw==" },
                },
            }),
        );
        assert_eq!(
            requests[0]
                .headers
                .get("typesafe-danger-zone-images")
                .unwrap(),
            "true"
        );
        // Requests without images keep the plain state and send no opt-in header.
        assert_eq!(without_images.stop_reason, ClassifierStopReason::Stop);
        assert_equal(&requests[1].body["state"], context_json()["state"].clone());
        assert!(requests[1].body.get("assets").is_none());
        assert!(
            !requests[1]
                .headers
                .contains_key("typesafe-danger-zone-images")
        );
    }

    #[tokio::test]
    async fn rejects_image_formats_typesafe_does_not_accept_before_sending() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let result = run(
            &model_with(json!({ "input": ["text", "image"] })),
            &context_with_images(
                json!([{ "type": "image", "data": "d2VicA==", "mimeType": "image/webp" }]),
            ),
            options(fetch),
        )
        .await;

        assert!(requests.lock().is_empty());
        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("System One API accepts PNG and JPEG images for jev-latest, got image/webp")
        );
    }

    /// A model that takes at most `max_images` images per request, in Clef's form.
    fn clef_with_image_limit(max_images: u32) -> ClassifierModel {
        model_with(json!({
            "input": ["text", "image"],
            "compat": { "imageInput": "images" },
            "inputLimits": { "images": { "maxPerRequest": max_images } },
        }))
    }

    fn png_images(count: usize) -> ClassifierContext {
        context_with_images(std::iter::repeat_n(image_png()[0].clone(), count).collect())
    }

    #[tokio::test]
    async fn sends_as_many_images_as_the_model_takes() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let result = run(&clef_with_image_limit(2), &png_images(2), options(fetch)).await;

        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        let requests = requests.lock().clone();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].body["images"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn rejects_more_images_than_the_model_takes_before_sending() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let result = run(&clef_with_image_limit(2), &png_images(3), options(fetch)).await;

        assert!(requests.lock().is_empty());
        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("System One API accepts at most 2 images for jev-latest, got 3")
        );
    }

    #[tokio::test]
    async fn rejects_more_assets_than_the_model_takes_before_sending() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let model = model_with(json!({
            "input": ["text", "image"],
            "inputLimits": { "images": { "maxPerRequest": 1 } },
        }));
        let result = run(&model, &png_images(2), options(fetch)).await;

        assert!(requests.lock().is_empty());
        assert_eq!(
            result.error_message.as_deref(),
            Some("System One API accepts at most 1 images for jev-latest, got 2")
        );
    }

    #[tokio::test]
    async fn sends_any_number_of_images_to_a_model_without_an_image_limit() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let model = model_with(json!({
            "input": ["text", "image"],
            "compat": { "imageInput": "images" },
        }));
        let result = run(&model, &png_images(5), options(fetch)).await;

        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_eq!(
            requests.lock()[0].body["images"].as_array().unwrap().len(),
            5
        );
    }

    #[tokio::test]
    async fn sends_images_to_openrouter_as_image_url_parts_in_the_state() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let open_router_model = model_with(json!({
            "id": "typesafe/jev-1.14",
            "provider": "openrouter",
            "baseUrl": "https://openrouter.ai/api/v1",
            "input": ["text", "image"],
        }));

        let result = run(
            &open_router_model,
            &context_with_images(image_png()),
            options(fetch),
        )
        .await;

        let requests = requests.lock().clone();
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        // OpenRouter answers 200 for `assets` but drops them, and rejects a top-level `images` list.
        let body = requests[0].body.as_object().unwrap();
        assert_eq!(
            body.keys().collect::<Vec<_>>(),
            ["model", "state", "questions"]
        );
        assert_eq!(body["model"], json!("typesafe/jev-1.14"));
        assert_equal(
            &body["state"],
            json!([
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,cG5n" } },
                context_json()["state"],
            ]),
        );
        // `expect.any(Object)`.
        assert!(body["questions"].is_object());
        assert!(
            !requests[0]
                .headers
                .contains_key("typesafe-danger-zone-images")
        );
    }

    async fn sends_openrouter_s_image_form_to(overrides: Value) {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let mut model_overrides = json!({ "id": "typesafe/jev-1.14", "input": ["text", "image"] });
        for (key, value) in overrides.as_object().unwrap() {
            model_overrides[key] = value.clone();
        }

        let result = run(
            &model_with(model_overrides),
            &context_with_images(image_png()),
            options(fetch),
        )
        .await;

        let requests = requests.lock().clone();
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_equal(
            &requests[0].body["state"],
            json!([
                { "type": "image_url", "image_url": { "url": "data:image/png;base64,cG5n" } },
                context_json()["state"],
            ]),
        );
        assert!(requests[0].body.get("assets").is_none());
        assert!(
            !requests[0]
                .headers
                .contains_key("typesafe-danger-zone-images")
        );
    }

    #[tokio::test]
    async fn sends_openrouter_s_image_form_to_openrouter_behind_a_proxy() {
        sends_openrouter_s_image_form_to(
            json!({ "provider": "openrouter", "baseUrl": "https://proxy.example.com/v1" }),
        )
        .await;
    }

    #[tokio::test]
    async fn sends_openrouter_s_image_form_to_a_regional_openrouter_endpoint() {
        sends_openrouter_s_image_form_to(
            json!({ "provider": "custom", "baseUrl": "https://us.openrouter.ai/api/v1" }),
        )
        .await;
    }

    #[tokio::test]
    async fn sends_openrouter_s_image_form_to_a_proxy_declared_through_compat() {
        sends_openrouter_s_image_form_to(json!({
            "provider": "custom",
            "baseUrl": "https://proxy.example.com/v1",
            "compat": { "imageInput": "state-image-urls", "sendImageOptInHeader": false },
        }))
        .await;
    }

    #[tokio::test]
    async fn lets_compat_override_detected_image_settings_per_field() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));

        // Only the header is overridden; the detected `assets` form stays.
        run(
            &model_with(json!({
                "input": ["text", "image"],
                "compat": { "sendImageOptInHeader": false },
            })),
            &context_with_images(image_png()),
            options(fetch),
        )
        .await;

        let requests = requests.lock().clone();
        assert!(requests[0].body.get("assets").is_some());
        assert!(
            !requests[0]
                .headers
                .contains_key("typesafe-danger-zone-images")
        );
    }

    #[tokio::test]
    async fn merges_headers_case_insensitively_and_supports_null_suppression() {
        let (fetch, requests) = recording_fetch(json!({ "answers": wire_answers() }));
        let model_with_headers = model_with(json!({
            "headers": { "authorization": "Bearer model", "X-Source": "model" },
        }));

        let mut first = options(fetch.clone());
        first.base.headers = Some(ProviderHeaders::from([
            (
                "Authorization".to_owned(),
                Some("Bearer request".to_owned()),
            ),
            ("x-source".to_owned(), Some("request".to_owned())),
        ]));
        run(&model_with_headers, &context(), first).await;
        let mut second = options(fetch);
        second.base.headers = Some(ProviderHeaders::from([("Authorization".to_owned(), None)]));
        run(&model_with_headers, &context(), second).await;

        let raw = requests.lock().clone();
        let requests: Vec<Map<String, Value>> = raw
            .iter()
            .map(|request| from_entries(&request.headers))
            .collect();
        assert_match_object(
            &Value::Object(requests[0].clone()),
            json!({ "authorization": "Bearer request", "x-source": "request" }),
        );
        assert_eq!(
            requests[0]
                .keys()
                .filter(|name| name.eq_ignore_ascii_case("authorization"))
                .count(),
            1
        );
        // `Headers` joins repeated values, so the object above has one key for two sent entries; the request has one.
        assert_eq!(raw[0].headers.get_all("authorization").iter().count(), 1);
        assert!(!requests[1].contains_key("authorization"));
    }

    /// `Object.fromEntries(new Headers(headers))`: lower-case names, repeated values joined with `, `.
    fn from_entries(headers: &http::HeaderMap) -> Map<String, Value> {
        headers
            .keys()
            .map(|name| {
                let values: Vec<&str> = headers
                    .get_all(name)
                    .iter()
                    .map(|value| value.to_str().unwrap())
                    .collect();
                (name.as_str().to_owned(), Value::String(values.join(", ")))
            })
            .collect()
    }

    #[tokio::test]
    async fn preserves_prototype_sensitive_question_ids_in_answers() {
        let prototype_context: ClassifierContext = serde_json::from_str(
            r#"{"state":{},"questions":{"__proto__":{"type":"bool","instructions":"Is this true?","criteria":{"true":"Yes","false":"No"}}}}"#,
        )
        .unwrap();
        let result = run(
            &model(),
            &prototype_context,
            options(respond(
                serde_json::from_str(r#"{"answers":{"__proto__":{"type":"noul","noul":0.75}}}"#)
                    .unwrap(),
            )),
        )
        .await;

        let serialized_answers: Value =
            serde_json::from_str(&pi_durable_rs_js::stringify(&to_json(&result.answers))).unwrap();
        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_eq!(result.answers.keys().collect::<Vec<_>>(), ["__proto__"]);
        assert!(result.answers.contains_key("__proto__"));
        assert_equal(
            &to_json(&result.answers["__proto__"]),
            json!({ "type": "bool", "probability": 0.75 }),
        );
        assert_equal(
            &serialized_answers["__proto__"],
            json!({ "type": "bool", "probability": 0.75 }),
        );
    }

    #[tokio::test]
    async fn reports_request_timeouts_separately_from_caller_cancellation() {
        let mut options = options(Arc::new(|_request: reqwest::Request| {
            // Settles only when its signal aborts, which Rust's attempt races it against.
            futures::future::pending().boxed()
        }));
        options.base.timeout_ms = Some(5.0);
        options.base.max_retries = Some(0.0);
        let result = run(&model(), &context(), options).await;

        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        assert_eq!(
            result.error_message.as_deref(),
            Some("Request timed out after 5ms")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn creates_a_fresh_timeout_for_every_retry_attempt() {
        let attempts = Arc::new(Mutex::new(0));
        let counted = attempts.clone();
        let mut options = options(Arc::new(move |_request: reqwest::Request| {
            let attempt = {
                let mut attempts = counted.lock();
                *attempts += 1;
                *attempts
            };
            async move {
                // Each attempt takes 600 ms of its 1000 ms: the second ends 1200 ms after the first began.
                tokio::time::sleep(Duration::from_millis(600)).await;
                Ok(if attempt == 1 {
                    http::Response::builder()
                        .status(500)
                        .header("retry-after-ms", "0")
                        .body("retry")
                        .unwrap()
                        .into()
                } else {
                    json_response(&json!({ "answers": wire_answers() }))
                })
            }
            .boxed()
        }));
        options.base.timeout_ms = Some(1000.0);
        options.base.max_retries = Some(1.0);
        let result = run(&model(), &context(), options).await;

        assert_eq!(
            result.stop_reason,
            ClassifierStopReason::Stop,
            "{:?}",
            result.error_message
        );
        assert_eq!(*attempts.lock(), 2);
    }

    #[tokio::test]
    async fn returns_malformed_responses_as_classifier_errors() {
        let result = run(
            &model(),
            &context(),
            options(respond(json!({
                "answers": {},
                "usage": { "input_tokens": 10, "output_tokens": 2 },
            }))),
        )
        .await;

        assert_eq!(result.stop_reason, ClassifierStopReason::Error);
        assert!(result.answers.is_empty());
        let message = result.error_message.clone().unwrap();
        assert!(
            message.contains("did not return an answer for category"),
            "{message}"
        );
        // The request was billed, so its usage is kept.
        assert_match_object(&usage_json(&result), json!({ "input": 10, "output": 2 }));
    }

    #[tokio::test]
    async fn ignores_malformed_usage() {
        let result = run(
            &model(),
            &context(),
            options(respond(json!({
                "answers": wire_answers(),
                "usage": { "input_tokens": "many", "output_tokens": 3 },
            }))),
        )
        .await;
        let without_tokens = run(
            &model(),
            &context(),
            options(respond(
                json!({ "answers": wire_answers(), "usage": { "cost": 0.1 } }),
            )),
        )
        .await;

        assert_eq!(result.stop_reason, ClassifierStopReason::Stop);
        assert_match_object(
            &usage_json(&result),
            json!({ "input": 0, "output": 3, "totalTokens": 3 }),
        );
        assert_eq!(without_tokens.stop_reason, ClassifierStopReason::Stop);
        assert!(without_tokens.usage.is_none());
    }
}
