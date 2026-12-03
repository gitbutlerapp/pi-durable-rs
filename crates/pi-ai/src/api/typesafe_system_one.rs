//! Port of packages/ai/src/api/typesafe-system-one.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `classify` has the [`ClassifierFunction`](crate::types::ClassifierFunction) shape: it copies the model and context and returns a boxed future that
//!   never fails, as upstream's promise never rejects.
//! - `new URL("systemone", base)` fails with `Invalid URL`, the message of the `TypeError` it throws.

use futures::FutureExt;
use futures::future::BoxFuture;
use serde_json::{Map, Value};

use crate::api::classifier_shared::{ClassifierError, is_record};
use crate::api::system_one_shared::{
    ResolvedSystemOneCompat, SystemOneTransport, SystemOneWireRequest, classify_system_one,
};
use crate::providers::compat_schema::SystemOneImageInput;
use crate::types::{
    ClassifierContext, ClassifierModel, ClassifierOptions, ClassifierResult, ProviderError,
};
use crate::utils::openrouter_cost::is_open_router_model;

/// TypeSafe's native System One protocol. OpenRouter serves the same protocol,
/// so both providers use this API with different base URLs.
///
/// TypeSafe takes images as `assets`. They are experimental and need the
/// `TypeSafe-Danger-Zone-Images` opt-in header; without it the API answers 400.
/// OpenRouter drops `assets` silently and takes images as `image_url` parts in the state instead.
/// Models behind a proxy that hides both the provider ID and the OpenRouter host must set
/// `compat.imageInput`.
static TRANSPORT: SystemOneTransport = SystemOneTransport {
    api: "typesafe-system-one",
    label: "System One API",
    detect_compat: |model| {
        if is_open_router_model(model) {
            ResolvedSystemOneCompat {
                image_input: SystemOneImageInput::StateImageUrls,
                send_image_opt_in_header: false,
            }
        } else {
            ResolvedSystemOneCompat {
                image_input: SystemOneImageInput::Assets,
                send_image_opt_in_header: true,
            }
        }
    },
    url: |model| {
        let base = format!("{}/", model.base_url.trim_end_matches('/'));
        url::Url::parse(&base)
            .and_then(|base| base.join("systemone"))
            .map_err(|_| ClassifierError::Message("Invalid URL".to_owned()))
    },
    payload: |model, request: SystemOneWireRequest| {
        let mut payload = Map::new();
        payload.insert("model".to_owned(), Value::String(model.id.clone()));
        if let Ok(Value::Object(request)) = serde_json::to_value(request) {
            payload.extend(request);
        }
        Value::Object(payload)
    },
    output: |body| {
        if !is_record(&body) {
            return Err(ClassifierError::Message(
                "System One API returned an unexpected response".to_owned(),
            ));
        }
        let Value::Object(body) = body else {
            unreachable!("is_record checked the body is an object")
        };
        Ok(body)
    },
};

/// TypeSafe System One classification with public `bool` values mapped to wire-level `noul`.
pub fn classify(
    model: &ClassifierModel,
    context: &ClassifierContext,
    options: Option<ClassifierOptions>,
) -> BoxFuture<'static, Result<ClassifierResult, ProviderError>> {
    let model = model.clone();
    let context = context.clone();
    async move { Ok(classify_system_one(&TRANSPORT, &model, &context, options).await) }.boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn appends_systemone_to_the_base_url() {
        let model = ClassifierModel {
            base_url: "https://api.typesafe.ai/v1///".to_owned(),
            ..ClassifierModel::default()
        };
        assert_eq!(
            (TRANSPORT.url)(&model).unwrap().as_str(),
            "https://api.typesafe.ai/v1/systemone"
        );
        let model = ClassifierModel {
            base_url: "not a url".to_owned(),
            ..ClassifierModel::default()
        };
        assert_eq!(
            (TRANSPORT.url)(&model).unwrap_err().to_string(),
            "Invalid URL"
        );
    }
}
