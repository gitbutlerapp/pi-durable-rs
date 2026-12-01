//! Port of packages/ai/src/utils/model-operations.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `AnyModel` is an enum, so a model's type is its variant: a chat model read without `type` is `AnyModel::Chat`.
//! - The `asserts model is ...` functions return the narrowed model, or the `ModelsError` upstream throws.
//! - `imageErrorResult` and `classifierErrorResult` take the error as a `std::error::Error`; its `Display` text is
//!   upstream's `error.message`, so an error with an empty message gives `""`, as upstream does.

use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::types::{
    AnyModel, AssistantImages, BaseModel, ClassifierContext, ClassifierModel, ClassifierResult,
    ClassifierStopReason, ImageModel, ImagesStopReason, Model, ModelInputModality, ModelType,
};
use crate::utils::models_error::{ModelsError, ModelsErrorCode};

/// The type of a model. Models without `type` are chat models.
pub fn get_model_type(model: &AnyModel) -> ModelType {
    model.model_type()
}

/// Runtime-checked model type narrowing, including legacy chat models without `type`.
pub fn is_model_type(model: &AnyModel, r#type: ModelType) -> bool {
    get_model_type(model) == r#type
}

fn not_a(model: &AnyModel, what: &str) -> ModelsError {
    ModelsError::new(
        ModelsErrorCode::Provider,
        format!("Model {}/{} is not {what}", model.provider(), model.id()),
        None,
    )
}

pub fn assert_chat_model(model: &AnyModel) -> Result<&Model, ModelsError> {
    match model {
        AnyModel::Chat(model) => Ok(model),
        _ => Err(not_a(model, "a chat model")),
    }
}

pub fn assert_image_model(model: &AnyModel) -> Result<&ImageModel, ModelsError> {
    match model {
        AnyModel::Image(model) => Ok(model),
        _ => Err(not_a(model, "an image model")),
    }
}

pub fn assert_classifier_model(model: &AnyModel) -> Result<&ClassifierModel, ModelsError> {
    match model {
        AnyModel::Classifier(model) => Ok(model),
        _ => Err(not_a(model, "a classifier model")),
    }
}

/// Rejects classifier images for models whose catalog entry does not accept image input.
pub fn assert_classifier_input_supported(
    model: &ClassifierModel,
    context: &ClassifierContext,
) -> Result<(), ModelsError> {
    let has_images = context
        .images
        .as_ref()
        .is_some_and(|images| !images.is_empty());
    if has_images && !model.input.contains(&ModelInputModality::Image) {
        return Err(ModelsError::new(
            ModelsErrorCode::Provider,
            format!(
                "Model {}/{} does not accept image input",
                model.provider, model.id
            ),
            None,
        ));
    }
    Ok(())
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

pub fn image_error_result(
    model: &ImageModel,
    error: &(dyn Error + 'static),
    aborted: bool,
) -> AssistantImages {
    AssistantImages {
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        output: Vec::new(),
        response_id: None,
        usage: None,
        stop_reason: if aborted {
            ImagesStopReason::Aborted
        } else {
            ImagesStopReason::Error
        },
        error_message: Some(error.to_string()),
        timestamp: now_ms(),
    }
}

pub fn classifier_error_result(
    model: &ClassifierModel,
    error: &(dyn Error + 'static),
    aborted: bool,
) -> ClassifierResult {
    ClassifierResult {
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        answers: Default::default(),
        usage: None,
        response_id: None,
        stop_reason: if aborted {
            ClassifierStopReason::Aborted
        } else {
            ClassifierStopReason::Error
        },
        error_message: Some(error.to_string()),
        timestamp: now_ms(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ImageContent;

    #[test]
    fn narrows_by_type_and_reports_the_model() {
        let chat: AnyModel = serde_json::from_value(serde_json::json!({
            "id": "m", "name": "M", "api": "faux", "provider": "p", "baseUrl": "", "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "reasoning": false, "contextWindow": 1, "maxTokens": 1
        }))
        .unwrap();
        assert_eq!(get_model_type(&chat), ModelType::Chat);
        assert!(is_model_type(&chat, ModelType::Chat));
        assert!(assert_chat_model(&chat).is_ok());
        assert_eq!(
            assert_image_model(&chat).unwrap_err().to_string(),
            "Model p/m is not an image model"
        );
        let error = assert_classifier_model(&chat).unwrap_err();
        assert_eq!(error.code, ModelsErrorCode::Provider);
        assert_eq!(error.message, "Model p/m is not a classifier model");

        let classifier = ClassifierModel {
            id: "c".to_owned(),
            provider: "p".to_owned(),
            input: vec![ModelInputModality::Text],
            ..Default::default()
        };
        let mut context = ClassifierContext::default();
        assert!(assert_classifier_input_supported(&classifier, &context).is_ok());
        context.images = Some(vec![ImageContent::default()]);
        assert_eq!(
            assert_classifier_input_supported(&classifier, &context)
                .unwrap_err()
                .message,
            "Model p/c does not accept image input"
        );
        let result = classifier_error_result(&classifier, &std::io::Error::other("boom"), true);
        assert_eq!(result.stop_reason, ClassifierStopReason::Aborted);
        assert_eq!(result.error_message.as_deref(), Some("boom"));

        let empty = ModelsError::new(ModelsErrorCode::Provider, "", None);
        let result = classifier_error_result(&classifier, &empty, false);
        assert_eq!(result.error_message.as_deref(), Some(""));
        let image = ImageModel {
            id: "i".to_owned(),
            provider: "p".to_owned(),
            ..Default::default()
        };
        let result = image_error_result(&image, &empty, false);
        assert_eq!(result.stop_reason, ImagesStopReason::Error);
        assert_eq!(result.error_message.as_deref(), Some(""));
    }
}
