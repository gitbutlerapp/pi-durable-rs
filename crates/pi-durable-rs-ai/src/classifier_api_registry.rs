//! The classifier API registry, next to the chat and image ones. Its first use registers every built-in classifier
//! API ([`register_built_in_classifier_api_providers`]), so it holds them before anything reads it. The registry
//! stores each provider with its function wrapped in the API check.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use parking_lot::RwLock;

use crate::api::typesafe_system_one;
use crate::types::{ClassifierApi, ClassifierFunction, ClassifierOptions, ProviderClassifier};

/// A registered function got a model of another API.
#[derive(Debug, thiserror::Error)]
#[error("Mismatched api: {api} expected {expected}")]
pub struct MismatchedClassifierApiError {
    pub api: ClassifierApi,
    pub expected: ClassifierApi,
}

pub type ClassifierApiFunction = ClassifierFunction<ClassifierOptions>;

#[derive(Clone)]
pub struct ClassifierApiProvider {
    pub api: ClassifierApi,
    pub classify: ClassifierFunction<ClassifierOptions>,
}

#[derive(Clone)]
struct RegisteredClassifierApiProvider {
    provider: ClassifierApiProvider,
    #[expect(
        dead_code,
        reason = "registered with the provider; nothing reads it yet"
    )]
    source_id: Option<String>,
}

static CLASSIFIER_API_PROVIDER_REGISTRY: LazyLock<
    RwLock<HashMap<String, RegisteredClassifierApiProvider>>,
> = LazyLock::new(|| {
    let mut registry = HashMap::new();
    register_built_in_classifier_api_providers_in(&mut registry);
    RwLock::new(registry)
});

/// Every built-in classifier API.
fn builtin_classifier_apis() -> [(ClassifierApi, ProviderClassifier); 1] {
    [(
        "typesafe-system-one".to_owned(),
        ProviderClassifier {
            classify: Arc::new(typesafe_system_one::classify),
        },
    )]
}

fn wrap_classify(
    api: ClassifierApi,
    classify: ClassifierFunction<ClassifierOptions>,
) -> ClassifierApiFunction {
    Arc::new(move |model, context, options| {
        if model.api != api {
            let error = MismatchedClassifierApiError {
                api: model.api.clone(),
                expected: api.clone(),
            };
            return async move { Err(error.into()) }.boxed();
        }
        classify(model, context, options)
    })
}

pub fn register_classifier_api_provider(
    provider: ClassifierApiProvider,
    source_id: Option<String>,
) {
    register_classifier_api_provider_in(
        &mut CLASSIFIER_API_PROVIDER_REGISTRY.write(),
        provider,
        source_id,
    );
}

/// [`register_classifier_api_provider`] on a registry the caller holds, which the registry's initializer needs
/// before `CLASSIFIER_API_PROVIDER_REGISTRY` exists.
fn register_classifier_api_provider_in(
    registry: &mut HashMap<String, RegisteredClassifierApiProvider>,
    provider: ClassifierApiProvider,
    source_id: Option<String>,
) {
    let api = provider.api.clone();
    let registered = RegisteredClassifierApiProvider {
        provider: ClassifierApiProvider {
            api: api.clone(),
            classify: wrap_classify(api.clone(), provider.classify),
        },
        source_id,
    };
    registry.insert(api, registered);
}

pub fn get_classifier_api_provider(api: &str) -> Option<ClassifierApiProvider> {
    CLASSIFIER_API_PROVIDER_REGISTRY
        .read()
        .get(api)
        .map(|registered| registered.provider.clone())
}

/// Registers every built-in classifier API again, replacing what was registered for their names.
pub fn register_built_in_classifier_api_providers() {
    register_built_in_classifier_api_providers_in(&mut CLASSIFIER_API_PROVIDER_REGISTRY.write());
}

fn register_built_in_classifier_api_providers_in(
    registry: &mut HashMap<String, RegisteredClassifierApiProvider>,
) {
    for (api, implementation) in builtin_classifier_apis() {
        register_classifier_api_provider_in(
            registry,
            ClassifierApiProvider {
                api,
                classify: implementation.classify,
            },
            None,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ClassifierContext, ClassifierModel, ClassifierResult};

    fn answering_classifier() -> ClassifierFunction<ClassifierOptions> {
        Arc::new(|model, _context, _options| {
            let result = ClassifierResult {
                api: model.api.clone(),
                provider: model.provider.clone(),
                model: model.id.clone(),
                ..ClassifierResult::default()
            };
            async move { Ok(result) }.boxed()
        })
    }

    fn model_on(api: &str) -> ClassifierModel {
        ClassifierModel {
            id: "m".to_owned(),
            api: api.to_owned(),
            ..ClassifierModel::default()
        }
    }

    /// The provider registered for `api`, its classify answering.
    fn registered(api: &str) -> ClassifierApiProvider {
        register_classifier_api_provider(
            ClassifierApiProvider {
                api: api.to_owned(),
                classify: answering_classifier(),
            },
            None,
        );
        get_classifier_api_provider(api).unwrap()
    }

    #[tokio::test]
    async fn a_registered_function_classifies_a_model_on_its_api() {
        let api = "test-registry-classifier";
        let provider = registered(api);
        let result = (provider.classify)(&model_on(api), &ClassifierContext::default(), None)
            .await
            .unwrap();
        assert_eq!(result.model, "m");
    }

    #[tokio::test]
    async fn a_registered_function_rejects_a_model_on_another_api() {
        let provider = registered("test-registry-classifier-mismatched");
        let error = (provider.classify)(&model_on("other"), &ClassifierContext::default(), None)
            .await
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Mismatched api: other expected test-registry-classifier-mismatched"
        );
    }

    #[test]
    fn has_no_provider_for_an_unregistered_api() {
        assert!(get_classifier_api_provider("unregistered").is_none());
    }

    #[test]
    fn holds_the_built_in_typesafe_system_one_api() {
        assert_eq!(
            get_classifier_api_provider("typesafe-system-one").map(|provider| provider.api),
            Some("typesafe-system-one".to_owned())
        );
    }

    #[test]
    fn registering_the_built_ins_again_keeps_them() {
        register_built_in_classifier_api_providers();
        assert_eq!(
            get_classifier_api_provider("typesafe-system-one").map(|provider| provider.api),
            Some("typesafe-system-one".to_owned())
        );
    }
}
