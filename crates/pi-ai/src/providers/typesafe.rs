//! Port of packages/ai/src/providers/typesafe.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `typesafeSystemOneApi()` comes from packages/ai/src/api/typesafe-system-one.lazy.ts, a JavaScript lazy-loading
//!   shim that sync/paths.toml leaves out. Its lazy import is a plain reference to `api::typesafe_system_one`, below.

use std::sync::Arc;

use indexmap::IndexMap;

use crate::api::typesafe_system_one;
use crate::auth::helpers::env_api_key_auth;
use crate::auth::types::ProviderAuth;
use crate::models::{CreateProviderOptions, Provider, create_provider};
use crate::providers::typesafe_models::TYPESAFE_CLASSIFIER_MODELS;
use crate::types::{AnyModel, ProviderClassifier};

/// `typesafeSystemOneApi()` of typesafe-system-one.lazy.ts: the API module as `ProviderClassifier`.
fn typesafe_system_one_api() -> ProviderClassifier {
    ProviderClassifier {
        classify: Arc::new(typesafe_system_one::classify),
    }
}

pub fn typesafe_provider() -> Provider {
    create_provider(CreateProviderOptions {
        id: "typesafe".to_owned(),
        name: Some("TypeSafe".to_owned()),
        auth: ProviderAuth {
            api_key: Some(env_api_key_auth("TypeSafe API key", &["TYPESAFE_API_KEY"])),
            oauth: None,
        },
        models: TYPESAFE_CLASSIFIER_MODELS
            .values()
            .cloned()
            .map(AnyModel::Classifier)
            .collect(),
        classifiers: Some(IndexMap::from([(
            "typesafe-system-one".to_owned(),
            typesafe_system_one_api(),
        )])),
        ..CreateProviderOptions::default()
    })
    .expect("the typesafe provider has a classifier")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_jev_with_an_env_api_key() {
        let provider = typesafe_provider();
        assert_eq!(provider.id, "typesafe");
        assert_eq!(provider.name, "TypeSafe");
        assert_eq!(
            provider.auth.api_key.as_ref().unwrap().name,
            "TypeSafe API key"
        );
        assert!(provider.auth.oauth.is_none());
        assert!(provider.classify.is_some());
        assert!(provider.generate_images.is_none());
    }
}
