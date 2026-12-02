//! Port of packages/ai/test/models-entry.test.ts at upstream 0b251093e.
//!
//! Upstream runs the script below in a fresh Node process with a loader hook that fails when the models entry loads
//! TypeBox, a generated catalog or a vendor SDK. Rust has no module loading to watch: `pi_ai::models` links no
//! catalog data, and `create_models` registers no provider. What stays observable is what the script asserts: a new
//! `Models` lists no models and no providers, and a faux completion through it answers "OK". `it.each` runs the
//! script through the source entry (`src/models.ts`) and the package export (`@earendil-works/pi-ai/models`); both
//! are the module `pi_ai::models`, reached by its path and through the crate root's re-export.

use pi_ai::{
    AssistantContent, Context, FauxAssistantMessageOptions, MutableModels,
    RegisterFauxProviderOptions, StopReason, faux_assistant_message, faux_provider,
};
use std::sync::Arc;

/// The script of the case, given `createModels` of the entry under test.
async fn run_faux_completion(
    create_models: fn(Option<pi_ai::CreateModelsOptions>) -> Arc<dyn MutableModels>,
) {
    let models = create_models(None);
    assert!(models.get_models(None).is_empty());
    assert!(models.get_providers().is_empty());
    let faux = faux_provider(RegisterFauxProviderOptions::default());
    models.set_provider(faux.provider.clone());
    faux.set_responses(vec![
        faux_assistant_message("OK", FauxAssistantMessageOptions::default()).into(),
    ]);
    let response = models
        .complete_simple(faux.get_model(), &Context::default(), None)
        .await;
    assert_eq!(response.stop_reason, StopReason::Stop);
    assert_eq!(response.content.len(), 1);
    let AssistantContent::Text(text) = &response.content[0] else {
        panic!("expected a text block: {:?}", response.content);
    };
    assert_eq!(
        serde_json::to_value(text).unwrap(),
        serde_json::json!({ "type": "text", "text": "OK" })
    );
}

mod lightweight_models_entry {
    use super::*;

    // it.each([sourceEntry, "@earendil-works/pi-ai/models"])("runs a faux completion without TypeBox, catalogs, or
    // SDKs through %s")
    #[tokio::test]
    async fn runs_a_faux_completion_without_typebox_catalogs_or_sdks_through_the_source_entry() {
        run_faux_completion(pi_ai::models::create_models).await;
    }

    #[tokio::test]
    async fn runs_a_faux_completion_without_typebox_catalogs_or_sdks_through_the_package_models_export()
     {
        run_faux_completion(pi_ai::create_models).await;
    }
}
