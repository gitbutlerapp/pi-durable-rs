//! Port of packages/coding-agent/src/core/remote-catalog-provider.ts at upstream 0b251093e.
//!
//! Deviations:
//! - `getPiUserAgent` comes from packages/coding-agent/src/utils/pi-user-agent.ts, which sync/paths.toml leaves out of
//!   the port; [`get_pi_user_agent`] below is that function.
//! - A catalog entry is cast to `AnyModel` upstream without a check. Here an entry that is no valid model of its
//!   type cannot be held and is left out, like entries without an `id` or of an unknown type.
//! - `Date.parse(lastModified)` reads the HTTP date (RFC 2822) and ISO 8601 forms; anything else is NaN, so 0.
//! - Entries written here hold the fields of pi-ai's `ModelsStoreEntry` in its struct's order (`models`,
//!   `lastModified`, `checkedAt`, `etag`), where upstream's spreads write `checkedAt` after `etag`.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::FutureExt;
use futures::future::BoxFuture;
use parking_lot::RwLock;
use pi_ai::models::{
    ModelsPersist, ModelsPublication, Provider, RefreshModelsAuth, RefreshModelsContext,
};
use pi_ai::models_store::ModelsStoreEntry;
use pi_ai::types::{AnyModel, BaseModel, Model, ModelType, ProviderError};
use pi_ai::utils::identity::{ClientIdentity, UserAgentMode, format_user_agent};
use pi_ai::utils::model_operations::{get_model_type, is_model_type};
use pi_js::abort::AbortSignal;
use serde_json::Value;

use crate::config::VERSION;
use crate::utils::management_http::{FetchRetryOptions, fetch_with_retry};

const DEFAULT_CATALOG_BASE_URL: &str = "https://pi.dev";
const REMOTE_CATALOG_ATTEMPT_TIMEOUT_MS: f64 = 4_000.0;
pub const REMOTE_CATALOG_REFRESH_INTERVAL_MS: f64 = 4.0 * 60.0 * 60.0 * 1000.0;
/// Model types this client can consume. Sent as `?types=` so the catalog server
/// returns the full-type shard instead of the chat-only one served to clients
/// that predate model types. A server that ignores the parameter still returns
/// the chat-only shard, which this client handles unchanged.
pub const REMOTE_CATALOG_MODEL_TYPES: [ModelType; 3] =
    [ModelType::Chat, ModelType::Image, ModelType::Classifier];

/// `getPiUserAgent` of utils/pi-user-agent.ts: pi's `User-Agent` for its own network requests; the same detailed
/// form pi-ai sends to providers.
pub fn get_pi_user_agent(version: &str) -> String {
    format_user_agent(Some(&ClientIdentity {
        user_agent: Some(UserAgentMode::Detailed),
        version: Some(version.to_owned()),
        ..ClientIdentity::default()
    }))
}

fn now_ms() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as f64)
        .unwrap_or(0.0)
}

fn model_type_name(r#type: ModelType) -> &'static str {
    match r#type {
        ModelType::Chat => "chat",
        ModelType::Image => "image",
        ModelType::Classifier => "classifier",
    }
}

fn is_supported_model_type(model: &serde_json::Map<String, Value>) -> bool {
    match model.get("type") {
        None => true,
        Some(Value::String(r#type)) => REMOTE_CATALOG_MODEL_TYPES
            .iter()
            .any(|supported| model_type_name(*supported) == r#type),
        Some(_) => false,
    }
}

fn merge_models(baseline: Vec<AnyModel>, dynamic: &[AnyModel]) -> Vec<AnyModel> {
    let mut merged: indexmap::IndexMap<(ModelType, String), AnyModel> = indexmap::IndexMap::new();
    for model in baseline.into_iter().chain(dynamic.iter().cloned()) {
        merged.insert((get_model_type(&model), model.id().to_owned()), model);
    }
    merged.into_values().collect()
}

fn chat_models(models: Vec<AnyModel>) -> Vec<Model> {
    models
        .into_iter()
        .filter_map(|model| match model {
            AnyModel::Chat(model) => Some(model),
            _ => None,
        })
        .collect()
}

fn parse_catalog(provider_id: &str, value: Value) -> Result<Vec<AnyModel>, ProviderError> {
    let entries: Vec<Value> = match value {
        Value::Array(entries) => entries,
        Value::Object(mut object) => match object.get("models") {
            Some(Value::Array(_)) => match object.shift_remove("models") {
                Some(Value::Array(models)) => models,
                _ => unreachable!("models was just seen to be an array"),
            },
            _ => object.into_iter().map(|(_, entry)| entry).collect(),
        },
        _ => {
            return Err(format!("Invalid model catalog for provider \"{provider_id}\"").into());
        }
    };
    Ok(entries
        .into_iter()
        .filter_map(|entry| match entry {
            Value::Object(entry) if entry.contains_key("id") => Some(entry),
            _ => None,
        })
        .filter(is_supported_model_type)
        .filter_map(|mut model| {
            model.insert("provider".to_owned(), Value::String(provider_id.to_owned()));
            serde_json::from_value::<AnyModel>(Value::Object(model)).ok()
        })
        .collect())
}

/// `Date.parse` of a `Last-Modified` header.
fn parse_date(text: &str) -> Option<f64> {
    chrono::DateTime::parse_from_rfc2822(text)
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(text))
        .ok()
        .map(|date| date.timestamp_millis() as f64)
}

struct Catalog {
    models: Vec<AnyModel>,
    last_modified: f64,
    etag: Option<String>,
}

/// Read a successful pi.dev catalog response. A missing or invalid Last-Modified header is 0.
async fn read_catalog(
    provider_id: &str,
    response: reqwest::Response,
) -> Result<Catalog, ProviderError> {
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let last_modified = parse_date(&header("last-modified").unwrap_or_default());
    let etag = header("etag");
    let body = response.text().await?;
    let value = pi_js::json_parse(&body)?;
    Ok(Catalog {
        models: parse_catalog(provider_id, value)?,
        last_modified: last_modified.unwrap_or(0.0),
        etag,
    })
}

/// Whether a pi.dev catalog is newer than the model data shipped with pi.
fn is_newer(last_modified: Option<f64>, local_generated_at: Option<f64>) -> bool {
    match (local_generated_at, last_modified) {
        (None, _) => true,
        (Some(local), Some(last_modified)) => last_modified > local,
        (Some(_), None) => false,
    }
}

fn remote_models(
    entry: Option<&ModelsStoreEntry>,
    local_generated_at: Option<f64>,
) -> Vec<AnyModel> {
    match entry {
        Some(entry) if is_newer(entry.last_modified, local_generated_at) => entry.models.clone(),
        _ => Vec::new(),
    }
}

/// `encodeURIComponent`.
fn encode_uri_component(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(byte as char),
            _ => encoded.push_str(&format!("%{byte:02X}")),
        }
    }
    encoded
}

/// Request one provider's catalog from pi.dev. The User-Agent carries this pi's version, and pi.dev
/// serves the newest catalog published for a minimum version at or below it (see
/// `scripts/model-catalog-minimum-version.mjs` and `selectModelCatalog()` in
/// `scripts/model-catalog-protocol.ts`). So a client receives catalogs published after its release,
/// and those catalogs must work with this client's code.
async fn request_catalog(
    provider_id: &str,
    catalog_base_url: &str,
    signal: AbortSignal,
    validator: Option<&str>,
) -> Result<reqwest::Response, ProviderError> {
    let mut url = reqwest::Url::parse(catalog_base_url)?.join(&format!(
        "/api/models/providers/{}",
        encode_uri_component(provider_id)
    ))?;
    let types = REMOTE_CATALOG_MODEL_TYPES
        .iter()
        .map(|r#type| model_type_name(*r#type))
        .collect::<Vec<_>>()
        .join(",");
    url.query_pairs_mut().clear().append_pair("types", &types);
    let mut request = reqwest::Request::new(reqwest::Method::GET, url);
    let headers = request.headers_mut();
    headers.insert(
        reqwest::header::ACCEPT,
        reqwest::header::HeaderValue::from_static("application/json"),
    );
    headers.insert(
        reqwest::header::USER_AGENT,
        reqwest::header::HeaderValue::from_str(&get_pi_user_agent(VERSION))?,
    );
    if let Some(validator) = validator {
        headers.insert(
            reqwest::header::IF_NONE_MATCH,
            reqwest::header::HeaderValue::from_str(validator)?,
        );
    }
    fetch_with_retry(
        request,
        Some(signal),
        FetchRetryOptions {
            attempt_timeout_ms: Some(REMOTE_CATALOG_ATTEMPT_TIMEOUT_MS),
            ..FetchRetryOptions::default()
        },
    )
    .await
}

/// Replaces the catalog with a credential-specific model list.
pub type PersonalizeCatalog = Arc<
    dyn Fn(
            Vec<AnyModel>,
            RefreshModelsContext,
        ) -> BoxFuture<'static, Result<Vec<AnyModel>, ProviderError>>
        + Send
        + Sync,
>;

/// `provider.getAllModels?.() ?? provider.getModels()`.
fn provider_all_models(provider: &Provider) -> Vec<AnyModel> {
    match &provider.get_all_models {
        Some(get_all_models) => get_all_models(),
        None => (provider.get_models)()
            .into_iter()
            .map(AnyModel::Chat)
            .collect(),
    }
}

/// `context.publish({ update })`: the publication that only replaces the in-memory list.
fn update_only(state: &Arc<RwLock<Vec<AnyModel>>>, models: Vec<AnyModel>) -> ModelsPublication {
    let state = state.clone();
    ModelsPublication {
        persist: None,
        update: Some(Box::new(move || *state.write() = models)),
    }
}

/// Add a persisted pi.dev catalog overlay to a static built-in provider.
pub fn with_remote_catalog(
    provider: Provider,
    catalog_base_url: Option<&str>,
    local_generated_at: Option<f64>,
) -> Provider {
    let catalog_base_url = catalog_base_url
        .unwrap_or(DEFAULT_CATALOG_BASE_URL)
        .to_owned();
    let dynamic_models: Arc<RwLock<Vec<AnyModel>>> = Arc::default();
    let base = Arc::new(provider.clone());

    let get_models = {
        let (base, dynamic_models) = (base.clone(), dynamic_models.clone());
        Arc::new(move || {
            let dynamic: Vec<AnyModel> = dynamic_models
                .read()
                .iter()
                .filter(|model| is_model_type(model, ModelType::Chat))
                .cloned()
                .collect();
            chat_models(merge_models(
                (base.get_models)()
                    .into_iter()
                    .map(AnyModel::Chat)
                    .collect(),
                &dynamic,
            ))
        })
    };
    let get_all_models = {
        let (base, dynamic_models) = (base.clone(), dynamic_models.clone());
        Arc::new(move || merge_models(provider_all_models(&base), &dynamic_models.read()))
    };
    let refresh_models = {
        let provider_id = provider.id.clone();
        Arc::new(move |context: RefreshModelsContext| {
            let provider_id = provider_id.clone();
            let catalog_base_url = catalog_base_url.clone();
            let dynamic_models = dynamic_models.clone();
            async move {
                let stored = context.stored.clone();
                let restored: Vec<AnyModel> = remote_models(stored.as_ref(), local_generated_at)
                    .into_iter()
                    .filter(|model| model.provider() == provider_id)
                    .collect();
                if !context
                    .publish(update_only(&dynamic_models, restored))
                    .await?
                {
                    return Ok(());
                }
                if !context.allow_network || context.signal.aborted() {
                    return Ok(());
                }
                // Skip the request if pi.dev was checked less than REMOTE_CATALOG_REFRESH_INTERVAL_MS ago.
                // An entry without lastModified (saved by an older pi, or after a failed first request) is
                // always refetched: remoteModels() ignores it, so waiting would leave the overlay empty.
                if context.force != Some(true)
                    && let Some(stored) = &stored
                    && let Some(checked_at) = stored.checked_at
                    && stored.last_modified.is_some()
                    && now_ms() - checked_at < REMOTE_CATALOG_REFRESH_INTERVAL_MS
                {
                    return Ok(());
                }

                // Only revalidate when a cached body backs the validator, so a 304 can never
                // leave the overlay empty.
                let validator = stored
                    .as_ref()
                    .filter(|stored| !stored.models.is_empty())
                    .and_then(|stored| stored.etag.clone());
                let response = request_catalog(
                    &provider_id,
                    &catalog_base_url,
                    context.signal.clone(),
                    validator.as_deref(),
                )
                .await?;
                if context.signal.aborted() {
                    return Ok(());
                }
                let checked_at = now_ms();
                let status = response.status().as_u16();
                // Unchanged: dynamicModels already holds the stored overlay, so only the
                // freshness window moves.
                if status == 304
                    && let Some(stored) = &stored
                {
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                                checked_at: Some(checked_at),
                                ..stored.clone()
                            })),
                            update: None,
                        })
                        .await?;
                    return Ok(());
                }
                if status == 404 || status == 501 {
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                                checked_at: Some(checked_at),
                                last_modified: Some(0.0),
                                etag: None,
                                ..stored.clone().unwrap_or_default()
                            })),
                            update: None,
                        })
                        .await?;
                    return Ok(());
                }
                if !response.status().is_success() {
                    // Transient failure: the cached body and its validator stay valid, so keep the
                    // etag and let the next refresh revalidate instead of downloading the catalog.
                    context
                        .publish(ModelsPublication {
                            persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                                checked_at: Some(checked_at),
                                ..stored.clone().unwrap_or_default()
                            })),
                            update: None,
                        })
                        .await?;
                    return Err(format!(
                        "Model catalog request failed for {provider_id}: {status}"
                    )
                    .into());
                }
                let catalog = read_catalog(&provider_id, response).await?;
                if context.signal.aborted() {
                    return Ok(());
                }
                let entry = ModelsStoreEntry {
                    models: catalog.models,
                    last_modified: Some(catalog.last_modified),
                    etag: catalog.etag,
                    checked_at: Some(checked_at),
                };
                let published = remote_models(Some(&entry), local_generated_at);
                context
                    .publish(ModelsPublication {
                        persist: Some(ModelsPersist::Write(entry)),
                        ..update_only(&dynamic_models, published)
                    })
                    .await?;
                Ok(())
            }
            .boxed()
        })
    };

    Provider {
        get_models,
        get_all_models: Some(get_all_models),
        // pi.dev serves the catalog, so a stale provider login must not block or fail its refresh.
        refresh_models_auth: Some(RefreshModelsAuth::Configured),
        refresh_models: Some(refresh_models),
        ..provider
    }
}

fn set_api(model: &mut AnyModel, api: &str) {
    match model {
        AnyModel::Chat(model) => model.api = api.to_owned(),
        AnyModel::Image(model) => model.api = api.to_owned(),
        AnyModel::Classifier(model) => model.api = api.to_owned(),
    }
}

/// Rewrite a saved OpenRouter list from pi 1.7.0 or older, where `openrouter-images` meant the chat
/// completions image API, to `openrouter-chat-images`. `openrouter-images` now means `POST /images`,
/// so a stale list would send chat-only image models there until the next network refresh, which
/// print mode never runs. A list saved after the rename always holds `openrouter-chat-images` models,
/// so a list with image models but none of those is old. Remove once `MINIMUM_PI_VERSION` passes 1.7.x.
fn migrate_open_router_chat_image_api(models: Vec<AnyModel>) -> Vec<AnyModel> {
    if !models
        .iter()
        .any(|model| model.api() == "openrouter-images")
    {
        return models;
    }
    if models
        .iter()
        .any(|model| model.api() == "openrouter-chat-images")
    {
        return models;
    }
    models
        .into_iter()
        .map(|mut model| {
            if model.api() == "openrouter-images" {
                set_api(&mut model, "openrouter-chat-images");
            }
            model
        })
        .collect()
}

/// Like `withRemoteCatalog`, but on each network refresh the catalog (built-in models plus a newer
/// pi.dev catalog) is passed through `personalize` and the result is saved. The saved entry holds
/// the personalized list, not the pi.dev catalog, and replaces the catalog, including offline.
/// The refresh interval and etag revalidation are skipped. An empty list (nothing saved yet, or an
/// empty catalog saved by an older pi after a failed or missing pi.dev catalog) falls back to the
/// built-in models.
pub fn with_personalized_catalog(
    provider: Provider,
    personalize: PersonalizeCatalog,
    catalog_base_url: Option<&str>,
    local_generated_at: Option<f64>,
) -> Provider {
    let catalog_base_url = catalog_base_url
        .unwrap_or(DEFAULT_CATALOG_BASE_URL)
        .to_owned();
    let personal_models: Arc<RwLock<Vec<AnyModel>>> = Arc::default();
    let base = Arc::new(provider.clone());
    let all_models = {
        let (base, personal_models) = (base.clone(), personal_models.clone());
        Arc::new(move || {
            let personal = personal_models.read();
            if personal.is_empty() {
                provider_all_models(&base)
            } else {
                personal.clone()
            }
        })
    };

    let get_models = {
        let all_models = all_models.clone();
        Arc::new(move || chat_models(all_models()))
    };
    let refresh_models = {
        let provider_id = provider.id.clone();
        let base = base.clone();
        Arc::new(move |context: RefreshModelsContext| {
            let provider_id = provider_id.clone();
            let catalog_base_url = catalog_base_url.clone();
            let personal_models = personal_models.clone();
            let personalize = personalize.clone();
            let base = base.clone();
            async move {
                let restored = migrate_open_router_chat_image_api(
                    context
                        .stored
                        .as_ref()
                        .map(|stored| stored.models.clone())
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|model| model.provider() == provider_id)
                        .collect(),
                );
                if !context
                    .publish(update_only(&personal_models, restored))
                    .await?
                {
                    return Ok(());
                }
                if !context.allow_network || context.signal.aborted() {
                    return Ok(());
                }

                let response = request_catalog(
                    &provider_id,
                    &catalog_base_url,
                    context.signal.clone(),
                    None,
                )
                .await?;
                if context.signal.aborted() {
                    return Ok(());
                }
                let mut remote: Vec<AnyModel> = Vec::new();
                let status = response.status().as_u16();
                if status != 404 && status != 501 {
                    if !response.status().is_success() {
                        return Err(format!(
                            "Model catalog request failed for {provider_id}: {status}"
                        )
                        .into());
                    }
                    let catalog = read_catalog(&provider_id, response).await?;
                    if is_newer(Some(catalog.last_modified), local_generated_at) {
                        remote = migrate_open_router_chat_image_api(catalog.models);
                    }
                }
                let personalized = personalize(
                    merge_models(provider_all_models(&base), &remote),
                    context.clone(),
                )
                .await?;
                if context.signal.aborted() {
                    return Ok(());
                }
                context
                    .publish(ModelsPublication {
                        persist: Some(ModelsPersist::Write(ModelsStoreEntry {
                            models: personalized.clone(),
                            checked_at: Some(now_ms()),
                            ..ModelsStoreEntry::default()
                        })),
                        ..update_only(&personal_models, personalized)
                    })
                    .await?;
                Ok(())
            }
            .boxed()
        })
    };

    Provider {
        get_models,
        get_all_models: Some(all_models),
        refresh_models: Some(refresh_models),
        ..provider
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn model(id: &str, r#type: Option<&str>) -> Value {
        let mut model = json!({
            "id": id, "name": id, "api": "openai-completions", "provider": "other",
            "baseUrl": "https://example.com", "input": ["text"],
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
            "reasoning": false, "contextWindow": 1, "maxTokens": 1
        });
        if let Some(r#type) = r#type {
            model["type"] = json!(r#type);
            model["output"] = json!(["image"]);
        }
        model
    }

    #[test]
    fn parses_catalog_shapes_and_skips_unknown_types() {
        let list = parse_catalog(
            "p",
            json!([model("a", None), model("b", Some("video")), { "x": 1 }]),
        )
        .unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].provider(), "p");
        let wrapped = parse_catalog("p", json!({ "models": [model("a", None)] })).unwrap();
        assert_eq!(wrapped.len(), 1);
        let keyed = parse_catalog(
            "p",
            json!({ "a": model("a", None), "b": model("b", Some("image")) }),
        )
        .unwrap();
        assert_eq!(keyed.len(), 2);
        assert_eq!(
            parse_catalog("p", json!(5)).unwrap_err().to_string(),
            "Invalid model catalog for provider \"p\""
        );
    }

    #[test]
    fn merges_by_type_and_id_and_compares_dates() {
        let a: AnyModel = serde_json::from_value(model("a", None)).unwrap();
        let mut a2 = a.clone();
        if let AnyModel::Chat(model) = &mut a2 {
            model.name = "A2".into();
        }
        let image: AnyModel = serde_json::from_value(model("a", Some("image"))).unwrap();
        let merged = merge_models(vec![a.clone(), image.clone()], &[a2.clone()]);
        assert_eq!(merged, vec![a2, image]);

        assert!(is_newer(None, None));
        assert!(is_newer(Some(2.0), Some(1.0)));
        assert!(!is_newer(Some(1.0), Some(1.0)));
        assert!(!is_newer(None, Some(1.0)));
        assert_eq!(
            parse_date("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(1_445_412_480_000.0)
        );
        assert_eq!(parse_date("nonsense"), None);
        assert_eq!(encode_uri_component("a b/c"), "a%20b%2Fc");
    }

    #[test]
    fn migrates_old_openrouter_image_apis() {
        let mut image: AnyModel = serde_json::from_value(model("i", Some("image"))).unwrap();
        set_api(&mut image, "openrouter-images");
        let migrated = migrate_open_router_chat_image_api(vec![image.clone()]);
        assert_eq!(migrated[0].api(), "openrouter-chat-images");
        let mut current = image.clone();
        set_api(&mut current, "openrouter-chat-images");
        let kept = migrate_open_router_chat_image_api(vec![image.clone(), current]);
        assert_eq!(kept[0].api(), "openrouter-images");
    }

    #[test]
    fn user_agent_carries_the_version() {
        assert!(get_pi_user_agent("9.9.9").starts_with("pi/9.9.9"));
    }
}
