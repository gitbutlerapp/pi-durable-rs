//! Checks the model catalog data in `crates/pi-durable-rs-ai/data/`, pi-ai's files copied unchanged from the pi repository.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

const MANIFEST_FILE: &str = ".manifest.json";
const MODEL_DATA_SCHEMA_VERSION: u64 = 6;
const MODEL_KINDS: [&str; 3] = ["chat", "image", "classifier"];

fn data_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("data")
}

/// The provider files, `<provider>.json`, sorted by name, without the manifest.
fn provider_files() -> Vec<String> {
    let mut files: Vec<String> = fs::read_dir(data_dir())
        .expect("read data dir")
        .map(|entry| {
            entry
                .expect("dir entry")
                .file_name()
                .into_string()
                .expect("utf-8 file name")
        })
        .filter(|name| name.ends_with(".json") && name != MANIFEST_FILE)
        .collect();
    files.sort();
    files
}

fn read_object(file: &str) -> Map<String, Value> {
    let text = fs::read_to_string(data_dir().join(file))
        .unwrap_or_else(|err| panic!("read {file}: {err}"));
    match serde_json::from_str(&text).unwrap_or_else(|err| panic!("parse {file}: {err}")) {
        Value::Object(object) => object,
        other => panic!("{file} is not a JSON object: {other}"),
    }
}

/// The models of a provider file as (api, key, model) triples.
fn models(file: &str) -> Vec<(String, String, Map<String, Value>)> {
    let mut out = Vec::new();
    for (api, group) in read_object(file) {
        let Value::Object(group) = group else {
            panic!("{file} API group {api:?} is not an object")
        };
        for (key, model) in group {
            let Value::Object(model) = model else {
                panic!("{file} {api} {key} is not an object")
            };
            out.push((api.clone(), key, model));
        }
    }
    out
}

#[test]
fn every_provider_file_parses_with_well_formed_models() {
    let files = provider_files();
    assert!(
        files.len() > 10,
        "expected the hydrated catalog, found {files:?}"
    );
    for file in &files {
        let provider = file.trim_end_matches(".json");
        let models = models(file);
        assert!(!models.is_empty(), "{file} has no models");
        for (api, key, model) in models {
            let (kind, id) = key
                .split_once(':')
                .unwrap_or_else(|| panic!("{file} key {key:?} has no kind"));
            assert!(
                MODEL_KINDS.contains(&kind),
                "{file} key {key:?} has kind {kind:?}"
            );
            assert_eq!(
                model.get("id").and_then(Value::as_str),
                Some(id),
                "{file} {key} id"
            );
            assert_eq!(
                model.get("api").and_then(Value::as_str),
                Some(api.as_str()),
                "{file} {key} api"
            );
            assert_eq!(
                model.get("provider").and_then(Value::as_str),
                Some(provider),
                "{file} {key} provider"
            );
        }
    }
}

#[test]
fn manifest_lists_every_provider_file_with_its_hash() {
    let manifest = read_object(MANIFEST_FILE);
    assert_eq!(
        manifest.get("schemaVersion").and_then(Value::as_u64),
        Some(MODEL_DATA_SCHEMA_VERSION)
    );
    let generated_at = manifest
        .get("generatedAt")
        .and_then(Value::as_str)
        .expect("generatedAt");
    chrono::DateTime::parse_from_rfc3339(generated_at).expect("generatedAt is a timestamp");
    let hashes = manifest
        .get("files")
        .and_then(Value::as_object)
        .expect("files");
    let listed: BTreeSet<&str> = hashes.keys().map(String::as_str).collect();
    let files = provider_files();
    let present: BTreeSet<&str> = files.iter().map(String::as_str).collect();
    assert_eq!(listed, present);
    for file in &files {
        let content = fs::read(data_dir().join(file)).expect("read provider file");
        let hash = hex::encode(Sha256::digest(&content));
        assert_eq!(
            hashes[file].as_str(),
            Some(hash.as_str()),
            "{file} does not match its manifest hash"
        );
    }
}

#[test]
fn anthropic_and_openai_codex_have_chat_models() {
    for (file, api) in [
        ("anthropic.json", "anthropic-messages"),
        ("openai-codex.json", "openai-codex-responses"),
    ] {
        let chat = models(file)
            .into_iter()
            .filter(|(model_api, key, _)| model_api == api && key.starts_with("chat:"));
        assert!(chat.count() > 0, "{file} has no {api} chat models");
    }
}

/// `inputLimits.images.maxPerRequest` of a built-in Workers AI classifier.
fn workers_ai_images_per_request(model_id: &str) -> Option<f64> {
    pi_durable_rs_ai::providers::all::get_builtin_classifier_model(
        "cloudflare-workers-ai",
        model_id,
    )
    .unwrap_or_else(|| panic!("missing Cloudflare {model_id} model"))
    .input_limits
    .and_then(|limits| limits.images)
    .and_then(|images| images.max_per_request)
}

#[test]
fn workers_ai_clef_2_takes_32_images_per_request() {
    assert_eq!(
        workers_ai_images_per_request("@cf/cloudflare/clef-2"),
        Some(32.0)
    );
}

#[test]
fn workers_ai_clef_takes_4_images_per_request() {
    assert_eq!(
        workers_ai_images_per_request("@cf/cloudflare/clef"),
        Some(4.0)
    );
}

#[test]
fn workers_ai_clef_flash_takes_4_images_per_request() {
    assert_eq!(
        workers_ai_images_per_request("@cf/cloudflare/clef-flash"),
        Some(4.0)
    );
}

#[test]
fn workers_ai_clef_omni_takes_4_images_per_request() {
    assert_eq!(
        workers_ai_images_per_request("@cf/cloudflare/clef-omni"),
        Some(4.0)
    );
}

/// The compat of the chat model `id` in a provider file, on whichever API the file lists it.
fn chat_compat(file: &str, id: &str) -> Value {
    let key = format!("chat:{id}");
    models(file)
        .into_iter()
        .find(|(_, model_key, _)| *model_key == key)
        .unwrap_or_else(|| panic!("{file} has no {key}"))
        .2
        .get("compat")
        .cloned()
        .unwrap_or(Value::Null)
}

fn gemini_3_or_later_flags() -> Value {
    serde_json::json!({ "thinkingConfig": "level", "requiresToolCallId": true, "supportsStrictMode": true })
}

#[test]
fn every_gemini_and_vertex_api_model_carries_the_gemini_api_flags() {
    for file in provider_files() {
        for (api, key, model) in models(&file) {
            if api != "google-generative-ai" && api != "google-vertex" {
                continue;
            }
            let compat = model.get("compat").and_then(Value::as_object);
            for flag in ["thinkingConfig", "requiresToolCallId", "supportsStrictMode"] {
                assert!(
                    compat.is_some_and(|compat| compat.contains_key(flag)),
                    "{file} {key} has no compat.{flag}"
                );
            }
        }
    }
}

#[test]
fn google_gemini_helium_takes_thinking_levels_tool_call_ids_and_strict_tools() {
    assert_eq!(
        chat_compat("google.json", "gemini-helium"),
        gemini_3_or_later_flags()
    );
}

#[test]
fn google_gemini_pro_latest_takes_thinking_levels_tool_call_ids_and_strict_tools() {
    assert_eq!(
        chat_compat("google.json", "gemini-pro-latest"),
        gemini_3_or_later_flags()
    );
}

#[test]
fn google_gemini_2_5_flash_takes_a_token_budget() {
    assert_eq!(
        chat_compat("google.json", "gemini-2.5-flash"),
        serde_json::json!({ "thinkingConfig": "budget", "requiresToolCallId": false, "supportsStrictMode": false })
    );
}

#[test]
fn google_gemma_4_takes_thinking_levels_without_the_gemini_3_flags() {
    assert_eq!(
        chat_compat("google.json", "gemma-4-31b-it"),
        serde_json::json!({ "thinkingConfig": "level", "requiresToolCallId": false, "supportsStrictMode": false })
    );
}

#[test]
fn google_vertex_gemini_4_argon_takes_thinking_levels_tool_call_ids_and_strict_tools() {
    assert_eq!(
        chat_compat("google-vertex.json", "gemini-4-argon"),
        gemini_3_or_later_flags()
    );
}

#[test]
fn google_ai_ultra_lists_gemini_helium() {
    let model =
        pi_durable_rs_ai::providers::all::get_builtin_model("google-ai-ultra", "gemini-helium")
            .expect("google-ai-ultra lists gemini-helium");
    assert_eq!(model.name, "Gemini Helium");
}
