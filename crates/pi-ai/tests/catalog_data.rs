//! Checks the model catalog data in `crates/pi-ai/data/`, copied from upstream pi's hydrated
//! `packages/ai/src/providers/data/` (see `data/SOURCE.md`).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

const MANIFEST_FILE: &str = ".manifest.json";
/// `MODEL_DATA_SCHEMA_VERSION` in upstream's `packages/ai/scripts/model-data.ts` at the pin.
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

#[test]
fn source_names_the_pi_ai_pin() {
    let state =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sync/state.toml"))
            .expect("read sync/state.toml");
    let pin = state
        .lines()
        .find_map(|line| line.strip_prefix("pi-ai = \""))
        .and_then(|rest| rest.strip_suffix('"'))
        .expect("pi-ai pin in sync/state.toml");
    let source = fs::read_to_string(data_dir().join("SOURCE.md")).expect("read SOURCE.md");
    assert!(
        source.contains(&format!("Upstream commit: {pin}")),
        "SOURCE.md does not name pi-ai's pin {pin}"
    );
}
