//! The app's patch change 4, cache-retention (patches/README.md): a conversation's `cacheRetention` over the harness's
//! stream options, stored in the generation's and the compaction's checkpoints.
//!
//! The patched TypeScript stores `{ ...settings.stream, cacheRetention: agent.cacheRetention }`, so the key keeps its
//! place when the harness's stream options have it and goes last otherwise. Each test runs a scenario with a turn and a
//! compaction on the patched oracle build (oracle/run-scenario.mjs) and in Rust through the scenario runner of
//! `pi_durable_scenarios`, and compares requests, commits, events and the dump, the stored JSON text included. It also
//! checks that TypeScript's commits hold the `streamOptions` text the test expects, so it fails if the build lacks the
//! patch.

use pi_spawn::Command;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use crate::codemode_journal::RUST_RUNS;
use crate::{Outcome, scenarios, stage_harness};

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The patched upstream build, which `scripts/oracle-build.sh` makes.
fn oracle_cache() -> PathBuf {
    let cache = pi_oracle::Oracle::shared().cache().to_owned();
    assert!(
        cache.join(".built").exists(),
        "upstream build missing at {}: run scripts/oracle-build.sh",
        cache.display()
    );
    cache
}

/// A turn, then a compaction, with the harness's `stream` options and the root conversation's `cacheRetention: "long"`.
fn spec(stream: Value) -> Value {
    json!({
        "description": "A conversation's cacheRetention over the harness's stream options.",
        "settings": { "stream": stream, "compaction": { "keepRecentTokens": 1 } },
        "agent": {
            "model": { "provider": "faux", "modelId": "faux-1" },
            "cacheRetention": "long",
        },
        "responses": ["Paris.", "Summary: the user asked for the capital of France."],
        "steps": [
            { "submit": { "type": "input", "content": "Capital of France?" } },
            { "compact": {} },
        ],
    })
}

/// The `streamOptions` of every checkpoint write in recorded commits, as JSON text, with the checkpoint's phase.
fn stored_stream_options(out: &Path) -> Vec<(String, String)> {
    let text = std::fs::read_to_string(out.join("commits.jsonl")).expect("commits.jsonl");
    let mut found = Vec::new();
    for line in text.lines() {
        // Read with preserve_order, so the text below is the stored key order.
        let commit: Value = serde_json::from_str(line).expect("a commit");
        collect(&commit, &mut found);
    }
    found
}

fn collect(value: &Value, found: &mut Vec<(String, String)>) {
    match value {
        Value::Object(object) => {
            if let (Some(phase), Some(options)) = (
                object.get("phase").and_then(Value::as_str),
                object.get("streamOptions"),
            ) {
                found.push((phase.to_owned(), pi_js::stringify(options)));
            }
            object.values().for_each(|value| collect(value, found));
        }
        Value::Array(items) => items.iter().for_each(|value| collect(value, found)),
        _ => {}
    }
}

/// Runs `spec` on TypeScript and in Rust, fails where they differ, and checks that TypeScript stored `expected` as the
/// `streamOptions` of both the generation's `request` checkpoint and the compaction's `summarize` checkpoint.
fn stores_what_typescript_stores(name: &str, stream: Value, expected: &str) {
    let cache = oracle_cache();
    let work = tempfile::tempdir().expect("tempdir");
    let file = work.path().join(format!("{name}.json"));
    std::fs::write(&file, pi_js::stringify(&spec(stream))).expect("write the scenario");
    let out = work.path().join("expected").join(name);
    let output = Command::new("node")
        .arg(workspace().join("oracle/run-scenario.mjs"))
        .arg(&cache)
        .arg(&file)
        .arg(&out)
        .output_blocking()
        .expect("node; run the tests in the dev shell");
    assert!(
        output.status.success(),
        "TypeScript run failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );

    let stored = stored_stream_options(&out);
    for phase in ["request", "summarize"] {
        assert!(
            stored.iter().any(|(at, _)| at == phase),
            "TypeScript stored no {phase} checkpoint: {stored:?}"
        );
    }
    for (phase, text) in &stored {
        assert_eq!(text, expected, "TypeScript's {phase} checkpoint");
    }

    let scenario = scenarios::load(work.path(), name).expect("load the scenario");
    let outcome = {
        let _turn = RUST_RUNS.lock();
        stage_harness::check(&scenario)
    };
    match outcome {
        Outcome::Ok => {}
        Outcome::NotYet(what) | Outcome::Differs(what) | Outcome::Failed(what) => {
            panic!("Rust differs from TypeScript: {what}")
        }
    }
}

#[test]
fn cache_retention_goes_last_when_the_harness_stream_options_lack_it() {
    stores_what_typescript_stores(
        "cache-retention-appended",
        json!({ "maxRetries": 0, "timeoutMs": 60000, "deferred": false }),
        r#"{"maxRetries":0,"timeoutMs":60000,"deferred":false,"cacheRetention":"long"}"#,
    );
}

#[test]
fn cache_retention_keeps_its_place_when_the_harness_stream_options_have_it() {
    stores_what_typescript_stores(
        "cache-retention-in-place",
        json!({ "cacheRetention": "short", "maxRetries": 0, "deferred": false }),
        r#"{"cacheRetention":"long","maxRetries":0,"deferred":false}"#,
    );
}
