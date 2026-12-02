//! Port of packages/schema/test/suite.ts at upstream 0b251093e.
//!
//! Loads the vendored JSON-Schema-Test-Suite: its test files, the remote documents and the official meta-schemas.
//!
//! The fixtures are copied from upstream's `packages/schema/test/fixtures/` to `crates/pi-schema/tests/fixtures/`.

use std::fs;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use pi_schema::{Draft, JsonSchema};
use serde::Deserialize;
use serde_json::Value;

/// One test file: its path below `tests/` and its groups.
pub struct SuiteFile {
    pub name: String,
    pub draft: Draft,
    pub groups: Vec<SuiteGroup>,
}

/// A schema with values and whether each is valid.
#[derive(Deserialize)]
pub struct SuiteGroup {
    pub description: String,
    pub schema: JsonSchema,
    pub tests: Vec<SuiteTest>,
}

/// One value of a group and whether the group's schema accepts it.
#[derive(Deserialize)]
pub struct SuiteTest {
    pub description: String,
    pub data: Value,
    pub valid: bool,
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
}

fn root() -> PathBuf {
    fixtures().join("json-schema-test-suite")
}

/// Every test file of drafts 2020-12 and 7.
pub fn suite_files() -> Vec<SuiteFile> {
    let mut files = Vec::new();
    for (dir, draft) in [
        ("draft2020-12", Draft::Draft2020_12),
        ("draft7", Draft::Draft7),
    ] {
        let tests = root().join("tests");
        for path in json_files(&tests.join(dir)) {
            let name = relative(&tests, &path);
            let name = name.strip_suffix(".json").unwrap_or(&name).to_string();
            let groups = serde_json::from_str(&read(&path))
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            files.push(SuiteFile {
                name,
                draft,
                groups,
            });
        }
    }
    files
}

/// The remote documents and meta-schemas the tests reference, by URI (fresh copies).
pub fn suite_schemas() -> IndexMap<String, JsonSchema> {
    let mut schemas = IndexMap::new();
    let remotes = root().join("remotes");
    for path in json_files(&remotes) {
        schemas.insert(
            format!("http://localhost:1234/{}", relative(&remotes, &path)),
            read_json(&path),
        );
    }
    let meta = fixtures().join("meta-schemas");
    schemas.insert(
        "http://json-schema.org/draft-07/schema".to_string(),
        read_json(&meta.join("draft-07-schema.json")),
    );
    schemas.insert(
        "https://json-schema.org/draft/2020-12/schema".to_string(),
        read_json(&meta.join("draft2020-12-schema.json")),
    );
    for vocabulary in [
        "core",
        "applicator",
        "unevaluated",
        "validation",
        "meta-data",
        "format-annotation",
        "content",
    ] {
        schemas.insert(
            format!("https://json-schema.org/draft/2020-12/meta/{vocabulary}"),
            read_json(&meta.join(format!("draft2020-12-meta-{vocabulary}.json"))),
        );
    }
    schemas
}

fn read(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn read_json(path: &Path) -> JsonSchema {
    serde_json::from_str(&read(path)).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// `path` below `base`, with `/` between its parts on every platform.
fn relative(base: &Path, path: &Path) -> String {
    let rest = path
        .strip_prefix(base)
        .unwrap_or_else(|_| panic!("{} is not below {}", path.display(), base.display()));
    rest.iter()
        .map(|part| part.to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn json_files(dir: &Path) -> Vec<PathBuf> {
    let mut entries: Vec<String> = fs::read_dir(dir)
        .unwrap_or_else(|error| panic!("{}: {error}", dir.display()))
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    entries.sort();
    let mut out = Vec::new();
    for entry in entries {
        let path = dir.join(&entry);
        if path.is_dir() {
            out.extend(json_files(&path));
        } else if entry.ends_with(".json") {
            out.push(path);
        }
    }
    out
}
