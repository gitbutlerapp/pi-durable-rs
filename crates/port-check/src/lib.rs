//! Checks of the port's own records that run with `cargo test --workspace`, so `scripts/land.sh` refuses a landing
//! that breaks them.
//!
//! `sync/case-map.toml` maps every upstream test case of `sync/cases.json` to one state (PORTING.md, "Tests"):
//! `passing` or `ignored` with its Rust test, `patched` with its Rust test and the patch and reason of its
//! `// patched:` line (PORTING.md, "Patched cases"), `skipped` with the class and reason of its `// skip:` line, or
//! `unmapped`. A computed title (`it.each`, a loop, a template) or a case in a describe with a computed title makes
//! several cases from one source line; it has one row per Rust test, all with the same key. [`check`] compares the
//! table with the sources: the cases, the tests each test target lists with their ignore reasons, and the skip lines of
//! the Rust test files. With the workspace's tests passing, every `passing` row's test passes.
//!
//! The test targets are read from their binaries next to this crate's test binary: `cargo test --workspace` builds
//! every test target before it runs any. `scripts/case-map.py` proposes rows; `scripts/cases.py` counts them for
//! check-task and the score.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::LazyLock;
use std::time::SystemTime;

use regex::Regex;
use serde::Deserialize;

/// The scope segment of a describe whose title is computed (`null` in `sync/cases.json`).
///
/// A case whose expectation one of the app's TypeScript patches changes (`patches/README.md`) is `patched`: its Rust
/// test asserts what the patched TypeScript does with upstream's inputs. `patches/cases.toml` lists those cases per
/// patch, from upstream's own tests run on the patched build. For a patch that `patches/series` applies, every case it
/// lists must be patched (or ignored or skipped), and a patched row must name a patch that the series applies and that
/// lists its case, with a `// patched: <title>: <patch>: <reason>` line in the Rust test file.
pub const COMPUTED: &str = "<computed>";

/// The classes PORTING.md, "Skips", allows.
const SKIP_CLASSES: [&str; 2] = ["js-only", "out-of-scope"];
const IGNORE_CLASSES: [&str; 4] = ["credentials", "phase 7", "deferred", "upstream-skips"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum State {
    Passing,
    Patched,
    Ignored,
    Skipped,
    Unmapped,
}

/// One row of `sync/case-map.toml`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Row {
    pub file: String,
    pub scope: Vec<String>,
    pub title: String,
    pub line: u32,
    pub state: State,
    #[serde(rename = "crate")]
    pub krate: Option<String>,
    pub target: Option<String>,
    pub test: Option<String>,
    /// For a patched row: the patch, as `patches/ts/<patch>.patch` names it, such as `02-compaction-continuation`.
    pub patch: Option<String>,
    pub class: Option<String>,
    pub reason: Option<String>,
}

impl Row {
    fn key(&self) -> Key {
        (
            self.file.clone(),
            self.scope.clone(),
            self.title.clone(),
            self.line,
        )
    }

    fn describe(&self) -> String {
        let mut out = shown(&self.file, self.line, &self.scope, &self.title);
        if let (Some(target), Some(test)) = (&self.target, &self.test) {
            out += &format!(" ({target} {test})");
        }
        out
    }
}

/// `file:line "scope > title"`, as messages show a case.
fn shown(file: &str, line: u32, scope: &[String], title: &str) -> String {
    let path: Vec<&str> = scope.iter().map(String::as_str).chain([title]).collect();
    format!("{file}:{line} {:?}", path.join(" > "))
}

/// One upstream test case of `sync/cases.json`.
#[derive(Debug, Clone, Deserialize)]
pub struct Case {
    pub scope: Vec<Option<String>>,
    pub title: String,
    pub dynamic: bool,
    pub line: u32,
}

impl Case {
    fn key(&self, file: &str) -> Key {
        let scope = self
            .scope
            .iter()
            .map(|s| s.clone().unwrap_or_else(|| COMPUTED.to_owned()))
            .collect();
        (file.to_owned(), scope, self.title.clone(), self.line)
    }

    /// One source line that makes several cases, so it may have several rows.
    fn computed(&self) -> bool {
        self.dynamic || self.scope.iter().any(Option::is_none)
    }
}

/// (upstream file, describe scope, title, line).
pub type Key = (String, Vec<String>, String, u32);

/// A `// skip: <title>: <class>: <reason>` line.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SkipLine {
    pub rust_file: String,
    pub title: String,
    pub class: String,
    pub reason: String,
}

/// A `// patched: <title>: <patch>: <reason>` line.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PatchedLine {
    pub rust_file: String,
    pub title: String,
    pub patch: String,
    pub reason: String,
}

/// The app's TypeScript patches (`patches/`): the ones `patches/ts/` holds, the ones `patches/series` applies, and the
/// upstream cases whose expectation each one changes (`patches/cases.toml`).
#[derive(Debug, Default)]
pub struct Patches {
    /// Every patch in `patches/ts/`, without `.patch`.
    pub known: Vec<String>,
    /// The patches `patches/series` applies, without `.patch`.
    pub series: Vec<String>,
    /// (patch, case key) for each case a patch changes.
    pub cases: Vec<(String, Key)>,
}

/// One test target's tests: `None` for a test that runs, `Some(reason)` for an ignored one.
pub type TargetTests = HashMap<String, Option<String>>;

/// What the table is checked against.
#[derive(Debug, Default)]
pub struct Sources {
    /// `sync/cases.json`: upstream test file to its cases.
    pub cases: BTreeMap<String, Vec<Case>>,
    /// `sync/paths.toml`: upstream test file to its Rust test file, which holds its skip lines.
    pub rust_files: HashMap<String, String>,
    /// Test target to its crate and its tests, or why they could not be listed.
    pub targets: HashMap<String, Result<(String, TargetTests), String>>,
    pub skip_lines: Vec<SkipLine>,
    pub patched_lines: Vec<PatchedLine>,
    pub patches: Patches,
}

/// Every way the rows disagree with the sources, one message each.
pub fn check(rows: &[Row], sources: &Sources) -> Vec<String> {
    let mut problems = Vec::new();
    let mut cases = HashMap::new();
    for (file, file_cases) in &sources.cases {
        for case in file_cases {
            cases.insert(case.key(file), case);
        }
    }
    let mut by_key: BTreeMap<Key, Vec<&Row>> = BTreeMap::new();
    for row in rows {
        by_key.entry(row.key()).or_default().push(row);
        if !cases.contains_key(&row.key()) {
            problems.push(format!(
                "a row for a case not in sync/cases.json: {}",
                row.describe()
            ));
        }
    }
    for (file, file_cases) in &sources.cases {
        for case in file_cases {
            let key = case.key(file);
            let case_rows = by_key.get(&key).map(Vec::as_slice).unwrap_or_default();
            let shown = shown(file, case.line, &key.1, &case.title);
            if case_rows.is_empty() {
                problems.push(format!("no row for the case {shown}"));
            } else if case_rows.len() > 1 && !case.computed() {
                problems.push(format!(
                    "{} rows for the case {shown}, whose title is not computed",
                    case_rows.len()
                ));
            } else if case_rows.len() > 1
                && case_rows
                    .iter()
                    .any(|r| matches!(r.state, State::Skipped | State::Unmapped))
            {
                problems.push(format!(
                    "the computed case {shown} has several rows, one of them skipped or unmapped"
                ));
            }
        }
    }
    let mut named: HashMap<(&str, &str), &Row> = HashMap::new();
    let mut skipped: HashMap<SkipLine, usize> = HashMap::new();
    for row in rows {
        match row.state {
            State::Unmapped => problems.push(format!("unmapped: {}", row.describe())),
            State::Passing | State::Patched | State::Ignored => {
                let (Some(krate), Some(target), Some(test)) = (&row.krate, &row.target, &row.test)
                else {
                    problems.push(format!(
                        "a {:?} row needs crate, target and test: {}",
                        row.state,
                        row.describe()
                    ));
                    continue;
                };
                match sources.rust_files.get(&row.file) {
                    None => problems.push(format!(
                        "no Rust test file for {} in sync/paths.toml: {}",
                        row.file,
                        row.describe()
                    )),
                    Some(rust_file) => match target_of(rust_file) {
                        None => problems.push(format!(
                            "{rust_file} is not under crates/<crate>/tests/upstream/: {}",
                            row.describe()
                        )),
                        Some((file_crate, file_target, module)) => {
                            if file_crate != *krate
                                || file_target != *target
                                || !test.starts_with(&format!("{module}::"))
                            {
                                problems.push(format!(
                                    "a row whose test is not in {rust_file} (crate {file_crate}, target \
                                     {file_target}, module {module}): {}",
                                    row.describe()
                                ));
                            }
                        }
                    },
                }
                if let Some(other) = named.insert((target, test), row) {
                    problems.push(format!(
                        "two rows name the same test: {} and {}",
                        other.describe(),
                        row.describe()
                    ));
                }
                match sources.targets.get(target.as_str()) {
                    None => problems.push(format!("no test target {target}: {}", row.describe())),
                    Some(Err(why)) => problems.push(format!("test target {target}: {why}")),
                    Some(Ok((target_crate, tests))) => {
                        if target_crate != krate {
                            problems.push(format!(
                                "test target {target} is in crate {target_crate}, not {krate}: {}",
                                row.describe()
                            ));
                        }
                        check_test(row, tests.get(test.as_str()), &mut problems);
                    }
                }
            }
            State::Skipped => {
                let (Some(class), Some(reason)) = (&row.class, &row.reason) else {
                    problems.push(format!(
                        "a skipped row needs class and reason: {}",
                        row.describe()
                    ));
                    continue;
                };
                if !SKIP_CLASSES.contains(&class.as_str()) {
                    problems.push(format!(
                        "skip class {class:?} is not one of {SKIP_CLASSES:?}: {}",
                        row.describe()
                    ));
                }
                let Some(rust_file) = sources.rust_files.get(&row.file) else {
                    problems.push(format!(
                        "no Rust test file for {} in sync/paths.toml: {}",
                        row.file,
                        row.describe()
                    ));
                    continue;
                };
                let line = SkipLine {
                    rust_file: rust_file.clone(),
                    title: row.title.clone(),
                    class: class.clone(),
                    reason: reason.clone(),
                };
                *skipped.entry(line).or_default() += 1;
            }
        }
    }
    // Skipped rows and skip lines pair up one to one.
    let mut lines: HashMap<&SkipLine, usize> = HashMap::new();
    for line in &sources.skip_lines {
        *lines.entry(line).or_default() += 1;
    }
    for (line, rows) in &skipped {
        let found = lines.get(line).copied().unwrap_or_default();
        if found < *rows {
            problems.push(format!(
                "{} skipped rows but {found} lines `// skip: {}: {}: {}` in {}",
                rows, line.title, line.class, line.reason, line.rust_file
            ));
        }
    }
    for (line, count) in lines {
        let rows = skipped.get(line).copied().unwrap_or_default();
        if rows < count {
            problems.push(format!(
                "a skip line with no skipped row: {}: `// skip: {}: {}: {}`",
                line.rust_file, line.title, line.class, line.reason
            ));
        }
    }
    check_patched(rows, sources, &by_key, &mut problems);
    problems.sort();
    problems.dedup();
    problems
}

/// The patched rows against the patches: their `// patched:` lines, the series, and the cases each patch lists.
fn check_patched(
    rows: &[Row],
    sources: &Sources,
    by_key: &BTreeMap<Key, Vec<&Row>>,
    problems: &mut Vec<String>,
) {
    let patches = &sources.patches;
    let listed: HashMap<&Key, Vec<&str>> =
        patches
            .cases
            .iter()
            .fold(HashMap::new(), |mut listed, (patch, key)| {
                listed.entry(key).or_default().push(patch.as_str());
                listed
            });
    let mut patched: HashMap<PatchedLine, usize> = HashMap::new();
    for row in rows.iter().filter(|row| row.state == State::Patched) {
        let (Some(patch), Some(reason)) = (&row.patch, &row.reason) else {
            problems.push(format!(
                "a patched row needs patch and reason: {}",
                row.describe()
            ));
            continue;
        };
        if !patches.known.contains(patch) {
            problems.push(format!(
                "a patched row names {patch}, which patches/ts/ does not hold: {}",
                row.describe()
            ));
        } else if !patches.series.contains(patch) {
            problems.push(format!(
                "a patched row names {patch}, which patches/series does not apply: {}",
                row.describe()
            ));
        }
        if !listed
            .get(&row.key())
            .is_some_and(|names| names.contains(&patch.as_str()))
        {
            problems.push(format!(
                "a patched row whose case patches/cases.toml does not list for {patch}: {}",
                row.describe()
            ));
        }
        if let Some(rust_file) = sources.rust_files.get(&row.file) {
            let line = PatchedLine {
                rust_file: rust_file.clone(),
                title: row.title.clone(),
                patch: patch.clone(),
                reason: reason.clone(),
            };
            *patched.entry(line).or_default() += 1;
        }
    }
    for row in rows.iter().filter(|row| row.state != State::Patched) {
        if row.patch.is_some() {
            problems.push(format!(
                "a {:?} row with a patch: {}",
                row.state,
                row.describe()
            ));
        }
    }
    // Patched rows and patched lines pair up one to one.
    let mut lines: HashMap<&PatchedLine, usize> = HashMap::new();
    for line in &sources.patched_lines {
        *lines.entry(line).or_default() += 1;
    }
    for (line, rows) in &patched {
        let found = lines.get(line).copied().unwrap_or_default();
        if found < *rows {
            problems.push(format!(
                "{} patched rows but {found} lines `// patched: {}: {}: {}` in {}",
                rows, line.title, line.patch, line.reason, line.rust_file
            ));
        }
    }
    for (line, count) in lines {
        let rows = patched.get(line).copied().unwrap_or_default();
        if rows < count {
            problems.push(format!(
                "a patched line with no patched row: {}: `// patched: {}: {}: {}`",
                line.rust_file, line.title, line.patch, line.reason
            ));
        }
    }
    // Every case a patch of the series changes is patched, ignored or skipped: a passing row would still assert
    // upstream's expectation, which the oracle no longer has.
    for (patch, key) in &patches.cases {
        if !patches.known.contains(patch) {
            problems.push(format!(
                "patches/cases.toml lists a case for {patch}, which patches/ts/ does not hold: {}",
                shown(&key.0, key.3, &key.1, &key.2)
            ));
            continue;
        }
        let Some(case_rows) = by_key.get(key) else {
            problems.push(format!(
                "patches/cases.toml lists a case not in sync/cases.json for {patch}: {}",
                shown(&key.0, key.3, &key.1, &key.2)
            ));
            continue;
        };
        if !patches.series.contains(patch) {
            continue;
        }
        for row in case_rows {
            // A patched row's own checks above hold its patch to one that lists the case, so a case two patches
            // change names either.
            if row.state == State::Passing {
                problems.push(format!(
                    "a {:?} row for a case that {patch} changes; mark it patched (PORTING.md, \"Patched cases\"): {}",
                    row.state,
                    row.describe()
                ));
            }
        }
    }
}

fn check_test(row: &Row, test: Option<&Option<String>>, problems: &mut Vec<String>) {
    match (row.state, test) {
        (_, None) => problems.push(format!("no such test: {}", row.describe())),
        (State::Passing | State::Patched, Some(Some(reason))) => problems.push(format!(
            "a {} row whose test is #[ignore = {reason:?}]: {}",
            if row.state == State::Passing {
                "passing"
            } else {
                "patched"
            },
            row.describe()
        )),
        (State::Patched, Some(None)) => {
            if row.class.is_some() {
                problems.push(format!("a patched row with a class: {}", row.describe()));
            }
        }
        (State::Passing, Some(None)) => {
            if row.class.is_some() || row.reason.is_some() {
                problems.push(format!(
                    "a passing row with a class or reason: {}",
                    row.describe()
                ));
            }
        }
        (State::Ignored, Some(None)) => problems.push(format!(
            "an ignored row whose test is not #[ignore]: {}",
            row.describe()
        )),
        (State::Ignored, Some(Some(reason))) => {
            let (class, why) = split_reason(reason);
            if !IGNORE_CLASSES.contains(&class) {
                problems.push(format!(
                    "ignore class {class:?} is not one of {IGNORE_CLASSES:?}: {}",
                    row.describe()
                ));
            }
            if row.class.as_deref() != Some(class) || row.reason.as_deref() != Some(why) {
                problems.push(format!(
                    "an ignored row whose class and reason ({:?}, {:?}) are not the test's #[ignore = {reason:?}]: {}",
                    row.class.as_deref().unwrap_or_default(),
                    row.reason.as_deref().unwrap_or_default(),
                    row.describe()
                ));
            }
        }
        (State::Skipped | State::Unmapped, _) => {}
    }
}

/// The crate, test target and module of an upstream test file's Rust test file, as `target_of` in
/// `scripts/cases.py` computes them: `crates/pi-ai/tests/upstream/foo/bar.rs` is
/// `("pi-ai", "pi_ai_upstream", "foo::bar")`, and `foo/mod.rs` is module `foo`.
fn target_of(rust_file: &str) -> Option<(String, String, String)> {
    let rest = rust_file.strip_prefix("crates/")?;
    let (krate, path) = rest.split_once("/tests/upstream/")?;
    let path = path.strip_suffix(".rs")?;
    if krate.is_empty() || krate.contains('/') || path.is_empty() {
        return None;
    }
    let path = path.strip_suffix("/mod").unwrap_or(path);
    Some((
        krate.to_owned(),
        format!("{}_upstream", krate.replace('-', "_")),
        path.replace('/', "::"),
    ))
}

/// `"phase 7: openai-completions"` is `("phase 7", "openai-completions")`, as `scripts/case-map.py` splits it.
fn split_reason(reason: &str) -> (&str, &str) {
    match reason.split_once(':') {
        Some((class, why)) => (class.trim(), why.trim()),
        None => (reason.trim(), ""),
    }
}

/// The repository root: this crate is `crates/port-check`.
pub fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root")
}

/// Reads the table and its sources under `root`, with the test targets' binaries under `profile_dir` (`target/debug`).
pub fn load(root: &Path, profile_dir: &Path) -> Result<(Vec<Row>, Sources), String> {
    #[derive(Deserialize)]
    struct CaseMap {
        case: Vec<Row>,
    }
    #[derive(Deserialize)]
    struct CasesFile {
        files: BTreeMap<String, Vec<Case>>,
    }
    #[derive(Deserialize)]
    struct Paths {
        file: Vec<PathEntry>,
    }
    #[derive(Deserialize)]
    struct PathEntry {
        upstream: String,
        rust: Option<String>,
    }
    let read = |path: &str| fs::read_to_string(root.join(path)).map_err(|e| format!("{path}: {e}"));
    let rows = toml::from_str::<CaseMap>(&read("sync/case-map.toml")?)
        .map_err(|e| format!("sync/case-map.toml: {e}"))?
        .case;
    let cases = serde_json::from_str::<CasesFile>(&read("sync/cases.json")?)
        .map_err(|e| format!("sync/cases.json: {e}"))?
        .files;
    let paths = toml::from_str::<Paths>(&read("sync/paths.toml")?)
        .map_err(|e| format!("sync/paths.toml: {e}"))?;
    let rust_files = paths
        .file
        .into_iter()
        .filter(|e| cases.contains_key(&e.upstream))
        .filter_map(|e| Some((e.upstream, e.rust?)))
        .collect();
    let mut targets = HashMap::new();
    for row in &rows {
        if let (Some(krate), Some(target)) = (&row.krate, &row.target)
            && !targets.contains_key(target)
        {
            targets.insert(
                target.clone(),
                list_target(root, profile_dir, krate, target).map(|tests| (krate.clone(), tests)),
            );
        }
    }
    let (skip_lines, patched_lines) = annotation_lines(root)?;
    let patches = load_patches(root)?;
    Ok((
        rows,
        Sources {
            cases,
            rust_files,
            targets,
            skip_lines,
            patched_lines,
            patches,
        },
    ))
}

/// `patches/ts/`, `patches/series` (as scripts/oracle-cache.sh reads it) and `patches/cases.toml`.
fn load_patches(root: &Path) -> Result<Patches, String> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct PatchCase {
        patch: String,
        file: String,
        scope: Vec<String>,
        title: String,
        line: u32,
    }
    #[derive(Deserialize)]
    struct PatchCases {
        #[serde(default)]
        case: Vec<PatchCase>,
    }
    let dir = root.join("patches");
    let mut known = Vec::new();
    if let Ok(entries) = fs::read_dir(dir.join("ts")) {
        for entry in entries {
            let name = entry.map_err(|e| e.to_string())?.file_name();
            if let Some(stem) = name.to_string_lossy().strip_suffix(".patch") {
                known.push(stem.to_owned());
            }
        }
    }
    known.sort();
    let series = match fs::read_to_string(dir.join("series")) {
        Ok(text) => series_names(&text)
            .map(|name| name.strip_suffix(".patch").unwrap_or(name).to_owned())
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("patches/series: {e}")),
    };
    let cases = match fs::read_to_string(dir.join("cases.toml")) {
        Ok(text) => toml::from_str::<PatchCases>(&text)
            .map_err(|e| format!("patches/cases.toml: {e}"))?
            .case
            .into_iter()
            .map(|c| (c.patch, (c.file, c.scope, c.title, c.line)))
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(format!("patches/cases.toml: {e}")),
    };
    Ok(Patches {
        known,
        series,
        cases,
    })
}

/// The patch file names of a series file: one per line, `#` starts a comment, blank lines are skipped.
pub fn series_names(text: &str) -> impl Iterator<Item = &str> {
    text.lines()
        .map(|line| line.split('#').next().unwrap_or_default().trim())
        .filter(|line| !line.is_empty())
}

static SKIP_LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^\s*// skip: (.+): (js-only|out-of-scope|[a-z][a-z0-9 -]*): (.+)$")
        .expect("regex")
});

static PATCHED_LINE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^\s*// patched: (.+): ([0-9]{2}-[a-z0-9-]+): (.+)$").expect("regex")
});

/// Every skip line and patched line in the crates' test files.
fn annotation_lines(root: &Path) -> Result<(Vec<SkipLine>, Vec<PatchedLine>), String> {
    let mut files = Vec::new();
    for entry in fs::read_dir(root.join("crates")).map_err(|e| format!("crates: {e}"))? {
        let tests = entry.map_err(|e| e.to_string())?.path().join("tests");
        if tests.is_dir() {
            rust_files(&tests, &mut files)?;
        }
    }
    let mut out = Vec::new();
    let mut patched = Vec::new();
    for file in files {
        let text = fs::read_to_string(&file).map_err(|e| format!("{}: {e}", file.display()))?;
        let rust_file = file
            .strip_prefix(root)
            .unwrap_or(&file)
            .to_string_lossy()
            .into_owned();
        for m in SKIP_LINE.captures_iter(&text) {
            out.push(SkipLine {
                rust_file: rust_file.clone(),
                title: m[1].to_owned(),
                class: m[2].to_owned(),
                reason: m[3].to_owned(),
            });
        }
        for m in PATCHED_LINE.captures_iter(&text) {
            patched.push(PatchedLine {
                rust_file: rust_file.clone(),
                title: m[1].to_owned(),
                patch: m[2].to_owned(),
                reason: m[3].to_owned(),
            });
        }
    }
    Ok((out, patched))
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    for entry in fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
        let path = entry.map_err(|e| e.to_string())?.path();
        if path.is_dir() {
            rust_files(&path, out)?;
        } else if path.extension().is_some_and(|e| e == "rs") {
            out.push(path);
        }
    }
    Ok(())
}

/// Lists a test target's tests and ignore reasons from its newest binary under `profile_dir`.
fn list_target(
    root: &Path,
    profile_dir: &Path,
    krate: &str,
    target: &str,
) -> Result<TargetTests, String> {
    let manifest = fs::read_to_string(root.join("crates").join(krate).join("Cargo.toml"))
        .map_err(|e| format!("crate {krate}: {e}"))?;
    if !manifest.contains(&format!("name = \"{target}\"")) {
        return Err(format!(
            "crates/{krate}/Cargo.toml declares no test target {target}"
        ));
    }
    let binary = newest_binary(profile_dir, krate, target)?;
    if let Some(source) = newer_source(root, &binary)? {
        return Err(format!(
            "{} is older than {source}; run `cargo test --workspace`, which builds every test target before it runs any",
            binary.display()
        ));
    }
    let names = list(&binary, &["--list", "--format", "terse"])?;
    let ignored = list(&binary, &["--list", "--ignored", "--format", "terse"])?;
    let mut tests: TargetTests = names.into_iter().map(|name| (name, None)).collect();
    if !ignored.is_empty() {
        // Ignored tests given as exact filters are reported with their reason and not run.
        let mut args = vec!["--exact".to_owned()];
        args.extend(ignored.iter().cloned());
        let output = run(&binary, &args)?;
        for line in output.lines() {
            if let Some((name, reason)) = line
                .strip_prefix("test ")
                .and_then(|rest| rest.split_once(" ... ignored"))
                && let Some(test) = tests.get_mut(name)
            {
                *test = Some(reason.strip_prefix(", ").unwrap_or(reason).to_owned());
            }
        }
        if let Some(name) = ignored
            .iter()
            .find(|name| tests.get(*name).is_none_or(Option::is_none))
        {
            return Err(format!(
                "{} printed no ignore line for {name}",
                binary.display()
            ));
        }
    }
    Ok(tests)
}

fn list(binary: &Path, args: &[&str]) -> Result<Vec<String>, String> {
    let args: Vec<String> = args.iter().map(|a| (*a).to_owned()).collect();
    Ok(run(binary, &args)?
        .lines()
        .filter_map(|line| line.strip_suffix(": test"))
        .map(str::to_owned)
        .collect())
}

fn run(binary: &Path, args: &[String]) -> Result<String, String> {
    let output = Command::new(binary)
        .args(args)
        .output()
        .map_err(|e| format!("{}: {e}", binary.display()))?;
    if !output.status.success() {
        return Err(format!(
            "{} {} failed: {}",
            binary.display(),
            args.join(" "),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    String::from_utf8(output.stdout).map_err(|e| format!("{}: {e}", binary.display()))
}

/// Cargo names a test binary `<target>-<16 hex digits>`, in `<profile>/deps/` or, with the build directory layout
/// the cargo fork uses, in `<profile>/build/<crate>/<hash>/out/`. An older build of another configuration may sit
/// beside it, so the newest one counts.
fn newest_binary(profile_dir: &Path, krate: &str, target: &str) -> Result<PathBuf, String> {
    let mut dirs = vec![profile_dir.join("deps")];
    if let Ok(units) = fs::read_dir(profile_dir.join("build").join(krate)) {
        dirs.extend(
            units
                .filter_map(Result::ok)
                .map(|unit| unit.path().join("out")),
        );
    }
    let mut newest: Option<(SystemTime, PathBuf)> = None;
    for dir in dirs.iter().filter(|dir| dir.is_dir()) {
        for entry in fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))? {
            let path = entry.map_err(|e| e.to_string())?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            let is_binary = name
                .strip_prefix(target)
                .and_then(|rest| rest.strip_prefix('-'))
                .is_some_and(|hash| {
                    hash.len() == 16 && hash.chars().all(|c| c.is_ascii_hexdigit())
                })
                && path.is_file();
            if is_binary {
                let time = modified(&path)?;
                if newest.as_ref().is_none_or(|(t, _)| time > *t) {
                    newest = Some((time, path));
                }
            }
        }
    }
    newest.map(|(_, path)| path).ok_or_else(|| {
        format!(
            "no binary of test target {target} under {}; run `cargo test --workspace`, which builds every test target before it runs any",
            profile_dir.display()
        )
    })
}

/// The profile directory (`target/debug`) of a test binary in `<profile>/deps/` or `<profile>/build/<crate>/<hash>/out/`.
pub fn profile_dir(test_binary: &Path) -> Option<PathBuf> {
    test_binary
        .ancestors()
        .skip(1)
        .find(|dir| dir.file_name().is_some_and(|n| n == "deps" || n == "build"))
        .and_then(Path::parent)
        .map(Path::to_path_buf)
}

/// A source of the test binary that changed after it was built, from the dep-info file cargo writes beside it
/// (`<binary>.d`, a Makefile rule whose first line lists the binary's sources relative to the workspace root). A
/// missing dep-info file is an error: without it the binary's tests may be stale.
fn newer_source(root: &Path, binary: &Path) -> Result<Option<String>, String> {
    let dep_info_path = binary.with_extension("d");
    let dep_info = fs::read_to_string(&dep_info_path).map_err(|e| {
        format!(
            "{}: {e}, so whether {} is current is unknown; run `cargo test --workspace`, which builds every test \
             target before it runs any",
            dep_info_path.display(),
            binary.display()
        )
    })?;
    let built = modified(binary)?;
    let first = dep_info.lines().next().unwrap_or_default();
    let sources = first
        .split_once(": ")
        .map(|(_, rest)| rest)
        .unwrap_or_default();
    for source in sources.split_whitespace() {
        let changed = fs::metadata(root.join(source))
            .and_then(|m| m.modified())
            .map_or(true, |time| time > built);
        if changed {
            return Ok(Some(source.to_owned()));
        }
    }
    Ok(None)
}

fn modified(path: &Path) -> Result<SystemTime, String> {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .map_err(|e| format!("{}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FILE: &str = "packages/x/test/a.test.ts";
    const RUST: &str = "crates/x/tests/upstream/a.rs";

    fn case(scope: &[Option<&str>], title: &str, dynamic: bool, line: u32) -> Case {
        Case {
            scope: scope.iter().map(|s| s.map(str::to_owned)).collect(),
            title: title.to_owned(),
            dynamic,
            line,
        }
    }

    fn row(c: &Case, state: State, test: Option<&str>) -> Row {
        let key = c.key(FILE);
        Row {
            file: key.0,
            scope: key.1,
            title: key.2,
            line: key.3,
            state,
            krate: test.map(|_| "x".to_owned()),
            target: test.map(|_| "x_upstream".to_owned()),
            test: test.map(str::to_owned),
            patch: None,
            class: None,
            reason: None,
        }
    }

    fn sources(
        cases: Vec<Case>,
        tests: &[(&str, Option<&str>)],
        skips: &[(&str, &str, &str)],
    ) -> Sources {
        let tests = tests
            .iter()
            .map(|(n, r)| ((*n).to_owned(), r.map(str::to_owned)))
            .collect();
        Sources {
            cases: BTreeMap::from([(FILE.to_owned(), cases)]),
            rust_files: HashMap::from([(FILE.to_owned(), RUST.to_owned())]),
            targets: HashMap::from([("x_upstream".to_owned(), Ok(("x".to_owned(), tests)))]),
            skip_lines: skips
                .iter()
                .map(|(t, c, r)| SkipLine {
                    rust_file: RUST.to_owned(),
                    title: (*t).to_owned(),
                    class: (*c).to_owned(),
                    reason: (*r).to_owned(),
                })
                .collect(),
            patched_lines: Vec::new(),
            patches: Patches::default(),
        }
    }

    fn one_problem(rows: &[Row], sources: &Sources, expected: &str) {
        let problems = check(rows, sources);
        assert_eq!(problems.len(), 1, "{problems:#?}");
        assert!(problems[0].contains(expected), "{problems:#?}");
    }

    #[test]
    fn accepts_a_table_that_matches_its_sources() {
        let a = case(&[Some("d")], "a", false, 1);
        let each = case(&[Some("d")], "b %s", true, 2);
        let skip = case(&[None], "c", false, 3);
        let mut ignored = row(&a, State::Ignored, Some("a::d::a"));
        ignored.class = Some("phase 7".to_owned());
        ignored.reason = Some("openai-completions".to_owned());
        let mut skipped = row(&skip, State::Skipped, None);
        skipped.class = Some("js-only".to_owned());
        skipped.reason = Some("a Proxy trap".to_owned());
        let rows = [
            ignored,
            row(&each, State::Passing, Some("a::d::b_1")),
            row(&each, State::Passing, Some("a::d::b_2")),
            skipped,
        ];
        let sources = sources(
            vec![a, each, skip],
            &[
                ("a::d::a", Some("phase 7: openai-completions")),
                ("a::d::b_1", None),
                ("a::d::b_2", None),
                ("a::extra", None),
            ],
            &[("c", "js-only", "a Proxy trap")],
        );
        assert_eq!(check(&rows, &sources), Vec::<String>::new());
    }

    #[test]
    fn fails_on_a_case_with_no_row() {
        let a = case(&[], "a", false, 1);
        let b = case(&[], "b", false, 2);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        one_problem(
            &rows,
            &sources(vec![a, b], &[("a::a", None)], &[]),
            "no row for the case",
        );
    }

    #[test]
    fn fails_on_two_rows_for_a_case_whose_title_is_not_computed() {
        let a = case(&[], "a", false, 1);
        let rows = [
            row(&a, State::Passing, Some("a::a")),
            row(&a, State::Passing, Some("a::a_2")),
        ];
        one_problem(
            &rows,
            &sources(vec![a], &[("a::a", None), ("a::a_2", None)], &[]),
            "2 rows for the case",
        );
    }

    #[test]
    fn fails_on_a_row_for_a_case_not_in_the_cases() {
        let a = case(&[], "a", false, 1);
        let moved = case(&[], "a", false, 7);
        let rows = [
            row(&a, State::Passing, Some("a::a")),
            row(&moved, State::Passing, Some("a::b")),
        ];
        one_problem(
            &rows,
            &sources(vec![a], &[("a::a", None), ("a::b", None)], &[]),
            "a row for a case not in sync/cases.json",
        );
    }

    #[test]
    fn fails_on_two_rows_naming_the_same_test() {
        let a = case(&[], "a", false, 1);
        let b = case(&[], "b", false, 2);
        let rows = [
            row(&a, State::Passing, Some("a::a")),
            row(&b, State::Passing, Some("a::a")),
        ];
        one_problem(
            &rows,
            &sources(vec![a, b], &[("a::a", None)], &[]),
            "two rows name the same test",
        );
    }

    #[test]
    fn fails_on_a_row_whose_test_does_not_exist() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::renamed"))];
        one_problem(
            &rows,
            &sources(vec![a], &[("a::a", None)], &[]),
            "no such test",
        );
    }

    #[test]
    fn fails_on_a_passing_row_whose_test_is_ignored() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        one_problem(
            &rows,
            &sources(vec![a], &[("a::a", Some("deferred: why"))], &[]),
            "a passing row whose test is #[ignore",
        );
    }

    #[test]
    fn fails_on_an_ignored_row_whose_test_is_not_ignored() {
        let a = case(&[], "a", false, 1);
        let mut ignored = row(&a, State::Ignored, Some("a::a"));
        ignored.class = Some("deferred".to_owned());
        ignored.reason = Some("why".to_owned());
        one_problem(
            &[ignored],
            &sources(vec![a], &[("a::a", None)], &[]),
            "an ignored row whose test is not #[ignore]",
        );
    }

    #[test]
    fn fails_on_an_ignored_row_whose_reason_differs_from_the_tests() {
        let a = case(&[], "a", false, 1);
        let mut ignored = row(&a, State::Ignored, Some("a::a"));
        ignored.class = Some("deferred".to_owned());
        ignored.reason = Some("old reason".to_owned());
        one_problem(
            &[ignored],
            &sources(vec![a], &[("a::a", Some("deferred: new reason"))], &[]),
            "are not the test's #[ignore",
        );
    }

    #[test]
    fn fails_on_a_skipped_row_with_no_skip_line() {
        let a = case(&[], "a", false, 1);
        let mut skipped = row(&a, State::Skipped, None);
        skipped.class = Some("js-only".to_owned());
        skipped.reason = Some("a Proxy trap".to_owned());
        one_problem(
            &[skipped],
            &sources(vec![a], &[], &[]),
            "1 skipped rows but 0 lines",
        );
    }

    #[test]
    fn fails_on_a_skip_line_with_no_row() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        one_problem(
            &rows,
            &sources(
                vec![a],
                &[("a::a", None)],
                &[("b", "js-only", "a Proxy trap")],
            ),
            "a skip line with no skipped row",
        );
    }

    #[test]
    fn fails_on_an_unmapped_row() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Unmapped, None)];
        one_problem(&rows, &sources(vec![a], &[], &[]), "unmapped:");
    }

    #[test]
    fn fails_on_a_computed_case_with_several_rows_one_of_them_skipped() {
        let each = case(&[], "b %s", true, 2);
        let mut skipped = row(&each, State::Skipped, None);
        skipped.class = Some("js-only".to_owned());
        skipped.reason = Some("why".to_owned());
        let rows = [row(&each, State::Passing, Some("a::b_1")), skipped];
        one_problem(
            &rows,
            &sources(
                vec![each],
                &[("a::b_1", None)],
                &[("b %s", "js-only", "why")],
            ),
            "several rows, one of them skipped",
        );
    }

    #[test]
    fn fails_on_a_row_whose_test_is_in_another_files_module() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("b::a"))];
        one_problem(
            &rows,
            &sources(vec![a], &[("b::a", None)], &[]),
            "a row whose test is not in crates/x/tests/upstream/a.rs",
        );
    }

    #[test]
    fn fails_on_a_row_whose_test_is_in_another_crates_target() {
        let a = case(&[], "a", false, 1);
        let mut other = row(&a, State::Passing, Some("a::a"));
        other.krate = Some("y".to_owned());
        other.target = Some("y_upstream".to_owned());
        let mut sources = sources(vec![a], &[], &[]);
        sources.targets.insert(
            "y_upstream".to_owned(),
            Ok(("y".to_owned(), HashMap::from([("a::a".to_owned(), None)]))),
        );
        one_problem(
            &[other],
            &sources,
            "a row whose test is not in crates/x/tests/upstream/a.rs",
        );
    }

    #[test]
    fn finds_the_target_and_module_of_a_rust_test_file() {
        let target = |crate_name: &str, target: &str, module: &str| {
            Some((crate_name.to_owned(), target.to_owned(), module.to_owned()))
        };
        assert_eq!(
            target_of("crates/pi-ai/tests/upstream/foo/bar.rs"),
            target("pi-ai", "pi_ai_upstream", "foo::bar")
        );
        assert_eq!(
            target_of("crates/pi-ai/tests/upstream/foo/mod.rs"),
            target("pi-ai", "pi_ai_upstream", "foo")
        );
        assert_eq!(target_of("crates/pi-ai/tests/diff/foo.rs"), None);
    }

    /// A workspace with crate `x` whose manifest declares `targets`, and its profile directory.
    fn workspace(targets: &[&str]) -> (tempfile::TempDir, PathBuf) {
        let root = tempfile::tempdir().expect("temp dir");
        let manifest: String = targets
            .iter()
            .map(|t| format!("[[test]]\nname = \"{t}\"\n"))
            .collect();
        fs::create_dir_all(root.path().join("crates/x")).expect("crate dir");
        fs::write(root.path().join("crates/x/Cargo.toml"), manifest).expect("manifest");
        let profile = root.path().join("target/debug");
        fs::create_dir_all(profile.join("deps")).expect("deps dir");
        (root, profile)
    }

    fn list_error(root: &Path, profile: &Path) -> String {
        list_target(root, profile, "x", "x_upstream").expect_err("list_target fails")
    }

    #[test]
    fn fails_on_a_test_target_the_manifest_does_not_declare() {
        let (root, profile) = workspace(&["x_renamed"]);
        assert!(
            list_error(root.path(), &profile)
                .contains("crates/x/Cargo.toml declares no test target x_upstream"),
        );
    }

    #[test]
    fn fails_on_a_test_target_with_no_binary() {
        let (root, profile) = workspace(&["x_upstream"]);
        let error = list_error(root.path(), &profile);
        assert!(
            error.contains("no binary of test target x_upstream")
                && error.contains("run `cargo test --workspace`"),
            "{error}"
        );
    }

    #[test]
    fn fails_on_a_binary_with_no_dep_info_file() {
        let (root, profile) = workspace(&["x_upstream"]);
        fs::write(profile.join("deps/x_upstream-0123456789abcdef"), "").expect("binary");
        let error = list_error(root.path(), &profile);
        assert!(
            error.contains("x_upstream-0123456789abcdef.d")
                && error.contains("run `cargo test --workspace`"),
            "{error}"
        );
    }

    #[test]
    fn fails_on_a_binary_older_than_a_source() {
        let (root, profile) = workspace(&["x_upstream"]);
        let binary = profile.join("deps/x_upstream-0123456789abcdef");
        fs::write(&binary, "").expect("binary");
        fs::write(
            binary.with_extension("d"),
            format!("{}: crates/x/Cargo.toml\n", binary.display()),
        )
        .expect("dep-info");
        let built = SystemTime::now() - std::time::Duration::from_secs(60);
        fs::File::options()
            .write(true)
            .open(&binary)
            .and_then(|f| f.set_modified(built))
            .expect("binary time");
        assert_eq!(
            newer_source(root.path(), &binary),
            Ok(Some("crates/x/Cargo.toml".to_owned()))
        );
        let error = list_error(root.path(), &profile);
        assert!(
            error.contains("is older than crates/x/Cargo.toml")
                && error.contains("run `cargo test --workspace`"),
            "{error}"
        );
        // Built after its sources, the same binary is current.
        fs::File::options()
            .write(true)
            .open(&binary)
            .and_then(|f| f.set_modified(SystemTime::now() + std::time::Duration::from_secs(60)))
            .expect("binary time");
        assert_eq!(newer_source(root.path(), &binary), Ok(None));
    }

    #[test]
    fn finds_the_profile_directory_in_either_build_layout() {
        let profile = Path::new("/w/target/debug");
        assert_eq!(
            profile_dir(&profile.join("deps/case_map-0123456789abcdef")).as_deref(),
            Some(profile)
        );
        assert_eq!(
            profile_dir(
                &profile.join("build/port-check/0123456789abcdef/out/case_map-0123456789abcdef")
            )
            .as_deref(),
            Some(profile)
        );
    }

    fn patched_sources(series: &[&str], line: Option<(&str, &str, &str)>) -> Sources {
        let a = case(&[], "a", false, 1);
        let key = a.key(FILE);
        let mut sources = sources(vec![a], &[("a::a", None)], &[]);
        sources.patches = Patches {
            known: vec!["02-compaction".to_owned(), "05-retention".to_owned()],
            series: series.iter().map(|s| (*s).to_owned()).collect(),
            cases: vec![("02-compaction".to_owned(), key)],
        };
        sources.patched_lines = line
            .map(|(title, patch, reason)| PatchedLine {
                rust_file: RUST.to_owned(),
                title: title.to_owned(),
                patch: patch.to_owned(),
                reason: reason.to_owned(),
            })
            .into_iter()
            .collect();
        sources
    }

    fn patched_row(patch: &str, reason: &str) -> Row {
        let mut row = row(&case(&[], "a", false, 1), State::Patched, Some("a::a"));
        row.patch = Some(patch.to_owned());
        row.reason = Some(reason.to_owned());
        row
    }

    #[test]
    fn accepts_a_patched_row_with_its_line_for_a_patch_of_the_series() {
        let sources = patched_sources(
            &["02-compaction"],
            Some(("a", "02-compaction", "summary text")),
        );
        assert_eq!(
            check(&[patched_row("02-compaction", "summary text")], &sources),
            Vec::<String>::new()
        );
    }

    #[test]
    fn accepts_a_passing_row_for_a_case_of_a_patch_the_series_does_not_apply() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        assert_eq!(
            check(&rows, &patched_sources(&[], None)),
            Vec::<String>::new()
        );
    }

    #[test]
    fn fails_on_a_passing_row_for_a_case_a_patch_of_the_series_changes() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        one_problem(
            &rows,
            &patched_sources(&["02-compaction"], None),
            "a Passing row for a case that 02-compaction changes",
        );
    }

    #[test]
    fn fails_on_a_patched_row_whose_patch_the_series_does_not_apply() {
        let sources = patched_sources(&[], Some(("a", "02-compaction", "summary text")));
        one_problem(
            &[patched_row("02-compaction", "summary text")],
            &sources,
            "which patches/series does not apply",
        );
    }

    #[test]
    fn fails_on_a_patched_row_whose_case_its_patch_does_not_list() {
        let sources = patched_sources(
            &["02-compaction", "05-retention"],
            Some(("a", "05-retention", "fewer contexts")),
        );
        let problems = check(&[patched_row("05-retention", "fewer contexts")], &sources);
        assert!(
            problems
                .iter()
                .any(|p| p.contains("patches/cases.toml does not list for 05-retention")),
            "{problems:#?}"
        );
    }

    #[test]
    fn fails_on_a_patched_row_without_a_reason() {
        let mut row = patched_row("02-compaction", "x");
        row.reason = None;
        let problems = check(&[row], &patched_sources(&["02-compaction"], None));
        assert!(
            problems
                .iter()
                .any(|p| p.contains("a patched row needs patch and reason")),
            "{problems:#?}"
        );
    }

    #[test]
    fn fails_on_a_patched_row_with_no_patched_line() {
        one_problem(
            &[patched_row("02-compaction", "summary text")],
            &patched_sources(&["02-compaction"], None),
            "1 patched rows but 0 lines",
        );
    }

    #[test]
    fn fails_on_a_patched_line_with_no_patched_row() {
        let a = case(&[], "a", false, 1);
        let rows = [row(&a, State::Passing, Some("a::a"))];
        one_problem(
            &rows,
            &patched_sources(&[], Some(("a", "02-compaction", "summary text"))),
            "a patched line with no patched row",
        );
    }

    #[test]
    fn reads_the_patched_lines_and_the_series() {
        let text = "    // patched: keeps a: colon: 02-compaction-continuation: the summary continues the request\n";
        let lines: Vec<_> = PATCHED_LINE
            .captures_iter(text)
            .map(|m| (m[1].to_owned(), m[2].to_owned(), m[3].to_owned()))
            .collect();
        assert_eq!(
            lines,
            [(
                "keeps a: colon".to_owned(),
                "02-compaction-continuation".to_owned(),
                "the summary continues the request".to_owned()
            )]
        );
        let series = "# comment\n\n04-cache-retention.patch\n  06-hooks-each.patch # after 04\n";
        assert_eq!(
            series_names(series).collect::<Vec<_>>(),
            ["04-cache-retention.patch", "06-hooks-each.patch"]
        );
    }

    #[test]
    fn reads_the_skip_lines_of_a_test_file() {
        let text = "fn a() {}\n    // skip: keeps a: colon: js-only: Proxy traps have no Rust meaning\n// skip: b: out-of-scope: partial\n";
        let lines: Vec<_> = SKIP_LINE
            .captures_iter(text)
            .map(|m| (m[1].to_owned(), m[2].to_owned(), m[3].to_owned()))
            .collect();
        assert_eq!(
            lines,
            [
                (
                    "keeps a: colon".to_owned(),
                    "js-only".to_owned(),
                    "Proxy traps have no Rust meaning".to_owned()
                ),
                (
                    "b".to_owned(),
                    "out-of-scope".to_owned(),
                    "partial".to_owned()
                )
            ]
        );
    }
}
