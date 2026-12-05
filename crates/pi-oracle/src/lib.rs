//! Runs upstream TypeScript at the pin for differential tests (dev-only).
//!
//! `Oracle::shared()` starts one Node process per test process, `oracle/runner.mjs`, on the upstream build that
//! `scripts/oracle-build.sh` leaves in `<main checkout>/.cache/upstream/<pin>/`, and `call` runs one export there:
//!
//! ```ignore
//! let oracle = pi_oracle::Oracle::shared();
//! let text = oracle.call("", "JSON.stringify", &[json!({"a": 1e21})])?;
//! let same = oracle.call("@earendil-works/pi-schema", "equal", &[json!([1]), json!([1])])?;
//! ```
//!
//! `module` and `export` mean what `oracle/runner.mjs` says. Values cross as JSON in the runner's codec: what JSON
//! can't hold (undefined, NaN, the infinities, -0, bigint) is a tagged object, `{"$oracle": "undefined"}` and so on.
//! [`call`](Oracle::call) takes and returns that wire form; [`JsValue`] converts it to and from a typed value, and
//! [`call_js`](Oracle::call_js) does both. Only dev-dependencies use this crate: it needs Node, which the port allows
//! only in tests.

use std::collections::HashMap;
use std::fmt;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::{Map, Value, json};

/// The marker `oracle/runner.mjs` puts before every reply line on stdout; other lines are upstream output.
const REPLY_PREFIX: &str = "@@oracle ";
/// The tag key of the runner's codec.
const TAG: &str = "$oracle";
/// How long one call may take before the test fails instead of hanging.
const CALL_TIMEOUT: Duration = Duration::from_secs(120);

/// Why a call to the oracle failed.
#[derive(Debug, Clone, thiserror::Error)]
pub enum OracleError {
    /// The upstream build is not there: `scripts/oracle-build.sh` makes it.
    #[error("upstream build missing at {}: run scripts/oracle-build.sh", .cache.display())]
    Missing { cache: PathBuf },
    /// Node could not be started.
    #[error(
        "cannot start the oracle runner ({node}): {reason}; run the tests in the dev shell (. scripts/dev-env.sh)"
    )]
    Start { node: String, reason: String },
    /// The runner process ended, or never answered.
    #[error("the oracle runner {0}")]
    Runner(String),
    /// The JavaScript call threw.
    #[error("{0}")]
    Thrown(Box<JsError>),
}

/// What a JavaScript call threw, as the runner encodes it.
#[derive(Debug, Clone, PartialEq)]
pub struct JsError {
    /// `error.name`, such as `TypeError`, or empty when the thrown value is not an `Error`.
    pub name: String,
    /// `error.message`, or empty when the thrown value is not an `Error`.
    pub message: String,
    /// The error's own enumerable properties (`code`, `path`, ...) in the wire form.
    pub props: Map<String, Value>,
    /// The whole encoded error in the wire form, `cause` and a thrown non-`Error` value included.
    pub raw: Value,
}

impl fmt::Display for JsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.name.is_empty() && self.message.is_empty() {
            write!(f, "JavaScript threw {}", self.raw)
        } else {
            write!(f, "{}: {}", self.name, self.message)
        }
    }
}

impl JsError {
    fn from_wire(raw: Value) -> Self {
        let text = |key: &str| {
            raw.get(key)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let is_error = raw.get(TAG).and_then(Value::as_str) == Some("Error");
        Self {
            name: if is_error {
                text("name")
            } else {
                String::new()
            },
            message: if is_error {
                text("message")
            } else {
                String::new()
            },
            props: raw
                .get("props")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default(),
            raw,
        }
    }
}

/// A JavaScript value as the runner's codec carries it. Object keys keep their order.
#[derive(Debug, Clone, PartialEq)]
pub enum JsValue {
    Undefined,
    Null,
    Bool(bool),
    Number(f64),
    /// A bigint, as its decimal digits with an optional leading `-`.
    BigInt(String),
    String(String),
    Array(Vec<JsValue>),
    Object(Vec<(String, JsValue)>),
    /// A value plain JSON has no form for (Map, Set, Uint8Array, Error, function, symbol), in the wire form.
    Other(Value),
}

impl JsValue {
    /// Decodes the wire form.
    pub fn from_wire(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(b) => Self::Bool(*b),
            // serde_json reads every JSON number as the f64 JavaScript would, except integers past 2^53, which it
            // keeps as u64 or i64; `as_f64` rounds those as JavaScript does.
            Value::Number(n) => Self::Number(n.as_f64().unwrap_or(f64::NAN)),
            Value::String(s) => Self::String(s.clone()),
            Value::Array(items) => Self::Array(items.iter().map(Self::from_wire).collect()),
            Value::Object(map) => match map.get(TAG) {
                None => Self::Object(
                    map.iter()
                        .map(|(k, v)| (k.clone(), Self::from_wire(v)))
                        .collect(),
                ),
                Some(tag) => match tag.as_str().unwrap_or_default() {
                    "undefined" => Self::Undefined,
                    "NaN" => Self::Number(f64::NAN),
                    "Infinity" => Self::Number(f64::INFINITY),
                    "-Infinity" => Self::Number(f64::NEG_INFINITY),
                    "-0" => Self::Number(-0.0),
                    "bigint" => Self::BigInt(
                        map.get("value")
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_owned(),
                    ),
                    "object" => Self::Object(
                        map.get("entries")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter_map(|entry| {
                                let key = entry.get(0)?.as_str()?.to_owned();
                                Some((key, Self::from_wire(entry.get(1)?)))
                            })
                            .collect(),
                    ),
                    _ => Self::Other(value.clone()),
                },
            },
        }
    }

    /// Encodes into the wire form.
    pub fn to_wire(&self) -> Value {
        match self {
            Self::Undefined => undefined(),
            Self::Null => Value::Null,
            Self::Bool(b) => Value::Bool(*b),
            Self::Number(n) => number(*n),
            Self::BigInt(digits) => json!({ TAG: "bigint", "value": digits }),
            Self::String(s) => Value::String(s.clone()),
            Self::Array(items) => Value::Array(items.iter().map(Self::to_wire).collect()),
            Self::Object(entries) => {
                if entries.iter().any(|(k, _)| k == TAG) {
                    let entries: Vec<Value> = entries
                        .iter()
                        .map(|(k, v)| json!([k, v.to_wire()]))
                        .collect();
                    json!({ TAG: "object", "entries": entries })
                } else {
                    Value::Object(
                        entries
                            .iter()
                            .map(|(k, v)| (k.clone(), v.to_wire()))
                            .collect(),
                    )
                }
            }
            Self::Other(value) => value.clone(),
        }
    }
}

/// `undefined` in the wire form.
pub fn undefined() -> Value {
    json!({ TAG: "undefined" })
}

/// A JavaScript number in the wire form: plain JSON when finite and not -0, else a tag.
pub fn number(n: f64) -> Value {
    if n.is_nan() {
        json!({ TAG: "NaN" })
    } else if n == f64::INFINITY {
        json!({ TAG: "Infinity" })
    } else if n == f64::NEG_INFINITY {
        json!({ TAG: "-Infinity" })
    } else if n == 0.0 && n.is_sign_negative() {
        json!({ TAG: "-0" })
    } else {
        // Integral values cross as integers so the wire text is what JSON.stringify would write for them.
        if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 {
            #[allow(clippy::cast_possible_truncation)]
            return Value::from(n as i64);
        }
        Value::from(n)
    }
}

/// A bigint in the wire form, from its decimal digits.
pub fn bigint(digits: impl Into<String>) -> Value {
    json!({ TAG: "bigint", "value": digits.into() })
}

/// The Node process that runs upstream code, shared by the tests of one test process.
pub struct Oracle {
    cache: PathBuf,
    runner: OnceLock<Result<Runner, OracleError>>,
}

struct Runner {
    stdin: Mutex<ChildStdin>,
    pending: Arc<Mutex<Pending>>,
    next_id: AtomicU64,
    // Kept so the process handle lives as long as the runner; the process ends when this test process closes stdin.
    _child: Child,
}

#[derive(Default)]
struct Pending {
    waiting: HashMap<u64, mpsc::Sender<Reply>>,
    /// Set once stdout closed: why no more replies come.
    ended: Option<String>,
}

type Reply = Result<Value, Value>;

impl Oracle {
    /// The oracle of this test process, on the upstream build at the pin. It starts the runner on the first call; if
    /// that fails, every call returns the same error.
    pub fn shared() -> &'static Oracle {
        static SHARED: OnceLock<Oracle> = OnceLock::new();
        SHARED.get_or_init(|| Oracle::new(default_cache()))
    }

    /// An oracle on the upstream build in `cache`, a directory `scripts/oracle-build.sh` made.
    pub fn new(cache: impl Into<PathBuf>) -> Self {
        Self {
            cache: cache.into(),
            runner: OnceLock::new(),
        }
    }

    /// The upstream build this oracle runs.
    pub fn cache(&self) -> &Path {
        &self.cache
    }

    /// Calls `export` of `module` with `args`, all in the wire form, and returns what it returned or threw.
    pub fn call(&self, module: &str, export: &str, args: &[Value]) -> Result<Value, OracleError> {
        let runner = self
            .runner
            .get_or_init(|| Runner::start(&self.cache))
            .as_ref()
            .map_err(Clone::clone)?;
        runner.call(module, export, args)
    }

    /// [`call`](Self::call) with typed values.
    pub fn call_js(
        &self,
        module: &str,
        export: &str,
        args: &[JsValue],
    ) -> Result<JsValue, OracleError> {
        let args: Vec<Value> = args.iter().map(JsValue::to_wire).collect();
        self.call(module, export, &args)
            .map(|value| JsValue::from_wire(&value))
    }
}

impl Runner {
    fn start(cache: &Path) -> Result<Self, OracleError> {
        if !cache.join(".built").is_file() {
            return Err(OracleError::Missing {
                cache: cache.to_owned(),
            });
        }
        let node = std::env::var("PI_ORACLE_NODE").unwrap_or_else(|_| "node".to_owned());
        let script = workspace_root().join("oracle/runner.mjs");
        let mut child = Command::new(&node)
            .arg(&script)
            .arg(cache)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(|e| OracleError::Start {
                node: node.clone(),
                reason: e.to_string(),
            })?;
        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let pending = Arc::new(Mutex::new(Pending::default()));
        let reader = Arc::clone(&pending);
        std::thread::Builder::new()
            .name("pi-oracle-reader".to_owned())
            .spawn(move || read_replies(BufReader::new(stdout), &reader))
            .map_err(|e| OracleError::Start {
                node,
                reason: e.to_string(),
            })?;
        Ok(Self {
            stdin: Mutex::new(stdin),
            pending,
            next_id: AtomicU64::new(1),
            _child: child,
        })
    }

    fn call(&self, module: &str, export: &str, args: &[Value]) -> Result<Value, OracleError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel();
        {
            let mut pending = self.pending.lock();
            if let Some(reason) = &pending.ended {
                return Err(OracleError::Runner(reason.clone()));
            }
            pending.waiting.insert(id, tx);
        }
        let request = json!({ "id": id, "module": module, "export": export, "args": args });
        let mut line = serde_json::to_string(&request).expect("a JSON value serializes");
        line.push('\n');
        let written = {
            let mut stdin = self.stdin.lock();
            stdin
                .write_all(line.as_bytes())
                .and_then(|()| stdin.flush())
        };
        if let Err(e) = written {
            self.pending.lock().waiting.remove(&id);
            return Err(OracleError::Runner(format!("does not take requests: {e}")));
        }
        match rx.recv_timeout(CALL_TIMEOUT) {
            Ok(Ok(value)) => Ok(value),
            Ok(Err(error)) => Err(OracleError::Thrown(Box::new(JsError::from_wire(error)))),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.pending.lock().waiting.remove(&id);
                Err(OracleError::Runner(format!(
                    "did not answer {module} {export} within {}s",
                    CALL_TIMEOUT.as_secs()
                )))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let reason = self
                    .pending
                    .lock()
                    .ended
                    .clone()
                    .unwrap_or_else(|| "exited".to_owned());
                Err(OracleError::Runner(reason))
            }
        }
    }
}

/// Hands each reply to its waiting call, and passes the lines upstream code printed to stderr.
fn read_replies(stdout: impl BufRead, pending: &Mutex<Pending>) {
    let mut ended = "exited (its stderr above says why)".to_owned();
    for line in stdout.lines() {
        let line = match line {
            Ok(line) => line,
            Err(e) => {
                ended = format!("stdout failed: {e}");
                break;
            }
        };
        let Some(reply) = line.strip_prefix(REPLY_PREFIX) else {
            eprintln!("{line}");
            continue;
        };
        let reply: Value = match serde_json::from_str(&lone_surrogates_replaced(reply)) {
            Ok(reply) => reply,
            Err(e) => {
                ended = format!("sent a reply that is not JSON ({e}): {reply}");
                break;
            }
        };
        let Some(id) = reply.get("id").and_then(Value::as_u64) else {
            // A request the runner could not parse has no id; nobody waits on it by id.
            eprintln!("oracle: reply without id: {reply}");
            continue;
        };
        let Some(tx) = pending.lock().waiting.remove(&id) else {
            continue;
        };
        let ok = reply.get("ok").and_then(Value::as_bool) == Some(true);
        let mut reply = reply;
        let result = if ok {
            Ok(reply
                .get_mut("value")
                .map(Value::take)
                .unwrap_or(Value::Null))
        } else {
            Err(reply
                .get_mut("error")
                .map(Value::take)
                .unwrap_or(Value::Null))
        };
        let _ = tx.send(result);
    }
    let mut pending = pending.lock();
    pending.ended = Some(ended);
    // Dropping the senders wakes every waiting call with the reason above.
    pending.waiting.clear();
}

/// JSON text with every escaped lone surrogate as `\ufffd`, the rule for comparing JavaScript strings with Rust ones
/// (PORTING.md, "Deviations from upstream"). `JSON.stringify` writes a string that holds a lone surrogate, such as
/// `"a😀".slice(0, 2)`, with the escape `"a\ud83d"`. serde_json rejects that escape, and a Rust string could not hold
/// it anyway; this gives `"a\ufffd"`, as the Rust code that cuts the same string gives `"a\u{FFFD}"`. Escaped pairs,
/// escaped backslashes and the rest of the text stay as they are.
///
/// The oracle's reply reader applies it to every reply. A test applies it to JSON text an adapter returns as a string,
/// before it parses that text.
pub fn lone_surrogates_replaced(text: &str) -> String {
    let unit = |s: &str, at: usize| -> Option<u16> {
        let hex = s.get(at..at + 6)?;
        hex.strip_prefix("\\u")
            .and_then(|hex| u16::from_str_radix(hex, 16).ok())
    };
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        let escape = &rest[at..];
        match unit(escape, 0) {
            Some(0xd800..=0xdbff) => match unit(escape, 6) {
                Some(0xdc00..=0xdfff) => {
                    out.push_str(&escape[..12]);
                    rest = &escape[12..];
                }
                _ => {
                    out.push_str("\\ufffd");
                    rest = &escape[6..];
                }
            },
            Some(0xdc00..=0xdfff) => {
                out.push_str("\\ufffd");
                rest = &escape[6..];
            }
            _ => {
                // Any other escape is two characters, or six for \uXXXX. One that is not JSON, such as a backslash
                // that ends the text, stays as it is for serde_json to reject.
                let len = match escape[1..].chars().next() {
                    Some('u') => 6,
                    Some(next) => 1 + next.len_utf8(),
                    None => 1,
                };
                let kept = escape.get(..len).unwrap_or(escape);
                out.push_str(kept);
                rest = &escape[kept.len()..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// The workspace this crate is built in: the main checkout or a slot.
fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap_or_else(|_| Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
}

/// `PI_ORACLE_CACHE`, else `<main checkout>/.cache/upstream/<key>`, where every slot shares one build: the pin with
/// the TypeScript patches `patches/series` lists (`build_key`).
fn default_cache() -> PathBuf {
    if let Some(cache) = std::env::var_os("PI_ORACLE_CACHE")
        && !cache.is_empty()
    {
        return PathBuf::from(cache);
    }
    let root = workspace_root();
    main_checkout(&root)
        .join(".cache/upstream")
        .join(build_key(&root))
}

/// The directory name of the oracle's build, as scripts/oracle-cache.sh computes it: the pin when `patches/series`
/// lists no patch, else `<pin>-patched-<hash>`, where the hash is the first 12 hex digits of the SHA-256 of each listed
/// patch's name, a newline and its bytes, in series order. A slot whose series adds a patch so gets a build of its own.
fn build_key(root: &Path) -> String {
    build_key_of(
        root,
        &std::fs::read_to_string(root.join("patches/series")).unwrap_or_default(),
    )
}

/// `build_key` with the text of another series file, as `scripts/oracle-cache.sh --series <file>`.
fn build_key_of(root: &Path, series: &str) -> String {
    use sha2::{Digest, Sha256};
    let pin = pin(root);
    let names: Vec<&str> = series
        .lines()
        .map(|line| line.split('#').next().unwrap_or_default().trim())
        .filter(|line| !line.is_empty())
        .collect();
    if names.is_empty() {
        return pin;
    }
    let mut hasher = Sha256::new();
    for name in names {
        hasher.update(name.as_bytes());
        hasher.update(b"\n");
        // A missing patch hashes as empty; scripts/oracle-build.sh refuses to build it, so the build is missing.
        hasher.update(std::fs::read(root.join("patches/ts").join(name)).unwrap_or_default());
    }
    let hash = hex::encode(hasher.finalize());
    format!("{pin}-patched-{}", &hash[..12])
}

/// The main checkout: `root` itself, or for a git worktree (a slot) the directory holding the common git directory.
fn main_checkout(root: &Path) -> PathBuf {
    let dot_git = root.join(".git");
    if dot_git.is_dir() {
        return root.to_owned();
    }
    // A worktree's .git file says `gitdir: <main>/.git/worktrees/<name>`, and that directory's commondir file points
    // to <main>/.git.
    let common = std::fs::read_to_string(&dot_git).ok().and_then(|text| {
        let gitdir = PathBuf::from(text.trim().strip_prefix("gitdir:")?.trim());
        let gitdir = if gitdir.is_absolute() {
            gitdir
        } else {
            root.join(gitdir)
        };
        let commondir = std::fs::read_to_string(gitdir.join("commondir")).ok()?;
        let common = PathBuf::from(commondir.trim());
        let common = if common.is_absolute() {
            common
        } else {
            gitdir.join(common)
        };
        common.canonicalize().ok()
    });
    match common.as_deref().and_then(Path::parent) {
        Some(main) => main.to_owned(),
        None => root.to_owned(),
    }
}

/// The upstream commit the port follows, the `commit = "..."` line of the `[pin]` table of sync/state.toml, as
/// scripts/upstream.sh reads it.
fn pin(root: &Path) -> String {
    std::fs::read_to_string(root.join("sync/state.toml"))
        .ok()
        .and_then(|text| {
            text.lines()
                .skip_while(|line| line.trim() != "[pin]")
                .skip(1)
                .take_while(|line| !line.starts_with('['))
                .find_map(|line| {
                    Some(
                        line.strip_prefix("commit = \"")?
                            .strip_suffix('"')?
                            .to_owned(),
                    )
                })
        })
        .unwrap_or_else(|| "unknown-pin".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pretty_assertions::assert_eq;

    fn oracle() -> &'static Oracle {
        Oracle::shared()
    }

    #[test]
    fn json_stringify_formats_numbers_as_javascript_does() {
        let value = json!({ "b": [1, 2.5, 1e21, 1e-7, 0.1], "a": "x\u{2028}\"" });
        let text = oracle().call("", "JSON.stringify", &[value]).unwrap();
        assert_eq!(
            text,
            json!("{\"b\":[1,2.5,1e+21,1e-7,0.1],\"a\":\"x\u{2028}\\\"\"}")
        );
    }

    #[test]
    fn json_stringify_drops_undefined_and_writes_non_finite_as_null() {
        let value = json!({ "u": undefined(), "n": number(f64::NAN), "z": number(-0.0), "i": [number(f64::INFINITY), undefined()] });
        let text = oracle().call("", "JSON.stringify", &[value]).unwrap();
        assert_eq!(text, json!("{\"n\":null,\"z\":0,\"i\":[null,null]}"));
    }

    #[test]
    fn a_lone_surrogate_in_a_reply_reads_as_u_fffd() {
        // "\ud83d" alone, "\ude00" alone, a pair, and a pair cut between two strings.
        let value = oracle()
            .call("", "String.fromCharCode", &[json!(0xd83d), json!(0x61)])
            .unwrap();
        assert_eq!(value, json!("\u{fffd}a"));
        let value = oracle()
            .call(
                "",
                "Array.of",
                &[
                    json!("a😀b"),
                    oracle()
                        .call("", "String.fromCharCode", &[json!(0xde00)])
                        .unwrap(),
                ],
            )
            .unwrap();
        assert_eq!(value, json!(["a😀b", "\u{fffd}"]));
        // The runner still answers after such a reply.
        let text = oracle().call("", "JSON.stringify", &[json!(1)]).unwrap();
        assert_eq!(text, json!("1"));
    }

    #[test]
    fn lone_surrogates_replaced_keeps_pairs_and_other_escapes() {
        let cases = [
            (r#""a\ud83d""#, r#""a\ufffd""#),
            (r#""\ude00b""#, r#""\ufffdb""#),
            (r#""\ud83d\ude00""#, r#""\ud83d\ude00""#),
            (r#""\ud83d\ud83d\ude00""#, r#""\ufffd\ud83d\ude00""#),
            (r#""\\ud83d""#, r#""\\ud83d""#),
            (r#""\\\ud83d""#, r#""\\\ufffd""#),
            (r#""\ud83d\n\u0041""#, r#""\ufffd\n\u0041""#),
            (r#"{"\udfff":1}"#, r#"{"\ufffd":1}"#),
        ];
        for (text, replaced) in cases {
            assert_eq!(lone_surrogates_replaced(text), replaced, "{text}");
        }
    }

    #[test]
    fn pi_schema_equal_compares_values_deeply() {
        let schema = "@earendil-works/pi-schema";
        assert_eq!(
            oracle()
                .call(
                    schema,
                    "equal",
                    &[json!({"a": [1, {"b": 2}]}), json!({"a": [1, {"b": 2}]})]
                )
                .unwrap(),
            json!(true)
        );
        assert_eq!(
            oracle()
                .call(schema, "equal", &[json!({"a": 1}), json!({"a": 2})])
                .unwrap(),
            json!(false)
        );
    }

    #[test]
    fn pi_schema_builders_return_json_schema() {
        let schema = oracle()
            .call("@earendil-works/pi-schema", "str", &[])
            .unwrap();
        assert_eq!(schema, json!({ "type": "string" }));
    }

    #[test]
    fn codec_round_trips_values_json_cannot_hold() {
        let values = vec![
            JsValue::Undefined,
            JsValue::Number(f64::INFINITY),
            JsValue::Number(f64::NEG_INFINITY),
            JsValue::Number(-0.0),
            JsValue::BigInt("-123456789012345678901234567890".to_owned()),
            JsValue::Object(vec![
                ("$oracle".to_owned(), JsValue::Null),
                ("x".to_owned(), JsValue::Undefined),
            ]),
        ];
        let back = oracle().call_js("", "Array.of", &values).unwrap();
        assert_eq!(back, JsValue::Array(values));
        let nan = oracle()
            .call_js("", "Number.parseFloat", &[JsValue::String("x".to_owned())])
            .unwrap();
        assert!(matches!(nan, JsValue::Number(n) if n.is_nan()));
        let negative_zero = oracle()
            .call_js("", "Math.round", &[JsValue::Number(-0.4)])
            .unwrap();
        assert!(matches!(negative_zero, JsValue::Number(n) if n == 0.0 && n.is_sign_negative()));
    }

    #[test]
    fn calls_run_concurrently_from_many_threads() {
        let threads: Vec<_> = (0..8)
            .map(|t| {
                std::thread::spawn(move || {
                    for i in 0..50 {
                        let n = t * 1000 + i;
                        let text = oracle().call("", "String", &[json!(n)]).unwrap();
                        assert_eq!(text, json!(n.to_string()));
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }

    #[test]
    fn thrown_errors_keep_name_message_and_props() {
        let err = oracle().call("", "JSON.parse", &[json!("{")]).unwrap_err();
        let OracleError::Thrown(error) = err else {
            panic!("expected a thrown error, got {err}")
        };
        assert_eq!(error.name, "SyntaxError");
        assert!(error.message.contains("JSON"), "{}", error.message);
        let err = oracle()
            .call("@earendil-works/pi-schema", "no_such_export", &[])
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Error: oracle: @earendil-works/pi-schema has no export no_such_export"
        );
    }

    #[test]
    fn a_missing_build_says_how_to_make_it() {
        let dir = tempfile::tempdir().unwrap();
        let oracle = Oracle::new(dir.path().join("nope"));
        let err = oracle.call("", "JSON.stringify", &[json!(1)]).unwrap_err();
        assert!(matches!(err, OracleError::Missing { .. }));
        assert!(
            err.to_string()
                .ends_with("nope: run scripts/oracle-build.sh"),
            "{err}"
        );
    }

    #[test]
    fn the_shared_cache_is_in_the_main_checkout() {
        let cache = default_cache();
        if std::env::var_os("PI_ORACLE_CACHE").is_none_or(|c| c.is_empty()) {
            assert!(
                cache.ends_with(Path::new(".cache/upstream").join(build_key(&workspace_root()))),
                "{}",
                cache.display()
            );
            assert!(main_checkout(&workspace_root()).join(".git").is_dir());
        }
    }

    #[test]
    fn the_build_key_is_the_one_oracle_cache_sh_prints() {
        let root = workspace_root();
        let printed = |args: &[&str]| {
            let output = std::process::Command::new("bash")
                .arg(root.join("scripts/oracle-cache.sh"))
                .args(args)
                .current_dir(&root)
                .env_remove("PI_ORACLE_CACHE")
                .output()
                .expect("run scripts/oracle-cache.sh");
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let printed = String::from_utf8(output.stdout).unwrap();
            Path::new(printed.trim())
                .file_name()
                .unwrap()
                .to_string_lossy()
                .into_owned()
        };
        assert_eq!(printed(&[]), build_key(&root));
        let all = std::fs::read_to_string(root.join("patches/series-all")).unwrap();
        assert_eq!(
            printed(&["--series", "patches/series-all"]),
            build_key_of(&root, &all)
        );
        assert!(build_key_of(&root, &all).contains("-patched-"));
    }

    #[test]
    fn a_series_of_patches_gets_a_build_of_its_own() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("sync")).unwrap();
        std::fs::write(
            dir.path().join("sync/state.toml"),
            "[pin]\ncommit = \"abc\"\ndate = \"x\"\n\n[crates]\nchord = \"def\"\n",
        )
        .unwrap();
        assert_eq!(build_key(dir.path()), "abc");
        std::fs::create_dir_all(dir.path().join("patches/ts")).unwrap();
        std::fs::write(dir.path().join("patches/series"), "# none yet\n\n").unwrap();
        assert_eq!(build_key(dir.path()), "abc");
        std::fs::write(dir.path().join("patches/ts/01-a.patch"), "x").unwrap();
        std::fs::write(dir.path().join("patches/series"), "01-a.patch # first\n").unwrap();
        // sha256("01-a.patch\nx")
        let key = build_key(dir.path());
        assert!(
            key.starts_with("abc-patched-") && key.len() == "abc-patched-".len() + 12,
            "{key}"
        );
        std::fs::write(dir.path().join("patches/ts/01-a.patch"), "y").unwrap();
        assert_ne!(build_key(dir.path()), key);
    }
}
