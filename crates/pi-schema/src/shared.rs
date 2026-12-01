//! Port of packages/schema/src/shared.ts at upstream 0b251093e.
//!
//! Regular expressions shared across all compiled schemas while one still uses them: tool schemas repeat a few
//! patterns many times, and a compiled regex is large. The cache holds its values weakly and drops an entry once its
//! regex is dropped, so it keeps nothing alive.
//!
//! Deviations: the regex engine is `regress`, which implements ECMAScript regular expressions. Upstream's `WeakRef`
//! and `FinalizationRegistry` become `Weak` and the `Drop` of `SharedRegex`. An invalid pattern is an error
//! (`InvalidRegex`) where upstream's `RegExp` constructor throws a SyntaxError.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, Weak};

/// A compiled `pattern`, shared by source.
pub struct SharedRegex {
    source: String,
    re: regress::Regex,
}

impl SharedRegex {
    /// Whether the regex matches somewhere in `s`, as `RegExp.prototype.test` without the `g` flag.
    pub fn test(&self, s: &str) -> bool {
        self.re.find(s).is_some()
    }

    /// The pattern's source.
    pub fn source(&self) -> &str {
        &self.source
    }
}

impl std::fmt::Debug for SharedRegex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "/{}/", self.source)
    }
}

/// A `pattern` that is no valid regular expression, with or without the `u` flag.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Invalid regular expression: /{pattern}/: {reason}")]
pub struct InvalidRegex {
    pub pattern: String,
    pub reason: String,
}

/// The regular expression of a `pattern` source, shared by source. Patterns are ECMAScript regular expressions with
/// the `u` flag; a source that is invalid with it (some older schemas escape characters `u` rejects) compiles
/// without it.
pub fn shared_regex(source: &str) -> Result<Arc<SharedRegex>, InvalidRegex> {
    let hit = REGEXES.lock().expect("regex cache").get(source).and_then(Weak::upgrade);
    if let Some(hit) = hit {
        return Ok(hit);
    }
    let re = match regress::Regex::with_flags(source, "u") {
        Ok(re) => re,
        Err(_) => regress::Regex::with_flags(source, "").map_err(|error| InvalidRegex {
            pattern: source.to_string(),
            reason: error.to_string(),
        })?,
    };
    let shared = Arc::new(SharedRegex { source: source.to_string(), re });
    REGEXES.lock().expect("regex cache").insert(source.to_string(), Arc::downgrade(&shared));
    Ok(shared)
}

static REGEXES: LazyLock<Mutex<HashMap<String, Weak<SharedRegex>>>> = LazyLock::new(Default::default);

// The FinalizationRegistry's cleanup: the entry goes once its regex is gone, unless another took its place.
impl Drop for SharedRegex {
    fn drop(&mut self) {
        let mut regexes = REGEXES.lock().expect("regex cache");
        if regexes.get(&self.source).and_then(Weak::upgrade).is_none() {
            regexes.remove(&self.source);
        }
    }
}

/// The number of cached regular expressions (for tests).
pub fn shared_regex_count() -> usize {
    REGEXES.lock().expect("regex cache").len()
}

/// The number of cached regular expressions whose source starts with `prefix` (for tests, which run in parallel in
/// one process, so the total count also moves with other tests' schemas).
pub fn shared_regex_count_with_prefix(prefix: &str) -> usize {
    REGEXES.lock().expect("regex cache").keys().filter(|k| k.starts_with(prefix)).count()
}
