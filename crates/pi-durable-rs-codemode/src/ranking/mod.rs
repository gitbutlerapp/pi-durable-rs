//! The ranker behind tool discovery: Okapi BM25 over a tool's name, its description and parameters, and its
//! namespace's text, with Unicode word segmentation. Internal to the crate; hosts search through
//! [`search_catalog`](crate::discovery::search_catalog).

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use icu_normalizer::ComposingNormalizerBorrowed;
use icu_segmenter::WordSegmenter;
use icu_segmenter::options::WordBreakInvariantOptions;
use indexmap::{IndexMap, IndexSet};
use regex::Regex;
use serde_json::Value;

use crate::declarations::resolve_schema_ref;

/// A tool as the ranker sees it: its name, its text, and the text of its namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SearchDocument {
    pub(crate) name: String,
    /// Description and parameter names and descriptions; not the name, which the ranker reads from `name`.
    pub(crate) text: String,
    /// Name, description, and instructions of the tool's namespace.
    pub(crate) namespace_text: Option<String>,
}

/// Okapi BM25 (k1 1.2, b 0.75) over `text`, with the name and the namespace as separate fields: the names of the best
/// matches, best first; ties keep document order.
/// - A tool that matches more of the query's terms, in any field, ranks above one that matches fewer, whatever their
///   scores: for `screenshot window`, a tool whose description has both words beats `window` whose name has one.
/// - A query term in the name scores more than any number of mentions in the text.
/// - A tool whose whole local name (after the last `__`) is in the query gets a bonus worth one more match of every
///   query term, so among tools matching as many terms, `peekaboo app` finds `mcp__peekaboo__app` over tools that
///   only mention the words.
/// - A query that is exactly a tool's name, or its name after a `__`, ranks that tool first, before coverage.
///
/// Only `text` is length-normalized, so a long name or long namespace instructions do not lower a tool's score.
/// Leave `namespace_text` out when every document shares one namespace: its words would then match every document.
pub(crate) fn rank_documents(
    query: &str,
    documents: &[SearchDocument],
    limit: usize,
) -> Vec<String> {
    let query_terms: IndexSet<String> = tokenize(query).into_iter().collect();
    if query_terms.is_empty() || documents.is_empty() || limit == 0 {
        return Vec::new();
    }
    let indexed: Vec<IndexedDocument> = documents.iter().map(index_document).collect();
    let average_length = {
        let average = indexed
            .iter()
            .fold(0.0, |sum, document| sum + document.text_length as f64)
            / indexed.len() as f64;
        // 0 and NaN become 1.
        if average == 0.0 || average.is_nan() {
            1.0
        } else {
            average
        }
    };
    let idf: IndexMap<&str, f64> = query_terms
        .iter()
        .map(|term| {
            let frequency = indexed
                .iter()
                .filter(|document| {
                    document.name_terms.contains(term)
                        || document.text_counts.contains_key(term)
                        || document.namespace_terms.contains(term)
                })
                .count() as f64;
            let count = indexed.len() as f64;
            (
                term.as_str(),
                (1.0 + (count - frequency + 0.5) / (frequency + 0.5)).ln(),
            )
        })
        .collect();
    let full_name_bonus = idf.values().fold(0.0, |sum, value| sum + value);
    let exact_query = normalize_name(query);
    let mut matches: Vec<Match> = Vec::new();
    for document in &indexed {
        let norm = K1 * (1.0 - B + (B * document.text_length as f64) / average_length);
        let mut score = 0.0;
        let mut covered = 0usize;
        for term in &query_terms {
            let count = document.text_counts.get(term).copied().unwrap_or(0) as f64;
            let weight = (if document.name_terms.contains(term) {
                NAME_WEIGHT
            } else {
                0.0
            }) + (if document.namespace_terms.contains(term) {
                NAMESPACE_WEIGHT
            } else {
                0.0
            }) + (count * (K1 + 1.0)) / (count + norm);
            if weight > 0.0 {
                covered += 1;
            }
            score += idf[term.as_str()] * weight;
        }
        if score == 0.0 {
            continue;
        }
        let local = &document.local_name_terms;
        if !local.is_empty() && local.iter().all(|term| query_terms.contains(term)) {
            score += full_name_bonus;
        }
        matches.push(Match {
            name: &document.name,
            score,
            covered,
            exact: is_exact_name_query(&exact_query, &document.name),
        });
    }
    // A stable sort, as JavaScript's `Array.prototype.sort` is.
    matches.sort_by(|left, right| {
        right
            .exact
            .cmp(&left.exact)
            .then(right.covered.cmp(&left.covered))
            .then(
                right
                    .score
                    .partial_cmp(&left.score)
                    .unwrap_or(std::cmp::Ordering::Equal),
            )
    });
    matches
        .into_iter()
        .take(limit)
        .map(|matched| matched.name.to_owned())
        .collect()
}

/// One scored document in [`rank_documents`].
struct Match<'a> {
    name: &'a str,
    score: f64,
    covered: usize,
    exact: bool,
}

const K1: f64 = 1.2;

const B: f64 = 0.75;

/// A query term in the name counts this many times its IDF. The text part of a term is at most `K1 + 1` (2.2) times
/// its IDF and about 1 for a single mention, so a name match beats any number of mentions in the text.
const NAME_WEIGHT: f64 = 3.0;

/// A query term in the namespace text counts this many times its IDF. Every tool of the namespace shares it, so it helps
/// find the namespace but not the tool in it.
const NAMESPACE_WEIGHT: f64 = 0.5;

/// A document split into the fields the ranker weighs differently.
struct IndexedDocument {
    name: String,
    /// Terms of the name: `mcp`, `app`, `thread`, `read` for `mcp__app__thread_read`.
    name_terms: HashSet<String>,
    /// Terms of the name after its last `__`, the part models say: `thread`, `read`.
    local_name_terms: Vec<String>,
    text_counts: HashMap<String, usize>,
    text_length: usize,
    namespace_terms: HashSet<String>,
}

fn index_document(document: &SearchDocument) -> IndexedDocument {
    let mut text_counts: HashMap<String, usize> = HashMap::new();
    for term in tokenize(&document.text) {
        *text_counts.entry(term).or_insert(0) += 1;
    }
    // Split from the left: the last segment of `a___b` is `_b`, where `rsplit` would give `b`.
    let last_segment = document.name.split("__").last().unwrap_or("");
    let local_name_terms: IndexSet<String> = tokenize(last_segment).into_iter().collect();
    IndexedDocument {
        name: document.name.clone(),
        name_terms: tokenize(&document.name).into_iter().collect(),
        local_name_terms: local_name_terms.into_iter().collect(),
        text_length: text_counts.values().sum(),
        text_counts,
        namespace_terms: tokenize(document.namespace_text.as_deref().unwrap_or(""))
            .into_iter()
            .collect(),
    }
}

const STOP_WORDS: [&str; 21] = [
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in", "is", "it", "of", "on",
    "or", "that", "the", "this", "to", "with",
];

static LOWER_UPPER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("([a-z0-9])([A-Z])").expect("valid regex"));
static UPPER_RUN: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("([A-Z]+)([A-Z][a-z])").expect("valid regex"));
static NON_WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[^\p{L}\p{M}\p{N}]+").expect("valid regex"));
static PLAIN_ASCII: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("^[a-z0-9 ]*$").expect("valid regex"));
static ASCII_WORD: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("^[a-z0-9]+$").expect("valid regex"));
static SIBILANT_PLURAL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new("(ches|shes|sses|xes|zes)$").expect("valid regex"));

/// Unicode word segmentation with identifier boundaries and English stop words/singular forms.
pub(crate) fn tokenize(text: &str) -> Vec<String> {
    let composed = ComposingNormalizerBorrowed::new_nfc().normalize(text);
    let split = LOWER_UPPER.replace_all(&composed, "$1 $2");
    let split = UPPER_RUN.replace_all(&split, "$1 $2");
    let lowered = split.to_lowercase();
    let normalized = NON_WORD.replace_all(&lowered, " ");
    // The segmenter costs about 15 times a split. Plain ASCII splits into the same words at spaces, so only other
    // text, such as Chinese written without spaces, goes through it.
    let words: Vec<&str> = if PLAIN_ASCII.is_match(&normalized) {
        normalized.split(' ').collect()
    } else {
        segment_words(&normalized)
    };
    words
        .into_iter()
        .filter(|word| !word.is_empty() && !STOP_WORDS.contains(word))
        .map(|word| {
            if ASCII_WORD.is_match(word) {
                stem(word)
            } else {
                word.to_owned()
            }
        })
        .collect()
}

/// The segments of `text` between Unicode word boundaries: a word-like segment as it is, any other as `""`.
fn segment_words(text: &str) -> Vec<&str> {
    let segmenter = WordSegmenter::new_dictionary(WordBreakInvariantOptions::default());
    let mut words = Vec::new();
    let mut start = 0;
    for (end, word_type) in segmenter.segment_str(text).iter_with_word_type() {
        if end == 0 {
            continue;
        }
        words.push(if word_type.is_word_like() {
            &text[start..end]
        } else {
            ""
        });
        start = end;
    }
    words
}

/// Naive singular form, so `issues` matches `issue` and `searches` matches `search`.
fn stem(term: &str) -> String {
    // `term` is ASCII, so byte lengths are JavaScript lengths.
    if term.len() > 4 && term.ends_with("ies") {
        return format!("{}y", &term[..term.len() - 3]);
    }
    if term.len() > 4 && SIBILANT_PLURAL.is_match(term) {
        return term[..term.len() - 2].to_owned();
    }
    if term.len() > 3 && term.ends_with('s') && !term.ends_with("ss") {
        return term[..term.len() - 1].to_owned();
    }
    term.to_owned()
}

/// Lowercase with characters invalid in script identifiers as `_`, so `dev-radius` matches `dev_radius`.
fn normalize_name(name: &str) -> String {
    let mut normalized = String::new();
    for character in pi_durable_rs_js::trim(name).to_lowercase().chars() {
        if matches!(character, 'a'..='z' | '0'..='9' | '_' | '$') {
            normalized.push(character);
        } else {
            // One `_` per UTF-16 code unit, so a character outside the Basic Multilingual Plane becomes `__`, as in pi.
            for _ in 0..character.len_utf16() {
                normalized.push('_');
            }
        }
    }
    normalized
}

/// Whether the whole query is the tool's name: its full name or a suffix after a `__` separator, so `thread_read` and
/// `app__thread_read` both name `mcp__app__thread_read`.
fn is_exact_name_query(query: &str, name: &str) -> bool {
    let normalized = normalize_name(name);
    normalized == query || normalized.ends_with(&format!("__{query}"))
}

/// Search text of a tool: its description and its parameters' names and descriptions, following local `$ref`s. The
/// ranker reads the name from the document's `name`.
pub(crate) fn tool_search_text(description: Option<&str>, input_schema: Option<&Value>) -> String {
    let mut parts = vec![description.unwrap_or("").to_owned()];
    if let Some(schema) = input_schema {
        let mut seen = HashSet::from([std::ptr::from_ref(schema)]);
        schema_text(Some(schema), schema, &mut parts, &mut seen);
    }
    parts
        .into_iter()
        .filter(|part| !pi_durable_rs_js::trim(part).is_empty())
        .collect::<Vec<_>>()
        .join(" ")
}

/// Schema descriptions and property names, recursively, following local `$ref`s into `root`. `seen` holds the
/// subschemas already reached through a reference, so recursive and shared definitions are read once, and
/// definitions no property references are not read.
fn schema_text<'a>(
    schema: Option<&'a Value>,
    root: &'a Value,
    parts: &mut Vec<String>,
    seen: &mut HashSet<*const Value>,
) {
    let Some(Value::Object(schema)) = schema else {
        return;
    };
    if let Some(Value::String(reference)) = schema.get("$ref")
        && let Some(target) = resolve_schema_ref(reference, root)
        && target.is_object()
        && seen.insert(std::ptr::from_ref(target))
    {
        schema_text(Some(target), root, parts, seen);
    }
    if let Some(Value::String(description)) = schema.get("description") {
        parts.push(description.clone());
    }
    if let Some(Value::Object(properties)) = schema.get("properties") {
        for (name, property) in pi_durable_rs_js::object_entries(properties) {
            parts.push(name.clone());
            schema_text(Some(property), root, parts, seen);
        }
    }
    schema_text(schema.get("items"), root, parts, seen);
    for key in ["anyOf", "oneOf", "allOf"] {
        if let Some(Value::Array(variants)) = schema.get(key) {
            for variant in variants {
                schema_text(Some(variant), root, parts, seen);
            }
        }
    }
}

#[cfg(test)]
mod tests;
