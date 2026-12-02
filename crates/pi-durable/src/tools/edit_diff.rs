//! Port of packages/durable/src/tools/edit-diff.ts at upstream 0b251093e.
//!
//! Shared diff computation utilities for the edit and similar tools.
//!
//! Deviations from upstream:
//! - The `diff` package 8.0.4 is ported here, as far as this file uses it: `diff_lines` is its `diffLines` with
//!   base.js's Myers search and tie-breaking, and `generate_unified_patch` formats the change objects as
//!   `createTwoFilesPatch(..., { headerOptions: FILE_HEADERS_ONLY })` does.
//! - Match offsets (`index`, `matchLength`, `matchIndex`) are UTF-8 byte offsets, not UTF-16 code units. They only
//!   slice and compare positions within one string, which gives the same results in either unit.
//! - The thrown `Error`s are [`EditDiffError`], with upstream's messages. `normalize("NFKC")` is `icu_normalizer`.
//! - `generateDiffString` returns a [`DiffStringResult`]; default parameters are `Option`s.

use std::borrow::Cow;

/// `new Error(message)` from the edit helpers.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct EditDiffError {
    pub message: String,
}

impl EditDiffError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineEnding {
    /// `"\r\n"`
    Crlf,
    /// `"\n"`
    Lf,
}

pub fn detect_line_ending(content: &str) -> LineEnding {
    let crlf_idx = content.find("\r\n");
    let lf_idx = content.find('\n');
    let Some(lf_idx) = lf_idx else {
        return LineEnding::Lf;
    };
    let Some(crlf_idx) = crlf_idx else {
        return LineEnding::Lf;
    };
    if crlf_idx < lf_idx {
        LineEnding::Crlf
    } else {
        LineEnding::Lf
    }
}

pub fn normalize_to_lf(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

pub fn restore_line_endings(text: &str, ending: LineEnding) -> String {
    match ending {
        LineEnding::Crlf => text.replace('\n', "\r\n"),
        LineEnding::Lf => text.to_owned(),
    }
}

/// JavaScript's whitespace and line terminators, which `String.prototype.trimEnd` strips.
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\u{9}' | '\u{a}' | '\u{b}' | '\u{c}' | '\u{d}' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// Normalize text for fuzzy matching. Applies progressive transformations:
/// - Strip trailing whitespace from each line
/// - Normalize smart quotes to ASCII equivalents
/// - Normalize Unicode dashes/hyphens to ASCII hyphen
/// - Normalize special Unicode spaces to regular space
pub fn normalize_for_fuzzy_match(text: &str) -> String {
    let nfkc = icu_normalizer::ComposingNormalizerBorrowed::new_nfkc().normalize(text);
    nfkc
        // Strip trailing whitespace per line
        .split('\n')
        .map(|line| line.trim_end_matches(is_js_whitespace))
        .collect::<Vec<_>>()
        .join("\n")
        .chars()
        .map(|c| match c {
            // Smart single quotes → '
            '\u{2018}' | '\u{2019}' | '\u{201A}' | '\u{201B}' => '\'',
            // Smart double quotes → "
            '\u{201C}' | '\u{201D}' | '\u{201E}' | '\u{201F}' => '"',
            // Various dashes/hyphens → -
            // U+2010 hyphen, U+2011 non-breaking hyphen, U+2012 figure dash,
            // U+2013 en-dash, U+2014 em-dash, U+2015 horizontal bar, U+2212 minus
            '\u{2010}' | '\u{2011}' | '\u{2012}' | '\u{2013}' | '\u{2014}' | '\u{2015}'
            | '\u{2212}' => '-',
            // Special spaces → regular space
            // U+00A0 NBSP, U+2002-U+200A various spaces, U+202F narrow NBSP,
            // U+205F medium math space, U+3000 ideographic space
            '\u{00A0}' | '\u{2002}'..='\u{200A}' | '\u{202F}' | '\u{205F}' | '\u{3000}' => ' ',
            other => other,
        })
        .collect()
}

fn split_lines_with_endings(content: &str) -> Vec<&str> {
    content.split_inclusive('\n').collect()
}

#[derive(Debug, Clone, Copy)]
struct LineSpan {
    start: usize,
    end: usize,
}

#[derive(Debug, Clone)]
struct MatchedEdit {
    edit_index: usize,
    match_index: usize,
    match_length: usize,
    new_text: String,
}

/// `Pick<MatchedEdit, "matchIndex" | "matchLength" | "newText">`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextReplacement {
    pub match_index: usize,
    pub match_length: usize,
    pub new_text: String,
}

impl From<&MatchedEdit> for TextReplacement {
    fn from(edit: &MatchedEdit) -> Self {
        Self {
            match_index: edit.match_index,
            match_length: edit.match_length,
            new_text: edit.new_text.clone(),
        }
    }
}

fn get_line_spans(content: &str) -> Vec<LineSpan> {
    let mut offset = 0;
    split_lines_with_endings(content)
        .into_iter()
        .map(|line| {
            let span = LineSpan {
                start: offset,
                end: offset + line.len(),
            };
            offset = span.end;
            span
        })
        .collect()
}

struct LineRange {
    start_line: usize,
    end_line: usize,
}

fn get_replacement_line_range(
    lines: &[LineSpan],
    replacement: &TextReplacement,
) -> Result<LineRange, EditDiffError> {
    let replacement_start = replacement.match_index;
    let replacement_end = replacement.match_index + replacement.match_length;

    let Some(start_line) = lines
        .iter()
        .position(|line| replacement_start >= line.start && replacement_start < line.end)
    else {
        return Err(EditDiffError::new(
            "Replacement range is outside the base content.",
        ));
    };

    let mut end_line = start_line;
    while end_line < lines.len() && lines[end_line].end < replacement_end {
        end_line += 1;
    }
    if end_line >= lines.len() {
        return Err(EditDiffError::new(
            "Replacement range is outside the base content.",
        ));
    }

    Ok(LineRange {
        start_line,
        end_line: end_line + 1,
    })
}

fn apply_replacements(content: &str, replacements: &[TextReplacement], offset: usize) -> String {
    let mut result = content.to_owned();
    for replacement in replacements.iter().rev() {
        let match_index = replacement.match_index - offset;
        let end = (match_index + replacement.match_length).min(result.len());
        result = format!(
            "{}{}{}",
            &result[..match_index.min(result.len())],
            replacement.new_text,
            &result[end..]
        );
    }
    result
}

/// Apply replacements matched against `baseContent` to `originalContent` while
/// preserving unchanged line blocks from the original.
///
/// This is useful when `baseContent` is a normalized view of the original. Each
/// replacement is widened to the lines it actually touches, those touched lines
/// are rewritten from the normalized base, and all other lines are copied back
/// from `originalContent`. The actual replacement ranges drive preservation so
/// duplicate normalized lines cannot be aligned to the wrong occurrence.
pub fn apply_replacements_preserving_unchanged_lines(
    original_content: &str,
    base_content: &str,
    replacements: &[TextReplacement],
) -> Result<String, EditDiffError> {
    let original_lines = split_lines_with_endings(original_content);
    let base_lines = get_line_spans(base_content);
    if original_lines.len() != base_lines.len() {
        return Err(EditDiffError::new(
            "Cannot preserve unchanged lines because the base content has a different line count.",
        ));
    }

    struct Group {
        start_line: usize,
        end_line: usize,
        replacements: Vec<TextReplacement>,
    }
    let mut groups: Vec<Group> = Vec::new();
    let mut sorted_replacements = replacements.to_vec();
    sorted_replacements.sort_by_key(|replacement| replacement.match_index);
    for replacement in sorted_replacements {
        let range = get_replacement_line_range(&base_lines, &replacement)?;
        if let Some(current) = groups.last_mut()
            && range.start_line < current.end_line
        {
            current.end_line = current.end_line.max(range.end_line);
            current.replacements.push(replacement);
            continue;
        }
        groups.push(Group {
            start_line: range.start_line,
            end_line: range.end_line,
            replacements: vec![replacement],
        });
    }

    let mut original_line_index = 0;
    let mut result = String::new();
    for group in &groups {
        result.push_str(&original_lines[original_line_index..group.start_line].concat());

        let group_start_offset = base_lines[group.start_line].start;
        let group_end_offset = base_lines[group.end_line - 1].end;
        result.push_str(&apply_replacements(
            &base_content[group_start_offset..group_end_offset],
            &group.replacements,
            group_start_offset,
        ));
        original_line_index = group.end_line;
    }
    result.push_str(&original_lines[original_line_index..].concat());

    Ok(result)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuzzyMatchResult<'a> {
    /// Whether a match was found
    pub found: bool,
    /// The index where the match starts (in the content that should be used for replacement); `None` for upstream's
    /// -1
    pub index: Option<usize>,
    /// Length of the matched text
    pub match_length: usize,
    /// Whether fuzzy matching was used (false = exact match)
    pub used_fuzzy_match: bool,
    /// The content to use for replacement operations.
    /// When exact match: original content. When fuzzy match: normalized content.
    pub content_for_replacement: Cow<'a, str>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Edit {
    pub old_text: String,
    pub new_text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedEditsResult {
    pub base_content: String,
    pub new_content: String,
}

/// Find oldText in content, trying exact match first, then fuzzy match.
/// When fuzzy matching is used, the returned contentForReplacement is the
/// fuzzy-normalized version of the content (trailing whitespace stripped,
/// Unicode quotes/dashes normalized to ASCII).
pub fn fuzzy_find_text<'a>(content: &'a str, old_text: &str) -> FuzzyMatchResult<'a> {
    // Try exact match first
    if let Some(exact_index) = content.find(old_text) {
        return FuzzyMatchResult {
            found: true,
            index: Some(exact_index),
            match_length: old_text.len(),
            used_fuzzy_match: false,
            content_for_replacement: Cow::Borrowed(content),
        };
    }

    // Try fuzzy match - work entirely in normalized space
    let fuzzy_content = normalize_for_fuzzy_match(content);
    let fuzzy_old_text = normalize_for_fuzzy_match(old_text);
    let Some(fuzzy_index) = fuzzy_content.find(&fuzzy_old_text) else {
        return FuzzyMatchResult {
            found: false,
            index: None,
            match_length: 0,
            used_fuzzy_match: false,
            content_for_replacement: Cow::Borrowed(content),
        };
    };

    // When fuzzy matching, return offsets in normalized space. Callers can use
    // the normalized content to compute replacements, then decide how much of
    // that normalized output should be written back.
    FuzzyMatchResult {
        found: true,
        index: Some(fuzzy_index),
        match_length: fuzzy_old_text.len(),
        used_fuzzy_match: true,
        content_for_replacement: Cow::Owned(fuzzy_content),
    }
}

/// Strip UTF-8 BOM if present, return both the BOM (if any) and the text without it
pub fn strip_bom(content: &str) -> (&'static str, &str) {
    match content.strip_prefix('\u{FEFF}') {
        Some(text) => ("\u{FEFF}", text),
        None => ("", content),
    }
}

/// `content.split(separator).length - 1`, with JavaScript's split: an empty separator splits into UTF-16 code units,
/// and an empty string splits into nothing.
fn count_occurrences(content: &str, old_text: &str) -> isize {
    let fuzzy_content = normalize_for_fuzzy_match(content);
    let fuzzy_old_text = normalize_for_fuzzy_match(old_text);
    if fuzzy_old_text.is_empty() {
        return pi_js::utf16_len(&fuzzy_content) as isize - 1;
    }
    fuzzy_content.matches(fuzzy_old_text.as_str()).count() as isize
}

fn get_not_found_error(path: &str, edit_index: usize, total_edits: usize) -> EditDiffError {
    if total_edits == 1 {
        return EditDiffError::new(format!(
            "Could not find the exact text in {path}. The old text must match exactly including all whitespace and newlines."
        ));
    }
    EditDiffError::new(format!(
        "Could not find edits[{edit_index}] in {path}. The oldText must match exactly including all whitespace and newlines."
    ))
}

fn get_duplicate_error(
    path: &str,
    edit_index: usize,
    total_edits: usize,
    occurrences: isize,
) -> EditDiffError {
    if total_edits == 1 {
        return EditDiffError::new(format!(
            "Found {occurrences} occurrences of the text in {path}. The text must be unique. Please provide more context to make it unique."
        ));
    }
    EditDiffError::new(format!(
        "Found {occurrences} occurrences of edits[{edit_index}] in {path}. Each oldText must be unique. Please provide more context to make it unique."
    ))
}

fn get_empty_old_text_error(path: &str, edit_index: usize, total_edits: usize) -> EditDiffError {
    if total_edits == 1 {
        return EditDiffError::new(format!("oldText must not be empty in {path}."));
    }
    EditDiffError::new(format!(
        "edits[{edit_index}].oldText must not be empty in {path}."
    ))
}

fn get_no_change_error(path: &str, total_edits: usize) -> EditDiffError {
    if total_edits == 1 {
        return EditDiffError::new(format!(
            "No changes made to {path}. The replacement produced identical content. This might indicate an issue with special characters or the text not existing as expected."
        ));
    }
    EditDiffError::new(format!(
        "No changes made to {path}. The replacements produced identical content."
    ))
}

/// Apply one or more exact-text replacements to LF-normalized content.
///
/// All edits are matched against the same original content. Replacements are
/// then applied in reverse order so offsets remain stable. If any edit needs
/// fuzzy matching, the operation runs in fuzzy-normalized content space and then
/// overlays those line-level changes onto the original content so unchanged line
/// blocks keep their original bytes.
pub fn apply_edits_to_normalized_content(
    normalized_content: &str,
    edits: &[Edit],
    path: &str,
) -> Result<AppliedEditsResult, EditDiffError> {
    let normalized_edits: Vec<Edit> = edits
        .iter()
        .map(|edit| Edit {
            old_text: normalize_to_lf(&edit.old_text),
            new_text: normalize_to_lf(&edit.new_text),
        })
        .collect();

    for (i, edit) in normalized_edits.iter().enumerate() {
        if edit.old_text.is_empty() {
            return Err(get_empty_old_text_error(path, i, normalized_edits.len()));
        }
    }

    let used_fuzzy_match = normalized_edits
        .iter()
        .any(|edit| fuzzy_find_text(normalized_content, &edit.old_text).used_fuzzy_match);
    let replacement_base_content: Cow<'_, str> = if used_fuzzy_match {
        Cow::Owned(normalize_for_fuzzy_match(normalized_content))
    } else {
        Cow::Borrowed(normalized_content)
    };

    let mut matched_edits: Vec<MatchedEdit> = Vec::new();
    for (i, edit) in normalized_edits.iter().enumerate() {
        let match_result = fuzzy_find_text(&replacement_base_content, &edit.old_text);
        let (true, Some(index)) = (match_result.found, match_result.index) else {
            return Err(get_not_found_error(path, i, normalized_edits.len()));
        };

        let occurrences = count_occurrences(&replacement_base_content, &edit.old_text);
        if occurrences > 1 {
            return Err(get_duplicate_error(
                path,
                i,
                normalized_edits.len(),
                occurrences,
            ));
        }

        matched_edits.push(MatchedEdit {
            edit_index: i,
            match_index: index,
            match_length: match_result.match_length,
            new_text: edit.new_text.clone(),
        });
    }

    matched_edits.sort_by_key(|edit| edit.match_index);
    for pair in matched_edits.windows(2) {
        let (previous, current) = (&pair[0], &pair[1]);
        if previous.match_index + previous.match_length > current.match_index {
            return Err(EditDiffError::new(format!(
                "edits[{}] and edits[{}] overlap in {path}. Merge them into one edit or target disjoint regions.",
                previous.edit_index, current.edit_index
            )));
        }
    }

    let replacements: Vec<TextReplacement> = matched_edits.iter().map(Into::into).collect();
    let base_content = normalized_content.to_owned();
    let new_content = if used_fuzzy_match {
        apply_replacements_preserving_unchanged_lines(
            normalized_content,
            &replacement_base_content,
            &replacements,
        )?
    } else {
        apply_replacements(&replacement_base_content, &replacements, 0)
    };

    if base_content == new_content {
        return Err(get_no_change_error(path, normalized_edits.len()));
    }

    Ok(AppliedEditsResult {
        base_content,
        new_content,
    })
}

/// A change object of the `diff` package's `diffLines`: `count` lines of `value`, added, removed or common.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Change {
    value: String,
    count: usize,
    added: bool,
    removed: bool,
}

// The line diff of the `diff` package 8.0.4 (libesm/diff/base.js and libesm/diff/line.js), as `diffLines(oldStr,
// newStr)` runs it with no options: no callback, comparator, ignoreCase, ignoreWhitespace, newlineIsToken,
// stripTrailingCr, maxEditLength or timeout, and `oneChangePerToken` and `useLongestToken` false.

/// A `lastComponent` of base.js: a run of `count` tokens and the run before it. Runs are never changed once made,
/// so paths share them by index into [`ComponentArena`].
#[derive(Debug, Clone, Copy)]
struct Component {
    count: usize,
    added: bool,
    removed: bool,
    previous_component: Option<usize>,
}

type ComponentArena = Vec<Component>;

/// A `bestPath` entry of base.js: the furthest position in the old tokens on a diagonal and its last run.
#[derive(Debug, Clone, Copy)]
struct DiffPath {
    old_pos: isize,
    last_component: Option<usize>,
}

/// `Diff.addToPath`.
fn add_to_path(
    components: &mut ComponentArena,
    path: DiffPath,
    added: bool,
    removed: bool,
    old_pos_inc: isize,
) -> DiffPath {
    let last = path.last_component.map(|index| components[index]);
    let component = match last {
        Some(last) if last.added == added && last.removed == removed => Component {
            count: last.count + 1,
            added,
            removed,
            previous_component: last.previous_component,
        },
        _ => Component {
            count: 1,
            added,
            removed,
            previous_component: path.last_component,
        },
    };
    components.push(component);
    DiffPath {
        old_pos: path.old_pos + old_pos_inc,
        last_component: Some(components.len() - 1),
    }
}

/// `Diff.extractCommon`: follows the diagonal while the tokens are equal and returns the new position.
fn extract_common(
    components: &mut ComponentArena,
    base_path: &mut DiffPath,
    new_tokens: &[&str],
    old_tokens: &[&str],
    diagonal_path: isize,
) -> isize {
    let new_len = new_tokens.len() as isize;
    let old_len = old_tokens.len() as isize;
    let mut old_pos = base_path.old_pos;
    let mut new_pos = old_pos - diagonal_path;
    let mut common_count = 0;
    while new_pos + 1 < new_len
        && old_pos + 1 < old_len
        && old_tokens[(old_pos + 1) as usize] == new_tokens[(new_pos + 1) as usize]
    {
        new_pos += 1;
        old_pos += 1;
        common_count += 1;
    }
    if common_count > 0 {
        components.push(Component {
            count: common_count,
            added: false,
            removed: false,
            previous_component: base_path.last_component,
        });
        base_path.last_component = Some(components.len() - 1);
    }
    base_path.old_pos = old_pos;
    new_pos
}

/// `Diff.buildValues`: the runs from first to last, with their tokens joined.
fn build_values(
    components: &ComponentArena,
    mut last_component: Option<usize>,
    new_tokens: &[&str],
    old_tokens: &[&str],
) -> Vec<Change> {
    // First we convert our linked list of components in reverse order to an
    // array in the right order:
    let mut runs: Vec<Component> = Vec::new();
    while let Some(index) = last_component {
        runs.push(components[index]);
        last_component = components[index].previous_component;
    }
    runs.reverse();

    let mut new_pos = 0;
    let mut old_pos = 0;
    let mut changes = Vec::with_capacity(runs.len());
    for component in runs {
        let value = if !component.removed {
            let value = new_tokens[new_pos..new_pos + component.count].concat();
            new_pos += component.count;
            // Common case
            if !component.added {
                old_pos += component.count;
            }
            value
        } else {
            let value = old_tokens[old_pos..old_pos + component.count].concat();
            old_pos += component.count;
            value
        };
        changes.push(Change {
            value,
            count: component.count,
            added: component.added,
            removed: component.removed,
        });
    }
    changes
}

/// line.js `tokenize` without options: the lines, each merged with its `\n` or `\r\n`, dropping the empty token
/// after a final newline. `Diff.removeEmpty` would drop empty tokens, and this split makes none.
fn tokenize_lines(value: &str) -> Vec<&str> {
    value.split_inclusive('\n').collect()
}

/// `Diff.diff` and `Diff.diffWithOptionsObj` for `diffLines(oldStr, newStr)`.
fn diff_lines(old_str: &str, new_str: &str) -> Vec<Change> {
    let old_tokens = tokenize_lines(old_str);
    let new_tokens = tokenize_lines(new_str);
    let new_len = new_tokens.len() as isize;
    let old_len = old_tokens.len() as isize;
    let mut components: ComponentArena = Vec::new();

    let max_edit_length = new_len + old_len;
    // `bestPath` is indexed by diagonal, from -maxEditLength to maxEditLength, plus one on either side for the
    // neighbours the loop reads.
    let offset = max_edit_length + 1;
    let mut best_path: Vec<Option<DiffPath>> = vec![None; (2 * offset + 1) as usize];
    let slot = |diagonal: isize| (diagonal + offset) as usize;

    best_path[slot(0)] = Some(DiffPath {
        old_pos: -1,
        last_component: None,
    });
    // Seed editLength = 0, i.e. the content starts with the same values
    let mut first = best_path[slot(0)].take().expect("seeded");
    let new_pos = extract_common(&mut components, &mut first, &new_tokens, &old_tokens, 0);
    if first.old_pos + 1 >= old_len && new_pos + 1 >= new_len {
        // Identity per the equality and tokenizer
        return build_values(&components, first.last_component, &new_tokens, &old_tokens);
    }
    best_path[slot(0)] = Some(first);

    // Once we hit the right edge of the edit graph on some diagonal k, we can
    // definitely reach the end of the edit graph in no more than k edits, so
    // there's no point in considering any moves to diagonal k+1 any more (from
    // which we're guaranteed to need at least k+1 more edits).
    // Similarly, once we've reached the bottom of the edit graph, there's no
    // point considering moves to lower diagonals.
    let mut min_diagonal_to_consider = isize::MIN;
    let mut max_diagonal_to_consider = isize::MAX;

    let mut edit_length: isize = 1;
    while edit_length <= max_edit_length {
        // Main worker method. checks all permutations of a given edit length for acceptance.
        let mut diagonal_path = min_diagonal_to_consider.max(-edit_length);
        while diagonal_path <= max_diagonal_to_consider.min(edit_length) {
            let remove_path = best_path[slot(diagonal_path - 1)];
            let add_path = best_path[slot(diagonal_path + 1)];
            if remove_path.is_some() {
                // No one else is going to attempt to use this value, clear it
                best_path[slot(diagonal_path - 1)] = None;
            }

            let mut can_add = false;
            if let Some(add_path) = add_path {
                // what newPos will be after we do an insertion:
                let add_path_new_pos = add_path.old_pos - diagonal_path;
                can_add = 0 <= add_path_new_pos && add_path_new_pos < new_len;
            }
            let can_remove = remove_path.is_some_and(|path| path.old_pos + 1 < old_len);
            if !can_add && !can_remove {
                // If this path is a terminal then prune
                best_path[slot(diagonal_path)] = None;
                diagonal_path += 2;
                continue;
            }

            // Select the diagonal that we want to branch from. We select the prior
            // path whose position in the old string is the farthest from the origin
            // and does not pass the bounds of the diff graph
            // `canRemove` and `canAdd` are only true for a path that exists.
            let remove_old_pos = remove_path.map_or(-1, |path| path.old_pos);
            let add_old_pos = add_path.map_or(-1, |path| path.old_pos);
            let mut base_path = if !can_remove || (can_add && remove_old_pos < add_old_pos) {
                let add_path = add_path.expect("canAdd");
                add_to_path(&mut components, add_path, true, false, 0)
            } else {
                let remove_path = remove_path.expect("canRemove");
                add_to_path(&mut components, remove_path, false, true, 1)
            };
            let new_pos = extract_common(
                &mut components,
                &mut base_path,
                &new_tokens,
                &old_tokens,
                diagonal_path,
            );
            if base_path.old_pos + 1 >= old_len && new_pos + 1 >= new_len {
                // If we have hit the end of both strings, then we are done
                return build_values(
                    &components,
                    base_path.last_component,
                    &new_tokens,
                    &old_tokens,
                );
            }
            best_path[slot(diagonal_path)] = Some(base_path);
            if base_path.old_pos + 1 >= old_len {
                max_diagonal_to_consider = max_diagonal_to_consider.min(diagonal_path - 1);
            }
            if new_pos + 1 >= new_len {
                min_diagonal_to_consider = min_diagonal_to_consider.max(diagonal_path + 1);
            }
            diagonal_path += 2;
        }
        edit_length += 1;
    }
    unreachable!("an edit script of at most oldLen + newLen edits exists")
}

/// The `diff` package's `splitLines`: the lines of `text`, each with its newline where it has one.
fn split_patch_lines(text: &str) -> Vec<String> {
    if text.is_empty() {
        return vec![String::new()];
    }
    text.split_inclusive('\n').map(str::to_owned).collect()
}

struct Hunk {
    old_start: usize,
    old_lines: usize,
    new_start: usize,
    new_lines: usize,
    lines: Vec<String>,
}

/// The hunks of the `diff` package's `structuredPatch` for `diffLines(old_str, new_str)`.
fn structured_patch_hunks(old_str: &str, new_str: &str, context: usize) -> Vec<Hunk> {
    // STEP 1: Build up the patch with no "\ No newline at end of file" lines and with the arrays
    //         of lines containing trailing newline characters. We'll tidy up later...
    let mut diff: Vec<Vec<String>> = Vec::new();
    let mut kinds: Vec<(bool, bool)> = Vec::new();
    for change in diff_lines(old_str, new_str) {
        diff.push(split_patch_lines(&change.value));
        kinds.push((change.added, change.removed));
    }
    // Append an empty value to make cleanup easier
    diff.push(Vec::new());
    kinds.push((false, false));

    fn context_lines(lines: &[String]) -> Vec<String> {
        lines.iter().map(|entry| format!(" {entry}")).collect()
    }

    let mut hunks: Vec<Hunk> = Vec::new();
    let mut old_range_start = 0;
    let mut new_range_start = 0;
    let mut cur_range: Vec<String> = Vec::new();
    let mut old_line = 1;
    let mut new_line = 1;
    for i in 0..diff.len() {
        let lines = &diff[i];
        let (added, removed) = kinds[i];
        if added || removed {
            // If we have previous context, start with that
            if old_range_start == 0 {
                old_range_start = old_line;
                new_range_start = new_line;
                if i > 0 {
                    let prev = &diff[i - 1];
                    cur_range = if context > 0 {
                        context_lines(&prev[prev.len().saturating_sub(context)..])
                    } else {
                        Vec::new()
                    };
                    old_range_start -= cur_range.len();
                    new_range_start -= cur_range.len();
                }
            }

            // Output our changes
            for line in lines {
                cur_range.push(format!("{}{line}", if added { '+' } else { '-' }));
            }

            // Track the updated file position
            if added {
                new_line += lines.len();
            } else {
                old_line += lines.len();
            }
        } else {
            // Identical context lines. Track line changes
            if old_range_start != 0 {
                // Close out any changes that have been output (or join overlapping)
                if lines.len() <= context * 2 && i + 2 < diff.len() {
                    // Overlapping
                    cur_range.extend(context_lines(lines));
                } else {
                    // end the range and output
                    let context_size = lines.len().min(context);
                    cur_range.extend(context_lines(&lines[..context_size]));
                    hunks.push(Hunk {
                        old_start: old_range_start,
                        old_lines: old_line - old_range_start + context_size,
                        new_start: new_range_start,
                        new_lines: new_line - new_range_start + context_size,
                        lines: std::mem::take(&mut cur_range),
                    });
                    old_range_start = 0;
                    new_range_start = 0;
                }
            }
            old_line += lines.len();
            new_line += lines.len();
        }
    }

    // Step 2: eliminate the trailing `\n` from each line of each hunk, and, where needed, add
    //         "\ No newline at end of file".
    for hunk in &mut hunks {
        let mut lines = Vec::with_capacity(hunk.lines.len());
        for line in hunk.lines.drain(..) {
            match line.strip_suffix('\n') {
                Some(stripped) => lines.push(stripped.to_owned()),
                None => {
                    lines.push(line);
                    lines.push("\\ No newline at end of file".to_owned());
                }
            }
        }
        hunk.lines = lines;
    }
    hunks
}

/// Generate a standard unified patch.
pub fn generate_unified_patch(
    path: &str,
    old_content: &str,
    new_content: &str,
    context_lines: Option<usize>,
) -> String {
    let context = context_lines.unwrap_or(4);
    let mut ret: Vec<String> = vec![format!("--- {path}"), format!("+++ {path}")];
    for hunk in structured_patch_hunks(old_content, new_content, context) {
        // Unified Diff Format quirk: If the chunk size is 0,
        // the first number is one lower than one would expect.
        let old_start = if hunk.old_lines == 0 {
            hunk.old_start - 1
        } else {
            hunk.old_start
        };
        let new_start = if hunk.new_lines == 0 {
            hunk.new_start - 1
        } else {
            hunk.new_start
        };
        ret.push(format!(
            "@@ -{old_start},{} +{new_start},{} @@",
            hunk.old_lines, hunk.new_lines
        ));
        ret.extend(hunk.lines);
    }
    ret.join("\n") + "\n"
}

/// What `generate_diff_string` returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiffStringResult {
    pub diff: String,
    pub first_changed_line: Option<usize>,
}

/// Generate a display-oriented diff string with line numbers and context.
/// Returns both the diff string and the first changed line number (in the new file).
pub fn generate_diff_string(
    old_content: &str,
    new_content: &str,
    context_lines: Option<usize>,
) -> DiffStringResult {
    let context_lines = context_lines.unwrap_or(4);
    let parts = diff_lines(old_content, new_content);
    let mut output: Vec<String> = Vec::new();

    let old_lines = old_content.split('\n').count();
    let new_lines = new_content.split('\n').count();
    let max_line_num = old_lines.max(new_lines);
    let line_num_width = max_line_num.to_string().len();
    let pad = |n: usize| format!("{n:>line_num_width$}");
    let ellipsis = format!(" {} ...", " ".repeat(line_num_width));

    let mut old_line_num = 1;
    let mut new_line_num = 1;
    let mut last_was_change = false;
    let mut first_changed_line: Option<usize> = None;

    for (i, part) in parts.iter().enumerate() {
        let mut raw: Vec<&str> = part.value.split('\n').collect();
        if raw.last() == Some(&"") {
            raw.pop();
        }

        if part.added || part.removed {
            // Capture the first changed line (in the new file)
            if first_changed_line.is_none() {
                first_changed_line = Some(new_line_num);
            }

            // Show the change
            for line in &raw {
                if part.added {
                    output.push(format!("+{} {line}", pad(new_line_num)));
                    new_line_num += 1;
                } else {
                    // removed
                    output.push(format!("-{} {line}", pad(old_line_num)));
                    old_line_num += 1;
                }
            }
            last_was_change = true;
        } else {
            // Context lines - only show a few before/after changes
            let next_part_is_change =
                i + 1 < parts.len() && (parts[i + 1].added || parts[i + 1].removed);
            let has_leading_change = last_was_change;
            let has_trailing_change = next_part_is_change;

            let context = |output: &mut Vec<String>,
                           lines: &[&str],
                           old_line_num: &mut usize,
                           new_line_num: &mut usize| {
                for line in lines {
                    output.push(format!(" {} {line}", pad(*old_line_num)));
                    *old_line_num += 1;
                    *new_line_num += 1;
                }
            };

            if has_leading_change && has_trailing_change {
                if raw.len() <= context_lines * 2 {
                    context(&mut output, &raw, &mut old_line_num, &mut new_line_num);
                } else {
                    let leading_lines = &raw[..context_lines];
                    let trailing_lines = &raw[raw.len() - context_lines..];
                    let skipped_lines = raw.len() - leading_lines.len() - trailing_lines.len();

                    context(
                        &mut output,
                        leading_lines,
                        &mut old_line_num,
                        &mut new_line_num,
                    );

                    output.push(ellipsis.clone());
                    old_line_num += skipped_lines;
                    new_line_num += skipped_lines;

                    context(
                        &mut output,
                        trailing_lines,
                        &mut old_line_num,
                        &mut new_line_num,
                    );
                }
            } else if has_leading_change {
                let shown_lines = &raw[..raw.len().min(context_lines)];
                let skipped_lines = raw.len() - shown_lines.len();

                context(
                    &mut output,
                    shown_lines,
                    &mut old_line_num,
                    &mut new_line_num,
                );

                if skipped_lines > 0 {
                    output.push(ellipsis.clone());
                    old_line_num += skipped_lines;
                    new_line_num += skipped_lines;
                }
            } else if has_trailing_change {
                let skipped_lines = raw.len().saturating_sub(context_lines);
                if skipped_lines > 0 {
                    output.push(ellipsis.clone());
                    old_line_num += skipped_lines;
                    new_line_num += skipped_lines;
                }

                context(
                    &mut output,
                    &raw[skipped_lines..],
                    &mut old_line_num,
                    &mut new_line_num,
                );
            } else {
                // Skip these context lines entirely
                old_line_num += raw.len();
                new_line_num += raw.len();
            }

            last_was_change = false;
        }
    }

    DiffStringResult {
        diff: output.join("\n"),
        first_changed_line,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit(old_text: &str, new_text: &str) -> Edit {
        Edit {
            old_text: old_text.to_owned(),
            new_text: new_text.to_owned(),
        }
    }

    #[test]
    fn detects_and_restores_line_endings() {
        assert_eq!(detect_line_ending("a\r\nb\n"), LineEnding::Crlf);
        assert_eq!(detect_line_ending("a\nb\r\n"), LineEnding::Lf);
        assert_eq!(detect_line_ending("a"), LineEnding::Lf);
        assert_eq!(normalize_to_lf("a\r\nb\rc"), "a\nb\nc");
        assert_eq!(restore_line_endings("a\nb", LineEnding::Crlf), "a\r\nb");
        assert_eq!(strip_bom("\u{FEFF}x"), ("\u{FEFF}", "x"));
    }

    #[test]
    fn applies_disjoint_edits() {
        let result = apply_edits_to_normalized_content(
            "alpha\nbeta\ngamma\ndelta\n",
            &[edit("alpha", "ALPHA"), edit("gamma", "GAMMA")],
            "edit.txt",
        )
        .unwrap();
        assert_eq!(result.new_content, "ALPHA\nbeta\nGAMMA\ndelta\n");
    }

    #[test]
    fn reports_upstream_errors() {
        let error = |content: &str, edits: &[Edit]| {
            apply_edits_to_normalized_content(content, edits, "f")
                .unwrap_err()
                .message
        };
        assert_eq!(
            error(
                "one\ntwo\nthree\n",
                &[edit("one\ntwo", "1"), edit("two\nthree", "2")]
            ),
            "edits[0] and edits[1] overlap in f. Merge them into one edit or target disjoint regions."
        );
        assert_eq!(
            error("foo foo foo", &[edit("foo", "bar")]),
            "Found 3 occurrences of the text in f. The text must be unique. Please provide more context to make it unique."
        );
        assert_eq!(
            error("foo", &[edit("bar", "baz")]),
            "Could not find the exact text in f. The old text must match exactly including all whitespace and newlines."
        );
        assert_eq!(
            error("foo", &[edit("", "baz")]),
            "oldText must not be empty in f."
        );
        assert_eq!(
            error("foo", &[edit("foo", "foo")]),
            "No changes made to f. The replacement produced identical content. This might indicate an issue with special characters or the text not existing as expected."
        );
    }

    #[test]
    fn fuzzy_edits_keep_unchanged_lines_byte_for_byte() {
        let content = "keep \u{201C}this\u{201D}  \nsay \u{2018}hi\u{2019}\nend\n";
        let result =
            apply_edits_to_normalized_content(content, &[edit("say 'hi'", "say 'bye'")], "f")
                .unwrap();
        assert_eq!(
            result.new_content,
            "keep \u{201C}this\u{201D}  \nsay 'bye'\nend\n"
        );
    }

    // Expected texts from the `diff` package 8.0.4 at the upstream pin.
    #[test]
    fn unified_patch_matches_the_diff_package() {
        let patch = generate_unified_patch(
            "edit.txt",
            "alpha\nbeta\ngamma\ndelta\n",
            "ALPHA\nbeta\nGAMMA\ndelta\n",
            None,
        );
        assert_eq!(
            patch,
            "--- edit.txt\n+++ edit.txt\n@@ -1,4 +1,4 @@\n-alpha\n+ALPHA\n beta\n-gamma\n+GAMMA\n delta\n"
        );
        let patch = generate_unified_patch("f", "a\nb", "a\nc", None);
        assert_eq!(
            patch,
            "--- f\n+++ f\n@@ -1,2 +1,2 @@\n a\n-b\n\\ No newline at end of file\n+c\n\\ No newline at end of file\n"
        );
        let patch = generate_unified_patch("f", "", "x\n", None);
        assert_eq!(patch, "--- f\n+++ f\n@@ -0,0 +1,1 @@\n+x\n");
    }

    #[test]
    fn diff_string_numbers_lines_and_elides_context() {
        let old: String = (1..=12).map(|n| format!("line {n}\n")).collect();
        let new = old
            .replace("line 1\n", "LINE 1\n")
            .replace("line 12\n", "LINE 12\n");
        let result = generate_diff_string(&old, &new, None);
        assert_eq!(result.first_changed_line, Some(1));
        assert_eq!(
            result.diff,
            [
                "- 1 line 1",
                "+ 1 LINE 1",
                "  2 line 2",
                "  3 line 3",
                "  4 line 4",
                "  5 line 5",
                "    ...",
                "  8 line 8",
                "  9 line 9",
                " 10 line 10",
                " 11 line 11",
                "-12 line 12",
                "+12 LINE 12",
            ]
            .join("\n")
        );
    }

    // `diffLines` of the `diff` package 8.0.4 for 3000 seeded random pairs of small texts with repeated lines and
    // mixed line endings, where several minimal alignments often exist. Recorded by saving this as a .mjs file in
    // the oracle build's directory `.cache/upstream/<pin>/`, where "diff" resolves to node_modules/diff 8.0.4, and
    // running it with node into tests/diff/data/diff_lines_8.0.4.json:
    //
    // import * as Diff from "diff";
    // let seed = 0x5eed;
    // const rand = (n) => { seed = (Math.imul(seed, 1103515245) + 12345) >>> 0; return (seed >>> 8) % n; };
    // const text = () => {
    //     const pool = ["a", "b", "c", "d", "", "a b"];
    //     let out = "";
    //     for (let i = rand(9); i > 0; i--) out += pool[rand(pool.length)] + (i > 1 || rand(3) ? (rand(6) ? "\n" : "\r\n") : "");
    //     return out;
    // };
    // const cases = Array.from({ length: 3000 }, () => {
    //     const oldStr = text();
    //     const newStr = text();
    //     const changes = Diff.diffLines(oldStr, newStr).map((c) => [c.added ? "+" : c.removed ? "-" : " ", c.count, c.value]);
    //     return [oldStr, newStr, changes];
    // });
    // process.stdout.write("[\n" + cases.map((c) => JSON.stringify(c)).join(",\n") + "\n]\n");
    #[test]
    fn diff_lines_matches_the_diff_package_on_random_texts() {
        type Recorded = (String, String, Vec<(String, usize, String)>);
        let cases: Vec<Recorded> =
            serde_json::from_str(include_str!("../../tests/diff/data/diff_lines_8.0.4.json"))
                .unwrap();
        assert_eq!(cases.len(), 3000);
        let mut differing = Vec::new();
        for (index, (old_str, new_str, expected)) in cases.iter().enumerate() {
            let actual: Vec<(String, usize, String)> = diff_lines(old_str, new_str)
                .into_iter()
                .map(|change| {
                    let kind = if change.added {
                        "+"
                    } else if change.removed {
                        "-"
                    } else {
                        " "
                    };
                    (kind.to_owned(), change.count, change.value)
                })
                .collect();
            if &actual != expected {
                differing.push((index, old_str, new_str, actual, expected));
            }
        }
        assert!(
            differing.is_empty(),
            "{} of {} differ, first: {:?}",
            differing.len(),
            cases.len(),
            differing.first()
        );
    }
}
