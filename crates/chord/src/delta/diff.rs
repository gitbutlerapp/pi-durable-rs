//! Port of packages/chord/src/delta/diff.ts at upstream 0b251093e.
//!
//! Deviation: upstream marks an overflowed batch in a `WeakSet` of op arrays (`overflowedBatches`); here the batch is
//! an [`Operations`] with an `overflowed` flag.
//! Deviation: JavaScript's `===` is [`Json::same`] (containers by identity, primitives by value), and a `Map` keyed by
//! values keys on [`Identity`], which compares the same way.
//! Deviation: `diff_value` takes an `appended` hook, the early tracker's way to emit an `appendText()` record without
//! comparing the strings; `diff_revisions` passes none.
//! Deviation: every read of an item of an array the diff walks goes through [`item`] or [`items`], which count it
//! (see [`item_reads`]). Upstream's tests count these reads with a Proxy on the arrays; a Rust slice has no read hook.

use std::cell::Cell;
use std::collections::HashMap;
use std::sync::Arc;

use super::{Json, JsonObject, Op, Seg, overlap, owned_slice};

const DEFAULT_OVERLAP_SCAN: usize = 65_536;
const MAX_DELTA_OPERATIONS: usize = 4_096;

thread_local! {
    static ITEM_READS: Cell<usize> = const { Cell::new(0) };
}

/// How many items of arrays the diffs on this thread have read so far. A test takes the difference around one diff, as
/// upstream's tests count `items[index]` reads through a Proxy. Deep comparisons of two items (`equal_json`,
/// `semantically_aligned`) read no array the diff walks and count nothing.
#[doc(hidden)]
pub fn item_reads() -> usize {
    ITEM_READS.with(Cell::get)
}

fn count_read() {
    ITEM_READS.with(|reads| reads.set(reads.get() + 1));
}

/// `values[index]`, counted.
fn item(values: &[Json], index: usize) -> &Json {
    count_read();
    &values[index]
}

/// The items of `values` from `start` to `end` with their indices, each read counted as it is reached.
fn items(
    values: &[Json],
    start: usize,
    end: usize,
) -> impl DoubleEndedIterator<Item = (usize, &Json)> {
    values[start..end]
        .iter()
        .enumerate()
        .map(move |(offset, value)| {
            count_read();
            (start + offset, value)
        })
}

/// `values.slice(start, end)`, its reads counted.
fn slice(values: &[Json], start: usize, end: usize) -> Vec<Json> {
    items(values, start, end).map(|(_, value)| value.clone()).collect()
}

/// The ops of one diff, and whether it overflowed `MAX_DELTA_OPERATIONS` (upstream's `overflowedBatches`).
#[derive(Default)]
pub(crate) struct Operations {
    pub(crate) ops: Vec<Op>,
    pub(crate) overflowed: bool,
}

/// The text an `appendText()` record appended to the string `before` at `path`, if it holds one for exactly that
/// string.
pub(crate) type Appended<'a> = &'a dyn Fn(&[Seg], &Arc<str>) -> Option<String>;

fn emit_operation(operations: &mut Operations, operation: Op) {
    if operations.overflowed {
        return;
    }
    if operations.ops.len() >= MAX_DELTA_OPERATIONS {
        operations.overflowed = true;
        return;
    }
    operations.ops.push(operation);
}

fn emit_set(path: &[Seg], value: &Json, operations: &mut Operations) {
    if path.is_empty() {
        emit_operation(operations, Op::Replace(value.clone()));
    } else {
        emit_operation(operations, Op::Set(path.to_vec(), value.clone()));
    }
}

/// Deep equality; object member order does not count.
pub(crate) fn equal_json(left: &Json, right: &Json) -> bool {
    left == right
}

/// A value as a JavaScript `Map` keys it: containers by identity, primitives by value.
#[derive(PartialEq, Eq, Hash)]
enum Identity<'a> {
    Null,
    Bool(bool),
    Number(u64),
    String(&'a str),
    Container(usize),
}

fn identity(value: &Json) -> Identity<'_> {
    match value {
        Json::Null => Identity::Null,
        Json::Bool(value) => Identity::Bool(*value),
        // SameValueZero: -0 and 0 are one key.
        Json::Number(number) => Identity::Number(if *number == 0.0 { 0 } else { number.to_bits() }),
        Json::String(text) => Identity::String(text),
        Json::Array(items) => Identity::Container(Arc::as_ptr(items) as *const u8 as usize),
        Json::Object(members) => Identity::Container(Arc::as_ptr(members) as *const u8 as usize),
    }
}

fn permutation(before: &[Json], after: &[Json]) -> Option<Vec<usize>> {
    if before.len() != after.len() {
        return None;
    }
    let mut positions: HashMap<Identity<'_>, (Vec<usize>, usize)> = HashMap::new();
    for (index, value) in items(before, 0, before.len()) {
        positions
            .entry(identity(value))
            .or_insert_with(|| (Vec::new(), 0))
            .0
            .push(index);
    }
    let mut result = Vec::with_capacity(after.len());
    for (_, value) in items(after, 0, after.len()) {
        let (indices, used) = positions.get_mut(&identity(value))?;
        if *used == indices.len() {
            return None;
        }
        result.push(indices[*used]);
        *used += 1;
    }
    Some(result)
}

// O(length): comparing two revisions reads both strings. A writer that knows what it appended records it with
// appendText() instead of diffing.
fn emit_string(before: &str, after: &str, path: &[Seg], operations: &mut Operations) {
    if before == after {
        return;
    }
    if after.len() > before.len() && after.starts_with(before) {
        emit_operation(
            operations,
            Op::Append(path.to_vec(), after[before.len()..].to_owned()),
        );
        return;
    }
    let shared = overlap(before, after, DEFAULT_OVERLAP_SCAN);
    if shared == 0 {
        emit_operation(operations, Op::Set(path.to_vec(), Json::from(after)));
        return;
    }
    let before_length = pi_js::utf16_len(before);
    emit_operation(operations, Op::Trim(path.to_vec(), before_length - shared));
    if pi_js::utf16_len(after) > shared {
        emit_operation(
            operations,
            Op::Append(path.to_vec(), owned_slice(after, shared, None)),
        );
    }
}

/// `[before, after]`
type ArrayMatch = (usize, usize);

struct MatchCandidate {
    before: usize,
    after: usize,
    previous: Option<usize>,
}

const MAX_IDENTITY_CANDIDATES: usize = 200_000;
const MAX_SEMANTIC_CELLS: usize = 65_536;

fn same_value(left: &Json, right: &Json) -> bool {
    left.same(right) || equal_json(left, right)
}

fn lcs_matches(
    before: &[Json],
    after: &[Json],
    equal: fn(&Json, &Json) -> bool,
    max_cells: usize,
) -> Option<Vec<ArrayMatch>> {
    if before.is_empty() || after.is_empty() {
        return Some(Vec::new());
    }
    if before.len().saturating_mul(after.len()) > max_cells {
        return None;
    }
    let width = after.len() + 1;
    let mut lengths = vec![0_u32; (before.len() + 1) * width];
    for left in (0..before.len()).rev() {
        for right in (0..after.len()).rev() {
            let at = left * width + right;
            lengths[at] = if equal(item(before, left), item(after, right)) {
                lengths[(left + 1) * width + right + 1] + 1
            } else {
                lengths[(left + 1) * width + right].max(lengths[left * width + right + 1])
            };
        }
    }
    let mut matches = Vec::new();
    let mut left = 0;
    let mut right = 0;
    while left < before.len() && right < after.len() {
        if equal(item(before, left), item(after, right))
            && lengths[left * width + right] == lengths[(left + 1) * width + right + 1] + 1
        {
            matches.push((left, right));
            left += 1;
            right += 1;
        } else if lengths[(left + 1) * width + right] >= lengths[left * width + right + 1] {
            left += 1;
        } else {
            right += 1;
        }
    }
    Some(matches)
}

fn semantically_aligned(left: &Json, right: &Json) -> bool {
    if same_value(left, right) {
        return true;
    }
    match (left, right) {
        (Json::Array(left), Json::Array(right)) => {
            if left.len() != right.len() {
                return false;
            }
            left.iter()
                .zip(right.iter())
                .any(|(value, other)| value.is_container() && value.same(other))
        }
        (Json::Object(left), Json::Object(right)) => left.iter().any(|(key, value)| {
            value.is_container() && right.get(key).is_some_and(|other| value.same(other))
        }),
        _ => false,
    }
}

fn lower_bound(values: &[usize], value: usize) -> usize {
    values.partition_point(|item| *item < value)
}

fn identity_subsequence(
    before: &[Json],
    before_start: usize,
    before_end: usize,
    after: &[Json],
    after_start: usize,
    after_end: usize,
) -> Option<Vec<ArrayMatch>> {
    let before_count = before_end - before_start;
    let after_count = after_end - after_start;
    let mut matches = Vec::new();
    if after_count < before_count {
        let mut before_index = before_start;
        for (after_index, value) in items(after, after_start, after_end) {
            while before_index < before_end && !item(before, before_index).same(value) {
                before_index += 1;
            }
            if before_index == before_end {
                return None;
            }
            matches.push((before_index, after_index));
            before_index += 1;
        }
        return Some(matches);
    }
    if before_count < after_count {
        let mut after_index = after_start;
        for (before_index, value) in items(before, before_start, before_end) {
            while after_index < after_end && !value.same(item(after, after_index)) {
                after_index += 1;
            }
            if after_index == after_end {
                return None;
            }
            matches.push((before_index, after_index));
            after_index += 1;
        }
        return Some(matches);
    }
    None
}

fn greedy_identity_anchors(
    positions: &HashMap<Identity<'_>, Vec<usize>>,
    after: &[Json],
    after_start: usize,
    after_end: usize,
) -> Vec<ArrayMatch> {
    let mut matches = Vec::new();
    let mut next = 0;
    for (after_index, value) in items(after, after_start, after_end) {
        let Some(candidates) = positions.get(&identity(value)) else {
            continue;
        };
        let at = lower_bound(candidates, next);
        let Some(&before_index) = candidates.get(at) else {
            continue;
        };
        matches.push((before_index, after_index));
        next = before_index + 1;
    }
    matches
}

fn identity_anchors(
    before: &[Json],
    before_start: usize,
    before_end: usize,
    after: &[Json],
    after_start: usize,
    after_end: usize,
) -> Vec<ArrayMatch> {
    let mut positions: HashMap<Identity<'_>, Vec<usize>> = HashMap::new();
    for (index, value) in items(before, before_start, before_end) {
        positions.entry(identity(value)).or_default().push(index);
    }
    let mut candidate_count = 0;
    for (_, value) in items(after, after_start, after_end) {
        candidate_count += positions.get(&identity(value)).map_or(0, Vec::len);
        if candidate_count > MAX_IDENTITY_CANDIDATES {
            return greedy_identity_anchors(&positions, after, after_start, after_end);
        }
    }
    if candidate_count == 0 {
        return Vec::new();
    }

    let mut candidates: Vec<MatchCandidate> = Vec::new();
    let mut tails: Vec<usize> = Vec::new();
    let mut tail_values: Vec<usize> = Vec::new();
    for (after_index, value) in items(after, after_start, after_end) {
        let Some(before_positions) = positions.get(&identity(value)) else {
            continue;
        };
        for &before_index in before_positions.iter().rev() {
            let at = lower_bound(&tail_values, before_index);
            let candidate_index = candidates.len();
            candidates.push(MatchCandidate {
                before: before_index,
                after: after_index,
                previous: if at == 0 { None } else { Some(tails[at - 1]) },
            });
            if at == tails.len() {
                tails.push(candidate_index);
                tail_values.push(before_index);
            } else {
                tails[at] = candidate_index;
                tail_values[at] = before_index;
            }
        }
    }
    let mut matches = Vec::new();
    let mut candidate_index = tails.last().copied();
    while let Some(index) = candidate_index {
        let candidate = &candidates[index];
        matches.push((candidate.before, candidate.after));
        candidate_index = candidate.previous;
    }
    matches.reverse();
    matches
}

#[allow(clippy::too_many_arguments)]
fn process_array_matches(
    before: &[Json],
    after: &[Json],
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
    before_start: usize,
    before_end: usize,
    after_start: usize,
    after_end: usize,
    output_start: usize,
    matches: &[ArrayMatch],
) {
    let mut before_at = before_start;
    let mut after_at = after_start;
    let mut output_at = output_start;
    for &(before_match, after_match) in matches {
        if operations.overflowed {
            return;
        }
        diff_array_region(
            before,
            after,
            path,
            operations,
            appended,
            before_at,
            before_match,
            after_at,
            after_match,
            output_at,
        );
        output_at += after_match - after_at;
        if !same_value(item(before, before_match), item(after, after_match)) {
            diff_value(
                item(before, before_match),
                item(after, after_match),
                &child_path(path, Seg::Index(output_at)),
                operations,
                appended,
            );
        }
        output_at += 1;
        before_at = before_match + 1;
        after_at = after_match + 1;
    }
    if !operations.overflowed {
        diff_array_region(
            before, after, path, operations, appended, before_at, before_end, after_at, after_end,
            output_at,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn diff_array_region(
    before: &[Json],
    after: &[Json],
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
    mut before_start: usize,
    mut before_end: usize,
    mut after_start: usize,
    mut after_end: usize,
    mut output_start: usize,
) {
    if operations.overflowed {
        return;
    }
    while before_start < before_end
        && after_start < after_end
        && same_value(item(before, before_start), item(after, after_start))
    {
        before_start += 1;
        after_start += 1;
        output_start += 1;
    }
    while before_start < before_end
        && after_start < after_end
        && same_value(item(before, before_end - 1), item(after, after_end - 1))
    {
        before_end -= 1;
        after_end -= 1;
    }
    let before_count = before_end - before_start;
    let after_count = after_end - after_start;
    if before_count == 0 && after_count == 0 {
        return;
    }
    if before_count == 0 || after_count == 0 {
        emit_operation(
            operations,
            Op::Splice(
                path.to_vec(),
                output_start,
                before_count,
                slice(after, after_start, after_end),
            ),
        );
        return;
    }

    let process = |operations: &mut Operations, matches: &[ArrayMatch]| {
        process_array_matches(
            before,
            after,
            path,
            operations,
            appended,
            before_start,
            before_end,
            after_start,
            after_end,
            output_start,
            matches,
        );
    };

    if before_count == after_count {
        let positional: Vec<ArrayMatch> = (0..before_count)
            .filter(|offset| {
                same_value(
                    item(before, before_start + offset),
                    item(after, after_start + offset),
                )
            })
            .map(|offset| (before_start + offset, after_start + offset))
            .collect();
        if !positional.is_empty() {
            process(operations, &positional);
            return;
        }
    }

    let subsequence = identity_subsequence(
        before,
        before_start,
        before_end,
        after,
        after_start,
        after_end,
    );
    if let Some(subsequence) = subsequence.filter(|matches| !matches.is_empty()) {
        process(operations, &subsequence);
        return;
    }

    let identity = identity_anchors(
        before,
        before_start,
        before_end,
        after,
        after_start,
        after_end,
    );
    if !identity.is_empty() {
        process(operations, &identity);
        return;
    }

    let semantic = lcs_matches(
        &before[before_start..before_end],
        &after[after_start..after_end],
        semantically_aligned,
        MAX_SEMANTIC_CELLS,
    );
    if let Some(semantic) = semantic.filter(|matches| !matches.is_empty()) {
        let absolute: Vec<ArrayMatch> = semantic
            .into_iter()
            .map(|(before_index, after_index)| {
                (before_start + before_index, after_start + after_index)
            })
            .collect();
        process(operations, &absolute);
        return;
    }

    if before_count == 1 && after_count == 1 {
        diff_value(
            item(before, before_start),
            item(after, after_start),
            &child_path(path, Seg::Index(output_start)),
            operations,
            appended,
        );
        return;
    }
    emit_operation(
        operations,
        Op::Splice(
            path.to_vec(),
            output_start,
            before_count,
            slice(after, after_start, after_end),
        ),
    );
}

fn diff_array(
    before: &[Json],
    after: &[Json],
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    if equal_items(before, after) {
        return;
    }
    if before.len() == after.len()
        && before.len() > 1
        && !same_value(item(before, 0), item(after, 0))
        && !same_value(item(before, before.len() - 1), item(after, after.len() - 1))
    {
        // A window that moved by k items (a live query's newest rows, one added on top): about k identity comparisons
        // to find it and the rest to confirm it, not the matching of every item with every other.
        if shifted(before, after, path, operations) {
            return;
        }
        if let Some(order) = permutation(before, after) {
            emit_operation(operations, Op::Permute(path.to_vec(), order));
            return;
        }
    }
    diff_array_region(
        before,
        after,
        path,
        operations,
        appended,
        0,
        before.len(),
        0,
        after.len(),
        0,
    );
}

/// `equalJson` of two arrays: the same length and equal items, read in order until one differs.
fn equal_items(before: &[Json], after: &[Json]) -> bool {
    before.len() == after.len()
        && items(before, 0, before.len())
            .zip(items(after, 0, after.len()))
            .all(|((_, left), (_, right))| equal_json(left, right))
}

/// The index of the first item of `values` from `from` that is `value` (`===`), as `indexOf` finds it.
fn index_of(values: &[Json], value: &Json, from: usize) -> Option<usize> {
    items(values, from.min(values.len()), values.len())
        .find(|(_, item)| item.same(value))
        .map(|(index, _)| index)
}

/// Emits the two ops of `after` as `before` shifted by k items, its items the same objects (`===`): k new ones in front
/// and its last k gone, or its first k gone and k new ones behind. Whether it was such a shift. The ops are the ones
/// the region diff makes when the items that came are new, correct ones otherwise. The first item that came (the
/// last, shifted up) being one that left is no such shift: a rotation goes to `permutation`, an edited one to the
/// region diff, which keeps what it can.
fn shifted(before: &[Json], after: &[Json], path: &[Seg], operations: &mut Operations) -> bool {
    let length = before.len();
    if let Some(down) = index_of(after, item(before, 0), 1)
        && !items(before, length - down, length).any({
            let first = item(after, 0);
            move |(_, value)| value.same(first)
        })
        && same_run(before, 0, after, down, length - down)
    {
        emit_operation(
            operations,
            Op::Splice(path.to_vec(), 0, 0, slice(after, 0, down)),
        );
        emit_operation(
            operations,
            Op::Splice(path.to_vec(), length, down, Vec::new()),
        );
        return true;
    }
    if let Some(up) = index_of(before, item(after, 0), 1)
        && !items(before, 0, up).rev().any({
            let last = item(after, length - 1);
            move |(_, value)| value.same(last)
        })
        && same_run(before, up, after, 0, length - up)
    {
        emit_operation(operations, Op::Splice(path.to_vec(), 0, up, Vec::new()));
        emit_operation(
            operations,
            Op::Splice(path.to_vec(), length - up, 0, slice(after, length - up, length)),
        );
        return true;
    }
    false
}

/// Whether `count` items of `before` from `from` are the items of `after` from `to`, the same objects.
fn same_run(before: &[Json], from: usize, after: &[Json], to: usize, count: usize) -> bool {
    items(before, from, from + count)
        .zip(items(after, to, to + count))
        .all(|((_, left), (_, right))| left.same(right))
}

fn diff_object(
    before: &JsonObject,
    after: &JsonObject,
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    let reserved = |key: &String| super::is_reserved(key);
    if before.keys().any(reserved) || after.keys().any(reserved) {
        if before != after {
            emit_set(path, &Json::object(after.clone()), operations);
        }
        return;
    }
    for (key, value) in after {
        if operations.overflowed {
            return;
        }
        let child = child_path(path, Seg::Key(key.clone()));
        match before.get(key) {
            Some(previous) => diff_value(previous, value, &child, operations, appended),
            None => emit_set(&child, value, operations),
        }
    }
    for key in before.keys() {
        if operations.overflowed {
            return;
        }
        if !after.contains_key(key) {
            emit_operation(
                operations,
                Op::Delete(child_path(path, Seg::Key(key.clone()))),
            );
        }
    }
}

fn child_path(path: &[Seg], seg: Seg) -> Vec<Seg> {
    let mut child = Vec::with_capacity(path.len() + 1);
    child.extend_from_slice(path);
    child.push(seg);
    child
}

pub(crate) fn diff_value(
    before: &Json,
    after: &Json,
    path: &[Seg],
    operations: &mut Operations,
    appended: Appended<'_>,
) {
    if before.same(after) || operations.overflowed {
        return;
    }
    match (before, after) {
        (Json::String(previous), Json::String(next)) if !path.is_empty() => {
            match appended(path, previous) {
                Some(text) if !text.is_empty() => {
                    emit_operation(operations, Op::Append(path.to_vec(), text))
                }
                Some(_) => {}
                None => emit_string(previous, next, path, operations),
            }
        }
        (Json::Array(previous), Json::Array(next)) => {
            diff_array(previous, next, path, operations, appended)
        }
        (Json::Object(previous), Json::Object(next)) => {
            diff_object(previous, next, path, operations, appended)
        }
        _ => emit_set(path, after, operations),
    }
}

/// The length of `String(number)`.
fn number_cost(number: f64) -> usize {
    pi_js::number_to_string(number).len()
}

fn json_cost(value: &Json) -> usize {
    match value {
        Json::Null => 4,
        Json::String(text) => pi_js::utf16_len(text) + 2,
        Json::Number(number) => number_cost(*number),
        Json::Bool(value) => {
            if *value {
                4
            } else {
                5
            }
        }
        Json::Array(items) => {
            let mut cost = 2;
            for (index, item) in items.iter().enumerate() {
                cost += json_cost(item) + usize::from(index != 0);
            }
            cost
        }
        Json::Object(members) => {
            let mut cost = 2;
            for (index, (key, value)) in members.iter().enumerate() {
                cost += pi_js::utf16_len(key) + 3 + json_cost(value) + usize::from(index != 0);
            }
            cost
        }
    }
}

fn path_cost(path: &[Seg]) -> usize {
    let mut cost = 2;
    for (index, segment) in path.iter().enumerate() {
        cost += match segment {
            Seg::Key(key) => pi_js::utf16_len(key) + 2,
            Seg::Index(index) => index.to_string().len(),
        } + usize::from(index != 0);
    }
    cost
}

/// `jsonCost` of a permutation, an array of indices.
fn permutation_cost(permutation: &[usize]) -> usize {
    let mut cost = 2;
    for (index, item) in permutation.iter().enumerate() {
        cost += item.to_string().len() + usize::from(index != 0);
    }
    cost
}

fn operation_cost(operation: &Op) -> usize {
    match operation {
        Op::Replace(value) => 6 + json_cost(value),
        Op::Set(path, value) => 7 + path_cost(path) + json_cost(value),
        Op::Delete(path) => 6 + path_cost(path),
        Op::Append(path, text) => 7 + path_cost(path) + pi_js::utf16_len(text) + 2,
        Op::Trim(path, count) => 7 + path_cost(path) + count.to_string().len(),
        Op::Splice(path, index, remove, items) => {
            let mut items_cost = 2;
            for (at, item) in items.iter().enumerate() {
                items_cost += json_cost(item) + usize::from(at != 0);
            }
            10 + path_cost(path) + index.to_string().len() + remove.to_string().len() + items_cost
        }
        Op::Permute(path, permutation) => 7 + path_cost(path) + permutation_cost(permutation),
    }
}

/// Compute a compact operation batch from two immutable JSON revisions.
pub fn diff_revisions(before: &Json, after: &Json) -> Vec<Op> {
    let mut operations = Operations::default();
    diff_value(before, after, &[], &mut operations, &|_, _| None);
    if operations.overflowed {
        return vec![Op::Replace(after.clone())];
    }
    let operations = operations.ops;
    if operations.is_empty() || matches!(operations.first(), Some(Op::Replace(_))) {
        return operations;
    }
    let mut delta_cost = 2;
    for operation in &operations {
        delta_cost += operation_cost(operation) + 1;
    }
    if delta_cost < 65_536 {
        return operations;
    }
    let snapshot_cost = json_cost(after) + 6;
    if delta_cost >= snapshot_cost {
        vec![Op::Replace(after.clone())]
    } else {
        operations
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::delta::apply_immutable;

    #[test]
    fn diffs_strings_objects_and_arrays_into_ops_that_replay() {
        let before = Json::from(
            json!({ "text": "abcdef", "gone": 1, "rows": [1, 2, 3], "same": { "n": 1 } }),
        );
        let after = Json::from(
            json!({ "text": "defxyz", "rows": [1, 9, 3, 4], "same": { "n": 1 }, "new": true }),
        );
        let ops = diff_revisions(&before, &after);
        assert_eq!(apply_immutable(&before, &ops).unwrap(), after);
        assert!(ops.contains(&Op::Trim(vec![Seg::from("text")], 3)));
        assert!(ops.contains(&Op::Delete(vec![Seg::from("gone")])));
        assert!(diff_revisions(&before, &before.clone()).is_empty());
    }

    #[test]
    fn costs_ops_as_their_json_text() {
        let operations = [
            Op::Set(
                vec![Seg::from("a"), Seg::Index(12)],
                Json::from(json!({ "k": [1.5, null] })),
            ),
            Op::Permute(vec![Seg::from("v")], vec![2, 10, 0]),
            Op::Splice(vec![Seg::from("v")], 3, 1, vec![Json::from(true)]),
        ];
        // Upstream's splice cost counts one character more than the op's JSON text.
        for (operation, extra) in operations.iter().zip([0, 0, 1]) {
            let text = pi_js::stringify(&operation.to_json().to_value());
            assert_eq!(operation_cost(operation), text.len() + extra, "{text}");
        }
    }
}
