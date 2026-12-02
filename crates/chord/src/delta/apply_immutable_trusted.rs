//! Port of packages/chord/src/delta/apply-immutable-trusted.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Copy on write is `Arc::make_mut` (see `delta`'s header): a container is copied when anything else holds it, which
//!   is what upstream's `owned` set tracks, so each touched container is copied once per call.
//! - Upstream trusts the ops and lets a bad one throw a `TypeError` or write past the end; Rust returns the same
//!   `TypeError` messages and clamps splice offsets to the array, since an index out of range would panic.
//!
//! Not ported: `DATA_DESCRIPTOR`, `defineData`, `shallowCopy`: JavaScript property descriptors and object copies;
//! a Rust write is an assignment and a copy is `Arc::make_mut`.

use std::sync::Arc;

use super::{Json, Op, Seg, TypeError, owned_slice};

/// Apply self-produced trusted operations while copying each touched container once.
pub fn apply_immutable_trusted(target: &Json, operations: &[Op]) -> Result<Json, TypeError> {
    let mut root = target.clone();
    for operation in operations {
        match operation {
            Op::Replace(value) => {
                root = value.clone();
            }
            Op::Splice(path, start, remove, items) => {
                let Json::Array(target) = copy_path(&mut root, path, path.len())? else {
                    return Err(type_error("Trusted array operation target is not an array"));
                };
                splice_trusted(Arc::make_mut(target), *start, *remove, items);
            }
            Op::Permute(path, permutation) => {
                let Json::Array(target) = copy_path(&mut root, path, path.len())? else {
                    return Err(type_error("Trusted array operation target is not an array"));
                };
                permute_trusted(Arc::make_mut(target).as_mut_slice(), permutation)?;
            }
            Op::Set(path, _) | Op::Delete(path) | Op::Append(path, _) | Op::Trim(path, _) => {
                let Some(key) = path.last() else {
                    return Err(type_error("Trusted operation path is not a container"));
                };
                let target = copy_path(&mut root, path, path.len() - 1)?;
                match operation {
                    Op::Set(_, value) => define_data(target, key, value.clone())?,
                    Op::Delete(_) => match target {
                        Json::Array(items) => {
                            let Seg::Index(index) = key else {
                                return Err(type_error(
                                    "Trusted array deletion key is not numeric",
                                ));
                            };
                            splice_trusted(Arc::make_mut(items), *index, 1, &[]);
                        }
                        Json::Object(members) => {
                            Arc::make_mut(members).shift_remove(key.key().as_ref());
                        }
                        _ => unreachable!("copy_path returns a container"),
                    },
                    Op::Append(_, text) => {
                        let Some(Json::String(mut current)) = read(target, key) else {
                            return Err(type_error("Trusted append target is not a string"));
                        };
                        current.push_str(text);
                        define_data(target, key, Json::String(current))?;
                    }
                    Op::Trim(_, count) => {
                        let Some(Json::String(current)) = read(target, key) else {
                            return Err(type_error("Trusted truncate target is not a string"));
                        };
                        define_data(target, key, Json::from(owned_slice(&current, *count, None)))?;
                    }
                    _ => unreachable!("handled above"),
                }
            }
        }
    }
    Ok(root)
}

fn type_error(message: &str) -> TypeError {
    TypeError {
        message: message.to_owned(),
    }
}

/// The container at `path[..length]`, with it and every container above it made unique.
fn copy_path<'a>(
    root: &'a mut Json,
    path: &[Seg],
    length: usize,
) -> Result<&'a mut Json, TypeError> {
    if !root.is_container() {
        return Err(type_error("Trusted operation root is not a container"));
    }
    let mut destination = root;
    for segment in &path[..length] {
        let child = match destination {
            Json::Array(items) => match segment {
                Seg::Index(index) if *index < items.len() => {
                    Some(&mut Arc::make_mut(items)[*index])
                }
                _ => None,
            },
            Json::Object(members) => Arc::make_mut(members).get_mut(segment.key().as_ref()),
            _ => None,
        };
        match child {
            Some(child) if child.is_container() => destination = child,
            _ => return Err(type_error("Trusted operation path is not a container")),
        }
    }
    Ok(destination)
}

fn read(target: &Json, key: &Seg) -> Option<Json> {
    target.get(key).cloned()
}

fn define_data(target: &mut Json, key: &Seg, value: Json) -> Result<(), TypeError> {
    match target {
        Json::Array(items) => {
            let Seg::Index(index) = key else {
                return Err(type_error("Trusted array write key is not numeric"));
            };
            let items = Arc::make_mut(items);
            if *index < items.len() {
                items[*index] = value;
            } else {
                items.resize(*index, Json::Null);
                items.push(value);
            }
        }
        Json::Object(members) => {
            Arc::make_mut(members).insert(key.key().into_owned(), value);
        }
        _ => unreachable!("copy_path returns a container"),
    }
    Ok(())
}

fn splice_trusted(target: &mut Vec<Json>, start: usize, remove: usize, items: &[Json]) {
    let start = start.min(target.len());
    let end = start.saturating_add(remove).min(target.len());
    target.splice(start..end, items.iter().cloned());
}

fn permute_trusted(target: &mut [Json], permutation: &[usize]) -> Result<(), TypeError> {
    if target.len() != permutation.len() {
        return Err(type_error("Trusted permutation length mismatch"));
    }
    let previous = target.to_vec();
    for (index, &from) in permutation.iter().enumerate() {
        target[index] = previous[from].clone();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::delta::assert_valid_op;

    fn op(value: serde_json::Value) -> Op {
        assert_valid_op(&Json::from(value)).unwrap()
    }

    #[test]
    fn applies_trusted_ops_without_touching_the_base() {
        let base = Json::from(
            json!({ "text": "abc", "rows": [1, 2, 3], "stable": { "n": 1 }, "gone": true }),
        );
        let result = apply_immutable_trusted(
            &base,
            &[
                op(json!(["t", ["text"], 1])),
                op(json!(["a", ["text"], "!"])),
                op(json!(["p", ["rows"], 1, 1, [9, 8]])),
                op(json!(["m", ["rows"], [3, 2, 1, 0]])),
                op(json!(["d", ["gone"]])),
                op(json!(["s", ["added"], [1]])),
            ],
        )
        .unwrap();
        assert_eq!(
            result,
            Json::from(
                json!({ "text": "bc!", "rows": [3, 8, 9, 1], "stable": { "n": 1 }, "added": [1] })
            )
        );
        assert!(result["stable"].same(&base["stable"]));
        assert_eq!(
            base,
            Json::from(
                json!({ "text": "abc", "rows": [1, 2, 3], "stable": { "n": 1 }, "gone": true })
            )
        );
    }

    #[test]
    fn rejects_a_path_through_a_primitive() {
        let base = Json::from(json!({ "text": "abc" }));
        let error =
            apply_immutable_trusted(&base, &[op(json!(["s", ["text", "x"], 1]))]).unwrap_err();
        assert_eq!(error.message, "Trusted operation path is not a container");
    }
}
