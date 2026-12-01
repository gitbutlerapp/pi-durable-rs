//! Port of packages/schema/src/annotations.ts at upstream 0b251093e.
//!
//! Annotation tracking for `unevaluatedProperties` and `unevaluatedItems`: annotating checks record which
//! properties and items a schema evaluated. Only schemas that use those keywords compile into these closures.
//!
//! Deviations: a recursive reference goes through a `Weak` slot (`indirect_annotating`), where upstream's closure
//! holds the slot strongly and relies on the garbage collector for the cycle. The dynamic scope is shared behind a
//! `Mutex`, since checks are `Send + Sync`.

use std::collections::HashSet;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, Weak};

use serde_json::Value;

use crate::shared::SharedRegex;
use crate::types::Check;

/// What a schema evaluated: property names (or all of them), the evaluated item prefix, items matched by `contains`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Annotations {
    pub props: Option<HashSet<String>>,
    pub all_props: bool,
    pub items: usize,
    pub all_items: bool,
    pub indexes: Option<HashSet<usize>>,
}

/// A check that records what it evaluated into `a` when it passes.
pub type AnnotatingCheck = Arc<dyn Fn(&Value, &mut Annotations) -> bool + Send + Sync>;

/// Empty annotations.
pub fn new_annotations() -> Annotations {
    Annotations { props: None, all_props: false, items: 0, all_items: false, indexes: None }
}

fn merge(a: &mut Annotations, b: Annotations) {
    if let Some(props) = b.props {
        for k in props {
            add_prop(a, k);
        }
    }
    a.all_props |= b.all_props;
    if b.items > a.items {
        a.items = b.items;
    }
    a.all_items |= b.all_items;
    if let Some(indexes) = b.indexes {
        for i in indexes {
            add_index(a, i);
        }
    }
}

fn add_prop(a: &mut Annotations, key: String) {
    a.props.get_or_insert_with(HashSet::new).insert(key);
}

fn add_index(a: &mut Annotations, index: usize) {
    a.indexes.get_or_insert_with(HashSet::new).insert(index);
}

pub static ANNOTATING_TRUE: LazyLock<AnnotatingCheck> = LazyLock::new(|| Arc::new(|_, _| true));
pub static ANNOTATING_FALSE: LazyLock<AnnotatingCheck> = LazyLock::new(|| Arc::new(|_, _| false));

/// The slot a recursive annotating reference goes through, set once the referenced check is built.
pub type AnnotatingSlot = Arc<OnceLock<Weak<dyn Fn(&Value, &mut Annotations) -> bool + Send + Sync>>>;

/// The indirection a recursive reference goes through.
///
/// The slot holds its check weakly: the check is an ancestor of this closure in the tree of checks, which its
/// validator holds, so a strong reference would be a cycle that never drops.
pub fn indirect_annotating(slot: AnnotatingSlot) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let check = slot.get().and_then(Weak::upgrade).expect("a recursive check outlives its root");
        check(v, a)
    })
}

/// A plain check in annotating position: it evaluates nothing that unevaluated* sees.
pub fn ignore_annotations(check: Check) -> AnnotatingCheck {
    Arc::new(move |v, _| check(v))
}

/// An annotating check run as a plain check, with fresh annotations.
pub fn with_fresh_annotations(check: AnnotatingCheck) -> Check {
    Arc::new(move |v| check(v, &mut new_annotations()))
}

/// `check` with `uri` pushed onto the dynamic scope while it runs.
pub fn scoped_annotating(scope: Arc<Mutex<Vec<String>>>, uri: String, check: AnnotatingCheck) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        scope.lock().expect("dynamic scope").push(uri.clone());
        let ok = check(v, a);
        scope.lock().expect("dynamic scope").pop();
        ok
    })
}

/// unevaluated* sees only the annotations of its own schema, never those of its siblings in the parent.
pub fn isolate_annotations(check: AnnotatingCheck) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let mut b = new_annotations();
        if !check(v, &mut b) {
            return false;
        }
        merge(a, b);
        true
    })
}

/// The non-annotating keywords, then each annotating part in order.
pub fn annotate_all(plain: Check, parts: Vec<AnnotatingCheck>) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        if !plain(v) {
            return false;
        }
        for part in &parts {
            if !part(v, a) {
                return false;
            }
        }
        true
    })
}

/// `properties`, `patternProperties` and `additionalProperties`.
pub fn annotate_object(
    props: Vec<(String, Check)>,
    patterns: Vec<(Arc<SharedRegex>, Check)>,
    additional: Option<Check>,
) -> AnnotatingCheck {
    let declared: HashSet<String> = props.iter().map(|(k, _)| k.clone()).collect();
    Arc::new(move |v, a| {
        let Value::Object(o) = v else { return true };
        let mut seen: Vec<&str> = Vec::new();
        for (k, check) in &props {
            let Some(x) = o.get(k) else { continue };
            if !check(x) {
                return false;
            }
            seen.push(k);
        }
        for (k, x) in o {
            let mut matched = declared.contains(k);
            for (re, check) in &patterns {
                if re.test(k) {
                    if !check(x) {
                        return false;
                    }
                    matched = true;
                    seen.push(k);
                }
            }
            if !matched && let Some(additional) = &additional {
                if !additional(x) {
                    return false;
                }
                seen.push(k);
            }
        }
        for k in seen {
            add_prop(a, k.to_string());
        }
        true
    })
}

/// `prefixItems`/`items`/`additionalItems` and `contains` with its bounds.
pub fn annotate_array(
    prefix: Vec<Check>,
    rest: Option<Check>,
    contains: Option<Check>,
    min_contains: f64,
    max_contains: f64,
) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let Value::Array(v) = v else { return true };
        let m = v.len().min(prefix.len());
        for i in 0..m {
            if !prefix[i](&v[i]) {
                return false;
            }
        }
        if let Some(rest) = &rest {
            for item in v.iter().skip(prefix.len()) {
                if !rest(item) {
                    return false;
                }
            }
            a.all_items = true;
        }
        if m > a.items {
            a.items = m;
        }
        if let Some(contains) = &contains {
            let mut n = 0usize;
            for (i, item) in v.iter().enumerate() {
                if contains(item) {
                    n += 1;
                    add_index(a, i);
                }
            }
            if (n as f64) < min_contains || (n as f64) > max_contains {
                return false;
            }
        }
        true
    })
}

/// `anyOf` (or `oneOf` when `exactly_one`): every passing branch contributes its annotations.
pub fn annotate_any(branches: Vec<AnnotatingCheck>, exactly_one: bool) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let mut n = 0;
        for branch in &branches {
            let mut b = new_annotations();
            if branch(v, &mut b) {
                n += 1;
                merge(a, b);
            }
        }
        if exactly_one { n == 1 } else { n > 0 }
    })
}

/// `if`, `then` and `else`: a passing `if` contributes its annotations even without `then`.
pub fn annotate_if(
    cond: AnnotatingCheck,
    then: Option<AnnotatingCheck>,
    otherwise: Option<AnnotatingCheck>,
) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let mut b = new_annotations();
        if cond(v, &mut b) {
            merge(a, b);
            return then.as_ref().is_none_or(|then| then(v, a));
        }
        otherwise.as_ref().is_none_or(|otherwise| otherwise(v, a))
    })
}

/// One `dependentSchemas` entry.
pub fn annotate_dependent(key: String, check: AnnotatingCheck) -> AnnotatingCheck {
    Arc::new(move |v, a| match v {
        Value::Object(o) if o.contains_key(&key) => check(v, a),
        _ => true,
    })
}

/// `unevaluatedProperties`: every property no other keyword evaluated passes `check`.
pub fn unevaluated_properties(check: Check) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let Value::Object(o) = v else { return true };
        if a.all_props {
            return true;
        }
        for (k, x) in o {
            if !a.props.as_ref().is_some_and(|p| p.contains(k)) && !check(x) {
                return false;
            }
        }
        a.all_props = true;
        true
    })
}

/// `unevaluatedItems`: every item no other keyword evaluated passes `check`.
pub fn unevaluated_items(check: Check) -> AnnotatingCheck {
    Arc::new(move |v, a| {
        let Value::Array(v) = v else { return true };
        if a.all_items {
            return true;
        }
        for (i, item) in v.iter().enumerate().skip(a.items) {
            if !a.indexes.as_ref().is_some_and(|x| x.contains(&i)) && !check(item) {
                return false;
            }
        }
        a.all_items = true;
        true
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn unevaluated_properties_sees_only_evaluated_names() {
        let object = annotate_object(vec![("a".into(), Arc::new(|_: &Value| true) as Check)], vec![], None);
        let never: Check = Arc::new(|_| false);
        let all = annotate_all(Arc::new(|_| true), vec![object, unevaluated_properties(never)]);
        assert!(all(&json!({ "a": 1 }), &mut new_annotations()));
        assert!(!all(&json!({ "a": 1, "b": 2 }), &mut new_annotations()));
    }
}
