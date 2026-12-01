//! Port of packages/chord/src/delta/revision-validator.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Values are [`Json`] trees. Cycles, accessors, symbol keys, class instances and sparse arrays cannot be built
//!   from one, so the checks for them have nothing to check; what is left is upstream's `assertPrimitive`: a number
//!   must be finite.
//! - Upstream remembers validated containers in a `WeakSet`. Rust keeps a weak reference per container address, so a
//!   freed container whose address is reused is not taken for validated.
//!
//! Not ported: `assertPlainObject`, `assertDenseArray`: a [`Json`] container is always a plain object or a dense array.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use super::{Json, JsonObject, TypeError};

enum WeakContainer {
    Array(Weak<Vec<Json>>),
    Object(Weak<JsonObject>),
}

impl WeakContainer {
    fn is(&self, value: &Json) -> bool {
        match (self, value) {
            (Self::Array(weak), Json::Array(array)) => {
                weak.upgrade().is_some_and(|held| Arc::ptr_eq(&held, array))
            }
            (Self::Object(weak), Json::Object(object)) => weak
                .upgrade()
                .is_some_and(|held| Arc::ptr_eq(&held, object)),
            _ => false,
        }
    }
}

fn address(value: &Json) -> usize {
    match value {
        Json::Array(array) => Arc::as_ptr(array) as usize,
        Json::Object(object) => Arc::as_ptr(object) as usize,
        _ => 0,
    }
}

/// Validates immutable replica revisions while skipping containers validated in earlier revisions.
#[derive(Default)]
pub struct JsonRevisionValidator {
    validated: HashMap<usize, WeakContainer>,
}

impl JsonRevisionValidator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn validate(&mut self, value: &Json) -> Result<Json, TypeError> {
        self.validate_value(value)?;
        // Forget containers that no revision holds any more, so the map stays as large as the live revisions.
        if self.validated.len() > 1024 {
            self.validated.retain(|_, weak| match weak {
                WeakContainer::Array(weak) => weak.strong_count() > 0,
                WeakContainer::Object(weak) => weak.strong_count() > 0,
            });
        }
        Ok(value.clone())
    }

    fn validate_value(&mut self, value: &Json) -> Result<(), TypeError> {
        if !value.is_container() {
            return assert_primitive(value);
        }
        if self
            .validated
            .get(&address(value))
            .is_some_and(|weak| weak.is(value))
        {
            return Ok(());
        }
        match value {
            Json::Array(items) => {
                for item in items.iter() {
                    self.validate_value(item)?;
                }
                self.validated
                    .insert(address(value), WeakContainer::Array(Arc::downgrade(items)));
            }
            Json::Object(members) => {
                for member in members.values() {
                    self.validate_value(member)?;
                }
                self.validated.insert(
                    address(value),
                    WeakContainer::Object(Arc::downgrade(members)),
                );
            }
            _ => unreachable!("checked above"),
        }
        Ok(())
    }
}

fn assert_primitive(value: &Json) -> Result<(), TypeError> {
    match value {
        Json::Number(number) if !number.is_finite() => Err(TypeError {
            message: "Replicated state values must be strict JSON".to_owned(),
        }),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn accepts_strict_json_and_rejects_non_finite_numbers() {
        let mut validator = JsonRevisionValidator::new();
        let value = Json::from(json!({ "rows": [1, "two", null, true, { "n": 3.5 }] }));
        assert_eq!(validator.validate(&value).unwrap(), value);
        // The second revision shares the validated rows and replaces the rest.
        let next = Json::object(
            [
                ("rows".to_owned(), value["rows"].clone()),
                ("bad".to_owned(), Json::Number(f64::NAN)),
            ]
            .into_iter()
            .collect(),
        );
        assert_eq!(
            validator.validate(&next).unwrap_err().message,
            "Replicated state values must be strict JSON"
        );
    }
}
