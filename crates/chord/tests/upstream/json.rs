//! Port of packages/chord/test/json.test.ts at upstream 0b251093e.
//!
//! Values are serde values (`crate::json`'s header): `undefined` is `None`, a sparse array's hole is `None`, a
//! `Uint8Array` is bytes, and a symbol key is a map key with no string form. Cycles, prototypes, accessors,
//! non-enumerable properties, extra array keys and array subclasses cannot be built from a Rust value, so the
//! assertions on them have no Rust counterpart; each case keeps the assertions that can.

use serde::{Serialize, Serializer};

/// `new Uint8Array(bytes)`: serializes as bytes.
struct Uint8Array(Vec<u8>);

impl Serialize for Uint8Array {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0)
    }
}

mod isjsonvalue {
    use chord::json::is_json_value;
    use serde::Serialize;
    use serde_json::json;

    use super::Uint8Array;

    #[test]
    fn checks_strict_json_without_normalizing_it() {
        #[derive(Serialize)]
        struct Omitted {
            omitted: Option<f64>,
        }

        assert!(is_json_value(&json!({ "nested": [1, true, null] })));
        assert!(!is_json_value(&Omitted { omitted: None }));
        assert!(!is_json_value(&Uint8Array(vec![1])));
        assert!(!is_json_value(&f64::INFINITY));
        // A cyclic object cannot be built from a Rust value.
    }
}

mod copyjson {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use chord::json::{CopyJsonOptions, copy_json, is_json_value};
    use indexmap::IndexMap;
    use serde::Serialize;
    use serde_json::{Value, json};

    #[test]
    fn copies_strict_json_without_retaining_aliases() {
        #[derive(Serialize)]
        struct Shared {
            value: f64,
        }
        #[derive(Serialize)]
        struct Input {
            left: Arc<Shared>,
            right: Arc<Shared>,
        }

        let shared = Arc::new(Shared { value: 1.0 });
        let input = Input {
            left: shared.clone(),
            right: shared.clone(),
        };
        let mut copied = copy_json(&input, None).unwrap();
        assert_eq!(
            copied,
            json!({ "left": { "value": 1.0 }, "right": { "value": 1.0 } })
        );
        // Each branch is its own value: changing one leaves the other and the input as they were.
        copied["left"]["value"] = json!(2);
        assert_eq!(copied["right"], json!({ "value": 1.0 }));
        assert_eq!(shared.value, 1.0);
    }

    #[test]
    fn optionally_omits_undefined_object_properties_without_normalizing_arrays() {
        #[derive(Serialize)]
        struct Nested {
            omitted: Option<f64>,
            kept: bool,
        }
        #[derive(Serialize)]
        struct Input {
            kept: f64,
            omitted: Option<f64>,
            nested: Nested,
        }

        let input = Input {
            kept: 1.0,
            omitted: None,
            nested: Nested {
                omitted: None,
                kept: true,
            },
        };
        let omit = Some(CopyJsonOptions {
            omit_undefined_properties: true,
        });
        assert!(
            copy_json(&input, None)
                .unwrap_err()
                .to_string()
                .contains("strict JSON")
        );
        assert_eq!(
            copy_json(&input, omit).unwrap(),
            json!({ "kept": 1.0, "nested": { "kept": true } })
        );
        assert!(
            copy_json(&[None::<Value>], omit)
                .unwrap_err()
                .to_string()
                .contains("strict JSON")
        );
    }

    #[test]
    fn preserves_null_prototypes_and_own_proto_data_properties() {
        // A Rust map has no prototype; the property named `__proto__` is copied as an own property.
        let mut input = IndexMap::new();
        input.insert("__proto__", json!({ "safe": true }));
        let copied = copy_json(&input, None).unwrap();
        let object = copied.as_object().unwrap();
        assert!(object.contains_key("__proto__"));
        assert_eq!(copied["__proto__"], json!({ "safe": true }));
    }

    #[test]
    fn rejects_cycles_and_non_strict_container_properties() {
        /// A key with no string form, as a symbol has none.
        #[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
        struct Symbol(&'static str, u8);

        // `sparse[1] = 1` leaves a hole at index 0.
        let sparse = vec![None, Some(1.0)];
        let mut symbol = BTreeMap::new();
        symbol.insert(Symbol("value", 0), 1.0);
        // Cycles, extra array keys, array subclasses, accessors and non-enumerable properties cannot be built from a
        // Rust value.
        assert!(!is_json_value(&sparse));
        assert!(
            copy_json(&sparse, None)
                .unwrap_err()
                .to_string()
                .contains("strict JSON")
        );
        assert!(!is_json_value(&symbol));
        assert!(
            copy_json(&symbol, None)
                .unwrap_err()
                .to_string()
                .contains("strict JSON")
        );
    }
}
