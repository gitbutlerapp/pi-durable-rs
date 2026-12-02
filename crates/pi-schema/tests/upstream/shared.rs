//! Port of packages/schema/test/shared.test.ts at upstream 0b251093e.
//!
//! Values shared across compiled schemas hold nothing alive: a cached pattern goes once its schemas are dropped.
//!
//! Upstream runs the garbage collector and watches a `WeakRef`; Rust drops values when their last `Arc` goes, so the
//! test drops the validators and watches a `Weak`. Tests in this target run in parallel in one process, so the cache
//! is counted by the sources this test uses (`shared_regex_count_with_prefix`), not in total.

use std::sync::Arc;

use pi_schema::shared::shared_regex_count_with_prefix;
use pi_schema::{CompileOptions, Validator, compile};
use serde_json::json;

mod shared_checks {
    use super::*;

    #[test]
    fn share_the_module_level_check_of_a_bare_type() {
        let a = compile(
            &json!({ "type": "string", "description": "a" }),
            &CompileOptions::default(),
        )
        .unwrap();
        let b = compile(
            &json!({ "type": "string", "title": "b" }),
            &CompileOptions::default(),
        )
        .unwrap();
        assert!(Arc::ptr_eq(a.compiled_check(), b.compiled_check()));
    }

    #[test]
    fn share_a_pattern_s_regular_expression_and_drop_it_with_the_last_schema_that_uses_it() {
        let prefix = "^unique-";
        let before = shared_regex_count_with_prefix(prefix);
        let validators: Vec<Validator> = (0..50)
            .map(|i| {
                compile(
                    &json!({ "type": "string", "pattern": format!("^unique-{i}$") }),
                    &CompileOptions::default(),
                )
                .unwrap()
            })
            .collect();
        let again = compile(
            &json!({ "type": "string", "pattern": "^unique-0$" }),
            &CompileOptions::default(),
        )
        .unwrap();
        assert_eq!(shared_regex_count_with_prefix(prefix), before + 50);
        assert!(again.check(&json!("unique-0")).unwrap());
        let check = Arc::downgrade(validators[0].compiled_check());
        drop(validators);
        // `again` still uses ^unique-0$; the other 49 patterns are gone.
        assert!(check.upgrade().is_none());
        assert_eq!(shared_regex_count_with_prefix(prefix), before + 1);
    }
}
