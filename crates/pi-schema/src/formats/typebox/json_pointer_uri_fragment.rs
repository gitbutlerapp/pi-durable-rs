//! Port of packages/schema/src/formats/typebox/json_pointer_uri_fragment.ts at upstream 0b251093e.
//!
//! Adapted from TypeBox (MIT, Copyright (c) 2017-2026 Haydn Paterson); the notice is in `formats/mod.rs`.
//!
//! Deviations: the `i` flag regex runs through `test_ignore_case`, which matches JavaScript's case folding.

use std::sync::LazyLock;

use regress::Regex;

use crate::formats::test_ignore_case;

static JSON_POINTER_URI_FRAGMENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::with_flags(
        r#"^#(?:\/(?:[a-z0-9_\-.!$&'()*+,;:=@]|%[0-9a-f]{2}|~0|~1)*)*$"#,
        "i",
    )
    .expect("valid pattern")
});

/// Returns true if the value is a json pointer uri fragment (<https://datatracker.ietf.org/doc/html/rfc6901>, after
/// ajv-formats).
pub fn is_json_pointer_uri_fragment(value: &str) -> bool {
    test_ignore_case(&JSON_POINTER_URI_FRAGMENT, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragments() {
        assert!(is_json_pointer_uri_fragment("#"));
        assert!(is_json_pointer_uri_fragment("#/foo/0"));
        assert!(is_json_pointer_uri_fragment("#/a~1b/m~0n"));
        assert!(is_json_pointer_uri_fragment("#/c%25d/%20"));
        assert!(!is_json_pointer_uri_fragment("/foo"));
        assert!(!is_json_pointer_uri_fragment("#foo"));
        assert!(!is_json_pointer_uri_fragment("#/c%d"));
        assert!(!is_json_pointer_uri_fragment("#/~2"));
        assert!(!is_json_pointer_uri_fragment("#/a b"));
    }
}
