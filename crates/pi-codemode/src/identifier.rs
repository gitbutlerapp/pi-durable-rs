//! Port of packages/codemode/src/identifier.ts at upstream 0b251093e.

/// The identifier a script uses for a tool: characters that are not valid in a JavaScript
/// identifier become `_`. `mcp__docs__search` stays as is, `my-tool` becomes `my_tool`.
///
/// Like upstream's `for...of`, this walks code points, so a character outside the BMP becomes one `_`.
pub fn to_codemode_identifier(name: &str) -> String {
    let mut identifier = String::new();
    for char in name.chars() {
        let valid = if identifier.is_empty() {
            char.is_ascii_alphabetic() || char == '_' || char == '$'
        } else {
            char.is_ascii_alphanumeric() || char == '_' || char == '$'
        };
        identifier.push(if valid { char } else { '_' });
    }
    if identifier.is_empty() {
        "_".to_owned()
    } else {
        identifier
    }
}

#[cfg(test)]
mod tests {
    use super::to_codemode_identifier;

    #[test]
    fn replaces_invalid_characters() {
        assert_eq!(
            to_codemode_identifier("mcp__docs__search"),
            "mcp__docs__search"
        );
        assert_eq!(to_codemode_identifier("my-tool"), "my_tool");
        assert_eq!(to_codemode_identifier("1abc"), "_abc");
        assert_eq!(to_codemode_identifier("a😀b"), "a_b");
        assert_eq!(to_codemode_identifier(""), "_");
    }
}
