//! How code mode names tools: the identifiers scripts use, and how the names scripts write match tool names.

/// The identifier a script uses for a tool: characters that are not valid in a JavaScript
/// identifier become `_`. `mcp__docs__search` stays as is, `my-tool` becomes `my_tool`.
///
/// As JavaScript's `for...of` does, this walks code points, so a character outside the BMP becomes one `_`.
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

/// A name as code mode compares the names scripts write: lowercase, without punctuation. `Delete-File`, `delete_file`
/// and `deleteFile` compare equal. The sandbox's prelude compares members the same way.
pub fn comparable_name(name: &str) -> String {
    name.to_lowercase()
        .chars()
        .filter(|char| char.is_ascii_lowercase() || char.is_ascii_digit())
        .collect()
}

/// The tool `name` names among `tools`, each named by `name_of`: the one of that exact name, else the only one equal to
/// it as a [`comparable_name`].
pub fn find_tool_named<T>(
    tools: impl IntoIterator<Item = T>,
    name: &str,
    name_of: impl Fn(&T) -> &str,
) -> Option<T> {
    let wanted = comparable_name(name);
    let mut close = Vec::new();
    for tool in tools {
        if name_of(&tool) == name {
            return Some(tool);
        }
        if comparable_name(name_of(&tool)) == wanted {
            close.push(tool);
        }
    }
    if close.len() == 1 { close.pop() } else { None }
}

/// The pending namespace a call's name is under: the longest of `namespaces` that `name` starts with, followed by `__`.
/// The sandbox calls a pending namespace's tool by that namespace's name and the rest as the script wrote it.
pub fn pending_namespace_of<'a, S: AsRef<str>>(name: &str, namespaces: &'a [S]) -> Option<&'a str> {
    let mut found: Option<&'a str> = None;
    for namespace in namespaces {
        let namespace = namespace.as_ref();
        let under = name
            .strip_prefix(namespace)
            .is_some_and(|rest| rest.starts_with("__"));
        if under && found.is_none_or(|found| namespace.len() > found.len()) {
            found = Some(namespace);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::{comparable_name, find_tool_named, pending_namespace_of, to_codemode_identifier};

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

    #[test]
    fn compares_names_without_case_and_punctuation() {
        assert_eq!(comparable_name("Delete-File"), "deletefile");
        assert_eq!(comparable_name("delete_file"), "deletefile");
        assert_eq!(comparable_name("deleteFile"), "deletefile");
    }

    #[test]
    fn finds_the_exact_tool_else_the_only_close_one() {
        let tools = [
            "docs__search",
            "docs__Search_All",
            "docs__search_all",
            "docs__list",
        ];
        let find = |name| find_tool_named(tools, name, |tool| tool);
        assert_eq!(find("docs__Search"), Some("docs__search"));
        assert_eq!(find("docs__search"), Some("docs__search"));
        assert_eq!(find("docs__LIST"), Some("docs__list"));
        // Two tools compare equal and neither is named exactly so.
        assert_eq!(find("docs__searchAll"), None);
        assert_eq!(find("docs__missing"), None);
    }

    #[test]
    fn the_longest_pending_namespace_wins() {
        let namespaces = ["mcp__docs", "mcp__docs__deep"];
        assert_eq!(
            pending_namespace_of("mcp__docs__deep__x", &namespaces),
            Some("mcp__docs__deep")
        );
        assert_eq!(
            pending_namespace_of("mcp__docs__search", &namespaces),
            Some("mcp__docs")
        );
        assert_eq!(pending_namespace_of("mcp__docs", &namespaces), None);
        assert_eq!(pending_namespace_of("mcp__docsearch", &namespaces), None);
    }
}
