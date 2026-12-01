//! Port of packages/chord/src/sqlite/schema.ts at upstream 0b251093e.

use super::database::SqliteError;

/// Validate a prefix before using it as part of a SQLite identifier.
pub fn validate_sqlite_schema_prefix(prefix: &str) -> Result<(), SqliteError> {
    // /^[A-Za-z_][A-Za-z0-9_]*$/
    let mut bytes = prefix.bytes();
    let valid = bytes
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_');
    if !valid {
        return Err(SqliteError::InvalidSchemaPrefix(prefix.to_owned()));
    }
    if prefix.to_lowercase().starts_with("sqlite_") {
        return Err(SqliteError::ReservedSchemaPrefix(prefix.to_owned()));
    }
    Ok(())
}
