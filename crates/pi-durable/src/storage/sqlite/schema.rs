//! Port of packages/durable/src/storage/sqlite/schema.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `TABLE_NAMES` and `INDEX_NAMES` are the structs [`SqliteTables`] and [`SqliteIndexes`], built by one function each
//!   from a prefix, instead of objects mapped through `prefixIdentifiers`.
//! - `createSqliteSchema` returns the prefix's validation error instead of throwing it.

use std::sync::LazyLock;

use chord::sqlite::SqliteError;
pub use chord::sqlite::validate_sqlite_schema_prefix;

/// The tables of the durable schema, each name under the schema's prefix.
///
/// Immutable identifier history for migrations and runtime queries. Never change or remove an existing value; a
/// rename adds a new entry so historical migrations keep rendering their original object names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteTables {
    pub durable_schema: String,
    pub durable_metadata: String,
    pub record_ids: String,
    pub conversations: String,
    pub entries: String,
    pub tasks: String,
    pub submissions: String,
    pub documents: String,
    pub document_revisions: String,
}

impl SqliteTables {
    fn with_prefix(prefix: &str) -> Self {
        let name = |name: &str| format!("{prefix}{name}");
        Self {
            durable_schema: name("durable_schema"),
            durable_metadata: name("durable_metadata"),
            record_ids: name("record_ids"),
            conversations: name("conversations"),
            entries: name("entries"),
            tasks: name("tasks"),
            submissions: name("submissions"),
            documents: name("documents"),
            document_revisions: name("document_revisions"),
        }
    }
}

/// The indexes of the durable schema, each name under the schema's prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteIndexes {
    pub conversations_by_owner_conversation: String,
    pub conversations_by_owner_task: String,
    pub entries_by_conversation: String,
    pub entry_heads_by_conversation: String,
    pub tasks_by_status: String,
    pub tasks_by_conversation: String,
    pub tasks_by_kind: String,
    pub tasks_by_abort_requested: String,
    pub tasks_by_background: String,
    pub submissions_by_request: String,
    pub submissions_by_conversation: String,
    pub submissions_by_status: String,
    pub documents_by_address: String,
    pub documents_by_scope: String,
    pub documents_by_scope_kind: String,
    pub document_revisions_by_kind: String,
}

impl SqliteIndexes {
    fn with_prefix(prefix: &str) -> Self {
        let name = |name: &str| format!("{prefix}{name}");
        Self {
            conversations_by_owner_conversation: name("conversations_by_owner_conversation"),
            conversations_by_owner_task: name("conversations_by_owner_task"),
            entries_by_conversation: name("entries_by_conversation"),
            entry_heads_by_conversation: name("entry_heads_by_conversation"),
            tasks_by_status: name("tasks_by_status"),
            tasks_by_conversation: name("tasks_by_conversation"),
            tasks_by_kind: name("tasks_by_kind"),
            tasks_by_abort_requested: name("tasks_by_abort_requested"),
            tasks_by_background: name("tasks_by_background"),
            submissions_by_request: name("submissions_by_request"),
            submissions_by_conversation: name("submissions_by_conversation"),
            submissions_by_status: name("submissions_by_status"),
            documents_by_address: name("documents_by_address"),
            documents_by_scope: name("documents_by_scope"),
            documents_by_scope_kind: name("documents_by_scope_kind"),
            document_revisions_by_kind: name("document_revisions_by_kind"),
        }
    }
}

/// The identifiers used by every migration and storage query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqliteSchema {
    pub tables: SqliteTables,
    pub indexes: SqliteIndexes,
}

/// Build the identifiers used by every migration and storage query.
pub fn create_sqlite_schema(prefix: Option<&str>) -> Result<SqliteSchema, SqliteError> {
    if let Some(prefix) = prefix {
        validate_sqlite_schema_prefix(prefix)?;
    }
    let actual_prefix = prefix.unwrap_or("");
    Ok(SqliteSchema {
        tables: SqliteTables::with_prefix(actual_prefix),
        indexes: SqliteIndexes::with_prefix(actual_prefix),
    })
}

pub static DEFAULT_SQLITE_SCHEMA: LazyLock<SqliteSchema> =
    LazyLock::new(|| create_sqlite_schema(None).expect("no prefix is a valid prefix"));

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixes_every_identifier() {
        let schema = create_sqlite_schema(Some("app_")).unwrap();
        assert_eq!(schema.tables.tasks, "app_tasks");
        assert_eq!(
            schema.indexes.document_revisions_by_kind,
            "app_document_revisions_by_kind"
        );
        assert_eq!(
            DEFAULT_SQLITE_SCHEMA.tables.durable_schema,
            "durable_schema"
        );
    }

    #[test]
    fn refuses_an_invalid_prefix() {
        assert_eq!(
            create_sqlite_schema(Some("sqlite_x"))
                .unwrap_err()
                .to_string(),
            "SQLite schema prefix \"sqlite_x\" is reserved"
        );
    }
}
