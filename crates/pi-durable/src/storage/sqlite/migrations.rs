//! Port of packages/durable/src/storage/sqlite/migrations.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The SQL text is upstream's template literals byte for byte, tabs included, with each `${...}` a `format!`
//!   argument named after the identifier in snake case.
//! - `SQLITE_MIGRATIONS` is a `LazyLock`, and `CURRENT_SQLITE_SCHEMA_VERSION` a constant that a unit test checks
//!   against its last migration.
//! - `migrations` arguments with a default are `Option`s.

use std::sync::LazyLock;

use chord::sqlite::migrations::SqliteMigrationOptions;
use chord::sqlite::{SqliteDatabase, SqliteError, apply_sqlite_migrations as apply_migrations};

pub use chord::sqlite::SqliteMigration;

use super::schema::{DEFAULT_SQLITE_SCHEMA, SqliteIndexes, SqliteSchema, SqliteTables};

/// Build immutable, ordered schema history for a set of SQLite identifiers.
pub fn create_sqlite_migrations(schema: &SqliteSchema) -> Vec<SqliteMigration> {
    let SqliteTables {
        durable_schema,
        durable_metadata,
        record_ids,
        conversations,
        entries,
        tasks,
        submissions,
        documents,
        document_revisions,
    } = &schema.tables;
    let SqliteIndexes {
        conversations_by_owner_conversation,
        conversations_by_owner_task,
        entries_by_conversation,
        entry_heads_by_conversation,
        tasks_by_status,
        tasks_by_conversation,
        tasks_by_kind,
        tasks_by_abort_requested,
        tasks_by_background,
        submissions_by_request,
        submissions_by_conversation,
        submissions_by_status,
        documents_by_address,
        documents_by_scope,
        documents_by_scope_kind,
        document_revisions_by_kind,
    } = &schema.indexes;
    // next_id is TEXT because node:sqlite rejects INTEGER results outside JavaScript's safe integer range.
    let initial_schema: Vec<String> = vec![
        format!(
            r#"CREATE TABLE {durable_metadata} (
			singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
			next_id TEXT NOT NULL,
			next_seq INTEGER NOT NULL
		) STRICT"#
        ),
        format!(
            r#"INSERT INTO {durable_metadata} (singleton, next_id, next_seq) VALUES (1, '2', 1)"#
        ),
        format!(
            r#"CREATE TABLE {record_ids} (
			id INTEGER PRIMARY KEY,
			record_type TEXT NOT NULL CHECK (record_type IN ('conversation', 'entry', 'task', 'submission', 'document'))
		) STRICT"#
        ),
        format!(
            r#"CREATE TABLE {conversations} (
			id INTEGER PRIMARY KEY,
			owner_conversation_id INTEGER,
			owner_task_id INTEGER,
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(
            r#"CREATE INDEX {conversations_by_owner_conversation} ON {conversations} (owner_conversation_id, id)"#
        ),
        format!(
            r#"CREATE INDEX {conversations_by_owner_task} ON {conversations} (owner_task_id, id)"#
        ),
        format!(
            r#"CREATE TABLE {entries} (
			id INTEGER PRIMARY KEY,
			conversation_id INTEGER NOT NULL,
			head INTEGER,
			commit_seq INTEGER NOT NULL,
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(
            r#"CREATE INDEX {entries_by_conversation} ON {entries} (conversation_id, id DESC)"#
        ),
        format!(
            r#"CREATE INDEX {entry_heads_by_conversation} ON {entries} (conversation_id, id DESC) WHERE head IS NOT NULL"#
        ),
        format!(
            r#"CREATE TABLE {tasks} (
			id INTEGER PRIMARY KEY,
			conversation_id INTEGER NOT NULL,
			kind TEXT NOT NULL,
			status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'completing', 'terminal')),
			abort_requested INTEGER NOT NULL CHECK (abort_requested IN (0, 1)),
			background INTEGER NOT NULL CHECK (background IN (0, 1)),
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(r#"CREATE INDEX {tasks_by_status} ON {tasks} (status, id)"#),
        format!(r#"CREATE INDEX {tasks_by_conversation} ON {tasks} (conversation_id, id)"#),
        format!(r#"CREATE INDEX {tasks_by_kind} ON {tasks} (kind, id)"#),
        format!(r#"CREATE INDEX {tasks_by_abort_requested} ON {tasks} (abort_requested, id)"#),
        format!(r#"CREATE INDEX {tasks_by_background} ON {tasks} (background, id)"#),
        format!(
            r#"CREATE TABLE {submissions} (
			id INTEGER PRIMARY KEY,
			conversation_id INTEGER NOT NULL,
			request_id TEXT,
			status TEXT NOT NULL CHECK (status IN ('queued', 'placed', 'done', 'unanswered')),
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(
            r#"CREATE INDEX {submissions_by_request} ON {submissions} (conversation_id, request_id)"#
        ),
        format!(
            r#"CREATE INDEX {submissions_by_conversation} ON {submissions} (conversation_id, id)"#
        ),
        format!(r#"CREATE INDEX {submissions_by_status} ON {submissions} (status, id)"#),
        format!(
            r#"CREATE TABLE {documents} (
			id INTEGER PRIMARY KEY,
			kind TEXT NOT NULL,
			family INTEGER NOT NULL CHECK (family IN (0, 1)),
			key_value TEXT NOT NULL,
			scope_kind TEXT NOT NULL CHECK (scope_kind IN ('session', 'conversation', 'task')),
			owner_id INTEGER NOT NULL,
			created_at INTEGER NOT NULL,
			retired_at INTEGER,
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(
            r#"CREATE INDEX {documents_by_address}
			ON {documents} (kind, scope_kind, owner_id, family, key_value, created_at DESC, retired_at)"#
        ),
        format!(r#"CREATE INDEX {documents_by_scope} ON {documents} (scope_kind, owner_id, id)"#),
        format!(
            r#"CREATE INDEX {documents_by_scope_kind} ON {documents} (scope_kind, owner_id, kind, id)"#
        ),
        format!(
            r#"CREATE TABLE {document_revisions} (
			document_id INTEGER NOT NULL,
			seq INTEGER NOT NULL,
			kind TEXT NOT NULL CHECK (kind IN ('base', 'delta')),
			version INTEGER NOT NULL,
			content TEXT NOT NULL CHECK (json_valid(content)),
			PRIMARY KEY (document_id, seq)
		) STRICT"#
        ),
        format!(
            r#"CREATE INDEX {document_revisions_by_kind} ON {document_revisions} (document_id, kind, seq DESC)"#
        ),
    ];
    // Version 2 adds the `sleeping` task status. SQLite cannot change a CHECK constraint in place, so the table is rebuilt.
    let rebuilt_tasks = format!("{tasks}_v2");
    let sleeping_status: Vec<String> = vec![
        format!(
            r#"CREATE TABLE {rebuilt_tasks} (
			id INTEGER PRIMARY KEY,
			conversation_id INTEGER NOT NULL,
			kind TEXT NOT NULL,
			status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'waiting', 'sleeping', 'completing', 'terminal')),
			abort_requested INTEGER NOT NULL CHECK (abort_requested IN (0, 1)),
			background INTEGER NOT NULL CHECK (background IN (0, 1)),
			record TEXT NOT NULL CHECK (json_valid(record))
		) STRICT"#
        ),
        format!(
            r#"INSERT INTO {rebuilt_tasks} (id, conversation_id, kind, status, abort_requested, background, record)
			SELECT id, conversation_id, kind, status, abort_requested, background, record FROM {tasks}"#
        ),
        format!(r#"DROP TABLE {tasks}"#),
        format!(r#"ALTER TABLE {rebuilt_tasks} RENAME TO {tasks}"#),
        format!(r#"CREATE INDEX {tasks_by_status} ON {tasks} (status, id)"#),
        format!(r#"CREATE INDEX {tasks_by_conversation} ON {tasks} (conversation_id, id)"#),
        format!(r#"CREATE INDEX {tasks_by_kind} ON {tasks} (kind, id)"#),
        format!(r#"CREATE INDEX {tasks_by_abort_requested} ON {tasks} (abort_requested, id)"#),
        format!(r#"CREATE INDEX {tasks_by_background} ON {tasks} (background, id)"#),
    ];
    // Version 3 stores indexed strings as plain text instead of JSON string literals. An escaped lone surrogate or NUL
    // (which `json_extract` would corrupt) refuses it first; the CHECK's name is the error. Without `\\`, `\u` is an escape.
    let escapes = |column: &str| -> String {
        let unescaped = format!("replace({column}, '\\\\', '')");
        format!("({unescaped} GLOB '*\\ud[89a-f]*' OR {unescaped} GLOB '*\\u0000*')")
    };
    let escapes_kind = escapes("kind");
    let escapes_request_id = escapes("request_id");
    let escapes_key_value = escapes("key_value");
    let check = format!("{durable_schema}_v3_check");
    let plain_indexed_strings: Vec<String> = vec![
        format!(
            r#"CREATE TABLE {check} (refused INTEGER
			CONSTRAINT "an indexed string holds a lone surrogate or NUL, which plain text cannot keep" CHECK (refused = 0))"#
        ),
        format!(
            r#"INSERT INTO {check} SELECT
			(SELECT count(*) FROM {tasks} WHERE {escapes_kind})
			+ (SELECT count(*) FROM {submissions} WHERE request_id IS NOT NULL AND {escapes_request_id})
			+ (SELECT count(*) FROM {documents} WHERE {escapes_kind} OR {escapes_key_value})"#
        ),
        format!(r#"DROP TABLE {check}"#),
        format!(r#"UPDATE {tasks} SET kind = json_extract(kind, '$')"#),
        format!(
            r#"UPDATE {submissions} SET request_id = json_extract(request_id, '$') WHERE request_id IS NOT NULL"#
        ),
        format!(
            r#"UPDATE {documents} SET kind = json_extract(kind, '$'), key_value = json_extract(key_value, '$')"#
        ),
    ];
    vec![
        SqliteMigration {
            version: 1,
            statements: initial_schema,
        },
        SqliteMigration {
            version: 2,
            statements: sleeping_status,
        },
        SqliteMigration {
            version: 3,
            statements: plain_indexed_strings,
        },
    ]
}

pub static SQLITE_MIGRATIONS: LazyLock<Vec<SqliteMigration>> =
    LazyLock::new(|| create_sqlite_migrations(&DEFAULT_SQLITE_SCHEMA));

/// The version of the last migration of [`SQLITE_MIGRATIONS`] (a test checks they agree).
pub const CURRENT_SQLITE_SCHEMA_VERSION: i64 = 3;

/// Apply all pending schema migrations atomically. `None` applies [`SQLITE_MIGRATIONS`].
pub async fn apply_sqlite_migrations<D: SqliteDatabase + ?Sized>(
    database: &D,
    migrations: Option<&[SqliteMigration]>,
) -> Result<(), SqliteError> {
    apply_sqlite_migrations_for_schema(
        database,
        &DEFAULT_SQLITE_SCHEMA,
        Some(migrations.unwrap_or(&SQLITE_MIGRATIONS)),
    )
    .await
}

/// Apply migrations rendered for a particular schema. `None` applies `create_sqlite_migrations(schema)`.
pub async fn apply_sqlite_migrations_for_schema<D: SqliteDatabase + ?Sized>(
    database: &D,
    schema: &SqliteSchema,
    migrations: Option<&[SqliteMigration]>,
) -> Result<(), SqliteError> {
    let rendered;
    let migrations = match migrations {
        Some(migrations) => migrations,
        None => {
            rendered = create_sqlite_migrations(schema);
            &rendered
        }
    };
    apply_migrations(
        database,
        migrations,
        SqliteMigrationOptions {
            table: &schema.tables.durable_schema,
        },
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_current_version_is_the_last_migration_s() {
        assert_eq!(
            SQLITE_MIGRATIONS.last().map(|migration| migration.version),
            Some(CURRENT_SQLITE_SCHEMA_VERSION)
        );
    }

    #[test]
    fn renders_the_version_3_checks() {
        let migrations = create_sqlite_migrations(&DEFAULT_SQLITE_SCHEMA);
        assert_eq!(
            migrations[2].statements[2],
            "DROP TABLE durable_schema_v3_check"
        );
        assert!(migrations[2].statements[1].contains(
            "(SELECT count(*) FROM tasks WHERE (replace(kind, '\\\\', '') GLOB '*\\ud[89a-f]*' OR replace(kind, '\\\\', '') GLOB '*\\u0000*'))"
        ));
    }
}
