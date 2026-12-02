//! Port of packages/durable/test/sqlite-migrations.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Each test keeps its temporary directory in a `TempDir`, which removes it when dropped, instead of `afterEach`.
//! - Rust strings cannot hold a lone surrogate, so the case with `"lone.\ud800"` writes the JSON text
//!   `JSON.stringify` makes for it (`"lone.\ud800"`, the escape as six characters) directly.

use chord::context::BACKGROUND_CONTEXT;
use chord::sqlite::node::NodeSqliteDatabase;
use chord::sqlite::{SqliteDatabase, SqliteExecutor, SqliteRow, SqliteValue};
use pi_durable::ids::id_from_number;
use pi_durable::storage::sqlite::migrations::{
    apply_sqlite_migrations_for_schema, create_sqlite_migrations,
};
use pi_durable::storage::sqlite::node::{
    NodeSqliteStorageOptions, open_node_sqlite_database, open_node_sqlite_storage,
};
use pi_durable::storage::sqlite::schema::create_sqlite_schema;
use pi_durable::storage::sqlite::{
    CURRENT_SQLITE_SCHEMA_VERSION, SQLITE_MIGRATIONS, SqliteMigration, SqliteStorageOptions,
    apply_sqlite_migrations,
};
use pi_durable::testing::commit_writes::commit_writes;
use pi_durable::types::{
    DocumentAddress, DocumentPoint, DocumentScope, EntryId, ROOT_CONVERSATION_ID, Storage,
    StorageWrite, TaskQuery,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use tempfile::TempDir;

fn database_path() -> (TempDir, PathBuf) {
    let directory = tempfile::Builder::new()
        .prefix("pi-durable-migrations-")
        .tempdir()
        .unwrap();
    let path = directory.path().join("storage.sqlite");
    (directory, path)
}

async fn open_database(path: &PathBuf) -> NodeSqliteDatabase {
    open_node_sqlite_database(path, Default::default())
        .await
        .unwrap()
}

fn prefixed(prefix: &str) -> NodeSqliteStorageOptions {
    NodeSqliteStorageOptions {
        storage: SqliteStorageOptions {
            prefix: Some(prefix.to_owned()),
        },
        ..Default::default()
    }
}

fn row(row: Option<SqliteRow>) -> Value {
    row.expect("a row").to_json()
}

fn rows(rows: Vec<SqliteRow>) -> Value {
    Value::Array(rows.iter().map(SqliteRow::to_json).collect())
}

/// A database under the prefix `app_` at version 2, which kept indexed strings as JSON string literals.
async fn version2_database() -> (TempDir, PathBuf, NodeSqliteDatabase) {
    let (directory, path) = database_path();
    let database = open_database(&path).await;
    let schema = create_sqlite_schema(Some("app_")).unwrap();
    apply_sqlite_migrations_for_schema(
        &database,
        &schema,
        Some(&create_sqlite_migrations(&schema)[0..2]),
    )
    .await
    .unwrap();
    (directory, path, database)
}

/// A pending task record of `kind`.
fn pending_task(id: u64, kind: &str) -> Value {
    let state = json!({ "status": "pending", "checkpoint": { "phase": "run" } });
    json!({
        "id": id,
        "conversationId": 1,
        "kind": kind,
        "version": 1,
        "input": null,
        "background": false,
        "abortRequested": false,
        "state": state,
    })
}

/// Inserts a task into a version 2 database as version 2 wrote it: its kind and record as JSON text.
async fn insert_task_json(database: &NodeSqliteDatabase, id: u64, kind: &str, record: &str) {
    database
        .run(
            "INSERT INTO app_tasks (id, conversation_id, kind, status, abort_requested, background, record)
			VALUES (?, 1, ?, 'pending', 0, 0, ?)",
            &[
                SqliteValue::Integer(id as i64),
                SqliteValue::Text(kind.to_owned()),
                SqliteValue::Text(record.to_owned()),
            ],
        )
        .await
        .unwrap();
}

/// Inserts `task` into a version 2 database as version 2 wrote it.
async fn insert_task(database: &NodeSqliteDatabase, task: &Value) {
    insert_task_json(
        database,
        task["id"].as_u64().unwrap(),
        &pi_js::stringify(&task["kind"]),
        &pi_js::stringify(task),
    )
    .await;
}

fn write(value: Value) -> StorageWrite {
    serde_json::from_value(value).unwrap()
}

mod durable_sqlite_migrations {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn creates_the_current_schema_and_can_be_applied_repeatedly() {
        let (_directory, path) = database_path();
        let database = open_database(&path).await;
        apply_sqlite_migrations(&database, None).await.unwrap();
        apply_sqlite_migrations(&database, None).await.unwrap();
        assert_eq!(
            row(database
                .get(
                    "SELECT version FROM durable_schema WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "version": CURRENT_SQLITE_SCHEMA_VERSION })
        );
        assert_eq!(
            row(database
                .get(
                    "SELECT next_id, next_seq FROM durable_metadata WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "next_id": "2", "next_seq": 1 })
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn migrates_a_version_1_database_to_store_sleeping_tasks_keeping_its_tasks_and_indexes() {
        let (_directory, path) = database_path();
        let database = open_database(&path).await;
        apply_sqlite_migrations(&database, Some(&SQLITE_MIGRATIONS[0..1]))
            .await
            .unwrap();
        let waiting = json!({
            "id": 5,
            "conversationId": 1,
            "kind": "test.task",
            "version": 1,
            "input": null,
            "background": false,
            "abortRequested": false,
            "state": { "status": "waiting", "checkpoint": { "phase": "run" }, "on": [], "policy": "allSettled" },
        });
        database
            .run(
                r#"INSERT INTO tasks (id, conversation_id, kind, status, abort_requested, background, record) VALUES (5, 1, '"test.task"', 'waiting', 0, 0, ?)"#,
                &[SqliteValue::Text(pi_js::stringify(&waiting))],
            )
            .await
            .unwrap();
        assert!(
            database
                .run(
                    r#"INSERT INTO tasks (id, conversation_id, kind, status, abort_requested, background, record) VALUES (6, 1, '"test.task"', 'sleeping', 0, 0, '{}')"#,
                    &[],
                )
                .await
                .is_err()
        );
        database.close().await.unwrap();

        let storage = open_node_sqlite_storage(&path, Default::default())
            .await
            .unwrap();
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();
        let migrated = open_database(&path).await;
        assert_eq!(
            row(migrated
                .get(
                    "SELECT version FROM durable_schema WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "version": CURRENT_SQLITE_SCHEMA_VERSION })
        );
        assert_eq!(
            row(migrated
                .get("SELECT kind, status, record FROM tasks WHERE id = 5", &[])
                .await
                .unwrap()),
            json!({
                "kind": "test.task",
                "status": "waiting",
                "record": pi_js::stringify(&waiting),
            })
        );
        migrated
            .run(
                "INSERT INTO tasks (id, conversation_id, kind, status, abort_requested, background, record) VALUES (6, 1, 'test.task', 'sleeping', 0, 0, '{}')",
                &[],
            )
            .await
            .unwrap();
        let indexes = migrated
            .all(
                "SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'tasks' ORDER BY name",
                &[],
            )
            .await
            .unwrap();
        let names: Vec<&str> = indexes
            .iter()
            .map(|index| index.get("name").and_then(SqliteValue::as_str).unwrap())
            .collect();
        assert_eq!(
            names,
            vec![
                "tasks_by_abort_requested",
                "tasks_by_background",
                "tasks_by_conversation",
                "tasks_by_kind",
                "tasks_by_status",
            ]
        );
        assert_eq!(
            row(migrated
                .get(
                    "SELECT count(*) AS count FROM sqlite_schema WHERE name = 'tasks_v2'",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "count": 0 })
        );
        migrated.close().await.unwrap();
    }

    #[tokio::test]
    async fn migrates_a_version_2_database_s_json_encoded_indexed_strings_to_plain_text_under_its_table_prefix()
     {
        let (_directory, path, database) = version2_database().await;
        let task = pending_task(2, "pi.tool");
        insert_task(&database, &task).await;
        let submission = json!({ "id": 3, "conversationId": 1, "requestId": "owner:1", "type": "input", "status": "queued" });
        database
            .run(
                r#"INSERT INTO app_submissions (id, conversation_id, request_id, status, record) VALUES (3, 1, '"owner:1"', 'queued', ?)"#,
                &[SqliteValue::Text(pi_js::stringify(&submission))],
            )
            .await
            .unwrap();
        // `{ ...submission, id: 4, requestId: undefined }`: `JSON.stringify` leaves out the undefined key.
        let without_request =
            json!({ "id": 4, "conversationId": 1, "type": "input", "status": "queued" });
        database
            .run(
                "INSERT INTO app_submissions (id, conversation_id, request_id, status, record) VALUES (4, 1, NULL, 'queued', ?)",
                &[SqliteValue::Text(pi_js::stringify(&without_request))],
            )
            .await
            .unwrap();
        let singleton =
            json!({ "id": 5, "kind": "pi.live", "scope": { "kind": "session" }, "createdAt": 1 });
        let member = json!({ "id": 6, "kind": "pi.cache", "key": "c12", "scope": { "kind": "session" }, "createdAt": 1 });
        for (record, family, key) in [(&singleton, 0, r#""""#), (&member, 1, r#""c12""#)] {
            database
                .run(
                    "INSERT INTO app_documents (id, kind, family, key_value, scope_kind, owner_id, created_at, retired_at, record)
					VALUES (?, ?, ?, ?, 'session', 0, 1, NULL, ?)",
                    &[
                        SqliteValue::Integer(record["id"].as_i64().unwrap()),
                        SqliteValue::Text(pi_js::stringify(&record["kind"])),
                        SqliteValue::Integer(family),
                        SqliteValue::Text(key.to_owned()),
                        SqliteValue::Text(pi_js::stringify(record)),
                    ],
                )
                .await
                .unwrap();
        }
        database.close().await.unwrap();

        let storage = open_node_sqlite_storage(&path, prefixed("app_"))
            .await
            .unwrap();
        let tasks = storage
            .scan_tasks(
                &TaskQuery {
                    kind: Some("pi.tool".to_owned()),
                    ..Default::default()
                },
                10,
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::to_value(&tasks).unwrap(),
            json!({ "items": [task] })
        );
        assert_eq!(
            serde_json::to_value(
                storage
                    .submission_by_request(ROOT_CONVERSATION_ID, "owner:1", &BACKGROUND_CONTEXT)
                    .await
                    .unwrap()
            )
            .unwrap(),
            submission
        );
        let session = DocumentScope::Session;
        assert_eq!(
            serde_json::to_value(
                storage
                    .find_document(
                        &DocumentAddress {
                            kind: "pi.live".to_owned(),
                            scope: session,
                            key: None,
                        },
                        DocumentPoint::Current,
                        &BACKGROUND_CONTEXT,
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
            singleton
        );
        assert_eq!(
            serde_json::to_value(
                storage
                    .find_document(
                        &DocumentAddress {
                            kind: "pi.cache".to_owned(),
                            scope: session,
                            key: Some("c12".to_owned()),
                        },
                        DocumentPoint::Current,
                        &BACKGROUND_CONTEXT,
                    )
                    .await
                    .unwrap()
            )
            .unwrap(),
            member
        );
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();
        let migrated = open_database(&path).await;
        assert_eq!(
            rows(
                migrated
                    .all("SELECT kind FROM app_tasks", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "kind": "pi.tool" }])
        );
        assert_eq!(
            rows(
                migrated
                    .all("SELECT request_id FROM app_submissions ORDER BY id", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "request_id": "owner:1" }, { "request_id": null }])
        );
        assert_eq!(
            rows(
                migrated
                    .all("SELECT kind, key_value FROM app_documents ORDER BY id", &[])
                    .await
                    .unwrap()
            ),
            json!([
                { "kind": "pi.live", "key_value": "" },
                { "kind": "pi.cache", "key_value": "c12" },
            ])
        );
        migrated.close().await.unwrap();
    }

    #[tokio::test]
    async fn refuses_version_3_for_an_encoded_lone_surrogate_or_nul_changing_nothing_an_escaped_backslash_migrates()
     {
        // `JSON.stringify(kind)` for "lone.\ud800" and "nul.\0": JavaScript escapes both.
        for kind in [r#""lone.\ud800""#, r#""nul.\u0000""#] {
            let (_directory, path, database) = version2_database().await;
            let record = pi_js::stringify(&pending_task(2, "KIND")).replace(r#""KIND""#, kind);
            insert_task_json(&database, 2, kind, &record).await;
            database.close().await.unwrap();
            let Err(error) = open_node_sqlite_storage(&path, prefixed("app_")).await else {
                panic!("version 3 migrated {kind}");
            };
            assert!(
                error.to_string().contains("a lone surrogate or NUL"),
                "{error}"
            );
            let unchanged = open_database(&path).await;
            assert_eq!(
                row(unchanged
                    .get("SELECT version FROM app_durable_schema", &[])
                    .await
                    .unwrap()),
                json!({ "version": 2 })
            );
            assert_eq!(
                rows(
                    unchanged
                        .all("SELECT kind FROM app_tasks", &[])
                        .await
                        .unwrap()
                ),
                json!([{ "kind": kind }])
            );
            unchanged.close().await.unwrap();
        }
        // A backslash before "ud800" is text, not an escape.
        let (_directory, path, database) = version2_database().await;
        let task = pending_task(2, "a\\ud800");
        insert_task(&database, &task).await;
        database.close().await.unwrap();
        let storage = open_node_sqlite_storage(&path, prefixed("app_"))
            .await
            .unwrap();
        let tasks = storage
            .scan_tasks(
                &TaskQuery {
                    kind: Some(task["kind"].as_str().unwrap().to_owned()),
                    ..Default::default()
                },
                10,
                None,
                &BACKGROUND_CONTEXT,
            )
            .await
            .unwrap();
        assert_eq!(serde_json::to_value(&tasks.items).unwrap(), json!([task]));
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_a_database_newer_than_the_portable_core() {
        let (_directory, path) = database_path();
        let database = open_database(&path).await;
        apply_sqlite_migrations(&database, None).await.unwrap();
        database
            .run(
                "UPDATE durable_schema SET version = ? WHERE singleton = 1",
                &[SqliteValue::Integer(CURRENT_SQLITE_SCHEMA_VERSION + 1)],
            )
            .await
            .unwrap();
        database.close().await.unwrap();

        let Err(error) = open_node_sqlite_storage(&path, Default::default()).await else {
            panic!("a newer database opens");
        };
        assert!(
            error
                .to_string()
                .contains("is newer than supported version"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rolls_a_failed_migration_back_and_preserves_stored_data_for_a_successful_retry() {
        let (_directory, path) = database_path();
        let storage = open_node_sqlite_storage(&path, Default::default())
            .await
            .unwrap();
        commit_writes(
            &storage,
            vec![
                write(json!({ "type": "conversation", "value": { "id": ROOT_CONVERSATION_ID } })),
                write(json!({
                    "type": "entry",
                    "value": {
                        "id": id_from_number::<EntryId>(2),
                        "conversationId": ROOT_CONVERSATION_ID,
                        "kind": "retained",
                        "data": { "retained": true },
                    },
                })),
            ],
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();

        let database = open_database(&path).await;
        let next_version = CURRENT_SQLITE_SCHEMA_VERSION + 1;
        let mut failed_migrations: Vec<SqliteMigration> = SQLITE_MIGRATIONS.clone();
        failed_migrations.push(SqliteMigration {
            version: next_version,
            statements: vec![
                "CREATE TABLE migration_probe (value TEXT) STRICT".to_owned(),
                "THIS IS NOT SQL".to_owned(),
            ],
        });
        assert!(
            apply_sqlite_migrations(&database, Some(&failed_migrations))
                .await
                .is_err()
        );
        assert_eq!(
            row(database
                .get(
                    "SELECT version FROM durable_schema WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "version": CURRENT_SQLITE_SCHEMA_VERSION })
        );
        assert_eq!(
            row(database
                .get(
                    "SELECT count(*) AS count FROM sqlite_schema WHERE type = 'table' AND name = 'migration_probe'",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "count": 0 })
        );

        let mut successful_migrations: Vec<SqliteMigration> = SQLITE_MIGRATIONS.clone();
        successful_migrations.push(SqliteMigration {
            version: next_version,
            statements: vec!["CREATE TABLE migration_probe (value TEXT) STRICT".to_owned()],
        });
        apply_sqlite_migrations(&database, Some(&successful_migrations))
            .await
            .unwrap();
        assert_eq!(
            row(database
                .get(
                    "SELECT version FROM durable_schema WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "version": next_version })
        );
        assert_eq!(
            row(database
                .get("SELECT record, commit_seq FROM entries WHERE id = 2", &[])
                .await
                .unwrap()),
            json!({
                "record": pi_js::stringify(&json!({
                    "id": 2,
                    "conversationId": ROOT_CONVERSATION_ID,
                    "kind": "retained",
                    "data": { "retained": true },
                })),
                "commit_seq": 1,
            })
        );
        assert_eq!(
            row(database
                .get(
                    "SELECT next_id, next_seq FROM durable_metadata WHERE singleton = 1",
                    &[]
                )
                .await
                .unwrap()),
            json!({ "next_id": "3", "next_seq": 2 })
        );
        database.close().await.unwrap();
    }
}
