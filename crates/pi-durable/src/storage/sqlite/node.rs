//! Port of packages/durable/src/storage/sqlite/node.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `NodeSqliteStorageOptions` is the intersection `NodeSqliteDatabaseOptions & SqliteStorageOptions` as a struct of
//!   both.

use std::path::Path;

use chord::sqlite::validate_sqlite_schema_prefix;
use pi_js::AbortReason;

pub use chord::sqlite::node::{
    NodeSqliteDatabase, NodeSqliteDatabaseOptions, open_node_sqlite_database,
};

use super::storage::{SqliteStorage, SqliteStorageOptions};

/// Node SQLite connection settings plus durable storage options.
#[derive(Debug, Clone, Default)]
pub struct NodeSqliteStorageOptions {
    pub database: NodeSqliteDatabaseOptions,
    pub storage: SqliteStorageOptions,
}

/// Open or create file-backed durable storage using Node's built-in SQLite, optionally under a table prefix.
pub async fn open_node_sqlite_storage(
    path: impl AsRef<Path>,
    options: NodeSqliteStorageOptions,
) -> Result<SqliteStorage, AbortReason> {
    let NodeSqliteStorageOptions {
        database: database_options,
        storage: SqliteStorageOptions { prefix },
    } = options;
    if let Some(prefix) = &prefix {
        validate_sqlite_schema_prefix(prefix).map_err(AbortReason::error)?;
    }
    let database = open_node_sqlite_database(path, database_options)
        .await
        .map_err(AbortReason::error)?;
    SqliteStorage::open(database, SqliteStorageOptions { prefix }).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Storage, TaskQuery};
    use chord::context::BACKGROUND_CONTEXT;

    #[tokio::test]
    async fn opens_storage_under_a_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let storage = open_node_sqlite_storage(
            directory.path().join("storage.sqlite"),
            NodeSqliteStorageOptions {
                storage: SqliteStorageOptions {
                    prefix: Some("app_".to_owned()),
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let page = storage
            .scan_tasks(&TaskQuery::default(), 10, None, &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert!(page.items.is_empty());
        storage.close(&BACKGROUND_CONTEXT).await.unwrap();
    }

    #[tokio::test]
    async fn refuses_an_invalid_prefix() {
        let directory = tempfile::tempdir().unwrap();
        let Err(error) = open_node_sqlite_storage(
            directory.path().join("storage.sqlite"),
            NodeSqliteStorageOptions {
                storage: SqliteStorageOptions {
                    prefix: Some("1x".to_owned()),
                },
                ..Default::default()
            },
        )
        .await
        else {
            panic!("an invalid prefix opens");
        };
        assert_eq!(error.to_string(), "Invalid SQLite schema prefix \"1x\"");
    }
}
