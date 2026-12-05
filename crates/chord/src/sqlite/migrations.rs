//! Port of packages/chord/src/sqlite/migrations.ts at upstream 0b251093e.

use super::database::{SqliteDatabase, SqliteDatabaseExt, SqliteError};
use super::schema::validate_sqlite_schema_prefix;

#[derive(Debug, Clone, PartialEq)]
pub struct SqliteMigration {
    pub version: i64,
    pub statements: Vec<String>,
}

/// The options of `apply_sqlite_migrations`: the metadata table that tracks the version.
#[derive(Debug, Clone, Copy)]
pub struct SqliteMigrationOptions<'a> {
    pub table: &'a str,
}

/// Apply all pending migrations atomically, tracking their version in the named metadata table.
pub async fn apply_sqlite_migrations<D: SqliteDatabase + ?Sized>(
    database: &D,
    migrations: &[SqliteMigration],
    options: SqliteMigrationOptions<'_>,
) -> Result<(), SqliteError> {
    let SqliteMigrationOptions { table } = options;
    validate_sqlite_schema_prefix(table)?;
    for (index, migration) in migrations.iter().enumerate() {
        if usize::try_from(migration.version).ok() != Some(index + 1) {
            return Err(SqliteError::NonContiguousMigrations);
        }
    }

    // The transaction owns what its callback reads: it runs whether or not this call is awaited.
    let table = table.to_owned();
    let migrations = migrations.to_vec();
    database
        .transaction(move |transaction| async move {
            let table = table.as_str();
            transaction
                .exec(&format!(
                    "CREATE TABLE IF NOT EXISTS {table} (
			singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
			version INTEGER NOT NULL CHECK (version >= 0)
		) STRICT"
                ))
                .await?;
            transaction
                .run(
                    &format!("INSERT OR IGNORE INTO {table} (singleton, version) VALUES (1, 0)"),
                    &[],
                )
                .await?;
            let row = transaction
                .get(
                    &format!("SELECT version FROM {table} WHERE singleton = 1"),
                    &[],
                )
                .await?;
            let Some(version) = row
                .as_ref()
                .and_then(|row| row.get("version"))
                .and_then(|v| v.as_i64())
            else {
                return Err(SqliteError::MissingSchemaMetadata);
            };
            let current_version = migrations.last().map_or(0, |migration| migration.version);
            if version > current_version {
                return Err(SqliteError::SchemaVersionTooNew {
                    version,
                    supported: current_version,
                });
            }
            for migration in migrations {
                if migration.version <= version {
                    continue;
                }
                for statement in &migration.statements {
                    transaction.exec(statement).await?;
                }
                transaction
                    .run(
                        &format!("UPDATE {table} SET version = ? WHERE singleton = 1"),
                        &[migration.version.into()],
                    )
                    .await?;
            }
            Ok(())
        })
        .await
}
