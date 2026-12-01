//! Port of packages/chord/test/sqlite/migrations.test.ts at upstream 0b251093e.

mod sqlite_migrations {
    use chord::sqlite::migrations::SqliteMigrationOptions;
    use chord::sqlite::node::{
        NodeSqliteDatabase, NodeSqliteDatabaseOptions, open_node_sqlite_database,
    };
    use chord::sqlite::{
        SqliteDatabase, SqliteExecutor, SqliteMigration, apply_sqlite_migrations,
        validate_sqlite_schema_prefix,
    };
    use serde_json::json;

    use crate::sqlite::helpers::{row_json, rows_json};

    async fn open() -> NodeSqliteDatabase {
        open_node_sqlite_database(":memory:", NodeSqliteDatabaseOptions::default())
            .await
            .unwrap()
    }

    fn migration(version: i64, statements: &[&str]) -> SqliteMigration {
        SqliteMigration {
            version,
            statements: statements
                .iter()
                .map(|statement| (*statement).to_owned())
                .collect(),
        }
    }

    fn table(table: &str) -> SqliteMigrationOptions<'_> {
        SqliteMigrationOptions { table }
    }

    #[tokio::test]
    async fn tracks_independent_histories_and_skips_migrations_already_applied() {
        let database = open().await;
        let first = vec![migration(
            1,
            &[
                "CREATE TABLE notes (body TEXT)",
                "INSERT INTO notes VALUES ('kept')",
            ],
        )];
        apply_sqlite_migrations(&database, &first, table("notes_schema"))
            .await
            .unwrap();
        apply_sqlite_migrations(&database, &first, table("notes_schema"))
            .await
            .unwrap();
        apply_sqlite_migrations(&database, &[], table("other_schema"))
            .await
            .unwrap();
        let mut second = first.clone();
        second.push(migration(2, &["ALTER TABLE notes ADD COLUMN title TEXT"]));
        apply_sqlite_migrations(&database, &second, table("notes_schema"))
            .await
            .unwrap();
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT body, title FROM notes", &[])
                    .await
                    .unwrap()
            ),
            json!([{ "body": "kept", "title": null }])
        );
        assert_eq!(
            row_json(
                database
                    .get("SELECT version FROM notes_schema", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "version": 2 })
        );
        assert_eq!(
            row_json(
                database
                    .get("SELECT version FROM other_schema", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "version": 0 })
        );
        let error = apply_sqlite_migrations(&database, &first, table("notes_schema"))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("SQLite schema version 2 is newer than supported version 1"),
            "{error}"
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn rejects_invalid_migration_versions_before_touching_the_database() {
        let database = open().await;
        for versions in [&[0][..], &[2], &[1, 3], &[1, 1]] {
            let migrations: Vec<_> = versions
                .iter()
                .map(|version| migration(*version, &[]))
                .collect();
            let error = apply_sqlite_migrations(&database, &migrations, table("app_schema"))
                .await
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("contiguous versions starting at 1"),
                "{error}"
            );
        }
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT name FROM sqlite_schema", &[])
                    .await
                    .unwrap()
            ),
            json!([])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn validates_prefixes_and_migration_table_identifiers_before_executing_sql() {
        let database = open().await;
        for prefix in [
            "",
            "1bad",
            "bad-prefix",
            "bad; DROP TABLE notes",
            "sqlite_app",
            "SQLITE_app",
        ] {
            assert!(validate_sqlite_schema_prefix(prefix).is_err(), "{prefix}");
            assert!(
                apply_sqlite_migrations(&database, &[], table(prefix))
                    .await
                    .is_err(),
                "{prefix}"
            );
        }
        for prefix in ["pi_", "_private", "app2"] {
            validate_sqlite_schema_prefix(prefix).unwrap();
        }
        assert_eq!(
            rows_json(
                &database
                    .all("SELECT name FROM sqlite_schema", &[])
                    .await
                    .unwrap()
            ),
            json!([])
        );
        database.close().await.unwrap();
    }

    #[tokio::test]
    async fn rolls_initial_bootstrap_and_every_pending_migration_back_together() {
        let database = open().await;
        let failed = [
            migration(
                1,
                &[
                    "CREATE TABLE migration_first (value TEXT) STRICT",
                    "INSERT INTO migration_first (value) VALUES ('retained')",
                ],
            ),
            migration(
                2,
                &[
                    "CREATE TABLE migration_second (value TEXT) STRICT",
                    "THIS IS NOT SQL",
                ],
            ),
        ];
        assert!(
            apply_sqlite_migrations(&database, &failed, table("app_schema"))
                .await
                .is_err()
        );
        assert_eq!(
            row_json(
                database
                    .get(
                        "SELECT count(*) AS count FROM sqlite_schema WHERE name IN ('app_schema', 'migration_first', 'migration_second')",
                        &[],
                    )
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "count": 0 })
        );

        apply_sqlite_migrations(
            &database,
            &[
                failed[0].clone(),
                migration(2, &["CREATE TABLE migration_second (value TEXT) STRICT"]),
            ],
            table("app_schema"),
        )
        .await
        .unwrap();
        assert_eq!(
            row_json(
                database
                    .get("SELECT version FROM app_schema WHERE singleton = 1", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "version": 2 })
        );
        assert_eq!(
            row_json(
                database
                    .get("SELECT value FROM migration_first", &[])
                    .await
                    .unwrap()
                    .as_ref()
            ),
            json!({ "value": "retained" })
        );
        database.close().await.unwrap();
    }
}
