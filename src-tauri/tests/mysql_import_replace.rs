//! "Drop and recreate" in the import dialog against a real MySQL/MariaDB
//! server: an import that fails must leave the existing table alone.
//!
//! Run against a disposable, TLS-enabled local MySQL/MariaDB server:
//! `cargo test --test mysql_import_replace -- --ignored --nocapture`
//! Set TABULARIS_TEST_MYSQL=1 and TABULARIS_TEST_MYSQL_HOST, _PORT, _USER,
//! and _PASSWORD explicitly. The account must be able to create databases.
//! The test creates one UUID-named database and drops only that.

use futures::FutureExt;
use sqlx::mysql::{MySqlConnectOptions, MySqlSslMode};
use sqlx::{Connection, Executor, MySqlConnection};
use std::net::IpAddr;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use tabularis_lib::application::database_transfers::DumpCancellationState;
use tabularis_lib::application::table_transfers::{
    cancel_table_import, export_table, import_table, IfTableExists, TableExportDestination,
    TableExportOptions, TableImportOptions, TableImportResult, TableImportSource,
};
use tabularis_lib::clipboard_import::{
    import_with_runtime, ClipboardImportRequest, ClipboardImportResult,
};
use tabularis_lib::drivers::mysql::MysqlDriver;
use tabularis_lib::export::ExportCancellationState;
use tabularis_lib::models::{ConnectionParams, DatabaseSelection};
use tabularis_lib::pool_manager::{close_pool, close_pool_with_id};
use tabularis_lib::runtime::{events, paths, secrets, RuntimeContext};
use tabularis_lib::table_sql::TableSqlContent;

fn required_env(suffix: &str) -> String {
    let key = format!("TABULARIS_TEST_MYSQL{suffix}");
    std::env::var(&key).unwrap_or_else(|_| panic!("set {key} explicitly for the disposable server"))
}

async fn execute(connection: &mut MySqlConnection, sql: &str) {
    connection
        .execute(sqlx::raw_sql(sql))
        .await
        .unwrap_or_else(|error| panic!("fixture SQL failed: {error}; SQL: {sql}"));
}

/// The server's admin connection and the params of a new database on it.
async fn connect(database: &str) -> (MySqlConnection, ConnectionParams) {
    assert_eq!(required_env(""), "1", "set TABULARIS_TEST_MYSQL=1");
    let host = required_env("_HOST");
    assert!(
        host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()),
        "this destructive fixture only accepts a local disposable server"
    );
    let port: u16 = required_env("_PORT")
        .parse()
        .expect("valid test server port");
    let username = required_env("_USER");
    let password = required_env("_PASSWORD");
    let mut options = MySqlConnectOptions::new()
        .host(&host)
        .port(port)
        .username(&username)
        .ssl_mode(MySqlSslMode::Required);
    if !password.is_empty() {
        options = options.password(&password);
    }
    let connection = tokio::time::timeout(
        Duration::from_secs(10),
        MySqlConnection::connect_with(&options),
    )
    .await
    .expect("test server connection timed out")
    .expect("cannot connect to the explicitly configured TLS test server");
    let params = ConnectionParams {
        driver: "mysql".into(),
        host: Some(host),
        port: Some(port),
        username: Some(username),
        password: Some(password),
        database: DatabaseSelection::Single(database.to_string()),
        ssl_mode: Some("required".into()),
        ..Default::default()
    };
    (connection, params)
}

struct NoSecrets;

impl secrets::RuntimeSecrets for NoSecrets {
    fn get(&self, _: &str) -> Result<Option<String>, String> {
        Ok(None)
    }
    fn set(&self, _: &str, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn delete(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
}

/// A runtime whose only saved connection, `c1`, has `params`.
fn runtime(dir: &std::path::Path, params: &ConnectionParams) -> RuntimeContext {
    let runtime = RuntimeContext::new(
        Arc::new(paths::FixedRuntimePaths::new(dir.into(), dir.into())),
        Arc::new(events::NoopRuntimeEvents),
        Arc::new(NoSecrets),
    );
    std::fs::write(
        runtime.paths.connections_file(),
        serde_json::json!([{"id": "c1", "name": "Import", "params": params}]).to_string(),
    )
    .unwrap();
    runtime
}

/// Replaces `table` with one that has an INTEGER `id` and holds `ids`.
async fn replace(
    params: &ConnectionParams,
    table: &str,
    ids: &[&str],
) -> Result<ClipboardImportResult, String> {
    let dir = tempfile::tempdir().unwrap();
    let runtime = runtime(dir.path(), params);
    let request: ClipboardImportRequest = serde_json::from_value(serde_json::json!({
        "connection_id": "c1",
        "table_name": table,
        "schema": null,
        "columns": [{
            "name": "id",
            "data_type": "INTEGER",
            "is_nullable": false,
            "is_pk": true,
            "is_auto_increment": false,
            "default_value": null,
        }],
        "rows": ids.iter().map(|id| [id]).collect::<Vec<_>>(),
        "create_table": true,
        "if_exists": "replace",
    }))
    .unwrap();
    import_with_runtime(&runtime, None, request).await
}

async fn tables(connection: &mut MySqlConnection, database: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT CAST(table_name AS CHAR) FROM information_schema.tables \
         WHERE table_schema = ? ORDER BY 1",
    )
    .bind(database)
    .fetch_all(connection)
    .await
    .unwrap()
}

async fn ids(connection: &mut MySqlConnection, database: &str, table: &str) -> Vec<i64> {
    sqlx::query_scalar(&format!(
        "SELECT CAST(id AS SIGNED) FROM `{database}`.`{table}` ORDER BY 1"
    ))
    .fetch_all(connection)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "needs a disposable MySQL server, see the module docs"]
async fn a_failed_replace_keeps_the_existing_table() {
    let database = format!("tabularis_replace_{}", uuid::Uuid::new_v4().simple());
    let (mut connection, params) = connect(&database).await;
    tabularis_lib::drivers::registry::register_driver(MysqlDriver::new()).await;
    execute(&mut connection, &format!("CREATE DATABASE `{database}`")).await;

    let outcome = AssertUnwindSafe(async {
        execute(
            &mut connection,
            &format!(
                "CREATE TABLE `{database}`.items (id INT PRIMARY KEY); \
                 INSERT INTO `{database}`.items VALUES (1), (2); \
                 CREATE TABLE `{database}`.parent (id INT PRIMARY KEY); \
                 INSERT INTO `{database}`.parent VALUES (1); \
                 CREATE TABLE `{database}`.child (id INT PRIMARY KEY, \
                 FOREIGN KEY (id) REFERENCES `{database}`.parent (id)); \
                 INSERT INTO `{database}`.child VALUES (1)"
            ),
        )
        .await;
        let all = ["child", "items", "parent"];

        // A value that doesn't fit the column type.
        let error = replace(&params, "items", &["7", "n/a"]).await.unwrap_err();
        assert!(error.ends_with("the existing table was kept"), "{error}");
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "items").await, [1, 2]);

        // A table that can't be dropped, because a foreign key points to it.
        let error = replace(&params, "parent", &["7"]).await.unwrap_err();
        assert!(error.ends_with("the existing table was kept"), "{error}");
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "parent").await, [1]);
        let orphan = format!("INSERT INTO `{database}`.child VALUES (9)");
        assert!(connection.execute(sqlx::raw_sql(&orphan)).await.is_err());

        let result = replace(&params, "items", &["7", "8"]).await.unwrap();
        assert_eq!((result.rows_inserted, result.table_created), (2, true));
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "items").await, [7, 8]);

        // Without a table to replace.
        replace(&params, "fresh", &["5"]).await.unwrap();
        assert_eq!(ids(&mut connection, &database, "fresh").await, [5]);
        assert_eq!(
            tables(&mut connection, &database).await,
            ["child", "fresh", "items", "parent"]
        );
    })
    .catch_unwind()
    .await;

    close_pool(&params).await;
    execute(&mut connection, &format!("DROP DATABASE `{database}`")).await;
    connection.close().await.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

async fn definition(connection: &mut MySqlConnection, database: &str, table: &str) -> String {
    use sqlx::Row;
    let sql = format!("SHOW CREATE TABLE `{database}`.`{table}`");
    let row = connection.fetch_one(sqlx::raw_sql(&sql)).await.unwrap();
    row.get(1)
}

/// The lines of a table definition in a fixed order: constraints that were
/// dropped and added again move to the end.
fn sorted(definition: &str) -> Vec<&str> {
    let mut lines: Vec<&str> = definition
        .lines()
        .map(|line| line.trim_end_matches(','))
        .collect();
    lines.sort_unstable();
    lines
}

/// "Import table from SQL" with "Drop and recreate". The names of foreign keys
/// and checks are unique in a database, so the old and the new table can't
/// both have them.
#[tokio::test]
#[ignore = "needs a disposable MySQL server, see the module docs"]
async fn a_failed_import_from_sql_keeps_the_existing_table() {
    let database = format!("tabularis_replace_{}", uuid::Uuid::new_v4().simple());
    let (mut connection, params) = connect(&database).await;
    tabularis_lib::drivers::registry::register_driver(MysqlDriver::new()).await;
    execute(&mut connection, &format!("CREATE DATABASE `{database}`")).await;

    let outcome = AssertUnwindSafe(async {
        execute(
            &mut connection,
            &format!(
                "USE `{database}`; \
                 CREATE TABLE parent (id INT PRIMARY KEY); \
                 INSERT INTO parent VALUES (1); \
                 CREATE TABLE items (id INT PRIMARY KEY, up INT, a INT DEFAULT 1, b INT DEFAULT 1, \
                 CONSTRAINT `items``up` FOREIGN KEY (up) REFERENCES items (id) ON DELETE CASCADE, \
                 CONSTRAINT items_a FOREIGN KEY (a) REFERENCES parent (id), \
                 FOREIGN KEY (b) REFERENCES parent (id), \
                 CONSTRAINT items_check CHECK (id > 0), CHECK (a > 0)); \
                 INSERT INTO items (id, up) VALUES (1, NULL), (2, 1)"
            ),
        )
        .await;
        let all = ["items", "parent"];
        let before = definition(&mut connection, &database, "items").await;

        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime(dir.path(), &params);
        let export = |table: &str| {
            let path = dir.path().join(format!("{table}.sql"));
            let options = TableExportOptions {
                table: table.to_string(),
                content: TableSqlContent::StructureAndData,
                schema: None,
                database: None,
            };
            let runtime = &runtime;
            async move {
                export_table(
                    runtime,
                    &ExportCancellationState::default(),
                    None,
                    "c1".to_string(),
                    options,
                    TableExportDestination::ServerPath(path.clone()),
                )
                .await
                .expect("export");
                std::fs::read_to_string(path).unwrap()
            }
        };
        let file = export("items").await;
        let parent = export("parent").await;
        let state = DumpCancellationState::default();
        let import = |sql: String| {
            let path = dir.path().join("import.sql");
            std::fs::write(&path, sql).unwrap();
            import_table(
                &runtime,
                &state,
                None,
                "c1".to_string(),
                TableImportSource::ServerPath(path),
                TableImportOptions {
                    if_exists: IfTableExists::DropAndRecreate,
                    schema: None,
                    database: None,
                },
            )
        };
        execute(&mut connection, "INSERT INTO items (id, up) VALUES (3, 1)").await;

        let with_last = |sql: &str| file.replace("-- @end", &format!("{sql};\n-- @end"));
        let broken = [
            // Fails in the data, after rows went in.
            with_last("INSERT INTO items (id) VALUES (1)"),
            // Fails before there is a new table.
            file.replace("CREATE TABLE", "CREATE TABEL"),
        ];
        for broken in broken {
            assert_ne!(broken, file);
            let error = import(broken).await.unwrap_err();
            assert!(error.ends_with("\nThe existing table was kept."), "{error}");
            assert_eq!(tables(&mut connection, &database).await, all);
            assert_eq!(ids(&mut connection, &database, "items").await, [1, 2, 3]);
            let after = definition(&mut connection, &database, "items").await;
            assert_eq!(sorted(&after), sorted(&before));
        }

        // Cancelled in the last statement.
        let cancel = async {
            let sql = "SELECT COUNT(*) FROM information_schema.processlist \
                       WHERE db = DATABASE() AND info LIKE 'INSERT INTO items (id) SELECT SLEEP%'";
            tokio::time::timeout(Duration::from_secs(30), async {
                while sqlx::query_scalar::<_, i64>(sql)
                    .fetch_one(&mut connection)
                    .await
                    .unwrap()
                    == 0
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("the import never reached the slow statement");
            cancel_table_import(&state, None, "c1").expect("cancel");
        };
        let slow = with_last("INSERT INTO items (id) SELECT SLEEP(5) + 9");
        let (cancelled, ()) = tokio::join!(import(slow), cancel);
        assert_eq!(cancelled.unwrap_err(), "Import cancelled");
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "items").await, [1, 2, 3]);
        let after = definition(&mut connection, &database, "items").await;
        assert_eq!(sorted(&after), sorted(&before));

        // A table that can't be dropped, because a foreign key points to it.
        let error = import(parent).await.unwrap_err();
        assert!(
            error.starts_with("Could not drop the existing table \"parent\""),
            "{error}"
        );
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "parent").await, [1]);

        let result: TableImportResult = import(file.clone()).await.unwrap();
        assert_eq!(result.rows, 2);
        assert_eq!(tables(&mut connection, &database).await, all);
        assert_eq!(ids(&mut connection, &database, "items").await, [1, 2]);
        let after = definition(&mut connection, &database, "items").await;
        assert_eq!(sorted(&after), sorted(&before));
    })
    .catch_unwind()
    .await;

    close_pool_with_id(&params, Some("c1")).await;
    execute(&mut connection, &format!("DROP DATABASE `{database}`")).await;
    connection.close().await.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
