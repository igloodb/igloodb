use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Statement};
use adbc_driver_manager::ManagedDriver;
use igloo::agent::AgentSession;
use igloo::config::Config;
use igloo::mcp::IglooMcp;
use rmcp::{model::CallToolRequestParams, ServiceExt};
use serde_json::json;

#[tokio::test]
async fn sqlite_branch_mutations_are_isolated_from_main_and_source() {
    let Ok(driver_name) = std::env::var("IGLOO_TEST_ADBC_SQLITE_DRIVER") else {
        eprintln!("skipping SQLite branch integration: IGLOO_TEST_ADBC_SQLITE_DRIVER is unset");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.sqlite");
    let mut driver = ManagedDriver::load_from_name(
        &driver_name,
        None,
        AdbcVersion::V110,
        adbc_core::LOAD_FLAG_DEFAULT & !adbc_core::LOAD_FLAG_ALLOW_RELATIVE_PATHS,
        None,
    )
    .unwrap();
    let db = driver
        .new_database_with_opts([(OptionDatabase::Uri, path.to_str().unwrap().into())])
        .unwrap();
    let mut connection = db.new_connection().unwrap();
    let mut statement = connection.new_statement().unwrap();
    for sql in [
        "CREATE TABLE sample_events (id INTEGER PRIMARY KEY, event TEXT, account_id INTEGER)",
        "INSERT INTO sample_events VALUES (1, 'one', 10), (2, 'two', 20)",
        "CREATE TABLE products (id INTEGER PRIMARY KEY, name TEXT)",
        "INSERT INTO products VALUES (1, 'chair')",
        "CREATE TABLE inventory (sku TEXT PRIMARY KEY, name TEXT)",
        "INSERT INTO inventory VALUES ('abc', 'desk')",
    ] {
        statement.set_sql_query(sql).unwrap();
        statement.execute_update().unwrap();
    }
    let original_file = std::fs::read(&path).unwrap();
    let storage_uri = format!("file://{}", dir.path().join("branch-store").display());
    let config = Config::from_toml(
        &format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['sample_events', 'products']\n[branching]\nenabled = true\nsource_table = 'local_db.public.sample_events'\nstorage_uri = {}\n",
        json!(driver_name), json!(path.to_str().unwrap()), json!(storage_uri)
    ),
        |_| None,
    )
    .unwrap();
    let session = AgentSession::from_config(&config).await.unwrap();
    assert!(session.branch_state_is_durable());
    assert!(AgentSession::from_config(&config).await.is_err());
    let (server_io, client_io) = tokio::io::duplex(65536);
    let server = tokio::spawn(async move {
        IglooMcp::new(session)
            .serve(server_io)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let client = ().serve(client_io).await.unwrap();
    macro_rules! call {
        ($tool:expr, $arguments:expr) => {{
            let response = client
                .call_tool(
                    CallToolRequestParams::new($tool)
                        .with_arguments($arguments.as_object().unwrap().clone()),
                )
                .await
                .unwrap();
            assert_ne!(response.is_error, Some(true), "{response:?}");
            response.structured_content.unwrap()
        }};
    }
    let rejected = client
        .call_tool(
            CallToolRequestParams::new("igloo_branch_create").with_arguments(
                json!({"name":"too_small", "max_bytes":1})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(rejected.is_error, Some(true));
    let empty = call!("igloo_branch_list", json!({}));
    assert_eq!(empty["branches"], json!([]));
    call!("igloo_branch_create", json!({"name":"trial"}));
    call!("igloo_branch_create", json!({"name":"other"}));
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"INSERT INTO sample_events VALUES (3, 'three', 30)"})
    );
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"DELETE FROM sample_events WHERE id = 1"})
    );
    let sql = "SELECT id, event, account_id FROM local_db.public.sample_events ORDER BY id";
    let branch = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT id, event, account_id FROM sample_events ORDER BY id"})
    );
    let main = call!("igloo_query", json!({"sql":sql}));
    let other = call!(
        "igloo_query",
        json!({"branch":"other", "sql":"SELECT id, event, account_id FROM sample_events ORDER BY id"})
    );
    assert_eq!(other["rows"], main["rows"]);
    // Qualified source access must fail rather than silently bypass the branch snapshot.
    let qualified = client
        .call_tool(
            CallToolRequestParams::new("igloo_query").with_arguments(
                json!({"branch":"trial", "sql":sql})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap();
    assert_eq!(qualified.is_error, Some(true));
    assert_eq!(
        branch["rows"],
        json!([{"id":"2","event":"two","account_id":"20"},{"id":"3","event":"three","account_id":"30"}])
    );
    assert_eq!(
        main["rows"],
        json!([{"id":"1","event":"one","account_id":"10"},{"id":"2","event":"two","account_id":"20"}])
    );
    let diff = call!("igloo_branch_diff", json!({"branch":"trial"}));
    assert_eq!(diff["tables"][0]["inserted_rows"], 1);
    assert_eq!(diff["tables"][0]["deleted_rows"], 1);
    let proposal = call!("igloo_branch_propose_merge", json!({"branch":"trial"}));
    assert_eq!(proposal["main_mutated"], false);
    // The current draft deliberately fails closed until a safe promotion payload exists.
    assert_eq!(proposal["promotion"]["available"], false);
    client.cancel().await.unwrap();
    server.await.unwrap();
    // A fresh source connection verifies that no write reached the SQLite file.
    let session = AgentSession::from_config(&config).await.unwrap();
    assert!(session.branch_state_is_durable());
    let recovered = session.query(serde_json::from_value(json!({"sql":"SELECT id, event, account_id FROM sample_events ORDER BY id", "branch":"trial"})).unwrap(), false).await.unwrap();
    assert_eq!(recovered["rows"], branch["rows"]);
    session.branch_drop("trial").await.unwrap();
    session.branch_drop("other").await.unwrap();
    let result = session
        .query(serde_json::from_value(json!({"sql":sql})).unwrap(), false)
        .await
        .unwrap();
    assert_eq!(result["rows"], main["rows"]);
    assert_eq!(std::fs::read(&path).unwrap(), original_file);

    let product_config = Config::from_toml(
        &format!("[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['products']\n[branching]\nenabled = true\nsource_table = 'local_db.public.products'\n", json!(driver_name), json!(path.to_str().unwrap())), |_| None).unwrap();
    let product_session = AgentSession::from_config(&product_config).await.unwrap();
    product_session
        .branch_create("product".into(), None, None, None)
        .await
        .unwrap();
    let read = product_session
        .query(
            serde_json::from_value(
                json!({"sql":"SELECT id, name FROM sample_events", "branch":"product"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read["rows"], json!([{"id":"1", "name":"chair"}]));
    let write = product_session
        .query(
            serde_json::from_value(
                json!({"sql":"DELETE FROM sample_events WHERE id = 1", "branch":"product"}),
            )
            .unwrap(),
            false,
        )
        .await;
    assert!(write.is_ok());
    let read = product_session
        .query(
            serde_json::from_value(
                json!({"sql":"SELECT id, name FROM sample_events", "branch":"product"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read["rows"], json!([]));
    assert_eq!(std::fs::read(&path).unwrap(), original_file);
    let keyed = Config::from_toml(
        &format!("[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['inventory']\n[branching]\nenabled = true\nsource_table = 'local_db.public.inventory'\nkey_column = 'sku'\n", json!(driver_name), json!(path.to_str().unwrap())), |_| None).unwrap();
    let keyed_session = AgentSession::from_config(&keyed).await.unwrap();
    keyed_session
        .branch_create("custom".into(), None, None, None)
        .await
        .unwrap();
    let read = keyed_session
        .query(
            serde_json::from_value(
                json!({"sql":"SELECT sku, name FROM sample_events", "branch":"custom"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read["rows"], json!([{"sku":"abc", "name":"desk"}]));
    keyed_session.query(serde_json::from_value(json!({"sql":"INSERT INTO sample_events VALUES ('next', 'lamp')", "branch":"custom"})).unwrap(), false).await.unwrap();
    keyed_session
        .query(
            serde_json::from_value(
                json!({"sql":"DELETE FROM sample_events WHERE sku = 'abc'", "branch":"custom"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    let read = keyed_session
        .query(
            serde_json::from_value(
                json!({"sql":"SELECT sku FROM sample_events", "branch":"custom"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read["rows"], json!([{"sku":"next"}]));
    keyed_session.query(serde_json::from_value(json!({"sql":"UPDATE sample_events SET name = 'changed' WHERE sku = 'next'", "branch":"custom"})).unwrap(), false).await.unwrap();
    let read = keyed_session
        .query(
            serde_json::from_value(
                json!({"sql":"SELECT name FROM sample_events", "branch":"custom"}),
            )
            .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(read["rows"], json!([{"name":"changed"}]));
    assert_eq!(std::fs::read(&path).unwrap(), original_file);
}
