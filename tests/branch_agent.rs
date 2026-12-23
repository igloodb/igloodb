use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

use adbc_core::options::{AdbcVersion, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Statement};
use adbc_driver_manager::ManagedDriver;
use igloo::agent::AgentSession;
use igloo::config::Config;
use rmcp::model::{CallToolResult, ProtocolVersion};
use serde_json::{json, Value};

struct StdioMcp {
    child: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    next_id: usize,
}

impl StdioMcp {
    fn start(config_path: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_igloo"))
            .arg("mcp")
            .env("IGLOO_CONFIG", config_path)
            .env("RUST_LOG", "info")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = BufReader::new(child.stdout.take().unwrap());
        let mut client = Self {
            child,
            input,
            output,
            next_id: 1,
        };
        let handshake = client.request(
            "initialize",
            json!({
                "protocolVersion": ProtocolVersion::LATEST_WITH_INITIALIZE,
                "capabilities": {},
                "clientInfo": {"name": "branch-test", "version": "1"}
            }),
        );
        assert_eq!(handshake["serverInfo"]["name"], "igloo");
        writeln!(
            client.input,
            "{}",
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
        )
        .unwrap();
        client
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        writeln!(
            self.input,
            "{}",
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        )
        .unwrap();
        let mut line = String::new();
        assert_ne!(self.output.read_line(&mut line).unwrap(), 0, "{method}");
        assert!(
            line.ends_with('\n'),
            "unterminated MCP response for {method}"
        );
        let response: Value = serde_json::from_str(&line)
            .unwrap_or_else(|_| panic!("MCP stdout contained a non-JSON line: {line:?}"));
        assert_eq!(response["jsonrpc"], "2.0");
        assert_eq!(response["id"], id);
        assert!(response.get("error").is_none(), "{response}");
        response["result"].clone()
    }

    fn call(&mut self, name: &str, arguments: Value) -> CallToolResult {
        serde_json::from_value(
            self.request("tools/call", json!({"name": name, "arguments": arguments})),
        )
        .unwrap()
    }

    fn finish(self) {
        let Self {
            mut child,
            input,
            mut output,
            ..
        } = self;
        drop(input);
        let mut trailing = String::new();
        assert_eq!(output.read_line(&mut trailing).unwrap(), 0, "{trailing:?}");
        assert!(child.wait().unwrap().success());
    }
}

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
    let path = path.canonicalize().unwrap();
    let original_file = std::fs::read(&path).unwrap();
    let storage_uri = format!("file://{}", dir.path().join("branch-store").display());
    let config_text = format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['sample_events', 'products']\n[branching]\nenabled = true\nsource_table = 'local_db.public.sample_events'\nstorage_uri = {}\n[[branching.additional_tables]]\nsource_table = 'local_db.public.products'\nalias = 'products'\nkey_column = 'id'\n",
        json!(driver_name),
        json!(path.to_str().unwrap()),
        json!(storage_uri)
    );
    let config = Config::from_toml(&config_text, |_| None).unwrap();
    let config_path = dir.path().join("mcp.toml");
    std::fs::write(&config_path, config_text).unwrap();
    let mut client = StdioMcp::start(&config_path);
    assert!(AgentSession::from_config(&config).await.is_err());
    macro_rules! call {
        ($tool:expr, $arguments:expr) => {{
            let response = client.call($tool, $arguments);
            assert_ne!(response.is_error, Some(true), "{response:?}");
            response.structured_content.unwrap()
        }};
    }
    let rejected = client.call(
        "igloo_branch_create",
        json!({"name":"too_small", "max_bytes":1}),
    );
    assert_eq!(rejected.is_error, Some(true));
    let empty = call!("igloo_branch_list", json!({}));
    assert_eq!(empty["branches"], json!([]));
    call!("igloo_branch_create", json!({"name":"trial"}));
    call!("igloo_branch_create", json!({"name":"other"}));
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"CREATE TABLE product_copy AS SELECT * FROM products"})
    );
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"DELETE FROM product_copy WHERE id = 1"})
    );
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"INSERT INTO product_copy SELECT * FROM products"})
    );
    let copy = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT id, name FROM product_copy"})
    );
    assert_eq!(copy["rows"], json!([{"id":"1", "name":"chair"}]));
    let joined = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT p.name FROM products p JOIN sample_events e ON p.id = e.id"})
    );
    assert_eq!(joined["rows"], json!([{"name":"chair"}]));
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"UPDATE products SET name = 'changed' WHERE id >= 1"})
    );
    let changed_product = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT name FROM products"})
    );
    let other_product = call!(
        "igloo_query",
        json!({"branch":"other", "sql":"SELECT name FROM products"})
    );
    assert_eq!(changed_product["rows"], json!([{"name":"changed"}]));
    assert_eq!(other_product["rows"], json!([{"name":"chair"}]));
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"INSERT INTO products VALUES (2, 'lamp')"})
    );
    let added = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT name FROM products ORDER BY id"})
    );
    assert_eq!(added["rows"], json!([{"name":"changed"}, {"name":"lamp"}]));
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"DELETE FROM products WHERE id > 1"})
    );
    let insert =
        json!({"branch":"trial", "sql":"INSERT INTO sample_events VALUES (3, 'three', 30)"});
    let explained = call!("igloo_explain", insert.clone());
    assert_eq!(explained["executed"], false);
    assert_eq!(explained["affected_rows_upper_bound"], 1);
    assert!(explained["cost_estimate"].is_null());
    let before_insert = call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"SELECT id FROM sample_events ORDER BY id"})
    );
    assert_eq!(before_insert["rows"], json!([{"id":"1"},{"id":"2"}]));
    call!("igloo_query", insert);
    call!(
        "igloo_query",
        json!({"branch":"trial", "sql":"DELETE FROM sample_events WHERE id = 1"})
    );
    let sql = "SELECT id, event, account_id FROM local_db.public.sample_events ORDER BY id";
    let rejected_main_write = client.call(
        "igloo_query",
        json!({"sql":"UPDATE local_db.public.sample_events SET event = 'wrong' WHERE id = 1"}),
    );
    assert_eq!(rejected_main_write.is_error, Some(true));
    assert_eq!(
        rejected_main_write.structured_content.unwrap()["error"]["code"],
        "read_only_violation"
    );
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
    let qualified = client.call("igloo_query", json!({"branch":"trial", "sql":sql}));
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
    let changes = diff["tables"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table"] == "sample_events")
        .unwrap();
    assert_eq!(changes["inserted_rows"], 1);
    assert_eq!(changes["deleted_rows"], 1);
    let filtered_diff = call!(
        "igloo_branch_diff",
        json!({"branch":"trial", "table":"sample_events", "sample_limit":0})
    );
    assert_eq!(filtered_diff["tables"].as_array().unwrap().len(), 1);
    assert_eq!(filtered_diff["tables"][0]["sample_rows"], json!([]));
    let proposal = call!("igloo_branch_propose_merge", json!({"branch":"trial"}));
    assert_eq!(proposal["main_mutated"], false);
    // Multi-table promotion is not yet supported and must fail closed.
    assert_eq!(proposal["promotion"]["available"], false);
    assert_eq!(
        call!("igloo_branch_drop", json!({"branch":"other"}))["ok"],
        true
    );
    let listed = call!("igloo_branch_list", json!({}));
    assert_eq!(listed["branches"].as_array().unwrap().len(), 1);
    assert_eq!(listed["branches"][0]["name"], "trial");
    client.finish();
    // A fresh source connection verifies that no write reached the SQLite file.
    let session = AgentSession::from_config(&config).await.unwrap();
    assert!(session.branch_state_is_durable());
    let recovered = session.query(serde_json::from_value(json!({"sql":"SELECT id, event, account_id FROM sample_events ORDER BY id", "branch":"trial"})).unwrap(), false).await.unwrap();
    assert_eq!(recovered["rows"], branch["rows"]);
    let recovered_product = session
        .query(
            serde_json::from_value(json!({"sql":"SELECT name FROM products", "branch":"trial"}))
                .unwrap(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(recovered_product["rows"], changed_product["rows"]);
    session.branch_drop("trial").await.unwrap();
    let result = session
        .query(serde_json::from_value(json!({"sql":sql})).unwrap(), false)
        .await
        .unwrap();
    assert_eq!(result["rows"], main["rows"]);
    assert_eq!(std::fs::read(&path).unwrap(), original_file);
    drop(session);
    // Each CLI invocation is a new process; successful discovery proves recovery.
    let config_path = dir.path().join("cli.toml");
    std::fs::write(&config_path, format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['sample_events']\n[branching]\nenabled = true\nsource_table = 'local_db.public.sample_events'\nstorage_uri = {}\n",
        json!(driver_name), json!(path.to_str().unwrap()), json!(storage_uri)
    )).unwrap();
    let cli = |args: &[&str]| -> serde_json::Value {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_igloo"))
            .args(args)
            .env("IGLOO_CONFIG", &config_path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    assert_eq!(cli(&["branch", "create", "cli", "--json"])["ok"], true);
    assert_eq!(
        cli(&["branch", "list", "--json"])["branches"][0]["name"],
        "cli"
    );
    assert_eq!(cli(&["branch", "diff", "cli", "--json"])["branch"], "cli");
    assert_eq!(cli(&["branch", "drop", "cli", "--json"])["ok"], true);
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
    for sql in [
        "UPDATE sample_events SET name = 'bad' WHERE sku = 'next'; DELETE FROM sample_events",
        "UPDATE sample_events SET name = (SELECT 'bad') WHERE sku = 'next'",
        "INSERT INTO sample_events VALUES ('evil', (SELECT 'bad'))",
    ] {
        assert!(keyed_session
            .query(
                serde_json::from_value(json!({"sql":sql,"branch":"custom"})).unwrap(),
                false
            )
            .await
            .is_err());
    }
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

#[tokio::test]
async fn sqlite_promotion_payload_applies_once_and_rejects_source_drift() {
    let Ok(driver_name) = std::env::var("IGLOO_TEST_ADBC_SQLITE_DRIVER") else {
        eprintln!("skipping SQLite promotion integration: IGLOO_TEST_ADBC_SQLITE_DRIVER is unset");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("promotion.sqlite");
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
        "CREATE TABLE sample_events (id INTEGER PRIMARY KEY, event TEXT, account_id INTEGER NOT NULL)",
        "INSERT INTO sample_events VALUES (1, 'before', 10)",
    ] {
        statement.set_sql_query(sql).unwrap();
        statement.execute_update().unwrap();
    }
    drop(statement);
    drop(connection);
    drop(db);
    let path = path.canonicalize().unwrap();
    let original = std::fs::read(&path).unwrap();
    let promotion_store = format!("file://{}", dir.path().join("promotion-store").display());
    let config = Config::from_toml(&format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['sample_events']\n[branching]\nenabled = true\nsource_table = 'local_db.public.sample_events'\nstorage_uri = {}\n",
        json!(driver_name), json!(path.to_str().unwrap()), json!(promotion_store)
    ), |_| None).unwrap();
    let session = AgentSession::from_config(&config).await.unwrap();
    session
        .branch_create("trial".into(), None, None, None)
        .await
        .unwrap();
    session.query(serde_json::from_value(json!({"branch":"trial", "sql":"UPDATE sample_events SET event = 'after' WHERE id = 1"})).unwrap(), false).await.unwrap();
    let promotion = session.branch_promotion("trial").await.unwrap();
    assert_eq!(promotion["available"], true);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    drop(session);
    let metadata = std::fs::read_to_string(
        dir.path()
            .join("promotion-store/branches/trial/metadata.json"),
    )
    .unwrap();
    assert!(!metadata.contains(path.to_str().unwrap()));
    let other = dir.path().join("other-promotion.sqlite");
    std::fs::copy(&path, &other).unwrap();
    let other = other.canonicalize().unwrap();
    let changed = Config::from_toml(&format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['sample_events']\n[branching]\nenabled = true\nsource_table = 'local_db.public.sample_events'\nstorage_uri = {}\n",
        json!(driver_name), json!(other.to_str().unwrap()), json!(promotion_store)
    ), |_| None).unwrap();
    let changed_session = AgentSession::from_config(&changed).await.unwrap();
    assert_eq!(
        changed_session.branch_promotion("trial").await.unwrap()["available"],
        false
    );
    drop(changed_session);
    let session = AgentSession::from_config(&config).await.unwrap();
    assert_eq!(
        session.branch_promotion("trial").await.unwrap()["available"],
        true
    );
    let script = promotion["script"]
        .as_str()
        .unwrap()
        .strip_prefix(".bail on\n")
        .unwrap();
    drop(session);
    let run = |sql: &str| {
        let python = r#"import sqlite3,sys
con=sqlite3.connect(sys.argv[1], isolation_level=None)
buf=''
try:
 for ch in sys.stdin.read():
  buf+=ch
  if ch==';' and sqlite3.complete_statement(buf):
   con.execute(buf); buf=''
except sqlite3.Error:
 sys.exit(1)
finally:
 con.close()
"#;
        let mut child = Command::new("python3")
            .arg("-c")
            .arg(python)
            .arg(&path)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(sql.as_bytes())
            .unwrap();
        child.wait().unwrap().success()
    };
    assert!(run(script));
    assert!(run(script));
    assert!(run("UPDATE sample_events SET event='external' WHERE id=1;"));
    assert!(!run(script));
    let check = std::process::Command::new("python3").arg("-c")
        .arg("import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute('SELECT event FROM sample_events').fetchone()[0])")
        .arg(&path).output().unwrap();
    assert_eq!(String::from_utf8(check.stdout).unwrap().trim(), "external");

    assert!(run("CREATE TABLE inventory (sku TEXT PRIMARY KEY, label TEXT); INSERT INTO inventory VALUES ('key', 'before');"));
    let config = Config::from_toml(&format!(
        "[[adbc_sources]]\nname = 'local_db'\ndriver = {}\nuri = {}\ntables = ['inventory']\n[branching]\nenabled = true\nsource_table = 'local_db.public.inventory'\nkey_column = 'sku'\n",
        json!(driver_name), json!(path.to_str().unwrap())
    ), |_| None).unwrap();
    let session = AgentSession::from_config(&config).await.unwrap();
    session
        .branch_create("typed".into(), None, None, None)
        .await
        .unwrap();
    session.query(serde_json::from_value(json!({"branch":"typed", "sql":"UPDATE sample_events SET label = 'after' WHERE sku = 'key'"})).unwrap(), false).await.unwrap();
    let proposal = session.branch_promotion("typed").await.unwrap();
    assert_eq!(proposal["available"], true);
    let typed_script = proposal["script"]
        .as_str()
        .unwrap()
        .strip_prefix(".bail on\n")
        .unwrap();
    drop(session);
    assert!(run(typed_script));
    assert!(run(typed_script));
    let check = std::process::Command::new("python3").arg("-c")
        .arg("import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT label FROM inventory').fetchone()[0]); print(c.execute('SELECT event FROM sample_events').fetchone()[0])")
        .arg(&path).output().unwrap();
    assert_eq!(
        String::from_utf8(check.stdout).unwrap().trim(),
        "after\nexternal"
    );
}

#[tokio::test]
async fn postgres_promotion_is_bound_replayable_and_rejects_drift() {
    let Ok(uri) = std::env::var("IGLOO_TEST_POSTGRES_URI") else {
        eprintln!("skipping PostgreSQL promotion integration: IGLOO_TEST_POSTGRES_URI is unset");
        return;
    };
    let (client, connection) = tokio_postgres::connect(&uri, tokio_postgres::NoTls)
        .await
        .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let table = format!(
        "igloo_branch_promotion_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    client.batch_execute(&format!("CREATE TABLE {table} (id BIGINT PRIMARY KEY, label TEXT); INSERT INTO {table} VALUES (1, 'before');")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let storage_uri = format!("file://{}", dir.path().join("branch-store").display());
    let config = Config::from_toml(&format!(
        "[[sources]]\nname = 'pg'\nuri = {}\nschemas = ['public']\ntables = [{}]\n[branching]\nenabled = true\nsource_table = {}\nstorage_uri = {}\n",
        json!(uri), json!(table), json!(format!("pg.public.{table}")), json!(storage_uri)
    ), |_| None).unwrap();
    let session = AgentSession::from_config(&config).await.unwrap();
    session
        .branch_create("trial".into(), None, None, None)
        .await
        .unwrap();
    session.query(serde_json::from_value(json!({"branch":"trial", "sql":"UPDATE sample_events SET label = 'after' WHERE id = 1"})).unwrap(), false).await.unwrap();
    let before: String = client
        .query_one(&format!("SELECT label FROM {table} WHERE id=1"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(before, "before");
    drop(session);
    let other = format!("{table}_other");
    client.batch_execute(&format!("CREATE TABLE {other} (id BIGINT PRIMARY KEY, label TEXT); INSERT INTO {other} VALUES (1, 'before');")).await.unwrap();
    let changed = Config::from_toml(&format!(
        "[[sources]]\nname = 'pg'\nuri = {}\nschemas = ['public']\ntables = [{}]\n[branching]\nenabled = true\nsource_table = {}\nstorage_uri = {}\n",
        json!(uri), json!(other), json!(format!("pg.public.{other}")), json!(storage_uri)
    ), |_| None).unwrap();
    let wrong_session = AgentSession::from_config(&changed).await.unwrap();
    assert_eq!(
        wrong_session.branch_promotion("trial").await.unwrap()["available"],
        false
    );
    drop(wrong_session);
    let session = AgentSession::from_config(&config).await.unwrap();
    let promotion = session.branch_promotion("trial").await.unwrap();
    assert_eq!(promotion["available"], true, "{promotion}");
    let script = promotion["script"].as_str().unwrap();
    assert!(client.batch_execute(script).await.is_ok());
    assert!(client.batch_execute(script).await.is_ok());
    client
        .batch_execute(&format!("UPDATE {table} SET label='external' WHERE id=1"))
        .await
        .unwrap();
    assert!(client.batch_execute(script).await.is_err());
    client.batch_execute("ROLLBACK").await.unwrap();
    let after: String = client
        .query_one(&format!("SELECT label FROM {table} WHERE id=1"), &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(after, "external");
    drop(session);
    client
        .batch_execute(&format!("DROP TABLE {table}; DROP TABLE {other}"))
        .await
        .unwrap();
}
