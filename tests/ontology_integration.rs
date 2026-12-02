use std::sync::Arc;
use std::time::Duration;

use datafusion::prelude::SessionContext;
use igloo::agent::{AgentSession, DEMO_ONTOLOGY};
use igloo::cache_layer::Cache;
use igloo::crypto_metrics::register_demo_tables;
use igloo::datafusion_engine::DataFusionEngine;
use igloo::mcp::IglooMcp;
use igloo::server::serve_with_security;
use rmcp::{model::CallToolRequestParams, ServiceExt};
use serde_json::{json, Value};
use tokio_postgres::{NoTls, SimpleQueryMessage};

#[path = "support/pgwire.rs"]
mod pgwire_support;

async fn engine() -> DataFusionEngine {
    let engine = DataFusionEngine {
        ctx: SessionContext::new(),
    };
    register_demo_tables(&engine.ctx).unwrap();
    engine.install_ontology(DEMO_ONTOLOGY).await.unwrap();
    engine
}

#[tokio::test]
async fn sql_aliases_taxonomy_and_pgwire() {
    let engine = Arc::new(engine().await);
    for table in ["ontology.asset", "ontology.public.\"Asset\""] {
        let all = engine
            .query(&format!("SELECT * FROM {table}"))
            .await
            .unwrap();
        assert_eq!(all.iter().map(|b| b.num_rows()).sum::<usize>(), 3);
        let batches = engine.query(&format!("SELECT symbol FROM {table} WHERE is_a(symbol, 'SmartContractPlatform') ORDER BY symbol")).await.unwrap();
        assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    }
    assert!(engine
        .query("SELECT * FROM ontology.asset WHERE is_a(symbol, 'MissingConcept')")
        .await
        .is_err());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve_with_security(
        engine,
        Arc::new(Cache::new(64, Duration::from_secs(60))),
        listener,
        pgwire_support::security(),
    ));
    let (client, connection) =
        tokio_postgres::connect(&pgwire_support::connection_string(address), NoTls)
            .await
            .unwrap();
    let connection = tokio::spawn(connection);
    for table in ["ontology.asset", "ontology.public.\"Asset\""] {
        let all = client
            .simple_query(&format!("SELECT * FROM {table}"))
            .await
            .unwrap();
        assert_eq!(
            all.iter()
                .filter(|row| matches!(row, SimpleQueryMessage::Row(_)))
                .count(),
            3
        );
        let rows = client.simple_query(&format!("SELECT symbol FROM {table} WHERE is_a(symbol, 'SmartContractPlatform') ORDER BY symbol")).await.unwrap();
        let values: Vec<_> = rows
            .iter()
            .filter_map(|row| match row {
                SimpleQueryMessage::Row(row) => row.get(0),
                _ => None,
            })
            .collect();
        assert_eq!(values, ["ETH", "SOL"]);
    }
    drop(client);
    connection.await.unwrap().unwrap();
    server.abort();
}

#[tokio::test]
async fn invalid_ontologies_are_rejected() {
    for spec in [
        "[objects.Asset]\ntable='datafusion.public.absent'\nprimary_key='id'\n[objects.Asset.properties.id]\ncolumn='id'",
        "[taxonomies.t.nodes.a]\nparent='b'\n[taxonomies.t.nodes.b]\nparent='a'",
        "[links.bad]\nfrom='Missing'\nto='Other'\njoin_keys=[{from='id',to='id'}]\ncardinality='one_to_many'",
    ] {
        let engine = DataFusionEngine { ctx: SessionContext::new() };
        let err = engine.install_ontology(spec).await.unwrap_err().to_string();
        if spec.contains("links.bad") { assert!(err.contains("Missing"), "{err}"); }
    }
}

#[tokio::test]
async fn semantic_tools_over_mcp() {
    let (server_io, client_io) = tokio::io::duplex(65536);
    let server = tokio::spawn(async move {
        IglooMcp::new(AgentSession::demo_with_ontology().await.unwrap())
            .serve(server_io)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let client = ().serve(client_io).await.unwrap();
    async fn call(
        client: &rmcp::service::RunningService<rmcp::RoleClient, ()>,
        name: &str,
        args: Value,
    ) -> rmcp::model::CallToolResult {
        client
            .call_tool(
                CallToolRequestParams::new(name.to_owned())
                    .with_arguments(args.as_object().unwrap().clone()),
            )
            .await
            .unwrap()
    }
    let graph = call(&client, "igloo_ontology_graph", json!({})).await;
    assert_eq!(graph.structured_content.unwrap()["ok"], true);
    let result = call(&client, "igloo_query_entity", json!({"object":"OhlcvCandle","select":["symbol"],"metrics":["avg_close"],"group_by":["symbol"],"filters":[{"property":"symbol","op":"is_a","value":"SmartContractPlatform"}]})).await;
    let body = result.structured_content.unwrap();
    assert_eq!(body["row_count"], 2, "{body}");
    let traversal = call(
        &client,
        "igloo_traverse",
        json!({"start_object":"Asset","hops":["candles"],"limit":2}),
    )
    .await;
    let result = traversal.structured_content.unwrap();
    assert_eq!(result["row_count"], 2);
    assert_eq!(result["truncated"], true);
    for (name, args) in [
        (
            "igloo_traverse",
            json!({"start_object":"Asset","hops":["missing"]}),
        ),
        (
            "igloo_traverse",
            json!({"start_object":"Asset","hops":["candles","candles","candles","candles","candles"]}),
        ),
        ("igloo_query_entity", json!({"object":"Asset","limit":1001})),
        ("igloo_query", json!({"sql":"DROP TABLE sample_events"})),
    ] {
        assert_eq!(call(&client, name, args).await.is_error, Some(true));
    }
    let literal = call(&client, "igloo_query_entity", json!({"object":"Asset","select":["symbol"],"filters":[{"property":"symbol","op":"eq","value":"ETH' OR 1=1 --"}]})).await;
    assert_eq!(literal.structured_content.unwrap()["row_count"], 0);
    client.cancel().await.unwrap();
    server.await.unwrap();
}

#[tokio::test]
async fn agent_redacts_only_pii_and_preserves_exact_numbers() {
    use datafusion::arrow::array::{Decimal128Array, Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;

    let ctx = SessionContext::new();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Decimal128(12, 2), false),
        Field::new("secret", DataType::Utf8, false),
        Field::new("public", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![9_007_199_254_740_993])),
            Arc::new(
                Decimal128Array::from(vec![123])
                    .with_precision_and_scale(12, 2)
                    .unwrap(),
            ),
            Arc::new(StringArray::from(vec!["private"])),
            Arc::new(StringArray::from(vec!["visible"])),
        ],
    )
    .unwrap();
    ctx.register_batch("records", batch).unwrap();
    let engine = DataFusionEngine { ctx };
    engine.install_ontology("[objects.Record]\ntable='datafusion.public.records'\nprimary_key='id'\n[objects.Record.properties.id]\ncolumn='id'\n[objects.Record.properties.amount]\ncolumn='amount'\n[objects.Record.properties.secret]\ncolumn='secret'\nsensitivity='pii'\n[objects.Record.properties.public]\ncolumn='public'\n").await.unwrap();
    let (server_io, client_io) = tokio::io::duplex(16384);
    let server = tokio::spawn(async move {
        IglooMcp::new(AgentSession::new(engine, false))
            .serve(server_io)
            .await
            .unwrap()
            .waiting()
            .await
            .unwrap();
    });
    let client = ().serve(client_io).await.unwrap();
    let result = client
        .call_tool(
            CallToolRequestParams::new("igloo_query").with_arguments(
                json!({"sql":"SELECT id, amount, secret, public FROM ontology.record"})
                    .as_object()
                    .unwrap()
                    .clone(),
            ),
        )
        .await
        .unwrap()
        .structured_content
        .unwrap();
    client.cancel().await.unwrap();
    server.await.unwrap();
    assert_eq!(
        result["rows"][0],
        json!({"id":"9007199254740993", "amount":"1.23", "secret":"[REDACTED]", "public":"visible"})
    );
}

#[tokio::test]
async fn taxonomy_filter_pushes_down_to_native_postgres() {
    use igloo::config::PostgresSource;
    use igloo::postgres_table::PostgresTable;
    let Ok(uri) = std::env::var("IGLOO_TEST_POSTGRES_URI") else {
        eprintln!("skipping native PostgreSQL ontology test: IGLOO_TEST_POSTGRES_URI is unset");
        return;
    };
    let (client, connection) = tokio_postgres::connect(&uri, NoTls).await.unwrap();
    tokio::spawn(connection);
    let table = format!("igloo_onto_{}", uuid::Uuid::new_v4().simple());
    client.batch_execute(&format!("CREATE TABLE {table} (symbol text primary key); INSERT INTO {table} VALUES ('BTC'), ('ETH'), ('SOL')")).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let engine = DataFusionEngine::new(
        dir.path().to_str().unwrap(),
        &[PostgresSource::new("postgres", &uri, vec!["public".into()])],
    )
    .await
    .unwrap();
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::parquet::arrow::ArrowWriter;
    let parquet_path = dir.path().join("candles.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new(
        "symbol",
        DataType::Utf8,
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["ETH", "SOL"]))],
    )
    .unwrap();
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&parquet_path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    engine
        .ctx
        .register_parquet(
            "candles",
            parquet_path.to_str().unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
    let spec = format!("[objects.Asset]\ntable='postgres.public.{table}'\nprimary_key='symbol'\n[objects.Asset.properties.symbol]\ncolumn='symbol'\n[objects.Candle]\ntable='datafusion.public.candles'\nprimary_key='symbol'\n[objects.Candle.properties.symbol]\ncolumn='symbol'\n[links.candles]\nfrom='Asset'\nto='Candle'\njoin_keys=[{{from='symbol',to='symbol'}}]\ncardinality='one_to_many'\n[taxonomies.crypto.nodes.SmartContractPlatform]\nmembers=['ETH','SOL']\n");
    engine.install_ontology(&spec).await.unwrap();
    let sql = "SELECT symbol FROM ontology.asset WHERE is_a(symbol, 'SmartContractPlatform')";
    let plan = engine
        .ctx
        .sql(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let plan = format!("{plan:?}");
    assert!(plan.contains("ETH") && plan.contains("SOL"), "{plan}");
    let provider = engine.ctx.table_provider(&table).await.unwrap();
    let before = provider
        .downcast_ref::<PostgresTable>()
        .unwrap()
        .rows_fetched();
    let rows = engine.query(sql).await.unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    let provider = engine.ctx.table_provider(&table).await.unwrap();
    let fetched = provider
        .downcast_ref::<PostgresTable>()
        .unwrap()
        .rows_fetched();
    assert_eq!(
        fetched - before,
        2,
        "predicate should reduce rows fetched upstream"
    );
    let session = AgentSession::new(engine, false);
    let request =
        serde_json::from_value(json!({"start_object":"Asset","hops":["candles"]})).unwrap();
    let traversal = session.traverse(request).await.unwrap();
    assert_eq!(traversal["row_count"], 2);
    client
        .batch_execute(&format!("DROP TABLE {table}"))
        .await
        .unwrap();
}
