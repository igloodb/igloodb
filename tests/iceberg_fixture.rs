//! Local Iceberg v2 fixture: actual Parquet data and Avro manifest files.
use std::{collections::HashMap, fs::File, sync::Arc};

use arrow::{
    array::{Int64Array, StringArray},
    datatypes::{DataType, Field, Schema as ArrowSchema},
    record_batch::RecordBatch,
};
use iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, FormatVersion, ManifestList,
        ManifestListWriter, ManifestWriterBuilder, NestedField, PartitionSpec, PrimitiveType,
        Schema, Struct, Type,
    },
};
use parquet::arrow::ArrowWriter;

#[tokio::test]
async fn local_iceberg_manifest_contains_real_parquet() {
    let dir = tempfile::tempdir().unwrap();
    let data_path = dir.path().join("data.parquet");
    let manifest_path = dir.path().join("manifest.avro");
    let list_path = dir.path().join("manifest-list.avro");
    let field = Field::new("id", DataType::Int64, true).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_string(),
        "1".to_string(),
    )]));
    let arrow_schema = Arc::new(ArrowSchema::new(vec![field]));
    let batch = RecordBatch::try_new(
        arrow_schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2]))],
    )
    .unwrap();
    let mut parquet =
        ArrowWriter::try_new(File::create(&data_path).unwrap(), arrow_schema, None).unwrap();
    parquet.write(&batch).unwrap();
    parquet.close().unwrap();
    let schema = Arc::new(
        Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(
                1,
                "id",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()
            .unwrap(),
    );
    let partition = PartitionSpec::builder(schema.clone())
        .with_spec_id(0)
        .build()
        .unwrap();
    let io = FileIO::new_with_fs();
    let mut writer = ManifestWriterBuilder::new(
        io.new_output(manifest_path.to_str().unwrap()).unwrap(),
        Some(1),
        schema.clone(),
        partition.clone(),
    )
    .build_v2_data();
    writer
        .add_file(
            DataFileBuilder::default()
                .partition_spec_id(0)
                .content(DataContentType::Data)
                .file_path(data_path.to_str().unwrap().to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(std::fs::metadata(&data_path).unwrap().len())
                .record_count(2)
                .partition(Struct::from_iter([]))
                .build()
                .unwrap(),
            -1,
        )
        .unwrap();
    let manifest = writer.write_manifest_file().await.unwrap();
    let mut list = ManifestListWriter::v2(
        io.new_output(list_path.to_str().unwrap())
            .unwrap()
            .writer()
            .await
            .unwrap(),
        1,
        None,
        1,
    );
    list.add_manifests(std::iter::once(manifest)).unwrap();
    list.close().await.unwrap();
    let bytes = std::fs::read(&list_path).unwrap();
    let parsed = ManifestList::parse_with_version(&bytes, FormatVersion::V2).unwrap();
    assert_eq!(parsed.entries().len(), 1);
    assert_eq!(parsed.entries()[0].added_rows_count, Some(2));

    // Snapshot 2 deletes the first row and adds a nullable column to the schema.
    let delete_path = dir.path().join("delete.parquet");
    let delete_schema = Arc::new(ArrowSchema::new(vec![
        Field::new("file_path", DataType::Utf8, false).with_metadata(HashMap::from([(
            "PARQUET:field_id".into(),
            "2147483546".into(),
        )])),
        Field::new("pos", DataType::Int64, false).with_metadata(HashMap::from([(
            "PARQUET:field_id".into(),
            "2147483545".into(),
        )])),
    ]));
    let delete_batch = RecordBatch::try_new(
        delete_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![data_path.to_str().unwrap()])),
            Arc::new(Int64Array::from(vec![0])),
        ],
    )
    .unwrap();
    let mut delete_parquet =
        ArrowWriter::try_new(File::create(&delete_path).unwrap(), delete_schema, None).unwrap();
    delete_parquet.write(&delete_batch).unwrap();
    delete_parquet.close().unwrap();
    let mut deletes = ManifestWriterBuilder::new(
        io.new_output(dir.path().join("deletes.avro").to_str().unwrap())
            .unwrap(),
        Some(2),
        schema,
        partition,
    )
    .build_v2_deletes();
    deletes
        .add_file(
            DataFileBuilder::default()
                .partition_spec_id(0)
                .content(DataContentType::PositionDeletes)
                .file_path(delete_path.to_str().unwrap().to_string())
                .file_format(DataFileFormat::Parquet)
                .file_size_in_bytes(std::fs::metadata(&delete_path).unwrap().len())
                .record_count(1)
                .partition(Struct::from_iter([]))
                .build()
                .unwrap(),
            -1,
        )
        .unwrap();
    let delete_manifest = deletes.write_manifest_file().await.unwrap();
    let current_list_path = dir.path().join("current-list.avro");
    let mut current_list = ManifestListWriter::v2(
        io.new_output(current_list_path.to_str().unwrap())
            .unwrap()
            .writer()
            .await
            .unwrap(),
        2,
        Some(1),
        2,
    );
    current_list
        .add_manifests([parsed.entries()[0].clone(), delete_manifest].into_iter())
        .unwrap();
    current_list.close().await.unwrap();

    let metadata = serde_json::json!({
        "format-version": 2, "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": dir.path().to_str().unwrap(), "last-sequence-number": 2,
        "last-updated-ms": 1602638573591_i64, "last-column-id": 2,
        "current-schema-id": 1, "schemas": [{"type":"struct", "schema-id":0,
            "fields":[{"id":1,"name":"id","required":false,"type":"long"}]},
            {"type":"struct", "schema-id":1,"fields":[{"id":1,"name":"id","required":false,"type":"long"},{"id":2,"name":"label","required":false,"type":"string"}]}],
        "default-spec-id":0, "partition-specs":[{"spec-id":0,"fields":[]}],
        "last-partition-id":999, "default-sort-order-id":0,
        "sort-orders":[{"order-id":0,"fields":[]}], "properties":{},
        "current-snapshot-id":2, "snapshots":[{"snapshot-id":1,"timestamp-ms":1602638573590_i64,
            "sequence-number":1,"summary":{"operation":"append"},
            "manifest-list":list_path.to_str().unwrap(),"schema-id":0},
            {"snapshot-id":2,"parent-snapshot-id":1,"timestamp-ms":1602638573591_i64,
             "sequence-number":2,"summary":{"operation":"delete"},"manifest-list":current_list_path.to_str().unwrap(),"schema-id":1}],
        "snapshot-log":[{"snapshot-id":1,"timestamp-ms":1602638573590_i64},{"snapshot-id":2,"timestamp-ms":1602638573591_i64}], "metadata-log":[]
    });
    let metadata_location = dir
        .path()
        .join("metadata.json")
        .to_str()
        .unwrap()
        .to_string();
    let app = axum::Router::new()
        .route(
            "/v1/config",
            axum::routing::get(|| async {
                axum::Json(serde_json::json!({"defaults":{},"overrides":{}}))
            }),
        )
        .route(
            "/v1/namespaces/demo/tables/items",
            axum::routing::get(move || {
                let metadata = metadata.clone();
                let metadata_location = metadata_location.clone();
                async move { axum::Json(serde_json::json!({"metadata-location":metadata_location,"metadata":metadata})) }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let ctx = datafusion::prelude::SessionContext::new();
    let source = igloo::config::IcebergSource {
        name: "lake".into(),
        uri,
        warehouse: None,
        allow_local_storage: true,
        token: None,
        tables: vec![igloo::config::IcebergTable {
            namespace: "demo".into(),
            name: "items".into(),
            snapshot_id: None,
        }],
    };
    igloo_query::iceberg_source::register(&ctx, std::slice::from_ref(&source))
        .await
        .unwrap();
    let batches = ctx
        .sql("SELECT id, label FROM lake.demo.items ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, vec![2]);
    assert!(batches
        .iter()
        .all(|batch| batch.column(1).null_count() == batch.num_rows()));
    let mut historical = source.clone();
    historical.name = "historical".into();
    historical.tables[0].snapshot_id = Some(1);
    igloo_query::iceberg_source::register(&ctx, &[historical])
        .await
        .unwrap();
    let old = ctx
        .sql("SELECT id FROM historical.demo.items ORDER BY id")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let old_ids = old
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect::<Vec<_>>();
    assert_eq!(old_ids, vec![1, 2]);
    assert!(ctx
        .sql("SELECT label FROM historical.demo.items")
        .await
        .is_err());
    let mut invalid = source.clone();
    invalid.name = "invalid".into();
    invalid.tables[0].snapshot_id = Some(999);
    assert!(igloo_query::iceberg_source::register(&ctx, &[invalid])
        .await
        .is_err());
    let mut missing = source.clone();
    missing.name = "missing".into();
    missing.tables[0].name = "absent".into();
    assert!(igloo_query::iceberg_source::register(&ctx, &[missing])
        .await
        .is_err());
    let engine = igloo::datafusion_engine::DataFusionEngine { ctx };
    let current = engine
        .plan_read_query("SELECT * FROM lake.demo.items")
        .await
        .unwrap();
    let history = engine
        .plan_read_query("SELECT * FROM historical.demo.items")
        .await
        .unwrap();
    assert!(current.cache_dependencies.unwrap().contains(
        &igloo_query::cache_layer::TableDependency {
            table: "lake.demo.items".into(),
            snapshot_id: Some(2)
        }
    ));
    assert!(history.cache_dependencies.unwrap().contains(
        &igloo_query::cache_layer::TableDependency {
            table: "historical.demo.items".into(),
            snapshot_id: Some(1)
        }
    ));
    let config = igloo::config::Config::from_toml(
        &format!(
            r#"
        [[iceberg_sources]]
        name = "configured"
        uri = "{}"
        allow_local_storage = true
        [[iceberg_sources.tables]]
        namespace = "demo"
        name = "items"
    "#,
            source.uri
        ),
        |_| None,
    )
    .unwrap();
    let configured = igloo::datafusion_engine::DataFusionEngine::from_config(&config)
        .await
        .unwrap();
    let plan = configured
        .plan_read_query("SELECT * FROM configured.demo.items")
        .await
        .unwrap();
    assert!(plan.cache_dependencies.unwrap().contains(
        &igloo_query::cache_layer::TableDependency {
            table: "configured.demo.items".into(),
            snapshot_id: Some(2)
        }
    ));
    server.abort();
}
