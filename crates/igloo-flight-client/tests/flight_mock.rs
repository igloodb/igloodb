use arrow::array::{ArrayRef, Int64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    CommandGetTables, CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery,
};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use futures::stream;
use igloo_adbc::pushdown::SqlDialect;
use igloo_flight_client::{register_source, FlightSqlSourceSettings};
use prost::Message;
use std::sync::{Arc, Mutex};
use tonic::{Request, Response, Status};

#[derive(Clone, Default)]
struct Mock {
    queries: Arc<Mutex<Vec<String>>>,
    auth_disabled: bool,
}
fn authenticate<T>(disabled: bool, request: &Request<T>) -> Result<(), Status> {
    if disabled {
        return Ok(());
    }
    if request
        .metadata()
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        == Some("Bearer test-secret")
    {
        Ok(())
    } else {
        Err(Status::unauthenticated("test-secret rejected"))
    }
}
fn schema() -> Schema {
    Schema::new(vec![
        Field::new("n", DataType::Int64, true),
        Field::new("unused", DataType::Int64, false),
    ])
}
fn info(ticket: Ticket, count: usize) -> FlightInfo {
    FlightInfo {
        endpoint: (0..count)
            .map(|_| FlightEndpoint {
                ticket: Some(ticket.clone()),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}
fn stream_batch(
    batch: RecordBatch,
) -> Result<Response<<Mock as FlightService>::DoGetStream>, Status> {
    let schema = batch.schema();
    let data = arrow_flight::utils::batches_to_flight_data(&schema, vec![batch])
        .map_err(|_| Status::internal("encode failed"))?;
    Ok(Response::new(Box::pin(stream::iter(
        data.into_iter().map(Ok),
    ))))
}
#[tonic::async_trait]
impl FlightSqlService for Mock {
    type FlightService = Self;
    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
    async fn get_flight_info_tables(
        &self,
        query: CommandGetTables,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        authenticate(self.auth_disabled, &request)?;
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        Ok(Response::new(info(ticket, 1)))
    }
    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        authenticate(self.auth_disabled, &request)?;
        let mut builder: arrow_flight::sql::metadata::GetTablesBuilder = query.into();
        builder
            .append("", "public", "numbers", "TABLE", &schema())
            .map_err(|_| Status::internal("metadata"))?;
        stream_batch(builder.build().map_err(|_| Status::internal("metadata"))?)
    }
    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        authenticate(self.auth_disabled, &request)?;
        self.queries.lock().unwrap().push(query.query);
        let ticket = Ticket::new(
            TicketStatementQuery {
                statement_handle: b"query".as_slice().into(),
            }
            .as_any()
            .encode_to_vec(),
        );
        Ok(Response::new(info(ticket, 2)))
    }
    async fn do_get_statement(
        &self,
        _query: TicketStatementQuery,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        authenticate(self.auth_disabled, &request)?;
        let query = self.queries.lock().unwrap().last().unwrap().clone();
        let full = query.contains("SELECT *");
        let projected = if full {
            schema()
        } else {
            Schema::new(vec![Field::new("n", DataType::Int64, true)])
        };
        let values = if query.contains("IS NOT NULL") {
            vec![Some(1), Some(2)]
        } else if query.contains("IS NULL") {
            vec![None]
        } else {
            vec![Some(1), None, Some(2)]
        };
        let len = values.len();
        let mut arrays = vec![Arc::new(Int64Array::from(values)) as ArrayRef];
        if full {
            arrays.push(Arc::new(Int64Array::from(vec![10_i64; len])) as ArrayRef);
        }
        let batch = RecordBatch::try_new(Arc::new(projected), arrays).unwrap();
        stream_batch(batch)
    }
}

#[tokio::test]
async fn discovers_tables_and_streams_partitions_with_local_filter() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mock = Mock::default();
    let service = mock.clone();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let ctx = datafusion::prelude::SessionContext::new();
    let rejected = register_source(
        &ctx,
        FlightSqlSourceSettings {
            name: "remote".into(),
            endpoint: format!("http://{address}"),
            bearer_token: Some("wrong-token".into()),
            tls: None,
            dialect: SqlDialect::Ansi,
        },
    )
    .await
    .unwrap_err();
    assert!(!rejected.to_string().contains("test-secret"));
    register_source(
        &ctx,
        FlightSqlSourceSettings {
            name: "remote".into(),
            endpoint: format!("http://{address}"),
            bearer_token: Some("test-secret".into()),
            tls: None,
            dialect: SqlDialect::Ansi,
        },
    )
    .await
    .unwrap();
    let results = ctx
        .sql("SELECT n FROM remote.public.numbers WHERE n = 2")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(results.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    assert_eq!(
        mock.queries.lock().unwrap().as_slice(),
        &["SELECT \"n\" FROM \"public\".\"numbers\""]
    );
    let count = ctx
        .sql("SELECT COUNT(*) AS total FROM remote.public.numbers")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        datafusion::scalar::ScalarValue::try_from_array(count[0].column(0), 0).unwrap(),
        datafusion::scalar::ScalarValue::Int64(Some(6))
    );
    assert_eq!(
        mock.queries.lock().unwrap().last().unwrap(),
        "SELECT * FROM \"public\".\"numbers\""
    );
    let nulls = ctx
        .sql("SELECT n FROM remote.public.numbers WHERE n IS NULL")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(nulls.iter().map(|batch| batch.num_rows()).sum::<usize>(), 2);
    assert!(mock
        .queries
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .contains("IS NULL"));
    let not_nulls = ctx
        .sql("SELECT n FROM remote.public.numbers WHERE n IS NOT NULL")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        not_nulls
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        4
    );
    assert!(mock
        .queries
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .contains("IS NOT NULL"));
    server.abort();
}

#[tokio::test]
async fn mutual_tls_requires_valid_client_identity() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        KeyUsagePurpose,
    };
    use tonic::transport::{Certificate, Identity, ServerTlsConfig};
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let mut server_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_cert = server_params.signed_by(&server_key, &issuer).unwrap();
    let client_key = KeyPair::generate().unwrap();
    let mut client_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let client_cert = client_params.signed_by(&client_key, &issuer).unwrap();
    let ca_pem = ca.pem();
    let server_ca_pem = ca_pem.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let tls = ServerTlsConfig::new()
            .identity(Identity::from_pem(
                server_cert.pem(),
                server_key.serialize_pem(),
            ))
            .client_ca_root(Certificate::from_pem(server_ca_pem));
        tonic::transport::Server::builder()
            .tls_config(tls)
            .unwrap()
            .add_service(FlightServiceServer::new(Mock::default()))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let settings = FlightSqlSourceSettings {
        name: "secure".into(),
        endpoint: format!("https://{address}"),
        bearer_token: Some("test-secret".into()),
        tls: Some(igloo_flight_client::FlightSqlTlsSettings {
            ca_pem: Some(ca_pem.into_bytes()),
            client_cert_pem: Some(client_cert.pem().into_bytes()),
            client_key_pem: Some(client_key.serialize_pem().into_bytes()),
            domain_name: Some("localhost".into()),
        }),
        dialect: SqlDialect::Ansi,
    };
    let ctx = datafusion::prelude::SessionContext::new();
    register_source(&ctx, settings.clone()).await.unwrap();
    let mut missing_identity = settings;
    let tls = missing_identity.tls.as_mut().unwrap();
    tls.client_cert_pem = None;
    tls.client_key_pem = None;
    assert!(register_source(
        &datafusion::prelude::SessionContext::new(),
        missing_identity
    )
    .await
    .is_err());
    server.abort();
}

#[tokio::test]
async fn retries_safe_endpoint_locations_before_streaming() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(Mock {
                auth_disabled: true,
                ..Default::default()
            }))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let settings = FlightSqlSourceSettings {
        name: "source".into(),
        endpoint: format!("http://{address}"),
        bearer_token: None,
        tls: None,
        dialect: SqlDialect::Ansi,
    };
    let query = CommandGetTables {
        include_schema: true,
        ..Default::default()
    };
    let info = FlightInfo {
        endpoint: vec![FlightEndpoint {
            ticket: Some(Ticket::new(query.as_any().encode_to_vec())),
            location: vec![
                arrow_flight::Location {
                    uri: "grpc+tcp://127.0.0.1:1".into(),
                },
                arrow_flight::Location {
                    uri: format!("grpc+tcp://{address}"),
                },
            ],
            ..Default::default()
        }],
        ..Default::default()
    };
    let batches = igloo_flight_client::collect_local_endpoints(&settings, info)
        .await
        .unwrap();
    assert_eq!(batches[0][0].num_rows(), 1);
    server.abort();
}
