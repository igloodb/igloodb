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
}
fn authenticate<T>(request: &Request<T>) -> Result<(), Status> {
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
        Field::new("n", DataType::Int64, false),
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
        authenticate(&request)?;
        let ticket = Ticket::new(query.as_any().encode_to_vec());
        Ok(Response::new(info(ticket, 1)))
    }
    async fn do_get_tables(
        &self,
        query: CommandGetTables,
        request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        authenticate(&request)?;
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
        authenticate(&request)?;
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
        authenticate(&request)?;
        let full = self
            .queries
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .contains("SELECT *");
        let projected = if full {
            schema()
        } else {
            Schema::new(vec![Field::new("n", DataType::Int64, false)])
        };
        let mut arrays = vec![Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef];
        if full {
            arrays.push(Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef);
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
        datafusion::scalar::ScalarValue::Int64(Some(4))
    );
    assert_eq!(
        mock.queries.lock().unwrap().last().unwrap(),
        "SELECT * FROM \"public\".\"numbers\""
    );
    server.abort();
}
