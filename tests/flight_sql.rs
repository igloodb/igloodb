use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{ProstMessageExt, TicketStatementQuery};
use arrow_flight::Ticket;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use igloo::flight_sql::IglooFlightServer;
use prost::Message;
use std::sync::Arc;
use tokio::net::TcpListener;
use tonic::transport::Channel;

async fn client() -> (FlightSqlServiceClient<Channel>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let ctx = SessionContext::new();
    let batch =
        RecordBatch::try_from_iter(vec![("x", Arc::new(Int64Array::from(vec![0])) as ArrayRef)])
            .unwrap();
    ctx.register_batch("numbers", batch).unwrap();
    let task = tokio::spawn(async move {
        IglooFlightServer::new(ctx)
            .serve_with_listener(listener)
            .await
            .unwrap();
    });
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (FlightSqlServiceClient::new(channel), task)
}

#[tokio::test]
async fn statement_schema_stream_and_tickets() {
    let (mut client, task) = client().await;
    let info = client
        .execute("SELECT CAST(42 AS BIGINT) AS answer".into(), None)
        .await
        .unwrap();
    let schema = info.clone().try_decode_schema().unwrap();
    assert_eq!(schema.field(0).name(), "answer");
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<_> = client
        .do_get(ticket.clone())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let values = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.value(0), 42);
    assert!(client.do_get(ticket).await.is_err());
    let unknown = TicketStatementQuery {
        statement_handle: b"unknown".as_slice().into(),
    };
    assert!(client
        .do_get(Ticket::new(unknown.as_any().encode_to_vec()))
        .await
        .is_err());

    let info = client
        .execute("SELECT 1 AS n WHERE false".into(), None)
        .await
        .unwrap();
    let stream = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    assert!(client
        .execute("CREATE TABLE t (x INT)".into(), None)
        .await
        .is_err());
    let info = client
        .execute("SELECT 10 / x FROM numbers".into(), None)
        .await
        .unwrap();
    let stream = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap();
    assert!(stream.try_collect::<Vec<_>>().await.is_err());
    let info = client.execute("SELECT 2".into(), None).await.unwrap();
    let stream = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap();
    assert!(stream.try_collect::<Vec<_>>().await.is_ok());
    task.abort();
}
