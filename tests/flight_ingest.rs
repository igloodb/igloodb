use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::sql::{
    CommandStatementIngest, TableDefinitionOptions, TableExistsOption, TableNotExistOption,
};
use datafusion::prelude::SessionContext;
use futures::{stream, TryStreamExt};
use igloo::flight_sql::IglooFlightServer;
use tokio::net::TcpListener;
use tonic::transport::Channel;

fn command(
    name: &str,
    create: TableNotExistOption,
    exists: TableExistsOption,
) -> CommandStatementIngest {
    CommandStatementIngest {
        table: name.into(),
        table_definition_options: Some(TableDefinitionOptions {
            if_not_exist: create.into(),
            if_exists: exists.into(),
        }),
        ..Default::default()
    }
}

fn batch(values: Vec<i64>) -> RecordBatch {
    RecordBatch::try_from_iter(vec![(
        "value",
        Arc::new(Int64Array::from(values)) as ArrayRef,
    )])
    .unwrap()
}

async fn setup() -> (
    FlightSqlServiceClient<Channel>,
    SessionContext,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let ctx = SessionContext::new();
    ctx.register_batch("external", batch(vec![99])).unwrap();
    let server = IglooFlightServer::new(ctx.clone());
    let task = tokio::spawn(async move { server.serve_with_listener(listener).await.unwrap() });
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (FlightSqlServiceClient::new(channel), ctx, task)
}

async fn ingest(
    client: &mut FlightSqlServiceClient<Channel>,
    command: CommandStatementIngest,
    batch: RecordBatch,
) -> arrow_flight::error::Result<i64> {
    client
        .execute_ingest(command, stream::iter(vec![Ok(batch)]))
        .await
}

#[tokio::test]
async fn create_append_query_and_reject_invalid_changes() {
    let (mut client, ctx, task) = setup().await;
    assert_eq!(
        ingest(
            &mut client,
            command(
                "empty",
                TableNotExistOption::Create,
                TableExistsOption::Fail
            ),
            batch(vec![])
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        ingest(
            &mut client,
            command(
                "empty",
                TableNotExistOption::Fail,
                TableExistsOption::Append
            ),
            batch(vec![7])
        )
        .await
        .unwrap(),
        1
    );
    let create = command("hot", TableNotExistOption::Create, TableExistsOption::Fail);
    let append = command("hot", TableNotExistOption::Fail, TableExistsOption::Append);
    assert_eq!(
        ingest(&mut client, create.clone(), batch(vec![1, 2]))
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        ingest(&mut client, append.clone(), batch(vec![3]))
            .await
            .unwrap(),
        1
    );
    assert!(ingest(&mut client, create, batch(vec![4])).await.is_err());
    let wrong = RecordBatch::try_from_iter(vec![(
        "value",
        Arc::new(StringArray::from(vec!["bad"])) as ArrayRef,
    )])
    .unwrap();
    assert!(ingest(&mut client, append, wrong).await.is_err());
    assert!(ingest(
        &mut client,
        command(
            "external",
            TableNotExistOption::Fail,
            TableExistsOption::Append
        ),
        batch(vec![4])
    )
    .await
    .is_err());
    assert!(ingest(
        &mut client,
        command(
            "missing",
            TableNotExistOption::Fail,
            TableExistsOption::Append
        ),
        batch(vec![4])
    )
    .await
    .is_err());
    assert!(ingest(
        &mut client,
        command(
            "hot",
            TableNotExistOption::Create,
            TableExistsOption::Replace
        ),
        batch(vec![4])
    )
    .await
    .is_err());
    let info = client
        .execute("SELECT value FROM hot ORDER BY value".into(), None)
        .await
        .unwrap();
    let result: Vec<_> = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let values: Vec<_> = result
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(values, vec![1, 2, 3]);
    let external = ctx
        .sql("SELECT value FROM external")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        external[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        99
    );
    task.abort();
}

#[tokio::test]
async fn concurrent_appends_are_preserved() {
    let (mut client, _, task) = setup().await;
    ingest(
        &mut client,
        command("hot", TableNotExistOption::Create, TableExistsOption::Fail),
        batch(vec![0]),
    )
    .await
    .unwrap();
    let mut calls = Vec::new();
    for i in 1..=4 {
        let mut client = client.clone();
        calls.push(tokio::spawn(async move {
            ingest(
                &mut client,
                command("hot", TableNotExistOption::Fail, TableExistsOption::Append),
                batch(vec![i]),
            )
            .await
            .unwrap()
        }));
    }
    for call in calls {
        assert_eq!(call.await.unwrap(), 1);
    }
    let info = client
        .execute("SELECT count(*) AS n FROM hot".into(), None)
        .await
        .unwrap();
    let result: Vec<_> = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        result[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        5
    );
    task.abort();
}
