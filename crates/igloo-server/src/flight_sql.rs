use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[path = "hot_tables.rs"]
mod hot_tables;

use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::{FlightSqlService, PeekableFlightDataStream};
use arrow_flight::sql::{
    CommandStatementIngest, CommandStatementQuery, ProstMessageExt, TicketStatementQuery,
};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use datafusion::execution::context::{SQLOptions, SessionContext};
use datafusion::physical_plan::{execute_stream, ExecutionPlan};
use futures::TryStreamExt;
use prost::Message;
use tonic::{Request, Response, Status};
use uuid::Uuid;

const TICKET_TTL: Duration = Duration::from_secs(300);
const MAX_TICKETS: usize = 1024;

type QueryRegistry = HashMap<Vec<u8>, (Instant, Arc<dyn ExecutionPlan>)>;

#[derive(Clone)]
pub struct IglooFlightServer {
    ctx: SessionContext,
    registry: Arc<Mutex<QueryRegistry>>,
    hot_tables: Arc<tokio::sync::Mutex<hot_tables::HotTables>>,
    ingest_slots: Arc<tokio::sync::Semaphore>,
}

impl IglooFlightServer {
    pub fn new(ctx: SessionContext) -> Self {
        igloo_query::time_series::register(&ctx);
        Self {
            ctx,
            hot_tables: Arc::default(),
            ingest_slots: Arc::new(tokio::sync::Semaphore::new(4)),
            registry: Arc::default(),
        }
    }

    pub async fn serve_with_listener(
        self,
        listener: tokio::net::TcpListener,
    ) -> Result<(), tonic::transport::Error> {
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(self))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
    }
}

#[tonic::async_trait]
impl FlightSqlService for IglooFlightServer {
    type FlightService = Self;

    async fn register_sql_info(&self, _id: i32, _result: &arrow_flight::sql::SqlInfo) {}

    async fn do_put_statement_ingest(
        &self,
        command: CommandStatementIngest,
        request: Request<PeekableFlightDataStream>,
    ) -> Result<i64, Status> {
        hot_tables::validate(&command)?;
        let _permit = self
            .ingest_slots
            .try_acquire()
            .map_err(|_| Status::resource_exhausted("Too many concurrent ingest requests"))?;
        let mut wire_bytes = 0usize;
        let stream = request
            .into_inner()
            .map_err(arrow_flight::error::FlightError::from)
            .and_then(move |data| {
                wire_bytes = wire_bytes.saturating_add(data.encoded_len());
                let result = if wire_bytes > hot_tables::MAX_REQUEST_BYTES {
                    Err(arrow_flight::error::FlightError::Tonic(Box::new(
                        Status::resource_exhausted("Ingest request exceeds 64 MiB"),
                    )))
                } else {
                    Ok(data)
                };
                async move { result }
            });
        let mut stream = FlightRecordBatchStream::new_from_flight_data(stream);
        let mut batches = Vec::new();
        let mut bytes = 0usize;
        let mut rows = 0i64;
        let mut declared_schema = None;
        while let Some(batch) = stream.try_next().await.map_err(Status::from)? {
            let schema = batch.schema();
            if declared_schema
                .as_ref()
                .is_some_and(|declared| declared != &schema)
            {
                return Err(Status::invalid_argument(
                    "Arrow schema changed during ingestion",
                ));
            }
            declared_schema.get_or_insert(schema);
            if batch.num_rows() == 0 {
                continue;
            }
            if batches.len() >= hot_tables::MAX_BATCHES {
                return Err(Status::resource_exhausted("Ingest batch limit exceeded"));
            }
            bytes = bytes.saturating_add(batch.get_array_memory_size());
            if bytes > hot_tables::MAX_REQUEST_BYTES {
                return Err(Status::resource_exhausted(
                    "Decoded ingest request exceeds 64 MiB",
                ));
            }
            rows = rows
                .checked_add(
                    i64::try_from(batch.num_rows())
                        .map_err(|_| Status::resource_exhausted("Row count overflow"))?,
                )
                .ok_or_else(|| Status::resource_exhausted("Row count overflow"))?;
            batches.push(batch);
        }
        let schema = stream
            .schema()
            .cloned()
            .ok_or_else(|| Status::invalid_argument("Arrow schema is required"))?;
        if declared_schema
            .as_ref()
            .is_some_and(|declared| declared != &schema)
        {
            return Err(Status::invalid_argument(
                "Arrow schema changed during ingestion",
            ));
        }
        self.hot_tables
            .lock()
            .await
            .commit(&self.ctx, &command, schema, batches, bytes)
            .await?;
        Ok(rows)
    }

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("Transactions are not supported"));
        }
        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false);
        let df = self
            .ctx
            .sql_with_options(&query.query, options)
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let physical = df
            .create_physical_plan()
            .await
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        if physical.properties().boundedness.is_unbounded() {
            return Err(Status::invalid_argument(
                "Unbounded queries are not supported",
            ));
        }
        let schema = physical.schema();
        let handle = Uuid::new_v4().as_bytes().to_vec();
        let ticket = TicketStatementQuery {
            statement_handle: handle.clone().into(),
        };
        let info = FlightInfo::new()
            .try_with_schema(schema.as_ref())
            .map_err(|e| Status::internal(e.to_string()))?
            .with_descriptor(request.into_inner())
            .with_endpoint(
                FlightEndpoint::new().with_ticket(Ticket::new(ticket.as_any().encode_to_vec())),
            );
        let mut registry = self
            .registry
            .lock()
            .map_err(|_| Status::internal("Ticket registry unavailable"))?;
        registry.retain(|_, (created, _)| created.elapsed() < TICKET_TTL);
        if registry.len() >= MAX_TICKETS {
            return Err(Status::resource_exhausted("Too many outstanding queries"));
        }
        registry.insert(handle, (Instant::now(), physical));
        Ok(Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let plan = {
            let mut registry = self
                .registry
                .lock()
                .map_err(|_| Status::internal("Ticket registry unavailable"))?;
            match registry.remove(ticket.statement_handle.as_ref()) {
                Some((created, plan)) if created.elapsed() < TICKET_TTL => plan,
                _ => return Err(Status::not_found("Unknown or expired query ticket")),
            }
        };
        let schema = plan.schema();
        let batches = execute_stream(plan, self.ctx.task_ctx())
            .map_err(|e| Status::internal(e.to_string()))?
            .map_err(|e| arrow_flight::error::FlightError::ExternalError(Box::new(e)));
        let encoded = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .with_dictionary_handling(DictionaryHandling::Resend)
            .build(batches)
            .map_err(Status::from);
        Ok(Response::new(Box::pin(encoded)))
    }
}
