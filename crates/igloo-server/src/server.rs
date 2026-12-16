// src/server.rs
//! `igloo serve`: a long-running server speaking the PostgreSQL wire
//! protocol, so any Postgres client (`psql`, BI tools, drivers) can send
//! SQL to Igloo's DataFusion engine.
//!
//! Roadmap F1.1: both the simple query protocol and the **extended query
//! protocol** are served — clients may parse/bind/execute prepared
//! statements with parameters (`$1, $2, ...`). Parameter types the client
//! leaves unspecified (oid 0) are inferred by DataFusion from the query
//! context during planning; values arrive in either text or binary format.
//! Still open for F1.1: authentication (F4.2 adds SCRAM/TLS), portal-based
//! partial fetch (`Execute`'s max_rows is accepted but ignored — full
//! result sets are always returned), and transaction statements. Do not
//! expose beyond localhost or a trusted network.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray, TimestampNanosecondArray,
};
use datafusion::arrow::datatypes::{DataType, Date32Type, Schema, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::scalar::ScalarValue;
use futures::{stream, Sink, SinkExt};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{
    DataRowEncoder, DescribePortalResponse, DescribeStatementResponse, FieldInfo, QueryResponse,
    Response, Tag,
};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, PgWireServerHandlers, Type, DEFAULT_NAME};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::data::{DataRow, FORMAT_CODE_BINARY, FORMAT_CODE_TEXT};
use pgwire::messages::extendedquery::{Bind, BindComplete};
use pgwire::messages::PgWireBackendMessage;
use pgwire::tokio::process_socket;
use postgres_types::{FromSql, FromSqlOwned};
use tokio::net::TcpListener;

use igloo_query::cache_layer::{Cache, CacheLookup};
use igloo_query::datafusion_engine::{DataFusionEngine, QueryDescription, ReadQuery};
use igloo_query::errors::Result;

use crate::security::SecureStartup;
pub use crate::security::{PgWireSecurity, TlsIdentity};

/// Binds `listen_addr` and serves connections until the task is aborted.
pub async fn serve(
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    listen_addr: &str,
) -> Result<()> {
    let security = PgWireSecurity::from_environment()?;
    let listener = TcpListener::bind(listen_addr).await?;
    serve_with_security(engine, cache, listener, security).await
}

/// Serves an already-bound listener using the configured administrator and TLS identity.
pub async fn serve_with_listener(
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    listener: TcpListener,
) -> Result<()> {
    let security = PgWireSecurity::from_environment()?;
    serve_with_security(engine, cache, listener, security).await
}

/// Serves an already-bound listener with explicit SCRAM and transport settings.
pub async fn serve_with_security(
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    listener: TcpListener,
    security: PgWireSecurity,
) -> Result<()> {
    serve_bound(engine, cache, listener, security, true).await
}

/// Serve authenticated pgwire with fresh reads while Flight uploads change the catalog.
pub async fn serve_live_catalog(
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    listener: TcpListener,
    security: PgWireSecurity,
) -> Result<()> {
    serve_bound(engine, cache, listener, security, false).await
}

async fn serve_bound(
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    listener: TcpListener,
    security: PgWireSecurity,
    cache_queries: bool,
) -> Result<()> {
    let address = listener.local_addr()?;
    security.validate_listener(address)?;
    let tls = security.tls_acceptor();
    log::info!(
        "Igloo pgwire server listening on {address} (TLS: {})",
        tls.is_some()
    );
    loop {
        let (socket, peer) = listener.accept().await?;
        let Ok(startup) = security.startup() else {
            log::error!("Could not initialize pgwire authentication");
            continue;
        };
        let handlers = IglooHandlerFactory {
            handler: Arc::new(IglooQueryHandler {
                engine: engine.clone(),
                cache: cache.clone(),
                cache_queries,
                startup: Arc::new(startup),
            }),
        };
        let tls = tls.clone();
        tokio::spawn(async move {
            if process_socket(socket, tls, handlers).await.is_err() {
                log::debug!("pgwire connection from {peer} ended with an error");
            }
        });
    }
}

struct IglooQueryHandler {
    engine: Arc<DataFusionEngine>,
    cache: Arc<Cache>,
    cache_queries: bool,
    startup: Arc<SecureStartup>,
}

impl IglooQueryHandler {
    async fn describe(&self, sql: &str) -> PgWireResult<QueryDescription> {
        self.startup.require_authenticated()?;
        let query = self
            .engine
            .plan_read_query(sql)
            .await
            .map_err(|e| user_error(e.to_string()))?;
        DataFusionEngine::describe_plan(&query.plan).map_err(|e| user_error(e.to_string()))
    }

    async fn execute(
        &self,
        query: ReadQuery,
        params: Vec<ScalarValue>,
        format: &Format,
    ) -> PgWireResult<Response> {
        let miss = match query
            .cache_key
            .filter(|_| self.cache_queries && params.is_empty())
        {
            Some(key) => match self
                .cache
                .lookup_with_dependencies(key, query.cache_dependencies)
            {
                CacheLookup::Hit(batches) => {
                    log::debug!("pgwire cache hit");
                    return batches_to_response_in_format(batches, format);
                }
                CacheLookup::Miss(miss) => Some(miss),
            },
            None => None,
        };
        let batches = self
            .engine
            .execute_read_query(query.plan, params)
            .await
            .map(Arc::new)
            .map_err(|e| user_error(e.to_string()))?;
        let response = batches_to_response_in_format(batches.clone(), format)?;
        if let Some(miss) = miss {
            self.cache.fill(miss, batches);
        }
        Ok(response)
    }
}

#[async_trait]
impl SimpleQueryHandler for IglooQueryHandler {
    async fn do_query<C>(&self, _client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.startup.require_authenticated()?;
        let query = self
            .engine
            .plan_read_query(query)
            .await
            .map_err(|e| user_error(e.to_string()))?;
        let response = self
            .execute(query, Vec::new(), &Format::UnifiedText)
            .await?;
        Ok(vec![response])
    }
}

#[async_trait]
impl ExtendedQueryHandler for IglooQueryHandler {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::new(NoopQueryParser)
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.startup.require_authenticated()?;
        validate_bind_formats(&message)?;
        let statement_name = message.statement_name.as_deref().unwrap_or(DEFAULT_NAME);
        let portal_name = message.portal_name.as_deref().unwrap_or(DEFAULT_NAME);
        match client.portal_store().get_statement(statement_name) {
            Some(Entry::Value(statement)) => {
                let portal = Portal::try_new(&message, statement)?;
                client.portal_store().put_portal(Arc::new(portal));
            }
            Some(Entry::Empty) if message.parameters.is_empty() => {
                client.portal_store().put_empty_portal(portal_name);
            }
            Some(Entry::Empty) => {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".to_owned(),
                    "08P01".to_owned(),
                    "an empty statement cannot accept parameters".to_owned(),
                ))));
            }
            None => return Err(PgWireError::StatementNotFound(statement_name.to_owned())),
        }
        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;
        Ok(())
    }

    /// Reports statement metadata without executing: inferred parameter
    /// types (client-declared OIDs win where given) and the output schema.
    /// Planning failures surface as protocol errors at describe time.
    async fn do_describe_statement<C>(
        &self,
        _client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let described = self.describe(&target.statement).await?;
        let fields = schema_to_field_infos(described.schema.as_ref(), &Format::UnifiedText)?;
        let parameters = describe_parameters(&target.parameter_types, &described.param_types);
        Ok(DescribeStatementResponse::new(
            parameters,
            (*fields).clone(),
        ))
    }

    async fn do_describe_portal<C>(
        &self,
        _client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let described = self.describe(&target.statement.statement).await?;
        let fields =
            schema_to_field_infos(described.schema.as_ref(), &target.result_column_format)?;
        Ok(DescribePortalResponse::new((*fields).clone()))
    }

    /// Executes a bound portal. Parameters are decoded against the types
    /// DataFusion inferred while planning, so clients that leave parameter
    /// OIDs unspecified still bind correctly. Zero-parameter statements
    /// share the cache with the simple-query path; parameterized ones
    /// bypass it (each binding is a distinct result — plan-keyed caching,
    /// roadmap F1.4, subsumes this).
    ///
    /// `max_rows` is accepted but ignored for now: results are always
    /// returned in full, which every stock client tolerates. True portal
    /// streaming lands with F3.2.
    async fn do_query<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.startup.require_authenticated()?;
        let sql: &str = portal.statement.statement.as_str();

        let query = self
            .engine
            .plan_read_query(sql)
            .await
            .map_err(|e| user_error(e.to_string()))?;
        let inferred = DataFusionEngine::parameter_types(&query.plan)
            .map_err(|e| user_error(e.to_string()))?;
        let params = decode_portal_params(portal, &inferred)?;
        self.execute(query, params, &portal.result_column_format)
            .await
    }
}

/// Parameter types reported by `Describe` statement: client-declared OIDs
/// win; UNKNOWN entries fall back to server-inferred types, else UNKNOWN(0)
/// (the protocol's "type to be determined").
fn describe_parameters(declared: &[Option<Type>], inferred: &[Option<DataType>]) -> Vec<Type> {
    let count = declared.len().max(inferred.len());
    (0..count)
        .map(|i| match declared.get(i).and_then(Option::as_ref) {
            Some(t) if *t != Type::UNKNOWN => t.clone(),
            _ => inferred
                .get(i)
                .and_then(|dt| dt.as_ref().and_then(|dt| map_arrow_type(dt).ok()))
                .unwrap_or(Type::UNKNOWN),
        })
        .collect()
}

fn user_error(message: String) -> PgWireError {
    // 42000: syntax_error_or_access_rule_violation — closest generic class
    // until errors carry structured codes.
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        "42000".to_string(),
        message,
    )))
}

/// Converts collected Arrow batches into a pgwire response honoring the
/// portal's requested result-column format: extended-protocol clients may
/// ask for binary encodings per column (tokio-postgres always does), and
/// sending text where binary was negotiated breaks client decoding.
fn batches_to_response_in_format(
    batches: Arc<Vec<RecordBatch>>,
    result_format: &Format,
) -> PgWireResult<Response> {
    let Some(first) = batches.first() else {
        return Ok(Response::Execution(Tag::new("SELECT").with_rows(0)));
    };

    let fields = schema_to_field_infos(first.schema().as_ref(), result_format)?;

    let row_fields = fields.clone();
    // Own cheap Arrow buffer references and encode each row as pgwire writes
    // it, rather than holding a second copy of the whole result in memory.
    let rows = (0..batches.len())
        .flat_map(move |idx| encode_batch_rows(row_fields.clone(), batches[idx].clone()));

    Ok(Response::Query(QueryResponse::new(
        fields,
        stream::iter(rows),
    )))
}

/// Builds the pgwire field list for a statement's Arrow output schema in
/// the requested column formats.
fn schema_to_field_infos(
    schema: &Schema,
    result_format: &Format,
) -> PgWireResult<Arc<Vec<FieldInfo>>> {
    validate_format_count(result_format, schema.fields().len(), "result column")?;
    let fields: Vec<FieldInfo> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            Ok(FieldInfo::new(
                f.name().clone(),
                None,
                None,
                map_arrow_type(f.data_type())?,
                result_format.format_for(idx),
            ))
        })
        .collect::<PgWireResult<_>>()?;
    Ok(Arc::new(fields))
}

/// Maps an Arrow column type to the PostgreSQL type reported to clients.
fn map_arrow_type(dt: &DataType) -> PgWireResult<Type> {
    match dt {
        DataType::Int16 => Ok(Type::INT2),
        DataType::Int32 => Ok(Type::INT4),
        DataType::Int64 => Ok(Type::INT8),
        DataType::Float32 => Ok(Type::FLOAT4),
        DataType::Float64 => Ok(Type::FLOAT8),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(Type::VARCHAR),
        DataType::Boolean => Ok(Type::BOOL),
        DataType::Date32 => Ok(Type::DATE),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => Ok(Type::TIMESTAMP),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => Ok(Type::TIMESTAMPTZ),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Ok(Type::BYTEA),
        other => Err(user_error(format!(
            "column type {:?} is not supported over the pgwire endpoint yet",
            other
        ))),
    }
}

/// Maps a client-declared PostgreSQL parameter type to the Arrow type its
/// values decode into; `None` for types we cannot read.
fn pg_type_to_arrow(ty: &Type) -> Option<DataType> {
    match *ty {
        Type::INT2 => Some(DataType::Int16),
        Type::INT4 => Some(DataType::Int32),
        Type::INT8 => Some(DataType::Int64),
        Type::FLOAT4 => Some(DataType::Float32),
        Type::FLOAT8 => Some(DataType::Float64),
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => Some(DataType::Utf8),
        Type::BOOL => Some(DataType::Boolean),
        Type::DATE => Some(DataType::Date32),
        Type::TIMESTAMP => Some(DataType::Timestamp(TimeUnit::Nanosecond, None)),
        Type::TIMESTAMPTZ => Some(DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        )),
        Type::BYTEA => Some(DataType::Binary),
        _ => None,
    }
}

fn validate_bind_formats(bind: &Bind) -> PgWireResult<()> {
    if bind.parameter_format_codes.len() > 1
        && bind.parameter_format_codes.len() != bind.parameters.len()
    {
        return Err(user_error(format!(
            "bind sent {} parameter format codes for {} parameters",
            bind.parameter_format_codes.len(),
            bind.parameters.len()
        )));
    }
    for code in bind
        .parameter_format_codes
        .iter()
        .chain(&bind.result_column_format_codes)
    {
        if !matches!(*code, FORMAT_CODE_TEXT | FORMAT_CODE_BINARY) {
            return Err(user_error(format!("unsupported bind format code {code}")));
        }
    }
    Ok(())
}

fn validate_format_count(format: &Format, count: usize, field: &str) -> PgWireResult<()> {
    if let Format::Individual(codes) = format {
        if codes.len() != count {
            return Err(user_error(format!(
                "bind sent {} {field} format codes for {count} {field}s",
                codes.len()
            )));
        }
    }
    Ok(())
}

// --- extended-query parameter decoding -------------------------------------
//
// Clients bind parameters as raw bytes tagged with a format code (text or
// binary) and, optionally, a declared type OID (0 = "server infers"). The
// engine plans the statement first and infers each placeholder's type from
// context (`WHERE id = $1` against an Int64 column ⇒ Int64). These helpers
// turn the raw bytes into `ScalarValue`s of exactly those types so binding
// type-checks. Anything undecodable becomes a clean protocol error, never
// a panic.

/// Decodes every bound parameter of `portal` into `ScalarValue`s matching
/// `expected` — the engine-inferred placeholder types in ordinal order.
fn decode_portal_params(
    portal: &Portal<String>,
    expected: &[Option<DataType>],
) -> PgWireResult<Vec<ScalarValue>> {
    let count = portal.parameter_len();
    if count != expected.len() {
        return Err(user_error(format!(
            "bind sent {} parameter(s) but statement {:?} has {} placeholder(s)",
            count,
            portal.statement.id,
            expected.len()
        )));
    }

    validate_format_count(&portal.parameter_format, count, "parameter")?;
    expected
        .iter()
        .enumerate()
        .map(|(idx, inferred)| {
            let declared = portal
                .statement
                .parameter_types
                .get(idx)
                .and_then(Option::as_ref);
            let wire_type = match declared {
                Some(ty) if *ty != Type::UNKNOWN => {
                    Some(pg_type_to_arrow(ty).ok_or_else(|| {
                        param_decode_error(idx, format!("PostgreSQL type {ty} is not supported"))
                    })?)
                }
                _ => inferred.clone(),
            };
            // Arrow's variable-width layouts share one PostgreSQL encoding.
            let wire_type = match (&wire_type, inferred) {
                (Some(DataType::Utf8), Some(ty)) if ty.is_string() => Some(ty.clone()),
                (
                    Some(DataType::Binary),
                    Some(ty @ (DataType::LargeBinary | DataType::BinaryView)),
                ) => Some(ty.clone()),
                _ => wire_type,
            };
            // Decode using the type advertised to the client. DataFusion
            // then needs the scalar in the type inferred for its expression.
            let scalar = decode_portal_param(portal, idx, wire_type)?;
            match inferred {
                Some(ty) if scalar.data_type() != *ty => coerce_bound_parameter(scalar, ty, idx),
                _ => Ok(scalar),
            }
        })
        .collect()
}

fn coerce_bound_parameter(
    scalar: ScalarValue,
    target: &DataType,
    idx: usize,
) -> PgWireResult<ScalarValue> {
    let source = scalar.data_type();
    let supported = source.is_integer() && target.is_integer()
        || matches!((&source, target), (DataType::Float32, DataType::Float64))
        || matches!(
            (&source, target),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, Some(_)),
                DataType::Timestamp(TimeUnit::Nanosecond, Some(_))
            )
        );
    if !supported {
        return Err(param_decode_error(
            idx,
            format!("cannot coerce declared type {source} to inferred type {target}"),
        ));
    }
    // DataFusion's cast_to rejects out-of-range integer conversions.
    scalar
        .cast_to(target)
        .map_err(|e| param_decode_error(idx, e))
}

/// Decodes the parameter at `idx` of an already length-checked portal.
/// `raw == None` (explicit NULL) yields a typed-null scalar.
fn decode_portal_param(
    portal: &Portal<String>,
    idx: usize,
    expected: Option<DataType>,
) -> PgWireResult<ScalarValue> {
    match portal.parameters.get(idx) {
        // Out-of-range cannot happen (length checked); treat like NULL.
        None => Ok(null_scalar(expected)),
        Some(None) => Ok(null_scalar(expected)),
        Some(Some(raw)) => {
            let is_text = portal.parameter_format.is_text(idx);
            decode_scalar_value(raw.as_ref(), is_text, expected, idx)
        }
    }
}

/// Protocol error for an undecodable parameter value.
fn param_decode_error(idx: usize, reason: impl std::fmt::Display) -> PgWireError {
    user_error(format!("cannot decode parameter ${}: {}", idx + 1, reason))
}

/// Builds a typed-null `ScalarValue`; untyped positions become text nulls
/// (Postgres's own fallback for untyped parameters).
fn null_scalar(expected: Option<DataType>) -> ScalarValue {
    match expected {
        Some(DataType::Int16) => ScalarValue::Int16(None),
        Some(DataType::Int32) => ScalarValue::Int32(None),
        Some(DataType::Int64) => ScalarValue::Int64(None),
        Some(DataType::Float32) => ScalarValue::Float32(None),
        Some(DataType::Float64) => ScalarValue::Float64(None),
        Some(DataType::Boolean) => ScalarValue::Boolean(None),
        Some(DataType::Date32) => ScalarValue::Date32(None),
        Some(DataType::Timestamp(TimeUnit::Nanosecond, timezone)) => {
            ScalarValue::TimestampNanosecond(None, timezone)
        }
        Some(DataType::Binary) => ScalarValue::Binary(None),
        Some(DataType::LargeBinary) => ScalarValue::LargeBinary(None),
        Some(DataType::BinaryView) => ScalarValue::BinaryView(None),
        Some(DataType::LargeUtf8) => ScalarValue::LargeUtf8(None),
        Some(DataType::Utf8View) => ScalarValue::Utf8View(None),
        _ => ScalarValue::Utf8(None),
    }
}

/// Decodes one raw parameter value into a `ScalarValue` of the expected
/// Arrow type. Text-format values are parsed from their textual spelling;
/// binary-format values are decoded with the PostgreSQL binary encoding.
fn decode_scalar_value(
    raw: &[u8],
    is_text: bool,
    expected: Option<DataType>,
    idx: usize,
) -> PgWireResult<ScalarValue> {
    match expected {
        Some(DataType::Int64) => scalar_from(
            raw,
            is_text,
            &Type::INT8,
            |s| s.parse::<i64>().ok(),
            ScalarValue::Int64,
            idx,
        ),
        Some(DataType::Int32) => scalar_from(
            raw,
            is_text,
            &Type::INT4,
            |s| s.parse::<i32>().ok(),
            ScalarValue::Int32,
            idx,
        ),
        Some(DataType::Int16) => scalar_from(
            raw,
            is_text,
            &Type::INT2,
            |s| s.parse::<i16>().ok(),
            ScalarValue::Int16,
            idx,
        ),
        Some(DataType::Float64) => scalar_from(
            raw,
            is_text,
            &Type::FLOAT8,
            |s| s.parse::<f64>().ok(),
            ScalarValue::Float64,
            idx,
        ),
        Some(DataType::Float32) => scalar_from(
            raw,
            is_text,
            &Type::FLOAT4,
            |s| s.parse::<f32>().ok(),
            ScalarValue::Float32,
            idx,
        ),
        Some(DataType::Boolean) => {
            if is_text {
                parse_bool_text(
                    std::str::from_utf8(raw)
                        .map_err(|_| param_decode_error(idx, "value is not valid UTF-8"))?,
                )
                .map(|b| ScalarValue::Boolean(Some(b)))
                .ok_or_else(|| {
                    param_decode_error(idx, "expected one of true/false/t/f/yes/no/on/off/1/0")
                })
            } else {
                bool::from_sql(&Type::BOOL, raw)
                    .map(|v| ScalarValue::Boolean(Some(v)))
                    .map_err(|e| param_decode_error(idx, e))
            }
        }
        Some(DataType::Date32) => {
            let date = if is_text {
                let s = std::str::from_utf8(raw)
                    .map_err(|_| param_decode_error(idx, "value is not valid UTF-8"))?;
                chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
                    .map_err(|e| param_decode_error(idx, e))
            } else {
                chrono::NaiveDate::from_sql(&Type::DATE, raw)
                    .map_err(|e| param_decode_error(idx, e))
            }?;
            Ok(ScalarValue::Date32(Some(Date32Type::from_naive_date(date))))
        }
        Some(DataType::Timestamp(TimeUnit::Nanosecond, timezone)) => {
            let ts = if is_text {
                let s = std::str::from_utf8(raw)
                    .map_err(|_| param_decode_error(idx, "value is not valid UTF-8"))?;
                parse_timestamp_text(s).ok_or_else(|| {
                    param_decode_error(idx, format!("{s:?} is not a supported timestamp spelling"))
                })?
            } else if timezone.is_some() {
                chrono::DateTime::<chrono::Utc>::from_sql(&Type::TIMESTAMPTZ, raw)
                    .map_err(|e| param_decode_error(idx, e))?
                    .naive_utc()
            } else {
                chrono::NaiveDateTime::from_sql(&Type::TIMESTAMP, raw)
                    .map_err(|e| param_decode_error(idx, e))?
            };
            let nanos = ts.and_utc().timestamp_nanos_opt().ok_or_else(|| {
                param_decode_error(idx, "timestamp is out of range for nanosecond precision")
            })?;
            Ok(ScalarValue::TimestampNanosecond(Some(nanos), timezone))
        }
        Some(DataType::Binary | DataType::LargeBinary | DataType::BinaryView) => {
            let bytes = if is_text {
                parse_bytea_hex(
                    std::str::from_utf8(raw)
                        .map_err(|_| param_decode_error(idx, "bytea value is not valid UTF-8"))?,
                )
                .ok_or_else(|| {
                    param_decode_error(idx, r#"expected PostgreSQL hex format ("\x…")"#)
                })?
            } else {
                Vec::<u8>::from_sql(&Type::BYTEA, raw).map_err(|e| param_decode_error(idx, e))?
            };
            Ok(match expected {
                Some(DataType::LargeBinary) => ScalarValue::LargeBinary(Some(bytes)),
                Some(DataType::BinaryView) => ScalarValue::BinaryView(Some(bytes)),
                _ => ScalarValue::Binary(Some(bytes)),
            })
        }
        // Utf8, untyped (inference had no context), and any other mapped
        // type fall back to text: Postgres resolves unknown-typed
        // parameters as text too.
        _ => {
            let s = std::str::from_utf8(raw)
                .map_err(|_| param_decode_error(idx, "value is not valid UTF-8"))?
                .to_owned();
            Ok(match expected {
                Some(DataType::LargeUtf8) => ScalarValue::LargeUtf8(Some(s)),
                Some(DataType::Utf8View) => ScalarValue::Utf8View(Some(s)),
                _ => ScalarValue::Utf8(Some(s)),
            })
        }
    }
}

/// Shared decoder for the simple numeric types: text parsed with
/// `parse_text`, binary via the PostgreSQL wire encoding.
fn scalar_from<T, F, G>(
    raw: &[u8],
    is_text: bool,
    binary_ty: &Type,
    parse_text: F,
    to_scalar: G,
    idx: usize,
) -> PgWireResult<ScalarValue>
where
    F: Fn(&str) -> Option<T>,
    T: FromSqlOwned,
    G: Fn(Option<T>) -> ScalarValue,
{
    if is_text {
        let s = std::str::from_utf8(raw).map_err(|_| param_decode_error(idx, "not valid UTF-8"))?;
        let v = parse_text(s).ok_or_else(|| {
            param_decode_error(idx, format!("{s:?} is not a valid {}", binary_ty.name()))
        })?;
        Ok(to_scalar(Some(v)))
    } else {
        T::from_sql(binary_ty, raw)
            .map(|v| to_scalar(Some(v)))
            .map_err(|e| param_decode_error(idx, e))
    }
}

/// Parses PostgreSQL's accepted textual spellings of a boolean.
fn parse_bool_text(s: &str) -> Option<bool> {
    match s.trim().to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "on" | "1" => Some(true),
        "false" | "f" | "no" | "off" | "0" => Some(false),
        _ => None,
    }
}

/// Parses the common textual timestamp spellings into a naive datetime:
/// `YYYY-MM-DD HH:MM:SS[.f]`, ISO `T` separator, date-only (midnight), or
/// an offset form (converted to UTC).
fn parse_timestamp_text(s: &str) -> Option<chrono::NaiveDateTime> {
    let s = s.trim();
    if let Some(ts) = parse_naive_timestamp_text(s) {
        return Some(ts);
    }
    if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(ts.naive_utc());
    }
    // %#z accepts PostgreSQL's hour-only offsets and offsets with minutes.
    for fmt in ["%Y-%m-%d %H:%M:%S%.f%#z", "%Y-%m-%dT%H:%M:%S%.f%#z"] {
        if let Ok(ts) = chrono::DateTime::parse_from_str(s, fmt) {
            return Some(ts.naive_utc());
        }
    }
    // PostgreSQL also accepts seconds in historical timezone offsets.
    let (local, offset) = s.split_at(s.rfind(['+', '-'])?);
    let offset_time = chrono::NaiveTime::parse_from_str(&offset[1..], "%H:%M:%S").ok()?;
    let seconds = i64::from(chrono::Timelike::num_seconds_from_midnight(&offset_time));
    let seconds = if offset.starts_with('-') {
        -seconds
    } else {
        seconds
    };
    parse_naive_timestamp_text(local.trim_end())?
        .checked_sub_signed(chrono::TimeDelta::seconds(seconds))
}

fn parse_naive_timestamp_text(s: &str) -> Option<chrono::NaiveDateTime> {
    for fmt in [
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M",
        "%Y-%m-%dT%H:%M",
    ] {
        if let Ok(ts) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(ts);
        }
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()?
        .and_hms_opt(0, 0, 0)
}

/// Decodes PostgreSQL hex-format bytea text (`"\x48656c6c6f"`, prefix
/// optional). Returns `None` for anything that is not valid hex pairs.
fn parse_bytea_hex(s: &str) -> Option<Vec<u8>> {
    let hex = s.trim().strip_prefix("\\x").unwrap_or_else(|| s.trim());
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Encodes each row of `batch` in the negotiated column formats.
fn encode_batch_rows(
    fields: Arc<Vec<FieldInfo>>,
    batch: RecordBatch,
) -> impl Iterator<Item = PgWireResult<DataRow>> {
    (0..batch.num_rows()).map(move |row_idx| {
        let mut encoder = DataRowEncoder::new(fields.clone());
        for column in batch.columns() {
            encode_cell(&mut encoder, column.as_ref(), row_idx)?;
        }
        Ok(encoder.take_row())
    })
}

fn encode_cell(
    encoder: &mut DataRowEncoder,
    column: &dyn Array,
    row_idx: usize,
) -> PgWireResult<()> {
    macro_rules! encode_primitive {
        ($array_ty:ty) => {{
            let array = column
                .as_any()
                .downcast_ref::<$array_ty>()
                .ok_or_else(|| user_error("invalid Arrow array type".to_owned()))?;
            let value = (!array.is_null(row_idx)).then(|| array.value(row_idx));
            encoder.encode_field(&value)
        }};
    }

    match column.data_type() {
        DataType::Int16 => encode_primitive!(Int16Array),
        DataType::Int32 => encode_primitive!(Int32Array),
        DataType::Int64 => encode_primitive!(Int64Array),
        DataType::Float32 => encode_primitive!(Float32Array),
        DataType::Float64 => encode_primitive!(Float64Array),
        DataType::Utf8 => encode_primitive!(StringArray),
        DataType::LargeUtf8 => encode_primitive!(LargeStringArray),
        DataType::Utf8View => encode_primitive!(StringViewArray),
        DataType::Binary => encode_primitive!(BinaryArray),
        DataType::LargeBinary => encode_primitive!(LargeBinaryArray),
        DataType::BinaryView => encode_primitive!(BinaryViewArray),
        DataType::Boolean => encode_primitive!(BooleanArray),
        DataType::Date32 => {
            let array = column
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| user_error("invalid Arrow date array".to_owned()))?;
            let value = (!array.is_null(row_idx))
                .then(|| {
                    chrono::DateTime::UNIX_EPOCH
                        .date_naive()
                        .checked_add_signed(chrono::Duration::days(array.value(row_idx) as i64))
                        .ok_or_else(|| user_error("date out of range".to_string()))
                })
                .transpose()?;
            encoder.encode_field(&value)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            let array = column
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .ok_or_else(|| user_error("invalid Arrow timestamp array".to_owned()))?;
            let value = (!array.is_null(row_idx))
                .then(|| chrono::DateTime::from_timestamp_nanos(array.value(row_idx)));
            if timezone.is_some() {
                encoder.encode_field(&value)
            } else {
                encoder.encode_field(&value.map(|ts| ts.naive_utc()))
            }
        }
        // map_arrow_type already rejected everything else at schema time.
        other => Err(user_error(format!(
            "internal: unhandled column type {:?} during row encoding",
            other
        ))),
    }
}

struct IglooHandlerFactory {
    handler: Arc<IglooQueryHandler>,
}

impl PgWireServerHandlers for IglooHandlerFactory {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.handler.clone()
    }

    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.handler.clone()
    }

    fn startup_handler(&self) -> Arc<impl pgwire::api::auth::StartupHandler> {
        self.handler.startup.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{
        BooleanArray, Date32Array, Float64Array, Int64Array, StringArray, TimestampNanosecondArray,
    };
    use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
    use igloo_query::cache_layer::normalize_query;
    use pgwire::api::results::FieldFormat;

    fn field_infos(batch: &RecordBatch) -> Arc<Vec<FieldInfo>> {
        Arc::new(
            batch
                .schema()
                .fields()
                .iter()
                .map(|f| {
                    FieldInfo::new(
                        f.name().clone(),
                        None,
                        None,
                        map_arrow_type(f.data_type()).unwrap(),
                        FieldFormat::Text,
                    )
                })
                .collect(),
        )
    }

    /// Encodes expected primitive values through pgwire directly, so the
    /// test verifies our Arrow dispatch against pgwire's own encoding.
    fn expected_row(
        fields: Arc<Vec<FieldInfo>>,
        encode: impl FnOnce(&mut DataRowEncoder) -> PgWireResult<()>,
    ) -> DataRow {
        let mut encoder = DataRowEncoder::new(fields);
        encode(&mut encoder).unwrap();
        encoder.take_row()
    }

    #[test]
    fn maps_supported_arrow_types() {
        assert_eq!(map_arrow_type(&DataType::Int64).unwrap(), Type::INT8);
        assert_eq!(map_arrow_type(&DataType::Utf8).unwrap(), Type::VARCHAR);
        assert_eq!(map_arrow_type(&DataType::Boolean).unwrap(), Type::BOOL);
        assert_eq!(map_arrow_type(&DataType::Date32).unwrap(), Type::DATE);
        assert_eq!(
            map_arrow_type(&DataType::Timestamp(TimeUnit::Nanosecond, None)).unwrap(),
            Type::TIMESTAMP
        );
    }

    #[test]
    fn rejects_unsupported_arrow_types() {
        assert!(map_arrow_type(&DataType::UInt64).is_err());
    }

    #[test]
    fn validates_bind_format_codes_and_counts() {
        let bind = Bind::new(None, None, vec![0, 1], vec![None, None], vec![1]);
        validate_bind_formats(&bind).unwrap();
        let bad_count = Bind::new(None, None, vec![0, 1], vec![None], vec![]);
        assert!(validate_bind_formats(&bad_count).is_err());
        let bad_code = Bind::new(None, None, vec![], vec![], vec![2]);
        assert!(validate_bind_formats(&bad_code).is_err());

        let schema = ArrowSchema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Int32, false),
        ]);
        let fields = schema_to_field_infos(&schema, &Format::Individual(vec![0, 1])).unwrap();
        assert_eq!(fields[0].format(), FieldFormat::Text);
        assert_eq!(fields[1].format(), FieldFormat::Binary);
        assert!(schema_to_field_infos(&schema, &Format::Individual(vec![])).is_err());
    }

    #[test]
    fn decodes_declared_wire_type_before_converting_to_inferred_type() {
        let statement = Arc::new(StoredStatement::new(
            "test".into(),
            "SELECT $1".into(),
            vec![Some(Type::INT4)],
        ));
        let parameter = Some(binary_bytes(&42i32, &Type::INT4).into());
        let bind = Bind::new(None, None, vec![1], vec![parameter], vec![]);
        let portal = Portal::try_new(&bind, statement).unwrap();
        assert_eq!(
            decode_portal_params(&portal, &[Some(DataType::Int64)]).unwrap(),
            [ScalarValue::Int64(Some(42))]
        );
        assert!(decode_portal_params(&portal, &[]).is_err());
        assert!(
            coerce_bound_parameter(ScalarValue::Float64(Some(42.5)), &DataType::Int64, 0).is_err()
        );
        assert!(
            coerce_bound_parameter(ScalarValue::Int64(Some(i64::MAX)), &DataType::Int32, 0)
                .is_err()
        );
    }

    #[test]
    fn decodes_declared_name_parameters_as_text() {
        let statement = Arc::new(StoredStatement::new(
            "test".into(),
            "SELECT $1".into(),
            vec![Some(Type::NAME)],
        ));
        let parameter = Some(binary_bytes(&"example", &Type::NAME).into());
        let bind = Bind::new(None, None, vec![1], vec![parameter], vec![]);
        let portal = Portal::try_new(&bind, statement).unwrap();
        assert_eq!(
            decode_portal_params(&portal, &[Some(DataType::Utf8)]).unwrap(),
            [ScalarValue::Utf8(Some("example".into()))]
        );
    }

    #[test]
    fn encodes_binary_and_timezone_aware_columns_in_both_formats() {
        let timezone = Some("UTC".into());
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("bytes", DataType::Binary, true),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Nanosecond, timezone.clone()),
                true,
            ),
        ]));
        let ts_nanos = 1_705_312_800_000_000_000;
        let bytes = [0, 255];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(BinaryArray::from(vec![Some(bytes.as_slice()), None])),
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(ts_nanos), None])
                        .with_timezone_opt(timezone),
                ),
            ],
        )
        .unwrap();

        for format in [Format::UnifiedText, Format::UnifiedBinary] {
            let fields = schema_to_field_infos(&schema, &format).unwrap();
            assert_eq!(fields[0].datatype(), &Type::BYTEA);
            assert_eq!(fields[1].datatype(), &Type::TIMESTAMPTZ);
            let rows = encode_batch_rows(fields.clone(), batch.clone())
                .collect::<PgWireResult<Vec<_>>>()
                .unwrap();
            let timestamp = chrono::DateTime::from_timestamp_nanos(ts_nanos);
            assert_eq!(
                rows[0],
                expected_row(fields.clone(), |e| {
                    e.encode_field(&Some(bytes.as_slice()))?;
                    e.encode_field(&Some(timestamp))
                })
            );
            assert_eq!(
                rows[1],
                expected_row(fields, |e| {
                    e.encode_field(&None::<&[u8]>)?;
                    e.encode_field(&None::<chrono::DateTime<chrono::Utc>>)
                })
            );
        }
    }

    #[test]
    fn encodes_and_binds_arrow_view_and_large_variable_width_types() {
        let types = [
            DataType::Utf8View,
            DataType::LargeUtf8,
            DataType::BinaryView,
            DataType::LargeBinary,
        ];
        let pg_types = [Type::VARCHAR, Type::VARCHAR, Type::BYTEA, Type::BYTEA];
        let schema = Arc::new(ArrowSchema::new(
            types
                .iter()
                .enumerate()
                .map(|(index, ty)| Field::new(format!("column{index}"), ty.clone(), true))
                .collect::<Vec<_>>(),
        ));
        let text = "text longer than twelve bytes";
        let binary = &[0, 255][..];
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringViewArray::from(vec![Some(text), None])),
                Arc::new(LargeStringArray::from(vec![Some(text), None])),
                Arc::new(BinaryViewArray::from(vec![Some(binary), None])),
                Arc::new(LargeBinaryArray::from(vec![Some(binary), None])),
            ],
        )
        .unwrap();

        let inferred = types.map(Some);
        for (code, format, binary_parameter) in [
            (0, Format::UnifiedText, &b"\\x00ff"[..]),
            (1, Format::UnifiedBinary, binary),
        ] {
            let fields = schema_to_field_infos(&schema, &format).unwrap();
            assert!(fields.iter().map(FieldInfo::datatype).eq(pg_types.iter()));
            let rows = encode_batch_rows(fields.clone(), batch.clone())
                .collect::<PgWireResult<Vec<_>>>()
                .unwrap();
            assert_eq!(
                rows[0],
                expected_row(fields.clone(), |e| {
                    e.encode_field(&Some(text))?;
                    e.encode_field(&Some(text))?;
                    e.encode_field(&Some(binary))?;
                    e.encode_field(&Some(binary))
                })
            );
            assert_eq!(
                rows[1],
                expected_row(fields, |e| {
                    e.encode_field(&None::<&str>)?;
                    e.encode_field(&None::<&str>)?;
                    e.encode_field(&None::<&[u8]>)?;
                    e.encode_field(&None::<&[u8]>)
                })
            );

            for declared in [vec![], pg_types.to_vec()] {
                let statement = Arc::new(StoredStatement::new(
                    "test".into(),
                    "SELECT $1, $2, $3, $4".into(),
                    declared.into_iter().map(Some).collect(),
                ));
                let bind = Bind::new(
                    None,
                    None,
                    vec![code],
                    vec![
                        Some(bytes::Bytes::copy_from_slice(text.as_bytes())),
                        None,
                        Some(bytes::Bytes::copy_from_slice(binary_parameter)),
                        None,
                    ],
                    vec![],
                );
                let portal = Portal::try_new(&bind, statement).unwrap();
                assert_eq!(
                    decode_portal_params(&portal, &inferred).unwrap(),
                    [
                        ScalarValue::Utf8View(Some(text.into())),
                        ScalarValue::LargeUtf8(None),
                        ScalarValue::BinaryView(Some(binary.to_vec())),
                        ScalarValue::LargeBinary(None),
                    ]
                );
            }
        }
    }

    #[test]
    fn encodes_primitive_types_and_nulls() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("score", DataType::Float64, true),
            Field::new("active", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![42, 7])),
                Arc::new(StringArray::from(vec![Some("hello"), None])),
                Arc::new(Float64Array::from(vec![Some(1.5), None])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            ],
        )
        .unwrap();

        let fields = field_infos(&batch);
        let rows = encode_batch_rows(fields.clone(), batch)
            .collect::<PgWireResult<Vec<_>>>()
            .unwrap();
        assert_eq!(rows.len(), 2);

        let expected_first = expected_row(fields.clone(), |e| {
            e.encode_field(&Some(42i64))?;
            e.encode_field(&Some("hello"))?;
            e.encode_field(&Some(1.5f64))?;
            e.encode_field(&Some(true))
        });
        assert_eq!(rows[0], expected_first);

        let expected_second = expected_row(fields, |e| {
            e.encode_field(&Some(7i64))?;
            e.encode_field(&None::<&str>)?;
            e.encode_field(&None::<f64>)?;
            e.encode_field(&Some(false))
        });
        assert_eq!(rows[1], expected_second);
    }

    #[test]
    fn encodes_dates_and_timestamps() {
        let schema = Arc::new(ArrowSchema::new(vec![
            Field::new("d", DataType::Date32, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), true),
        ]));
        // 2024-01-15 is 19737 days after the epoch.
        let ts_nanos: i64 = 1_705_312_800_000_000_000; // 2024-01-15T10:00:00Z
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Date32Array::from(vec![Some(19737), None])),
                Arc::new(TimestampNanosecondArray::from(vec![Some(ts_nanos), None])),
            ],
        )
        .unwrap();

        let fields = field_infos(&batch);
        let rows = encode_batch_rows(fields.clone(), batch)
            .collect::<PgWireResult<Vec<_>>>()
            .unwrap();

        let expected_first = expected_row(fields.clone(), |e| {
            e.encode_field(&Some(chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap()))?;
            e.encode_field(&Some(
                chrono::DateTime::from_timestamp_nanos(ts_nanos).naive_utc(),
            ))
        });
        assert_eq!(rows[0], expected_first);

        let expected_second = expected_row(fields, |e| {
            e.encode_field(&None::<chrono::NaiveDate>)?;
            e.encode_field(&None::<chrono::NaiveDateTime>)
        });
        assert_eq!(rows[1], expected_second);
    }

    #[test]
    fn empty_result_becomes_zero_row_tag() {
        let response =
            batches_to_response_in_format(Arc::new(vec![]), &Format::UnifiedText).unwrap();
        assert!(matches!(response, Response::Execution(_)));
    }

    #[tokio::test]
    async fn encodes_rows_across_batches_as_they_are_consumed() {
        use futures::StreamExt;

        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "d",
            DataType::Date32,
            false,
        )]));
        let batches = [0, 1, i32::MAX]
            .into_iter()
            .map(|date| {
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(Date32Array::from(vec![date]))],
                )
                .unwrap()
            })
            .collect();
        let Response::Query(mut response) =
            batches_to_response_in_format(Arc::new(batches), &Format::UnifiedText).unwrap()
        else {
            panic!("expected a row response");
        };
        let fields = response.row_schema();
        let rows = response.data_rows();
        for day in [1, 2] {
            let expected = expected_row(fields.clone(), |encoder| {
                encoder.encode_field(&chrono::NaiveDate::from_ymd_opt(1970, 1, day))
            });
            assert_eq!(rows.next().await.unwrap().unwrap(), expected);
        }
        assert!(rows.next().await.unwrap().is_err());
        assert!(rows.next().await.is_none());
    }

    // --- extended-query parameter decoding ----------------------------------

    use bytes::BytesMut;
    use postgres_types::ToSql;

    /// Encodes `value` in the PostgreSQL binary wire format for `ty`.
    fn binary_bytes(value: &impl ToSql, ty: &Type) -> Vec<u8> {
        let mut out = BytesMut::new();
        value.to_sql(ty, &mut out).unwrap();
        out.to_vec()
    }

    const INT: Option<DataType> = Some(DataType::Int64);
    const STR: Option<DataType> = Some(DataType::Utf8);

    fn decode(raw: &[u8], is_text: bool, expected: Option<DataType>) -> ScalarValue {
        decode_scalar_value(raw, is_text, expected, 0).expect("decodes")
    }

    fn decode_err(raw: &[u8], is_text: bool, expected: Option<DataType>) -> String {
        decode_scalar_value(raw, is_text, expected, 2)
            .expect_err("must fail")
            .to_string()
    }

    #[test]
    fn decodes_text_parameters() {
        assert_eq!(decode(b"42", true, INT), ScalarValue::Int64(Some(42)));
        assert_eq!(
            decode(b"-7", true, Some(DataType::Int32)),
            ScalarValue::Int32(Some(-7))
        );
        assert_eq!(
            decode(b"1.5", true, Some(DataType::Float64)),
            ScalarValue::Float64(Some(1.5))
        );
        assert_eq!(
            decode(b"true", true, Some(DataType::Boolean)),
            ScalarValue::Boolean(Some(true))
        );
        assert_eq!(
            decode(b"off", true, Some(DataType::Boolean)),
            ScalarValue::Boolean(Some(false))
        );
        assert_eq!(
            decode(b"hello", true, STR),
            ScalarValue::Utf8(Some("hello".into()))
        );
        assert_eq!(
            decode(b"2024-01-15", true, Some(DataType::Date32)),
            ScalarValue::Date32(Some(Date32Type::from_naive_date(
                chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap()
            )))
        );
        assert_eq!(
            decode(b"2024-01-15 10:00:00", true, timestamp_type()),
            ScalarValue::TimestampNanosecond(Some(1_705_312_800_000_000_000), None)
        );
        assert_eq!(
            decode(b"2024-01-15T10:00:00Z", true, timestamp_type()),
            ScalarValue::TimestampNanosecond(Some(1_705_312_800_000_000_000), None)
        );
        // Date-only text binds as midnight when a timestamp is expected.
        assert_eq!(
            decode(b"2024-01-15", true, timestamp_type()),
            ScalarValue::TimestampNanosecond(Some(1_705_276_800_000_000_000), None)
        );
    }

    #[test]
    fn decodes_binary_parameters() {
        assert_eq!(
            decode(&binary_bytes(&42i64, &Type::INT8), false, INT),
            ScalarValue::Int64(Some(42))
        );
        assert_eq!(
            decode(
                &binary_bytes(&1.5f64, &Type::FLOAT8),
                false,
                Some(DataType::Float64)
            ),
            ScalarValue::Float64(Some(1.5))
        );
        assert_eq!(
            decode(
                &binary_bytes(&true, &Type::BOOL),
                false,
                Some(DataType::Boolean)
            ),
            ScalarValue::Boolean(Some(true))
        );
        assert_eq!(
            decode(&binary_bytes(&"hi".to_string(), &Type::TEXT), false, STR),
            ScalarValue::Utf8(Some("hi".into()))
        );
        let date = chrono::NaiveDate::from_ymd_opt(2024, 1, 15).unwrap();
        assert_eq!(
            decode(
                &binary_bytes(&date, &Type::DATE),
                false,
                Some(DataType::Date32)
            ),
            ScalarValue::Date32(Some(Date32Type::from_naive_date(date)))
        );
        let ts = chrono::NaiveDateTime::parse_from_str("2024-01-15 10:00:00", "%Y-%m-%d %H:%M:%S")
            .unwrap();
        assert_eq!(
            decode(
                &binary_bytes(&ts, &Type::TIMESTAMP),
                false,
                timestamp_type()
            ),
            ScalarValue::TimestampNanosecond(Some(1_705_312_800_000_000_000), None)
        );
        let timezone = Some("UTC".into());
        assert_eq!(
            decode(
                &binary_bytes(&ts.and_utc(), &Type::TIMESTAMPTZ),
                false,
                Some(DataType::Timestamp(TimeUnit::Nanosecond, timezone.clone()))
            ),
            ScalarValue::TimestampNanosecond(Some(1_705_312_800_000_000_000), timezone)
        );
        assert_eq!(
            decode(
                &binary_bytes(&vec![1u8, 2, 3], &Type::BYTEA),
                false,
                Some(DataType::Binary)
            ),
            ScalarValue::Binary(Some(vec![1, 2, 3]))
        );
    }

    fn timestamp_type() -> Option<DataType> {
        Some(DataType::Timestamp(TimeUnit::Nanosecond, None))
    }

    #[test]
    fn decodes_postgres_timestamptz_text_offsets_and_round_trips_utc() {
        let timezone = Some("UTC".into());
        let ty = DataType::Timestamp(TimeUnit::Nanosecond, timezone.clone());
        let nanos = 1_705_312_800_123_456_000;
        let expected = ScalarValue::TimestampNanosecond(Some(nanos), timezone.clone());
        for text in [
            "2024-01-15 10:00:00.123456+00",
            "2024-01-15 12:00:00.123456+02",
            "2024-01-15 12:30:00.123456+02:30",
            "2024-01-15 07:29:45.123456-02:30:15",
        ] {
            assert_eq!(decode(text.as_bytes(), true, Some(ty.clone())), expected);
        }

        let schema = Arc::new(ArrowSchema::new(vec![Field::new("ts", ty.clone(), false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(
                TimestampNanosecondArray::from(vec![nanos]).with_timezone_opt(timezone),
            )],
        )
        .unwrap();
        let fields = schema_to_field_infos(&schema, &Format::UnifiedText).unwrap();
        let row = encode_batch_rows(fields, batch).next().unwrap().unwrap();
        // The single non-null field is prefixed by its four-byte length.
        assert_eq!(decode(&row.data[4..], true, Some(ty)), expected);
    }

    #[test]
    fn nulls_decode_to_typed_scalars() {
        assert_eq!(null_scalar(INT), ScalarValue::Int64(None));
        assert_eq!(null_scalar(STR), ScalarValue::Utf8(None));
        assert_eq!(
            null_scalar(timestamp_type()),
            ScalarValue::TimestampNanosecond(None, None)
        );
        assert_eq!(
            null_scalar(Some(DataType::Binary)),
            ScalarValue::Binary(None)
        );
        assert_eq!(null_scalar(None), ScalarValue::Utf8(None));
    }

    #[test]
    fn undecodable_values_are_clean_errors_not_panics() {
        // Text path: bad numbers, bad bools, bad dates, invalid UTF-8.
        assert!(decode_err(b"nope", true, INT).contains("$3"));
        assert!(decode_err(b"", true, INT).contains("cannot decode"));
        assert!(decode_err(b"maybe", true, Some(DataType::Boolean)).contains("cannot decode"));
        assert!(decode_err(b"31-02-2024", true, Some(DataType::Date32)).contains("cannot decode"));
        assert!(decode_err(b"\xff\xfe", true, INT).contains("UTF-8"));

        // Binary path: wrong lengths / garbage.
        assert!(decode_err(&[0u8; 3], false, INT).contains("cannot decode"));
        assert!(decode_err(&[0u8; 0], false, Some(DataType::Boolean)).contains("cannot decode"));
        // Bytea hex must be pairs.
        assert!(
            decode_err(b"\\xabc", true, Some(DataType::Binary)).contains("hex format"),
            "odd-length hex rejected"
        );
    }

    /// Property-style loop with deterministic pseudo-random blobs: decoding
    /// must either succeed or return an error — never panic.
    #[test]
    fn random_blobs_never_panic_the_decoder() {
        let mut seed: u64 = 0x1234_5678_9abc_def0;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let expected_types = [
            INT,
            Some(DataType::Int16),
            Some(DataType::Float32),
            Some(DataType::Boolean),
            Some(DataType::Date32),
            timestamp_type(),
            Some(DataType::Binary),
            STR,
            None,
        ];
        for i in 0..2000 {
            let len = (next() % 24) as usize;
            let blob: Vec<u8> = (0..len).map(|_| (next() & 0xff) as u8).collect();
            let is_text = next() % 2 == 0;
            let expected = expected_types[(next() as usize) % expected_types.len()].clone();
            let _ = decode_scalar_value(&blob, is_text, expected, i % 5);
        }
    }

    #[test]
    fn bytea_hex_round_trip() {
        assert_eq!(parse_bytea_hex("\\x48656c6c6f"), Some(b"Hello".to_vec()));
        assert_eq!(parse_bytea_hex("48656c6c6f"), Some(b"Hello".to_vec()));
        assert_eq!(parse_bytea_hex(""), Some(Vec::new()));
        assert_eq!(parse_bytea_hex("\\xzz"), None);
        assert_eq!(parse_bytea_hex("\\xabc"), None);
    }

    #[test]
    fn describe_parameter_precedence_declared_beats_inferred() {
        let declared = vec![Some(Type::INT8), Some(Type::UNKNOWN)];
        let inferred = vec![Some(DataType::Utf8), Some(DataType::Int64)];
        let params = describe_parameters(&declared, &inferred);
        assert_eq!(params[0], Type::INT8, "declared OID wins");
        assert_eq!(params[1], Type::INT8, "UNKNOWN falls back to inference");
    }

    #[test]
    fn describe_parameters_fills_from_inference_and_defaults_to_unknown() {
        // Client declared nothing; server inferred one parameter.
        let params = describe_parameters(&[], &[Some(DataType::Float64)]);
        assert_eq!(params, vec![Type::FLOAT8]);

        // Nothing known anywhere: UNKNOWN (oid 0), not a fabricated type.
        let params = describe_parameters(&[Some(Type::UNKNOWN)], &[None]);
        assert_eq!(params, vec![Type::UNKNOWN]);

        // Declared count drives length even without inference.
        let params = describe_parameters(&[Some(Type::INT4), Some(Type::INT4)], &[]);
        assert_eq!(params, vec![Type::INT4, Type::INT4]);
    }

    #[test]
    fn random_query_text_never_panics_and_normalizes_idempotently() {
        // Property-style loop over pseudo-random query text (deterministic
        // LCG): normalization and cache round
        // trips must tolerate arbitrary client input without panicking, and
        // normalization must be idempotent so keys stay stable.
        let mut seed: u64 = 0x0dda_ba11_5eed_cafe;
        let mut next_byte = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed & 0xff) as u8
        };
        for _ in 0..2000 {
            let len = ((seed >> 8) % 40) as usize + 1;
            let blob: Vec<u8> = (0..len).map(|_| next_byte()).collect();
            let text = String::from_utf8_lossy(&blob).into_owned();
            let normalized = normalize_query(&text);
            assert_eq!(normalize_query(&normalized), normalized, "idempotent");
            let cache = Cache::new(8, std::time::Duration::from_secs(60));
            cache.set(&text, Vec::new());
            assert!(cache.get(&text).is_some());
        }
    }

    #[test]
    fn arrow_and_pg_param_types_round_trip() {
        for dt in [
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::Float32,
            DataType::Float64,
            DataType::Utf8,
            DataType::Boolean,
            DataType::Date32,
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Binary,
        ] {
            let pg = map_arrow_type(&dt).expect("mapped");
            assert_eq!(pg_type_to_arrow(&pg), Some(dt.clone()), "{dt:?} round trip");
        }
        // Unmapped types have no spelling on either side.
        assert!(map_arrow_type(&DataType::Null).is_err());
        assert_eq!(pg_type_to_arrow(&Type::UUID), None);
    }
}
