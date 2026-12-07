use arrow::array::{
    ArrayRef, Decimal128Array, Int64Array, Int8Array, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use std::sync::Arc;
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Relation {
    MarketTicks,
    Fills,
    RefBooks,
    RefFx,
    RefLimits,
    LivePositions,
    BookPnlRollup,
    LimitBreaches,
}
impl Relation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::MarketTicks => "market_ticks",
            Self::Fills => "fills",
            Self::RefBooks => "ref_books",
            Self::RefFx => "ref_fx",
            Self::RefLimits => "ref_limits",
            Self::LivePositions => "live_positions",
            Self::BookPnlRollup => "book_pnl_rollup",
            Self::LimitBreaches => "limit_breaches",
        }
    }
    pub fn schema(self) -> SchemaRef {
        let fields = match self {
            Self::MarketTicks => vec![
                Field::new("symbol", DataType::Utf8, false),
                Field::new("bid", DataType::Decimal128(38, 8), false),
                Field::new("ask", DataType::Decimal128(38, 8), false),
                Field::new("mid", DataType::Decimal128(38, 8), false),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
            ],
            Self::Fills => vec![
                Field::new("trade_id", DataType::Utf8, false),
                Field::new("book_id", DataType::Utf8, false),
                Field::new("symbol", DataType::Utf8, false),
                Field::new("side", DataType::Int8, false),
                Field::new("qty", DataType::Decimal128(38, 8), false),
                Field::new("price", DataType::Decimal128(38, 8), false),
                Field::new("ccy", DataType::Utf8, false),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new("weight", DataType::Int64, false),
            ],
            Self::RefBooks => vec![
                Field::new("book_id", DataType::Utf8, false),
                Field::new("pm_id", DataType::Utf8, false),
                Field::new("strategy", DataType::Utf8, false),
                Field::new("desk", DataType::Utf8, false),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new("weight", DataType::Int64, false),
            ],
            Self::RefFx => vec![
                Field::new("ccy", DataType::Utf8, false),
                Field::new("base_ccy", DataType::Utf8, false),
                Field::new("rate", DataType::Decimal128(38, 8), false),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new("weight", DataType::Int64, false),
            ],
            Self::RefLimits => vec![
                Field::new("limit_id", DataType::Utf8, false),
                Field::new("level", DataType::Int8, false),
                Field::new("book_id", DataType::Utf8, true),
                Field::new("pm_id", DataType::Utf8, true),
                Field::new("strategy", DataType::Utf8, true),
                Field::new("desk", DataType::Utf8, false),
                Field::new("base_ccy", DataType::Utf8, false),
                Field::new("max_gross", DataType::Decimal128(38, 8), true),
                Field::new("max_abs_net", DataType::Decimal128(38, 8), true),
                Field::new("max_drawdown", DataType::Decimal128(38, 8), true),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new("weight", DataType::Int64, false),
            ],
            Self::LivePositions => vec![
                Field::new("book_id", DataType::Utf8, false),
                Field::new("symbol", DataType::Utf8, false),
                Field::new("ccy", DataType::Utf8, false),
                Field::new("base_ccy", DataType::Utf8, false),
                Field::new("net_qty", DataType::Decimal128(38, 8), false),
                Field::new("vwap_cost", DataType::Decimal128(38, 8), true),
                Field::new("realized_pnl", DataType::Decimal128(38, 8), false),
                Field::new("unrealized_pnl", DataType::Decimal128(38, 8), true),
                Field::new("mark_price", DataType::Decimal128(38, 8), true),
                Field::new("realized_pnl_base", DataType::Decimal128(38, 8), true),
                Field::new("unrealized_pnl_base", DataType::Decimal128(38, 8), true),
                Field::new("gross_exposure", DataType::Decimal128(38, 8), true),
                Field::new("net_exposure", DataType::Decimal128(38, 8), true),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
            ],
            Self::BookPnlRollup => vec![
                Field::new("level", DataType::Int8, false),
                Field::new("book_id", DataType::Utf8, true),
                Field::new("pm_id", DataType::Utf8, true),
                Field::new("strategy", DataType::Utf8, true),
                Field::new("desk", DataType::Utf8, false),
                Field::new("base_ccy", DataType::Utf8, false),
                Field::new("realized_pnl", DataType::Decimal128(38, 8), true),
                Field::new("unrealized_pnl", DataType::Decimal128(38, 8), true),
                Field::new("gross_exposure", DataType::Decimal128(38, 8), true),
                Field::new("net_exposure", DataType::Decimal128(38, 8), true),
                Field::new("drawdown", DataType::Decimal128(38, 8), true),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
            ],
            Self::LimitBreaches => vec![
                Field::new("limit_id", DataType::Utf8, false),
                Field::new("metric", DataType::Int8, false),
                Field::new("level", DataType::Int8, false),
                Field::new("book_id", DataType::Utf8, true),
                Field::new("pm_id", DataType::Utf8, true),
                Field::new("strategy", DataType::Utf8, true),
                Field::new("desk", DataType::Utf8, false),
                Field::new("base_ccy", DataType::Utf8, false),
                Field::new("observed", DataType::Decimal128(38, 8), false),
                Field::new("threshold", DataType::Decimal128(38, 8), false),
                Field::new(
                    "event_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
                Field::new(
                    "ingest_ts",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    false,
                ),
            ],
        };
        Arc::new(Schema::new(fields))
    }
    pub fn validate(self, batch: &RecordBatch) -> Result<(), ArrowError> {
        if batch.schema().as_ref() != self.schema().as_ref() {
            return Err(ArrowError::SchemaError(format!(
                "invalid schema for {}",
                self.name()
            )));
        }
        for (field, column) in batch.schema().fields().iter().zip(batch.columns()) {
            if !field.is_nullable() && column.null_count() != 0 {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "null in {}",
                    field.name()
                )));
            }
            if field.name() == "weight" {
                let values = column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| ArrowError::SchemaError("invalid weight".into()))?;
                if values.iter().flatten().any(|x| x != 1 && x != -1) {
                    return Err(ArrowError::InvalidArgumentError("invalid weight".into()));
                }
            }
            if field.name() == "side" {
                let values = column
                    .as_any()
                    .downcast_ref::<Int8Array>()
                    .ok_or_else(|| ArrowError::SchemaError("invalid side".into()))?;
                if values.iter().flatten().any(|x| x != 1 && x != -1) {
                    return Err(ArrowError::InvalidArgumentError("invalid side".into()));
                }
            }
            if let Some(values) = column.as_any().downcast_ref::<Decimal128Array>() {
                values.validate_decimal_precision(38)?;
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketTick {
    pub symbol: String,
    pub bid: i128,
    pub ask: i128,
    pub mid: i128,
    pub event_ts: i64,
    pub ingest_ts: i64,
}
pub fn market_tick_batch(rows: &[MarketTick]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.symbol.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.bid)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.ask)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.mid)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
    ];
    let batch = RecordBatch::try_new(Relation::MarketTicks.schema(), columns)?;
    Relation::MarketTicks.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillEvent {
    pub trade_id: String,
    pub book_id: String,
    pub symbol: String,
    pub side: i8,
    pub qty: i128,
    pub price: i128,
    pub ccy: String,
    pub event_ts: i64,
    pub ingest_ts: i64,
    pub weight: i64,
}
pub fn fill_event_batch(rows: &[FillEvent]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.trade_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.book_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.symbol.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int8Array::from(
            rows.iter().map(|r| Some(r.side)).collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.qty)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.price)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| Some(r.weight)).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(Relation::Fills.schema(), columns)?;
    Relation::Fills.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefHierarchy {
    pub book_id: String,
    pub pm_id: String,
    pub strategy: String,
    pub desk: String,
    pub event_ts: i64,
    pub ingest_ts: i64,
    pub weight: i64,
}
pub fn ref_hierarchy_batch(rows: &[RefHierarchy]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.book_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.pm_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.strategy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.desk.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| Some(r.weight)).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(Relation::RefBooks.schema(), columns)?;
    Relation::RefBooks.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefFx {
    pub ccy: String,
    pub base_ccy: String,
    pub rate: i128,
    pub event_ts: i64,
    pub ingest_ts: i64,
    pub weight: i64,
}
pub fn ref_fx_batch(rows: &[RefFx]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.base_ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.rate)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| Some(r.weight)).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(Relation::RefFx.schema(), columns)?;
    Relation::RefFx.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefLimit {
    pub limit_id: String,
    pub level: i8,
    pub book_id: Option<String>,
    pub pm_id: Option<String>,
    pub strategy: Option<String>,
    pub desk: String,
    pub base_ccy: String,
    pub max_gross: Option<i128>,
    pub max_abs_net: Option<i128>,
    pub max_drawdown: Option<i128>,
    pub event_ts: i64,
    pub ingest_ts: i64,
    pub weight: i64,
}
pub fn ref_limit_batch(rows: &[RefLimit]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.limit_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int8Array::from(
            rows.iter().map(|r| Some(r.level)).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.book_id.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.pm_id.as_deref()).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.strategy.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.desk.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.base_ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.max_gross).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.max_abs_net).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.max_drawdown).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| Some(r.weight)).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(Relation::RefLimits.schema(), columns)?;
    Relation::RefLimits.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivePosition {
    pub book_id: String,
    pub symbol: String,
    pub ccy: String,
    pub base_ccy: String,
    pub net_qty: i128,
    pub vwap_cost: Option<i128>,
    pub realized_pnl: i128,
    pub unrealized_pnl: Option<i128>,
    pub mark_price: Option<i128>,
    pub realized_pnl_base: Option<i128>,
    pub unrealized_pnl_base: Option<i128>,
    pub gross_exposure: Option<i128>,
    pub net_exposure: Option<i128>,
    pub event_ts: i64,
    pub ingest_ts: i64,
}
pub fn live_position_batch(rows: &[LivePosition]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.book_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.symbol.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.base_ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.net_qty)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.vwap_cost).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(
                rows.iter()
                    .map(|r| Some(r.realized_pnl))
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.unrealized_pnl).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.mark_price).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.realized_pnl_base).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(
                rows.iter()
                    .map(|r| r.unrealized_pnl_base)
                    .collect::<Vec<_>>(),
            )
            .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.gross_exposure).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.net_exposure).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
    ];
    let batch = RecordBatch::try_new(Relation::LivePositions.schema(), columns)?;
    Relation::LivePositions.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookPnl {
    pub level: i8,
    pub book_id: Option<String>,
    pub pm_id: Option<String>,
    pub strategy: Option<String>,
    pub desk: String,
    pub base_ccy: String,
    pub realized_pnl: Option<i128>,
    pub unrealized_pnl: Option<i128>,
    pub gross_exposure: Option<i128>,
    pub net_exposure: Option<i128>,
    pub drawdown: Option<i128>,
    pub event_ts: i64,
    pub ingest_ts: i64,
}
pub fn book_pnl_batch(rows: &[BookPnl]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(
            rows.iter().map(|r| Some(r.level)).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.book_id.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.pm_id.as_deref()).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.strategy.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.desk.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.base_ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.realized_pnl).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.unrealized_pnl).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.gross_exposure).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.net_exposure).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| r.drawdown).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
    ];
    let batch = RecordBatch::try_new(Relation::BookPnlRollup.schema(), columns)?;
    Relation::BookPnlRollup.validate(&batch)?;
    Ok(batch)
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LimitBreach {
    pub limit_id: String,
    pub metric: i8,
    pub level: i8,
    pub book_id: Option<String>,
    pub pm_id: Option<String>,
    pub strategy: Option<String>,
    pub desk: String,
    pub base_ccy: String,
    pub observed: i128,
    pub threshold: i128,
    pub event_ts: i64,
    pub ingest_ts: i64,
}
pub fn limit_breach_batch(rows: &[LimitBreach]) -> Result<RecordBatch, ArrowError> {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.limit_id.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int8Array::from(
            rows.iter().map(|r| Some(r.metric)).collect::<Vec<_>>(),
        )),
        Arc::new(Int8Array::from(
            rows.iter().map(|r| Some(r.level)).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.book_id.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter().map(|r| r.pm_id.as_deref()).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| r.strategy.as_deref())
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.desk.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(
            rows.iter()
                .map(|r| Some(r.base_ccy.as_str()))
                .collect::<Vec<_>>(),
        )),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.observed)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            Decimal128Array::from(rows.iter().map(|r| Some(r.threshold)).collect::<Vec<_>>())
                .with_precision_and_scale(38, 8)?,
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.event_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampMicrosecondArray::from(
                rows.iter().map(|r| Some(r.ingest_ts)).collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
    ];
    let batch = RecordBatch::try_new(Relation::LimitBreaches.schema(), columns)?;
    Relation::LimitBreaches.validate(&batch)?;
    Ok(batch)
}
