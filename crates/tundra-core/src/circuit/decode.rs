//! Decodes validated source batches while retaining replay identity.
use crate::{
    checkpoint::SourcePartition,
    pipeline::PipelineError,
    schema::{FillEvent, MarketTick, RefFx, RefHierarchy, RefLimit, Relation},
    source::FeedBatch,
};
use arrow::{
    array::{
        Array, Decimal128Array, Int64Array, Int8Array, StringArray, TimestampMicrosecondArray,
    },
    record_batch::RecordBatch,
};
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Fact {
    pub(super) partition: SourcePartition,
    pub(super) offset: i64,
    pub(super) row_index: usize,
    pub(super) event_ts: i64,
    pub(super) ingest_ts: i64,
    pub(super) body: FactBody,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FactBody {
    MarketTick(MarketTick),
    Fill(FillEvent),
    RefHierarchy(RefHierarchy),
    RefFx(RefFx),
    RefLimit(RefLimit),
}
fn column<T: Array + 'static>(batch: &RecordBatch, index: usize) -> Result<&T, PipelineError> {
    batch
        .columns()
        .get(index)
        .and_then(|column| column.as_any().downcast_ref::<T>())
        .ok_or_else(|| {
            PipelineError::Arrow(arrow::error::ArrowError::SchemaError(format!(
                "invalid column at index {index}"
            )))
        })
}
pub(super) fn decode(feed: &FeedBatch) -> Result<Vec<Fact>, PipelineError> {
    match feed.relation {
        Relation::MarketTicks
        | Relation::Fills
        | Relation::RefBooks
        | Relation::RefFx
        | Relation::RefLimits => {}
        other => {
            return Err(PipelineError::Invalid(format!(
                "unsupported input relation {}",
                other.name()
            )))
        }
    };
    feed.relation.validate(&feed.batch)?;
    let mut facts = Vec::with_capacity(feed.batch.num_rows());
    match feed.relation {
        Relation::MarketTicks => {
            let symbol = column::<StringArray>(&feed.batch, 0)?;
            let bid = column::<Decimal128Array>(&feed.batch, 1)?;
            let ask = column::<Decimal128Array>(&feed.batch, 2)?;
            let mid = column::<Decimal128Array>(&feed.batch, 3)?;
            let event_ts = column::<TimestampMicrosecondArray>(&feed.batch, 4)?;
            let ingest_ts = column::<TimestampMicrosecondArray>(&feed.batch, 5)?;
            for row_index in 0..feed.batch.num_rows() {
                let row = MarketTick {
                    symbol: symbol.value(row_index).to_owned(),
                    bid: bid.value(row_index),
                    ask: ask.value(row_index),
                    mid: mid.value(row_index),
                    event_ts: event_ts.value(row_index),
                    ingest_ts: ingest_ts.value(row_index),
                };
                facts.push(Fact {
                    partition: feed.partition.clone(),
                    offset: feed.offset,
                    row_index,
                    event_ts: row.event_ts,
                    ingest_ts: row.ingest_ts,
                    body: FactBody::MarketTick(row),
                });
            }
        }
        Relation::Fills => {
            let trade_id = column::<StringArray>(&feed.batch, 0)?;
            let book_id = column::<StringArray>(&feed.batch, 1)?;
            let symbol = column::<StringArray>(&feed.batch, 2)?;
            let side = column::<Int8Array>(&feed.batch, 3)?;
            let qty = column::<Decimal128Array>(&feed.batch, 4)?;
            let price = column::<Decimal128Array>(&feed.batch, 5)?;
            let ccy = column::<StringArray>(&feed.batch, 6)?;
            let event_ts = column::<TimestampMicrosecondArray>(&feed.batch, 7)?;
            let ingest_ts = column::<TimestampMicrosecondArray>(&feed.batch, 8)?;
            let weight = column::<Int64Array>(&feed.batch, 9)?;
            for row_index in 0..feed.batch.num_rows() {
                let row = FillEvent {
                    trade_id: trade_id.value(row_index).to_owned(),
                    book_id: book_id.value(row_index).to_owned(),
                    symbol: symbol.value(row_index).to_owned(),
                    side: side.value(row_index),
                    qty: qty.value(row_index),
                    price: price.value(row_index),
                    ccy: ccy.value(row_index).to_owned(),
                    event_ts: event_ts.value(row_index),
                    ingest_ts: ingest_ts.value(row_index),
                    weight: weight.value(row_index),
                };
                facts.push(Fact {
                    partition: feed.partition.clone(),
                    offset: feed.offset,
                    row_index,
                    event_ts: row.event_ts,
                    ingest_ts: row.ingest_ts,
                    body: FactBody::Fill(row),
                });
            }
        }
        Relation::RefBooks => {
            let book_id = column::<StringArray>(&feed.batch, 0)?;
            let pm_id = column::<StringArray>(&feed.batch, 1)?;
            let strategy = column::<StringArray>(&feed.batch, 2)?;
            let desk = column::<StringArray>(&feed.batch, 3)?;
            let event_ts = column::<TimestampMicrosecondArray>(&feed.batch, 4)?;
            let ingest_ts = column::<TimestampMicrosecondArray>(&feed.batch, 5)?;
            let weight = column::<Int64Array>(&feed.batch, 6)?;
            for row_index in 0..feed.batch.num_rows() {
                let row = RefHierarchy {
                    book_id: book_id.value(row_index).to_owned(),
                    pm_id: pm_id.value(row_index).to_owned(),
                    strategy: strategy.value(row_index).to_owned(),
                    desk: desk.value(row_index).to_owned(),
                    event_ts: event_ts.value(row_index),
                    ingest_ts: ingest_ts.value(row_index),
                    weight: weight.value(row_index),
                };
                facts.push(Fact {
                    partition: feed.partition.clone(),
                    offset: feed.offset,
                    row_index,
                    event_ts: row.event_ts,
                    ingest_ts: row.ingest_ts,
                    body: FactBody::RefHierarchy(row),
                });
            }
        }
        Relation::RefFx => {
            let ccy = column::<StringArray>(&feed.batch, 0)?;
            let base_ccy = column::<StringArray>(&feed.batch, 1)?;
            let rate = column::<Decimal128Array>(&feed.batch, 2)?;
            let event_ts = column::<TimestampMicrosecondArray>(&feed.batch, 3)?;
            let ingest_ts = column::<TimestampMicrosecondArray>(&feed.batch, 4)?;
            let weight = column::<Int64Array>(&feed.batch, 5)?;
            for row_index in 0..feed.batch.num_rows() {
                let row = RefFx {
                    ccy: ccy.value(row_index).to_owned(),
                    base_ccy: base_ccy.value(row_index).to_owned(),
                    rate: rate.value(row_index),
                    event_ts: event_ts.value(row_index),
                    ingest_ts: ingest_ts.value(row_index),
                    weight: weight.value(row_index),
                };
                facts.push(Fact {
                    partition: feed.partition.clone(),
                    offset: feed.offset,
                    row_index,
                    event_ts: row.event_ts,
                    ingest_ts: row.ingest_ts,
                    body: FactBody::RefFx(row),
                });
            }
        }
        Relation::RefLimits => {
            let limit_id = column::<StringArray>(&feed.batch, 0)?;
            let level = column::<Int8Array>(&feed.batch, 1)?;
            let book_id = column::<StringArray>(&feed.batch, 2)?;
            let pm_id = column::<StringArray>(&feed.batch, 3)?;
            let strategy = column::<StringArray>(&feed.batch, 4)?;
            let desk = column::<StringArray>(&feed.batch, 5)?;
            let base_ccy = column::<StringArray>(&feed.batch, 6)?;
            let max_gross = column::<Decimal128Array>(&feed.batch, 7)?;
            let max_abs_net = column::<Decimal128Array>(&feed.batch, 8)?;
            let max_drawdown = column::<Decimal128Array>(&feed.batch, 9)?;
            let event_ts = column::<TimestampMicrosecondArray>(&feed.batch, 10)?;
            let ingest_ts = column::<TimestampMicrosecondArray>(&feed.batch, 11)?;
            let weight = column::<Int64Array>(&feed.batch, 12)?;
            for row_index in 0..feed.batch.num_rows() {
                let row = RefLimit {
                    limit_id: limit_id.value(row_index).to_owned(),
                    level: level.value(row_index),
                    book_id: (!book_id.is_null(row_index))
                        .then(|| book_id.value(row_index).to_owned()),
                    pm_id: (!pm_id.is_null(row_index)).then(|| pm_id.value(row_index).to_owned()),
                    strategy: (!strategy.is_null(row_index))
                        .then(|| strategy.value(row_index).to_owned()),
                    desk: desk.value(row_index).to_owned(),
                    base_ccy: base_ccy.value(row_index).to_owned(),
                    max_gross: (!max_gross.is_null(row_index)).then(|| max_gross.value(row_index)),
                    max_abs_net: (!max_abs_net.is_null(row_index))
                        .then(|| max_abs_net.value(row_index)),
                    max_drawdown: (!max_drawdown.is_null(row_index))
                        .then(|| max_drawdown.value(row_index)),
                    event_ts: event_ts.value(row_index),
                    ingest_ts: ingest_ts.value(row_index),
                    weight: weight.value(row_index),
                };
                facts.push(Fact {
                    partition: feed.partition.clone(),
                    offset: feed.offset,
                    row_index,
                    event_ts: row.event_ts,
                    ingest_ts: row.ingest_ts,
                    body: FactBody::RefLimit(row),
                });
            }
        }
        _ => return Err(PipelineError::Invalid("unsupported input relation".into())),
    }
    Ok(facts)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{
        fill_event_batch, market_tick_batch, ref_fx_batch, ref_hierarchy_batch, ref_limit_batch,
    };

    fn feed(relation: Relation, batch: RecordBatch) -> FeedBatch {
        FeedBatch {
            partition: SourcePartition {
                topic: "prices".into(),
                partition: 3,
            },
            offset: 42,
            relation,
            batch,
        }
    }
    #[test]
    fn market_and_fill_preserve_order_and_identity() {
        let ticks = [
            MarketTick {
                symbol: "ABC".into(),
                bid: 10,
                ask: 14,
                mid: 12,
                event_ts: 9,
                ingest_ts: 11,
            },
            MarketTick {
                symbol: "XYZ".into(),
                bid: 20,
                ask: 24,
                mid: 22,
                event_ts: 4,
                ingest_ts: 13,
            },
        ];
        let batch = feed(Relation::MarketTicks, market_tick_batch(&ticks).unwrap());
        let decoded = decode(&batch).unwrap();
        assert_eq!(decoded.len(), 2);
        for (index, fact) in decoded.iter().enumerate() {
            assert_eq!(fact.partition, batch.partition);
            assert_eq!(fact.offset, 42);
            assert_eq!(fact.row_index, index);
            assert_eq!(fact.event_ts, ticks[index].event_ts);
            assert_eq!(fact.ingest_ts, ticks[index].ingest_ts);
            assert_eq!(fact.body, FactBody::MarketTick(ticks[index].clone()));
        }
        let fill = FillEvent {
            trade_id: "trade".into(),
            book_id: "book".into(),
            symbol: "ABC".into(),
            side: -1,
            qty: 123,
            price: 234,
            ccy: "EUR".into(),
            event_ts: -5,
            ingest_ts: 10,
            weight: -1,
        };
        let decoded = decode(&feed(
            Relation::Fills,
            fill_event_batch(std::slice::from_ref(&fill)).unwrap(),
        ))
        .unwrap();
        assert_eq!(decoded[0].body, FactBody::Fill(fill));
    }
    #[test]
    fn reference_rows_preserve_nullable_fields() {
        let limit = RefLimit {
            limit_id: "L".into(),
            level: 2,
            book_id: None,
            pm_id: Some("p".into()),
            strategy: None,
            desk: "d".into(),
            base_ccy: "USD".into(),
            max_gross: Some(100),
            max_abs_net: None,
            max_drawdown: Some(0),
            event_ts: 8,
            ingest_ts: 9,
            weight: -1,
        };
        let decoded = decode(&feed(
            Relation::RefLimits,
            ref_limit_batch(std::slice::from_ref(&limit)).unwrap(),
        ))
        .unwrap();
        assert_eq!(decoded[0].body, FactBody::RefLimit(limit));
        let hierarchy = RefHierarchy {
            book_id: "b".into(),
            pm_id: "p".into(),
            strategy: "s".into(),
            desk: "d".into(),
            event_ts: 1,
            ingest_ts: 2,
            weight: 1,
        };
        let decoded = decode(&feed(
            Relation::RefBooks,
            ref_hierarchy_batch(std::slice::from_ref(&hierarchy)).unwrap(),
        ))
        .unwrap();
        assert_eq!(decoded[0].body, FactBody::RefHierarchy(hierarchy));
        let fx = RefFx {
            ccy: "EUR".into(),
            base_ccy: "USD".into(),
            rate: 123,
            event_ts: 3,
            ingest_ts: 4,
            weight: -1,
        };
        let decoded = decode(&feed(
            Relation::RefFx,
            ref_fx_batch(std::slice::from_ref(&fx)).unwrap(),
        ))
        .unwrap();
        assert_eq!(decoded[0].body, FactBody::RefFx(fx));
    }
    #[test]
    fn rejects_wrong_schema_and_output_relations() {
        let batch = market_tick_batch(&[]).unwrap();
        assert!(matches!(
            decode(&feed(Relation::Fills, batch.clone())),
            Err(PipelineError::Arrow(_))
        ));
        assert!(matches!(
            decode(&feed(Relation::LivePositions, batch)),
            Err(PipelineError::Invalid(_))
        ));
    }
}
