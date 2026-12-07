//! Financial dataflow implementation.
mod decode;
mod engine;
mod risk;

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Arc,
};

use arrow::{
    array::{Array, ArrayRef, Int64Array, Int8Array, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use dbsp::utils::{Tup2, Tup3, Tup5};
use decode::{Fact, FactBody};
use engine::{Engine, PositionKey, Trade, TradeGroup};
use risk::Scope;

use crate::{
    checkpoint::SourcePartition,
    finance::{multiply, AverageCost, FinanceError},
    pipeline::PipelineError,
    schema::{
        book_pnl_batch, fill_event_batch, limit_breach_batch, live_position_batch,
        market_tick_batch, ref_fx_batch, ref_hierarchy_batch, ref_limit_batch, BookPnl, FillEvent,
        LimitBreach, LivePosition, MarketTick, RefFx, RefHierarchy, RefLimit, Relation,
    },
    source::FeedBatch,
};

const SCALE: i128 = 100_000_000;
const MICROS_PER_DAY: i64 = 86_400 * 1_000_000;

const HYDRATION_MARKET_TICKS: &str = "market_ticks";
const HYDRATION_PENDING_FILLS: &str = "pending_fills";
const HYDRATION_REF_BOOKS: &str = "ref_books";
const HYDRATION_REF_FX: &str = "ref_fx";
const HYDRATION_REF_LIMITS: &str = "ref_limits";
const HYDRATION_FILL_INGEST: &str = "fill_ingest";
const HYDRATION_DRAWDOWN_PEAKS: &str = "drawdown_peaks";

type MaterializedViews = (Vec<LivePosition>, Vec<BookPnl>, Vec<LimitBreach>);

#[derive(Debug, Clone)]
struct Sequenced<T> {
    row: T,
    seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BookVersionKey {
    book_id: String,
    pm_id: String,
    strategy: String,
    desk: String,
    event_ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FxVersionKey {
    ccy: String,
    base_ccy: String,
    rate: i128,
    event_ts: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct LimitVersionKey {
    limit_id: String,
    level: i8,
    book_id: Option<String>,
    pm_id: Option<String>,
    strategy: Option<String>,
    desk: String,
    base_ccy: String,
    max_gross: Option<i128>,
    max_abs_net: Option<i128>,
    max_drawdown: Option<i128>,
    event_ts: i64,
}

pub(crate) struct FinanceCircuit {
    base_ccy: String,
    engine: Engine,
    active_groups: BTreeMap<PositionKey, TradeGroup>,
    pending_fills: Vec<FillEvent>,
    fill_ingest: BTreeMap<(PositionKey, Trade), Vec<i64>>,
    ticks: Vec<Sequenced<MarketTick>>,
    ref_books: Vec<Sequenced<RefHierarchy>>,
    ref_fx: Vec<Sequenced<RefFx>>,
    ref_limits: Vec<Sequenced<RefLimit>>,
    peaks: BTreeMap<Scope, (i64, i128)>,
    next_seq: u64,
    last_event_cutoff: i64,
    last_ingest_cutoff: i64,
}

fn hydration_partition() -> SourcePartition {
    SourcePartition {
        topic: "__hydration__".into(),
        partition: 0,
    }
}

fn fill_ingest_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("book_id", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("ccy", DataType::Utf8, false),
        Field::new("event_ts", DataType::Int64, false),
        Field::new("trade_id", DataType::Utf8, false),
        Field::new("side", DataType::Int8, false),
        Field::new("qty_hi", DataType::Int64, false),
        Field::new("qty_lo", DataType::Int64, false),
        Field::new("price_hi", DataType::Int64, false),
        Field::new("price_lo", DataType::Int64, false),
        Field::new("ingest_ts", DataType::Int64, false),
    ]))
}

fn drawdown_peaks_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("level", DataType::Int8, false),
        Field::new("book_id", DataType::Utf8, true),
        Field::new("pm_id", DataType::Utf8, true),
        Field::new("strategy", DataType::Utf8, true),
        Field::new("desk", DataType::Utf8, false),
        Field::new("session_day", DataType::Int64, false),
        Field::new("peak_hi", DataType::Int64, false),
        Field::new("peak_lo", DataType::Int64, false),
    ]))
}

fn split_i128(v: i128) -> (i64, i64) {
    ((v >> 64) as i64, v as u64 as i64)
}

fn join_i128(hi: i64, lo: i64) -> i128 {
    ((hi as i128) << 64) | ((lo as u64) as i128)
}

fn col<T: Array + 'static>(batch: &RecordBatch, idx: usize) -> Result<&T, PipelineError> {
    batch
        .columns()
        .get(idx)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| PipelineError::Invalid(format!("invalid hydration column at index {idx}")))
}

fn decode_relation_batches(
    batches: &[RecordBatch],
    relation: Relation,
) -> Result<Vec<Fact>, PipelineError> {
    let mut facts = Vec::new();
    for (idx, batch) in batches.iter().enumerate() {
        let feed = FeedBatch {
            partition: hydration_partition(),
            offset: idx as i64,
            relation,
            batch: batch.clone(),
        };
        facts.extend(decode::decode(&feed)?);
    }
    Ok(facts)
}

fn encode_fill_ingest(
    fill_ingest: &BTreeMap<(PositionKey, Trade), Vec<i64>>,
) -> Result<RecordBatch, PipelineError> {
    let mut book_ids = Vec::new();
    let mut symbols = Vec::new();
    let mut ccys = Vec::new();
    let mut event_tss = Vec::new();
    let mut trade_ids = Vec::new();
    let mut sides = Vec::new();
    let mut qty_his = Vec::new();
    let mut qty_los = Vec::new();
    let mut price_his = Vec::new();
    let mut price_los = Vec::new();
    let mut ingest_tss = Vec::new();

    for ((key, trade), times) in fill_ingest {
        for &ingest_ts in times {
            book_ids.push(key.0.as_str());
            symbols.push(key.1.as_str());
            ccys.push(key.2.as_str());
            event_tss.push(trade.0);
            trade_ids.push(trade.1.as_str());
            sides.push(trade.2);
            let (q_hi, q_lo) = split_i128(trade.3);
            qty_his.push(q_hi);
            qty_los.push(q_lo);
            let (p_hi, p_lo) = split_i128(trade.4);
            price_his.push(p_hi);
            price_los.push(p_lo);
            ingest_tss.push(ingest_ts);
        }
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(book_ids)),
        Arc::new(StringArray::from(symbols)),
        Arc::new(StringArray::from(ccys)),
        Arc::new(Int64Array::from(event_tss)),
        Arc::new(StringArray::from(trade_ids)),
        Arc::new(Int8Array::from(sides)),
        Arc::new(Int64Array::from(qty_his)),
        Arc::new(Int64Array::from(qty_los)),
        Arc::new(Int64Array::from(price_his)),
        Arc::new(Int64Array::from(price_los)),
        Arc::new(Int64Array::from(ingest_tss)),
    ];
    Ok(RecordBatch::try_new(fill_ingest_schema(), columns)?)
}

fn decode_fill_ingest(
    batches: &[RecordBatch],
) -> Result<BTreeMap<(PositionKey, Trade), Vec<i64>>, PipelineError> {
    let mut map: BTreeMap<(PositionKey, Trade), Vec<i64>> = BTreeMap::new();
    let expected = fill_ingest_schema();
    for batch in batches {
        if batch.schema().as_ref() != expected.as_ref() {
            return Err(PipelineError::Invalid("invalid fill_ingest schema".into()));
        }
        let book_id = col::<StringArray>(batch, 0)?;
        let symbol = col::<StringArray>(batch, 1)?;
        let ccy = col::<StringArray>(batch, 2)?;
        let event_ts = col::<Int64Array>(batch, 3)?;
        let trade_id = col::<StringArray>(batch, 4)?;
        let side = col::<Int8Array>(batch, 5)?;
        let qty_hi = col::<Int64Array>(batch, 6)?;
        let qty_lo = col::<Int64Array>(batch, 7)?;
        let price_hi = col::<Int64Array>(batch, 8)?;
        let price_lo = col::<Int64Array>(batch, 9)?;
        let ingest_ts = col::<Int64Array>(batch, 10)?;
        for i in 0..batch.num_rows() {
            let key = Tup3(
                book_id.value(i).to_owned(),
                symbol.value(i).to_owned(),
                ccy.value(i).to_owned(),
            );
            let trade = Tup5(
                event_ts.value(i),
                trade_id.value(i).to_owned(),
                side.value(i),
                join_i128(qty_hi.value(i), qty_lo.value(i)),
                join_i128(price_hi.value(i), price_lo.value(i)),
            );
            map.entry((key, trade))
                .or_default()
                .push(ingest_ts.value(i));
        }
    }
    Ok(map)
}

fn encode_drawdown_peaks(
    peaks: &BTreeMap<Scope, (i64, i128)>,
) -> Result<RecordBatch, PipelineError> {
    let mut levels = Vec::with_capacity(peaks.len());
    let mut book_ids = Vec::with_capacity(peaks.len());
    let mut pm_ids = Vec::with_capacity(peaks.len());
    let mut strategies = Vec::with_capacity(peaks.len());
    let mut desks = Vec::with_capacity(peaks.len());
    let mut days = Vec::with_capacity(peaks.len());
    let mut peak_his = Vec::with_capacity(peaks.len());
    let mut peak_los = Vec::with_capacity(peaks.len());

    for (scope, &(day, peak)) in peaks {
        levels.push(scope.level);
        book_ids.push(scope.book_id.as_deref());
        pm_ids.push(scope.pm_id.as_deref());
        strategies.push(scope.strategy.as_deref());
        desks.push(scope.desk.as_str());
        days.push(day);
        let (hi, lo) = split_i128(peak);
        peak_his.push(hi);
        peak_los.push(lo);
    }

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int8Array::from(levels)),
        Arc::new(StringArray::from(book_ids)),
        Arc::new(StringArray::from(pm_ids)),
        Arc::new(StringArray::from(strategies)),
        Arc::new(StringArray::from(desks)),
        Arc::new(Int64Array::from(days)),
        Arc::new(Int64Array::from(peak_his)),
        Arc::new(Int64Array::from(peak_los)),
    ];
    Ok(RecordBatch::try_new(drawdown_peaks_schema(), columns)?)
}

fn decode_drawdown_peaks(
    batches: &[RecordBatch],
) -> Result<BTreeMap<Scope, (i64, i128)>, PipelineError> {
    let mut peaks = BTreeMap::new();
    let expected = drawdown_peaks_schema();
    for batch in batches {
        if batch.schema().as_ref() != expected.as_ref() {
            return Err(PipelineError::Invalid(
                "invalid drawdown_peaks schema".into(),
            ));
        }
        let level = col::<Int8Array>(batch, 0)?;
        let book_id = col::<StringArray>(batch, 1)?;
        let pm_id = col::<StringArray>(batch, 2)?;
        let strategy = col::<StringArray>(batch, 3)?;
        let desk = col::<StringArray>(batch, 4)?;
        let session_day = col::<Int64Array>(batch, 5)?;
        let peak_hi = col::<Int64Array>(batch, 6)?;
        let peak_lo = col::<Int64Array>(batch, 7)?;
        for i in 0..batch.num_rows() {
            let scope = Scope {
                level: level.value(i),
                book_id: (!book_id.is_null(i)).then(|| book_id.value(i).to_owned()),
                pm_id: (!pm_id.is_null(i)).then(|| pm_id.value(i).to_owned()),
                strategy: (!strategy.is_null(i)).then(|| strategy.value(i).to_owned()),
                desk: desk.value(i).to_owned(),
            };
            let day = session_day.value(i);
            let peak = join_i128(peak_hi.value(i), peak_lo.value(i));
            peaks.insert(scope, (day, peak));
        }
    }
    Ok(peaks)
}

impl FinanceCircuit {
    pub(crate) fn open(
        base_ccy: &str,
        storage_path: &Path,
        snapshot_id: Option<&str>,
        hydration: Option<&BTreeMap<String, Vec<RecordBatch>>>,
        initial_cutoffs: (i64, i64),
    ) -> Result<Self, PipelineError> {
        if base_ccy.trim().is_empty() {
            return Err(PipelineError::Invalid(
                "base currency must be nonempty".into(),
            ));
        }
        let mut engine = Engine::open(storage_path, snapshot_id)?;
        let mut active_groups = BTreeMap::new();
        if snapshot_id.is_some() {
            for (key, group, weight) in engine.snapshot_groups()? {
                if weight > 0 {
                    active_groups.insert(key, group);
                }
            }
        }

        let mut next_seq: u64 = 0;
        let mut ticks = Vec::new();
        let mut pending_fills = Vec::new();
        let mut ref_books = Vec::new();
        let mut ref_fx = Vec::new();
        let mut ref_limits = Vec::new();
        let mut fill_ingest = BTreeMap::new();
        let mut peaks = BTreeMap::new();

        if let Some(state) = hydration {
            if let Some(batches) = state.get(HYDRATION_MARKET_TICKS) {
                for fact in decode_relation_batches(batches, Relation::MarketTicks)? {
                    if let FactBody::MarketTick(row) = fact.body {
                        ticks.push(Sequenced { row, seq: next_seq });
                        next_seq = next_seq.saturating_add(1);
                    }
                }
            }
            if let Some(batches) = state.get(HYDRATION_PENDING_FILLS) {
                for fact in decode_relation_batches(batches, Relation::Fills)? {
                    if let FactBody::Fill(row) = fact.body {
                        pending_fills.push(row);
                    }
                }
            }
            if let Some(batches) = state.get(HYDRATION_REF_BOOKS) {
                for fact in decode_relation_batches(batches, Relation::RefBooks)? {
                    if let FactBody::RefHierarchy(row) = fact.body {
                        ref_books.push(Sequenced { row, seq: next_seq });
                        next_seq = next_seq.saturating_add(1);
                    }
                }
            }
            if let Some(batches) = state.get(HYDRATION_REF_FX) {
                for fact in decode_relation_batches(batches, Relation::RefFx)? {
                    if let FactBody::RefFx(row) = fact.body {
                        ref_fx.push(Sequenced { row, seq: next_seq });
                        next_seq = next_seq.saturating_add(1);
                    }
                }
            }
            if let Some(batches) = state.get(HYDRATION_REF_LIMITS) {
                for fact in decode_relation_batches(batches, Relation::RefLimits)? {
                    if let FactBody::RefLimit(row) = fact.body {
                        ref_limits.push(Sequenced { row, seq: next_seq });
                        next_seq = next_seq.saturating_add(1);
                    }
                }
            }
            if let Some(batches) = state.get(HYDRATION_FILL_INGEST) {
                fill_ingest = decode_fill_ingest(batches)?;
            }
            if let Some(batches) = state.get(HYDRATION_DRAWDOWN_PEAKS) {
                peaks = decode_drawdown_peaks(batches)?;
            }
        }

        Ok(Self {
            base_ccy: base_ccy.to_owned(),
            engine,
            active_groups,
            pending_fills,
            fill_ingest,
            ticks,
            ref_books,
            ref_fx,
            ref_limits,
            peaks,
            next_seq,
            last_event_cutoff: initial_cutoffs.0,
            last_ingest_cutoff: initial_cutoffs.1,
        })
    }

    pub(crate) fn advance(
        &mut self,
        batch: Option<&FeedBatch>,
        event_cutoff: i64,
        ingest_cutoff: i64,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError> {
        let mut has_correction = false;

        if !has_correction {
            let became_visible = |event_ts: i64, ingest_ts: i64| {
                event_ts <= self.last_event_cutoff
                    && ingest_ts > self.last_ingest_cutoff
                    && ingest_ts <= ingest_cutoff
            };
            if self
                .ticks
                .iter()
                .any(|s| became_visible(s.row.event_ts, s.row.ingest_ts))
                || self
                    .ref_books
                    .iter()
                    .any(|s| became_visible(s.row.event_ts, s.row.ingest_ts))
                || self
                    .ref_fx
                    .iter()
                    .any(|s| became_visible(s.row.event_ts, s.row.ingest_ts))
            {
                has_correction = true;
            }
        }

        if let Some(feed) = batch {
            for fact in decode::decode(feed)? {
                let seq = self.next_seq;
                self.next_seq = self
                    .next_seq
                    .checked_add(1)
                    .ok_or_else(|| PipelineError::Invalid("fact sequence overflow".into()))?;
                match fact.body {
                    FactBody::MarketTick(row) => {
                        if row.event_ts <= self.last_event_cutoff && row.ingest_ts <= ingest_cutoff
                        {
                            has_correction = true;
                        }
                        self.ticks.push(Sequenced { row, seq });
                    }
                    FactBody::Fill(row) => {
                        self.pending_fills.push(row);
                    }
                    FactBody::RefHierarchy(row) => {
                        if (row.weight < 0 || row.event_ts <= self.last_event_cutoff)
                            && row.event_ts <= event_cutoff
                            && row.ingest_ts <= ingest_cutoff
                        {
                            has_correction = true;
                        }
                        self.ref_books.push(Sequenced { row, seq });
                    }
                    FactBody::RefFx(row) => {
                        if (row.weight < 0 || row.event_ts <= self.last_event_cutoff)
                            && row.event_ts <= event_cutoff
                            && row.ingest_ts <= ingest_cutoff
                        {
                            has_correction = true;
                        }
                        self.ref_fx.push(Sequenced { row, seq });
                    }
                    FactBody::RefLimit(row) => {
                        self.ref_limits.push(Sequenced { row, seq });
                    }
                }
            }
        }

        let mut ready_fills = Vec::new();
        let mut still_pending = Vec::new();
        for fill in self.pending_fills.drain(..) {
            if fill.event_ts <= event_cutoff && fill.ingest_ts <= ingest_cutoff {
                ready_fills.push(fill);
            } else {
                still_pending.push(fill);
            }
        }
        self.pending_fills = still_pending;

        if !ready_fills.is_empty() {
            let mut changes = Vec::with_capacity(ready_fills.len());
            for fill in ready_fills {
                if fill.weight < 0 || fill.event_ts <= self.last_event_cutoff {
                    has_correction = true;
                }
                let key = Tup3(fill.book_id, fill.symbol, fill.ccy);
                let trade = Tup5(
                    fill.event_ts,
                    fill.trade_id,
                    fill.side,
                    fill.qty,
                    fill.price,
                );
                let map_key = (key.clone(), trade.clone());
                if fill.weight > 0 {
                    let entry = self.fill_ingest.entry(map_key).or_default();
                    for _ in 0..fill.weight {
                        entry.push(fill.ingest_ts);
                    }
                } else if fill.weight < 0 {
                    if let Some(times) = self.fill_ingest.get_mut(&map_key) {
                        for _ in 0..fill.weight.saturating_abs() {
                            times.pop();
                        }
                        if times.is_empty() {
                            self.fill_ingest.remove(&map_key);
                        }
                    }
                }
                changes.push(Tup2(key, Tup2(trade, fill.weight)));
            }

            let deltas = self.engine.step(&mut changes)?;
            let mut removed_keys = BTreeSet::new();
            let mut updated_groups = Vec::new();
            for (key, group, weight) in deltas {
                if weight < 0 {
                    removed_keys.insert(key);
                } else if weight > 0 {
                    updated_groups.push((key, group));
                }
            }
            for key in removed_keys {
                self.active_groups.remove(&key);
            }
            for (key, group) in updated_groups {
                self.active_groups.insert(key, group);
            }
        }

        // Reject unmatched retractions rather than silently corrupting positions.
        for (key, group) in &self.active_groups {
            if let Some(bad) = group.iter().find(|entry| entry.1 < 0) {
                return Err(PipelineError::Invalid(format!(
                    "unmatched fill retraction for {} / {} trade {}",
                    key.0, key.1, bad.0 .1
                )));
            }
        }

        let (positions, rollups, breaches) =
            self.materialize(event_cutoff, ingest_cutoff, has_correction)?;

        self.last_event_cutoff = event_cutoff;
        self.last_ingest_cutoff = ingest_cutoff;

        Ok(BTreeMap::from([
            (
                Relation::LivePositions.name().to_owned(),
                vec![live_position_batch(&positions)?],
            ),
            (
                Relation::BookPnlRollup.name().to_owned(),
                vec![book_pnl_batch(&rollups)?],
            ),
            (
                Relation::LimitBreaches.name().to_owned(),
                vec![limit_breach_batch(&breaches)?],
            ),
        ]))
    }

    pub(crate) fn snapshot(&mut self) -> Result<String, PipelineError> {
        self.engine.snapshot()
    }

    pub(crate) fn export_hydration_state(
        &self,
    ) -> Result<BTreeMap<String, Vec<RecordBatch>>, PipelineError> {
        let ticks: Vec<MarketTick> = self.ticks.iter().map(|s| s.row.clone()).collect();
        let books: Vec<RefHierarchy> = self.ref_books.iter().map(|s| s.row.clone()).collect();
        let fx: Vec<RefFx> = self.ref_fx.iter().map(|s| s.row.clone()).collect();
        let limits: Vec<RefLimit> = self.ref_limits.iter().map(|s| s.row.clone()).collect();

        Ok(BTreeMap::from([
            (
                HYDRATION_MARKET_TICKS.to_owned(),
                vec![market_tick_batch(&ticks)?],
            ),
            (
                HYDRATION_PENDING_FILLS.to_owned(),
                vec![fill_event_batch(&self.pending_fills)?],
            ),
            (
                HYDRATION_REF_BOOKS.to_owned(),
                vec![ref_hierarchy_batch(&books)?],
            ),
            (HYDRATION_REF_FX.to_owned(), vec![ref_fx_batch(&fx)?]),
            (
                HYDRATION_REF_LIMITS.to_owned(),
                vec![ref_limit_batch(&limits)?],
            ),
            (
                HYDRATION_FILL_INGEST.to_owned(),
                vec![encode_fill_ingest(&self.fill_ingest)?],
            ),
            (
                HYDRATION_DRAWDOWN_PEAKS.to_owned(),
                vec![encode_drawdown_peaks(&self.peaks)?],
            ),
        ]))
    }

    fn lookup_tick(
        &self,
        symbol: &str,
        as_of_event: i64,
        ingest_cutoff: i64,
    ) -> Option<&MarketTick> {
        self.ticks
            .iter()
            .filter(|s| {
                s.row.symbol == symbol
                    && s.row.event_ts <= as_of_event
                    && s.row.ingest_ts <= ingest_cutoff
            })
            .max_by_key(|s| (s.row.event_ts, s.row.ingest_ts, s.seq))
            .map(|s| &s.row)
    }

    fn lookup_fx(
        &self,
        ccy: &str,
        as_of_event: i64,
        ingest_cutoff: i64,
    ) -> Option<(i128, i64, i64)> {
        if ccy == self.base_ccy {
            return Some((SCALE, i64::MIN, i64::MIN));
        }
        let mut versions: BTreeMap<FxVersionKey, (i64, i64, u64)> = BTreeMap::new();
        for s in &self.ref_fx {
            if s.row.ccy == ccy
                && s.row.base_ccy == self.base_ccy
                && s.row.event_ts <= as_of_event
                && s.row.ingest_ts <= ingest_cutoff
            {
                let key = FxVersionKey {
                    ccy: s.row.ccy.clone(),
                    base_ccy: s.row.base_ccy.clone(),
                    rate: s.row.rate,
                    event_ts: s.row.event_ts,
                };
                let entry = versions.entry(key).or_insert((0, i64::MIN, 0));
                entry.0 = entry.0.saturating_add(s.row.weight);
                if s.row.weight > 0 && (s.row.ingest_ts, s.seq) > (entry.1, entry.2) {
                    entry.1 = s.row.ingest_ts;
                    entry.2 = s.seq;
                }
            }
        }
        versions
            .into_iter()
            .filter(|(_, (weight, _, _))| *weight > 0)
            .max_by_key(|(k, (_, ingest, seq))| (k.event_ts, *ingest, *seq))
            .map(|(k, (_, ingest, _))| (k.rate, k.event_ts, ingest))
    }

    fn active_books(&self, as_of_event: i64, ingest_cutoff: i64) -> BTreeMap<String, RefHierarchy> {
        let mut versions: BTreeMap<BookVersionKey, (i64, i64, u64)> = BTreeMap::new();
        for s in &self.ref_books {
            if s.row.event_ts <= as_of_event && s.row.ingest_ts <= ingest_cutoff {
                let key = BookVersionKey {
                    book_id: s.row.book_id.clone(),
                    pm_id: s.row.pm_id.clone(),
                    strategy: s.row.strategy.clone(),
                    desk: s.row.desk.clone(),
                    event_ts: s.row.event_ts,
                };
                let entry = versions.entry(key).or_insert((0, i64::MIN, 0));
                entry.0 = entry.0.saturating_add(s.row.weight);
                if s.row.weight > 0 && (s.row.ingest_ts, s.seq) > (entry.1, entry.2) {
                    entry.1 = s.row.ingest_ts;
                    entry.2 = s.seq;
                }
            }
        }
        let mut best: BTreeMap<String, (i64, i64, u64, RefHierarchy)> = BTreeMap::new();
        for (k, (weight, ingest, seq)) in versions {
            if weight <= 0 {
                continue;
            }
            let row = RefHierarchy {
                book_id: k.book_id.clone(),
                pm_id: k.pm_id,
                strategy: k.strategy,
                desk: k.desk,
                event_ts: k.event_ts,
                ingest_ts: ingest,
                weight: 1,
            };
            let candidate = (k.event_ts, ingest, seq, row);
            match best.get(&k.book_id) {
                Some(existing)
                    if (existing.0, existing.1, existing.2)
                        >= (candidate.0, candidate.1, candidate.2) => {}
                _ => {
                    best.insert(k.book_id, candidate);
                }
            }
        }
        best.into_iter()
            .map(|(k, (_, _, _, row))| (k, row))
            .collect()
    }

    fn active_limits(&self, as_of_event: i64, ingest_cutoff: i64) -> Vec<RefLimit> {
        let mut versions: BTreeMap<LimitVersionKey, (i64, i64, u64)> = BTreeMap::new();
        for s in &self.ref_limits {
            if s.row.event_ts <= as_of_event && s.row.ingest_ts <= ingest_cutoff {
                let key = LimitVersionKey {
                    limit_id: s.row.limit_id.clone(),
                    level: s.row.level,
                    book_id: s.row.book_id.clone(),
                    pm_id: s.row.pm_id.clone(),
                    strategy: s.row.strategy.clone(),
                    desk: s.row.desk.clone(),
                    base_ccy: s.row.base_ccy.clone(),
                    max_gross: s.row.max_gross,
                    max_abs_net: s.row.max_abs_net,
                    max_drawdown: s.row.max_drawdown,
                    event_ts: s.row.event_ts,
                };
                let entry = versions.entry(key).or_insert((0, i64::MIN, 0));
                entry.0 = entry.0.saturating_add(s.row.weight);
                if s.row.weight > 0 && (s.row.ingest_ts, s.seq) > (entry.1, entry.2) {
                    entry.1 = s.row.ingest_ts;
                    entry.2 = s.seq;
                }
            }
        }
        let mut best: BTreeMap<String, (i64, i64, u64, RefLimit)> = BTreeMap::new();
        for (k, (weight, ingest, seq)) in versions {
            if weight <= 0 {
                continue;
            }
            let row = RefLimit {
                limit_id: k.limit_id.clone(),
                level: k.level,
                book_id: k.book_id,
                pm_id: k.pm_id,
                strategy: k.strategy,
                desk: k.desk,
                base_ccy: k.base_ccy,
                max_gross: k.max_gross,
                max_abs_net: k.max_abs_net,
                max_drawdown: k.max_drawdown,
                event_ts: k.event_ts,
                ingest_ts: ingest,
                weight: 1,
            };
            let candidate = (k.event_ts, ingest, seq, row);
            match best.get(&k.limit_id) {
                Some(existing)
                    if (existing.0, existing.1, existing.2)
                        >= (candidate.0, candidate.1, candidate.2) => {}
                _ => {
                    best.insert(k.limit_id, candidate);
                }
            }
        }
        best.into_iter().map(|(_, (_, _, _, row))| row).collect()
    }

    fn compute_positions(
        &self,
        as_of_event: i64,
        ingest_cutoff: i64,
    ) -> Result<Vec<LivePosition>, PipelineError> {
        let mut positions = Vec::new();
        for (key, group) in &self.active_groups {
            let Tup3(book_id, symbol, ccy) = key;
            let mut cost = AverageCost::default();
            let mut realized_base: Option<i128> = Some(0);
            let mut has_trades = false;
            let mut max_event = i64::MIN;
            let mut max_ingest = i64::MIN;

            for entry in group {
                let trade = &entry.0;
                let multiplicity = entry.1;
                if trade.0 > as_of_event {
                    continue;
                }
                let ingest_ts = self
                    .fill_ingest
                    .get(&(key.clone(), trade.clone()))
                    .and_then(|v| v.iter().copied().max())
                    .unwrap_or(i64::MIN);
                if ingest_ts > ingest_cutoff {
                    continue;
                }
                for _ in 0..multiplicity {
                    has_trades = true;
                    max_event = max_event.max(trade.0);
                    max_ingest = max_ingest.max(ingest_ts);
                    let prev_qty = cost.quantity;
                    let signed = if trade.2 == 1 { 1_i128 } else { -1_i128 };
                    let is_closing = prev_qty != 0 && prev_qty.signum() != signed;
                    let trade_realized = cost.execute(trade.2, trade.3, trade.4)?;
                    if is_closing {
                        match self.lookup_fx(ccy, trade.0, ingest_cutoff) {
                            Some((rate, fx_event, fx_ingest)) => {
                                if fx_event > i64::MIN {
                                    max_event = max_event.max(fx_event);
                                    max_ingest = max_ingest.max(fx_ingest);
                                }
                                let converted = multiply(trade_realized, rate)?;
                                realized_base = realized_base
                                    .map(|acc| {
                                        acc.checked_add(converted).ok_or(FinanceError::Overflow)
                                    })
                                    .transpose()?;
                            }
                            None => {
                                realized_base = None;
                            }
                        }
                    }
                }
            }

            if !has_trades {
                continue;
            }

            let vwap_cost = cost.unit_cost()?;
            let tick = self.lookup_tick(symbol, as_of_event, ingest_cutoff);
            let mark_price = tick.map(|t| t.mid);
            if let Some(t) = tick {
                if cost.quantity != 0 {
                    max_event = max_event.max(t.event_ts);
                    max_ingest = max_ingest.max(t.ingest_ts);
                }
            }

            let (unrealized_pnl, unrealized_pnl_base, gross_exposure, net_exposure) =
                if cost.quantity == 0 {
                    (Some(0), Some(0), Some(0), Some(0))
                } else if let Some(mid) = mark_price {
                    let abs_qty = cost.quantity.checked_abs().ok_or(FinanceError::Overflow)?;
                    let abs_notional = multiply(abs_qty, mid)?;
                    let unrealized = if cost.quantity > 0 {
                        abs_notional
                            .checked_sub(cost.open_cost)
                            .ok_or(FinanceError::Overflow)?
                    } else {
                        cost.open_cost
                            .checked_sub(abs_notional)
                            .ok_or(FinanceError::Overflow)?
                    };
                    let net_ccy = multiply(cost.quantity, mid)?;
                    let gross_ccy = multiply(abs_qty, mid)?
                        .checked_abs()
                        .ok_or(FinanceError::Overflow)?;
                    match self.lookup_fx(ccy, as_of_event, ingest_cutoff) {
                        Some((rate, fx_event, fx_ingest)) => {
                            if fx_event > i64::MIN {
                                max_event = max_event.max(fx_event);
                                max_ingest = max_ingest.max(fx_ingest);
                            }
                            let unrealized_base = multiply(unrealized, rate)?;
                            let net_base = multiply(net_ccy, rate)?;
                            let gross_base = multiply(gross_ccy, rate)?
                                .checked_abs()
                                .ok_or(FinanceError::Overflow)?;
                            (
                                Some(unrealized),
                                Some(unrealized_base),
                                Some(gross_base),
                                Some(net_base),
                            )
                        }
                        None => (Some(unrealized), None, None, None),
                    }
                } else {
                    (None, None, None, None)
                };

            positions.push(LivePosition {
                book_id: book_id.clone(),
                symbol: symbol.clone(),
                ccy: ccy.clone(),
                base_ccy: self.base_ccy.clone(),
                net_qty: cost.quantity,
                vwap_cost,
                realized_pnl: cost.realized,
                unrealized_pnl,
                mark_price,
                realized_pnl_base: realized_base,
                unrealized_pnl_base,
                gross_exposure,
                net_exposure,
                event_ts: max_event,
                ingest_ts: max_ingest,
            });
        }
        Ok(positions)
    }

    fn group_positions_by_scope(
        &self,
        positions: &[LivePosition],
        books: &BTreeMap<String, RefHierarchy>,
    ) -> BTreeMap<Scope, (Vec<LivePosition>, i64, i64)> {
        let mut by_scope: BTreeMap<Scope, (Vec<LivePosition>, i64, i64)> = BTreeMap::new();
        for pos in positions {
            let Some(book) = books.get(&pos.book_id) else {
                continue;
            };
            for scope in risk::scopes(book) {
                let entry = by_scope
                    .entry(scope)
                    .or_insert_with(|| (Vec::new(), book.event_ts, book.ingest_ts));
                entry.1 = entry.1.max(pos.event_ts).max(book.event_ts);
                entry.2 = entry.2.max(pos.ingest_ts).max(book.ingest_ts);
                entry.0.push(pos.clone());
            }
        }
        by_scope
    }

    fn scope_timestamps_in_range(
        &self,
        start_inclusive: i64,
        end_inclusive: i64,
        include_start: bool,
    ) -> Vec<i64> {
        let mut ts = BTreeSet::new();
        if include_start && start_inclusive <= end_inclusive {
            ts.insert(start_inclusive);
        }
        for group in self.active_groups.values() {
            for entry in group {
                let t = entry.0 .0;
                if t >= start_inclusive && t <= end_inclusive {
                    ts.insert(t);
                }
            }
        }
        for s in &self.ticks {
            if s.row.event_ts >= start_inclusive && s.row.event_ts <= end_inclusive {
                ts.insert(s.row.event_ts);
            }
        }
        for s in &self.ref_fx {
            if s.row.event_ts >= start_inclusive && s.row.event_ts <= end_inclusive {
                ts.insert(s.row.event_ts);
            }
        }
        for s in &self.ref_books {
            if s.row.event_ts >= start_inclusive && s.row.event_ts <= end_inclusive {
                ts.insert(s.row.event_ts);
            }
        }
        if end_inclusive >= start_inclusive {
            ts.insert(end_inclusive);
        }
        ts.into_iter().collect()
    }

    fn materialize(
        &mut self,
        event_cutoff: i64,
        ingest_cutoff: i64,
        has_correction: bool,
    ) -> Result<MaterializedViews, PipelineError> {
        let positions = self.compute_positions(event_cutoff, ingest_cutoff)?;
        let books = self.active_books(event_cutoff, ingest_cutoff);
        let by_scope = self.group_positions_by_scope(&positions, &books);

        if has_correction {
            self.peaks.clear();
        }
        if by_scope.is_empty() {
            return Ok((positions, Vec::new(), Vec::new()));
        }

        let session_day = event_cutoff.div_euclid(MICROS_PER_DAY);
        let day_start = session_day.saturating_mul(MICROS_PER_DAY);

        self.peaks
            .retain(|scope, (d, _)| *d == session_day && by_scope.contains_key(scope));

        // Identify scopes needing a full intraday peak recompute vs incremental step.
        let mut recompute_needed = has_correction;
        if !recompute_needed {
            for scope in by_scope.keys() {
                if !matches!(self.peaks.get(scope), Some((d, _)) if *d == session_day) {
                    recompute_needed = true;
                    break;
                }
            }
        }

        if recompute_needed {
            let timestamps = self.scope_timestamps_in_range(day_start, event_cutoff, true);
            // Reset peaks for the current session day for all active scopes.
            for scope in by_scope.keys() {
                self.peaks.insert(scope.clone(), (session_day, 0));
            }
            for t in timestamps {
                let step_positions = if t == event_cutoff {
                    positions.clone()
                } else {
                    self.compute_positions(t, ingest_cutoff)?
                };
                let step_books = if t == event_cutoff {
                    books.clone()
                } else {
                    self.active_books(t, ingest_cutoff)
                };
                let step_scopes = self.group_positions_by_scope(&step_positions, &step_books);
                for (scope, (scope_pos, ev_ts, in_ts)) in step_scopes {
                    let existing_peak = self
                        .peaks
                        .get(&scope)
                        .filter(|(d, _)| *d == session_day)
                        .map(|(_, p)| *p)
                        .unwrap_or(0);
                    let provisional = risk::rollup(
                        &scope,
                        &self.base_ccy,
                        ev_ts,
                        in_ts,
                        &scope_pos,
                        Some(existing_peak),
                    )?;
                    if let (Some(r), Some(u)) =
                        (provisional.realized_pnl, provisional.unrealized_pnl)
                    {
                        let total = r.checked_add(u).ok_or(FinanceError::Overflow)?;
                        self.peaks
                            .insert(scope, (session_day, existing_peak.max(total).max(0)));
                    }
                }
            }
        } else {
            let scan_start = self.last_event_cutoff.saturating_add(1).max(day_start);
            let timestamps = self.scope_timestamps_in_range(scan_start, event_cutoff, false);
            for t in timestamps {
                let step_positions = if t == event_cutoff {
                    positions.clone()
                } else {
                    self.compute_positions(t, ingest_cutoff)?
                };
                let step_books = if t == event_cutoff {
                    books.clone()
                } else {
                    self.active_books(t, ingest_cutoff)
                };
                let step_scopes = self.group_positions_by_scope(&step_positions, &step_books);
                for (scope, (scope_pos, ev_ts, in_ts)) in step_scopes {
                    let existing_peak = self
                        .peaks
                        .get(&scope)
                        .filter(|(d, _)| *d == session_day)
                        .map(|(_, p)| *p)
                        .unwrap_or(0);
                    let provisional = risk::rollup(
                        &scope,
                        &self.base_ccy,
                        ev_ts,
                        in_ts,
                        &scope_pos,
                        Some(existing_peak),
                    )?;
                    if let (Some(r), Some(u)) =
                        (provisional.realized_pnl, provisional.unrealized_pnl)
                    {
                        let total = r.checked_add(u).ok_or(FinanceError::Overflow)?;
                        self.peaks
                            .insert(scope, (session_day, existing_peak.max(total).max(0)));
                    }
                }
            }
        }

        let mut rollups = Vec::with_capacity(by_scope.len());
        for (scope, (scope_pos, ev_ts, in_ts)) in &by_scope {
            let peak = self
                .peaks
                .get(scope)
                .filter(|(d, _)| *d == session_day)
                .map(|(_, p)| *p);
            rollups.push(risk::rollup(
                scope,
                &self.base_ccy,
                *ev_ts,
                *in_ts,
                scope_pos,
                peak,
            )?);
        }

        let limits = self.active_limits(event_cutoff, ingest_cutoff);
        let mut breaches = Vec::new();
        for rollup in &rollups {
            for limit in &limits {
                breaches.extend(risk::breaches(rollup, limit)?);
            }
        }
        breaches.sort_by(|a, b| {
            (
                &a.limit_id,
                a.metric,
                a.level,
                &a.book_id,
                &a.pm_id,
                &a.strategy,
                &a.desk,
            )
                .cmp(&(
                    &b.limit_id,
                    b.metric,
                    b.level,
                    &b.book_id,
                    &b.pm_id,
                    &b.strategy,
                    &b.desk,
                ))
        });

        Ok((positions, rollups, breaches))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{
        fill_event_batch, market_tick_batch, ref_fx_batch, ref_hierarchy_batch, ref_limit_batch,
    };
    use tempfile::TempDir;

    fn feed(offset: i64, relation: Relation, batch: RecordBatch) -> FeedBatch {
        FeedBatch {
            partition: SourcePartition {
                topic: "sim".into(),
                partition: 0,
            },
            offset,
            relation,
            batch,
        }
    }

    fn decode_positions(views: &BTreeMap<String, Vec<RecordBatch>>) -> Vec<LivePosition> {
        let batches = &views["live_positions"];
        let mut out = Vec::new();
        for batch in batches {
            let book_id = col::<StringArray>(batch, 0).unwrap();
            let symbol = col::<StringArray>(batch, 1).unwrap();
            let ccy = col::<StringArray>(batch, 2).unwrap();
            let base_ccy = col::<StringArray>(batch, 3).unwrap();
            let net_qty = col::<arrow::array::Decimal128Array>(batch, 4).unwrap();
            let vwap_cost = col::<arrow::array::Decimal128Array>(batch, 5).unwrap();
            let realized_pnl = col::<arrow::array::Decimal128Array>(batch, 6).unwrap();
            let unrealized_pnl = col::<arrow::array::Decimal128Array>(batch, 7).unwrap();
            let mark_price = col::<arrow::array::Decimal128Array>(batch, 8).unwrap();
            let realized_pnl_base = col::<arrow::array::Decimal128Array>(batch, 9).unwrap();
            let unrealized_pnl_base = col::<arrow::array::Decimal128Array>(batch, 10).unwrap();
            let gross_exposure = col::<arrow::array::Decimal128Array>(batch, 11).unwrap();
            let net_exposure = col::<arrow::array::Decimal128Array>(batch, 12).unwrap();
            let event_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 13).unwrap();
            let ingest_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 14).unwrap();
            for i in 0..batch.num_rows() {
                out.push(LivePosition {
                    book_id: book_id.value(i).to_owned(),
                    symbol: symbol.value(i).to_owned(),
                    ccy: ccy.value(i).to_owned(),
                    base_ccy: base_ccy.value(i).to_owned(),
                    net_qty: net_qty.value(i),
                    vwap_cost: (!vwap_cost.is_null(i)).then(|| vwap_cost.value(i)),
                    realized_pnl: realized_pnl.value(i),
                    unrealized_pnl: (!unrealized_pnl.is_null(i)).then(|| unrealized_pnl.value(i)),
                    mark_price: (!mark_price.is_null(i)).then(|| mark_price.value(i)),
                    realized_pnl_base: (!realized_pnl_base.is_null(i))
                        .then(|| realized_pnl_base.value(i)),
                    unrealized_pnl_base: (!unrealized_pnl_base.is_null(i))
                        .then(|| unrealized_pnl_base.value(i)),
                    gross_exposure: (!gross_exposure.is_null(i)).then(|| gross_exposure.value(i)),
                    net_exposure: (!net_exposure.is_null(i)).then(|| net_exposure.value(i)),
                    event_ts: event_ts.value(i),
                    ingest_ts: ingest_ts.value(i),
                });
            }
        }
        out
    }

    fn decode_rollups(views: &BTreeMap<String, Vec<RecordBatch>>) -> Vec<BookPnl> {
        let batches = &views["book_pnl_rollup"];
        let mut out = Vec::new();
        for batch in batches {
            let level = col::<Int8Array>(batch, 0).unwrap();
            let book_id = col::<StringArray>(batch, 1).unwrap();
            let pm_id = col::<StringArray>(batch, 2).unwrap();
            let strategy = col::<StringArray>(batch, 3).unwrap();
            let desk = col::<StringArray>(batch, 4).unwrap();
            let base_ccy = col::<StringArray>(batch, 5).unwrap();
            let realized_pnl = col::<arrow::array::Decimal128Array>(batch, 6).unwrap();
            let unrealized_pnl = col::<arrow::array::Decimal128Array>(batch, 7).unwrap();
            let gross_exposure = col::<arrow::array::Decimal128Array>(batch, 8).unwrap();
            let net_exposure = col::<arrow::array::Decimal128Array>(batch, 9).unwrap();
            let drawdown = col::<arrow::array::Decimal128Array>(batch, 10).unwrap();
            let event_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 11).unwrap();
            let ingest_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 12).unwrap();
            for i in 0..batch.num_rows() {
                out.push(BookPnl {
                    level: level.value(i),
                    book_id: (!book_id.is_null(i)).then(|| book_id.value(i).to_owned()),
                    pm_id: (!pm_id.is_null(i)).then(|| pm_id.value(i).to_owned()),
                    strategy: (!strategy.is_null(i)).then(|| strategy.value(i).to_owned()),
                    desk: desk.value(i).to_owned(),
                    base_ccy: base_ccy.value(i).to_owned(),
                    realized_pnl: (!realized_pnl.is_null(i)).then(|| realized_pnl.value(i)),
                    unrealized_pnl: (!unrealized_pnl.is_null(i)).then(|| unrealized_pnl.value(i)),
                    gross_exposure: (!gross_exposure.is_null(i)).then(|| gross_exposure.value(i)),
                    net_exposure: (!net_exposure.is_null(i)).then(|| net_exposure.value(i)),
                    drawdown: (!drawdown.is_null(i)).then(|| drawdown.value(i)),
                    event_ts: event_ts.value(i),
                    ingest_ts: ingest_ts.value(i),
                });
            }
        }
        out
    }

    fn decode_breaches(views: &BTreeMap<String, Vec<RecordBatch>>) -> Vec<LimitBreach> {
        let batches = &views["limit_breaches"];
        let mut out = Vec::new();
        for batch in batches {
            let limit_id = col::<StringArray>(batch, 0).unwrap();
            let metric = col::<Int8Array>(batch, 1).unwrap();
            let level = col::<Int8Array>(batch, 2).unwrap();
            let book_id = col::<StringArray>(batch, 3).unwrap();
            let pm_id = col::<StringArray>(batch, 4).unwrap();
            let strategy = col::<StringArray>(batch, 5).unwrap();
            let desk = col::<StringArray>(batch, 6).unwrap();
            let base_ccy = col::<StringArray>(batch, 7).unwrap();
            let observed = col::<arrow::array::Decimal128Array>(batch, 8).unwrap();
            let threshold = col::<arrow::array::Decimal128Array>(batch, 9).unwrap();
            let event_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 10).unwrap();
            let ingest_ts = col::<arrow::array::TimestampMicrosecondArray>(batch, 11).unwrap();
            for i in 0..batch.num_rows() {
                out.push(LimitBreach {
                    limit_id: limit_id.value(i).to_owned(),
                    metric: metric.value(i),
                    level: level.value(i),
                    book_id: (!book_id.is_null(i)).then(|| book_id.value(i).to_owned()),
                    pm_id: (!pm_id.is_null(i)).then(|| pm_id.value(i).to_owned()),
                    strategy: (!strategy.is_null(i)).then(|| strategy.value(i).to_owned()),
                    desk: desk.value(i).to_owned(),
                    base_ccy: base_ccy.value(i).to_owned(),
                    observed: observed.value(i),
                    threshold: threshold.value(i),
                    event_ts: event_ts.value(i),
                    ingest_ts: ingest_ts.value(i),
                });
            }
        }
        out
    }

    #[test]
    fn cancel_amend_and_flip_match_spec_oracle() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let fills = vec![
            FillEvent {
                trade_id: "t1".into(),
                book_id: "b1".into(),
                symbol: "AAPL".into(),
                side: 1,
                qty: 10 * SCALE,
                price: 100 * SCALE,
                ccy: "USD".into(),
                event_ts: 1,
                ingest_ts: 1,
                weight: 1,
            },
            FillEvent {
                trade_id: "t2".into(),
                book_id: "b1".into(),
                symbol: "AAPL".into(),
                side: 1,
                qty: 10 * SCALE,
                price: 120 * SCALE,
                ccy: "USD".into(),
                event_ts: 2,
                ingest_ts: 2,
                weight: 1,
            },
            FillEvent {
                trade_id: "t3".into(),
                book_id: "b1".into(),
                symbol: "AAPL".into(),
                side: -1,
                qty: 5 * SCALE,
                price: 130 * SCALE,
                ccy: "USD".into(),
                event_ts: 3,
                ingest_ts: 3,
                weight: 1,
            },
            FillEvent {
                trade_id: "t4".into(),
                book_id: "b1".into(),
                symbol: "AAPL".into(),
                side: -1,
                qty: 20 * SCALE,
                price: 90 * SCALE,
                ccy: "USD".into(),
                event_ts: 4,
                ingest_ts: 4,
                weight: 1,
            },
        ];
        circuit
            .advance(
                Some(&feed(0, Relation::Fills, fill_event_batch(&fills).unwrap())),
                4,
                4,
            )
            .unwrap();
        let tick = MarketTick {
            symbol: "AAPL".into(),
            bid: 79 * SCALE,
            ask: 81 * SCALE,
            mid: 80 * SCALE,
            event_ts: 4,
            ingest_ts: 4,
        };
        let views = circuit
            .advance(
                Some(&feed(
                    1,
                    Relation::MarketTicks,
                    market_tick_batch(&[tick]).unwrap(),
                )),
                4,
                4,
            )
            .unwrap();
        let pos = &decode_positions(&views)[0];
        assert_eq!(pos.net_qty, -5 * SCALE);
        assert_eq!(pos.vwap_cost, Some(90 * SCALE));
        assert_eq!(pos.realized_pnl, -200 * SCALE);
        assert_eq!(pos.unrealized_pnl, Some(50 * SCALE));
        assert_eq!(pos.gross_exposure, Some(400 * SCALE));
        assert_eq!(pos.net_exposure, Some(-400 * SCALE));

        // Amend t2 from 120 to 140 (retract old + insert new in one message).
        let amend = vec![
            FillEvent {
                ingest_ts: 5,
                weight: -1,
                ..fills[1].clone()
            },
            FillEvent {
                price: 140 * SCALE,
                ingest_ts: 5,
                weight: 1,
                ..fills[1].clone()
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(2, Relation::Fills, fill_event_batch(&amend).unwrap())),
                5,
                5,
            )
            .unwrap();
        let pos = &decode_positions(&views)[0];
        assert_eq!(pos.realized_pnl, -400 * SCALE);

        // Restore t2 back to 120 and cancel t1 from original sequence.
        let cancel_t1 = vec![
            FillEvent {
                price: 140 * SCALE,
                ingest_ts: 6,
                weight: -1,
                ..fills[1].clone()
            },
            FillEvent {
                ingest_ts: 6,
                weight: 1,
                ..fills[1].clone()
            },
            FillEvent {
                ingest_ts: 6,
                weight: -1,
                ..fills[0].clone()
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(
                    3,
                    Relation::Fills,
                    fill_event_batch(&cancel_t1).unwrap(),
                )),
                6,
                6,
            )
            .unwrap();
        let pos = &decode_positions(&views)[0];
        assert_eq!(pos.net_qty, -15 * SCALE);
        assert_eq!(pos.realized_pnl, -100 * SCALE);
        assert_eq!(pos.unrealized_pnl, Some(150 * SCALE));
    }

    #[test]
    fn fx_hierarchy_rollups_breaches_and_late_correction_retraction() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let hierarchy = RefHierarchy {
            book_id: "b1".into(),
            pm_id: "pm1".into(),
            strategy: "stat_arb".into(),
            desk: "equities".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    0,
                    Relation::RefBooks,
                    ref_hierarchy_batch(&[hierarchy]).unwrap(),
                )),
                1,
                1,
            )
            .unwrap();

        let fx_rows = vec![
            RefFx {
                ccy: "EUR".into(),
                base_ccy: "USD".into(),
                rate: 120_000_000, // 1.2
                event_ts: 5,
                ingest_ts: 5,
                weight: 1,
            },
            RefFx {
                ccy: "EUR".into(),
                base_ccy: "USD".into(),
                rate: 200_000_000, // 2.0 (beyond cutoff 5!)
                event_ts: 10,
                ingest_ts: 5,
                weight: 1,
            },
        ];
        circuit
            .advance(
                Some(&feed(1, Relation::RefFx, ref_fx_batch(&fx_rows).unwrap())),
                5,
                5,
            )
            .unwrap();

        let limit = RefLimit {
            limit_id: "L1".into(),
            level: 0,
            book_id: Some("b1".into()),
            pm_id: Some("pm1".into()),
            strategy: Some("stat_arb".into()),
            desk: "equities".into(),
            base_ccy: "USD".into(),
            max_gross: Some(150 * SCALE),
            max_abs_net: None,
            max_drawdown: Some(10 * SCALE),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    2,
                    Relation::RefLimits,
                    ref_limit_batch(&[limit]).unwrap(),
                )),
                5,
                5,
            )
            .unwrap();

        let fill = FillEvent {
            trade_id: "t1".into(),
            book_id: "b1".into(),
            symbol: "SAP".into(),
            side: 1,
            qty: 2 * SCALE,
            price: 100 * SCALE,
            ccy: "EUR".into(),
            event_ts: 5,
            ingest_ts: 5,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    3,
                    Relation::Fills,
                    fill_event_batch(std::slice::from_ref(&fill)).unwrap(),
                )),
                5,
                5,
            )
            .unwrap();

        // Mark at 100 EUR -> gross = 200 EUR * 1.2 FX = 240 USD > 150 USD limit -> breach!
        let tick = MarketTick {
            symbol: "SAP".into(),
            bid: 99 * SCALE,
            ask: 101 * SCALE,
            mid: 100 * SCALE,
            event_ts: 5,
            ingest_ts: 5,
        };
        let views = circuit
            .advance(
                Some(&feed(
                    4,
                    Relation::MarketTicks,
                    market_tick_batch(&[tick]).unwrap(),
                )),
                5,
                5,
            )
            .unwrap();
        let rollups = decode_rollups(&views);
        assert_eq!(rollups.len(), 4);
        assert_eq!(rollups[0].gross_exposure, Some(240 * SCALE));
        let breaches = decode_breaches(&views);
        assert_eq!(breaches.len(), 1);
        assert_eq!(breaches[0].observed, 240 * SCALE);

        // Late partial cancel of 1 share (retract 2, insert 1) brings gross to 120 USD <= 150 -> retracts breach!
        let correction = vec![
            FillEvent {
                ingest_ts: 6,
                weight: -1,
                ..fill.clone()
            },
            FillEvent {
                qty: SCALE,
                ingest_ts: 6,
                weight: 1,
                ..fill
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(
                    5,
                    Relation::Fills,
                    fill_event_batch(&correction).unwrap(),
                )),
                6,
                6,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].gross_exposure, Some(120 * SCALE));
        assert!(decode_breaches(&views).is_empty());
    }

    #[test]
    fn unmatched_retraction_is_rejected() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();
        let bogus_cancel = FillEvent {
            trade_id: "missing".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 10 * SCALE,
            ccy: "USD".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: -1,
        };
        let err = circuit.advance(
            Some(&feed(
                0,
                Relation::Fills,
                fill_event_batch(&[bogus_cancel]).unwrap(),
            )),
            1,
            1,
        );
        assert!(matches!(err, Err(PipelineError::Invalid(_))));
    }

    #[test]
    fn stale_ingest_stored_tick_recomputes_intraday_peak() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let hierarchy = RefHierarchy {
            book_id: "b1".into(),
            pm_id: "pm1".into(),
            strategy: "s1".into(),
            desk: "d1".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    0,
                    Relation::RefBooks,
                    ref_hierarchy_batch(&[hierarchy]).unwrap(),
                )),
                1,
                1,
            )
            .unwrap();

        let fill = FillEvent {
            trade_id: "t1".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 100 * SCALE,
            ccy: "USD".into(),
            event_ts: 2,
            ingest_ts: 2,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    1,
                    Relation::Fills,
                    fill_event_batch(&[fill]).unwrap(),
                )),
                2,
                2,
            )
            .unwrap();

        let ticks = vec![
            MarketTick {
                symbol: "AAPL".into(),
                bid: 199 * SCALE,
                ask: 201 * SCALE,
                mid: 200 * SCALE,
                event_ts: 3,
                ingest_ts: 3,
            },
            MarketTick {
                symbol: "AAPL".into(),
                bid: 149 * SCALE,
                ask: 151 * SCALE,
                mid: 150 * SCALE,
                event_ts: 4,
                ingest_ts: 4,
            },
            // Stored now, becomes visible only when ingest_cutoff reaches 6.
            MarketTick {
                symbol: "AAPL".into(),
                bid: 299 * SCALE,
                ask: 301 * SCALE,
                mid: 300 * SCALE,
                event_ts: 3,
                ingest_ts: 6,
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(
                    2,
                    Relation::MarketTicks,
                    market_tick_batch(&ticks).unwrap(),
                )),
                4,
                4,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(50 * SCALE));

        // Watermark advances without any new batch; stored tick at t=3, ingest=6 becomes visible.
        let views = circuit.advance(None, 6, 6).unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(150 * SCALE));
    }

    #[test]
    fn full_cancel_clears_intraday_peak_on_same_day() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let hierarchy = RefHierarchy {
            book_id: "b1".into(),
            pm_id: "pm1".into(),
            strategy: "s1".into(),
            desk: "d1".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    0,
                    Relation::RefBooks,
                    ref_hierarchy_batch(&[hierarchy]).unwrap(),
                )),
                1,
                1,
            )
            .unwrap();

        let t1 = FillEvent {
            trade_id: "t1".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 100 * SCALE,
            ccy: "USD".into(),
            event_ts: 2,
            ingest_ts: 2,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    1,
                    Relation::Fills,
                    fill_event_batch(std::slice::from_ref(&t1)).unwrap(),
                )),
                2,
                2,
            )
            .unwrap();

        let tick_high = MarketTick {
            symbol: "AAPL".into(),
            bid: 199 * SCALE,
            ask: 201 * SCALE,
            mid: 200 * SCALE,
            event_ts: 3,
            ingest_ts: 3,
        };
        let views = circuit
            .advance(
                Some(&feed(
                    2,
                    Relation::MarketTicks,
                    market_tick_batch(&[tick_high]).unwrap(),
                )),
                3,
                3,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(0));

        let cancel_t1 = FillEvent {
            ingest_ts: 4,
            weight: -1,
            ..t1
        };
        let views = circuit
            .advance(
                Some(&feed(
                    3,
                    Relation::Fills,
                    fill_event_batch(&[cancel_t1]).unwrap(),
                )),
                4,
                4,
            )
            .unwrap();
        assert!(decode_rollups(&views).is_empty());

        let t2 = FillEvent {
            trade_id: "t2".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 200 * SCALE,
            ccy: "USD".into(),
            event_ts: 5,
            ingest_ts: 5,
            weight: 1,
        };
        let views = circuit
            .advance(
                Some(&feed(4, Relation::Fills, fill_event_batch(&[t2]).unwrap())),
                5,
                5,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(0));
    }

    #[test]
    fn utc_session_rollover_resets_prior_peak_and_anchors_day_start() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let hierarchy = RefHierarchy {
            book_id: "b1".into(),
            pm_id: "pm1".into(),
            strategy: "s1".into(),
            desk: "d1".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    0,
                    Relation::RefBooks,
                    ref_hierarchy_batch(&[hierarchy]).unwrap(),
                )),
                1,
                1,
            )
            .unwrap();

        let fill = FillEvent {
            trade_id: "t1".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 100 * SCALE,
            ccy: "USD".into(),
            event_ts: 10,
            ingest_ts: 10,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    1,
                    Relation::Fills,
                    fill_event_batch(&[fill]).unwrap(),
                )),
                10,
                10,
            )
            .unwrap();

        // Day 0 peaks at +200 (mid=300 at t=20), closes Day 0 at +100 (mid=200 at t=30).
        let day0_ticks = vec![
            MarketTick {
                symbol: "AAPL".into(),
                bid: 299 * SCALE,
                ask: 301 * SCALE,
                mid: 300 * SCALE,
                event_ts: 20,
                ingest_ts: 20,
            },
            MarketTick {
                symbol: "AAPL".into(),
                bid: 199 * SCALE,
                ask: 201 * SCALE,
                mid: 200 * SCALE,
                event_ts: 30,
                ingest_ts: 30,
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(
                    2,
                    Relation::MarketTicks,
                    market_tick_batch(&day0_ticks).unwrap(),
                )),
                30,
                30,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(100 * SCALE));

        // Day 1 starts at MICROS_PER_DAY with opening P&L +100, then drops to +50 at day_start + 10.
        // Day 0's +200 peak does not carry over, and opening +100 sets Day 1 peak -> drawdown = 50.
        let day1_ts = MICROS_PER_DAY + 10;
        let day1_tick = MarketTick {
            symbol: "AAPL".into(),
            bid: 149 * SCALE,
            ask: 151 * SCALE,
            mid: 150 * SCALE,
            event_ts: day1_ts,
            ingest_ts: day1_ts,
        };
        let views = circuit
            .advance(
                Some(&feed(
                    3,
                    Relation::MarketTicks,
                    market_tick_batch(&[day1_tick]).unwrap(),
                )),
                day1_ts,
                day1_ts,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(50 * SCALE));
    }

    #[test]
    fn multi_position_cancel_recomputes_remaining_drawdown_and_partial_marks() {
        let dir = TempDir::new().unwrap();
        let mut circuit =
            FinanceCircuit::open("USD", dir.path(), None, None, (i64::MIN, i64::MIN)).unwrap();

        let hierarchy = RefHierarchy {
            book_id: "b1".into(),
            pm_id: "pm1".into(),
            strategy: "s1".into(),
            desk: "d1".into(),
            event_ts: 1,
            ingest_ts: 1,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    0,
                    Relation::RefBooks,
                    ref_hierarchy_batch(&[hierarchy]).unwrap(),
                )),
                1,
                1,
            )
            .unwrap();

        let aapl = FillEvent {
            trade_id: "t_aapl".into(),
            book_id: "b1".into(),
            symbol: "AAPL".into(),
            side: 1,
            qty: SCALE,
            price: 100 * SCALE,
            ccy: "USD".into(),
            event_ts: 2,
            ingest_ts: 2,
            weight: 1,
        };
        let msft = FillEvent {
            trade_id: "t_msft".into(),
            book_id: "b1".into(),
            symbol: "MSFT".into(),
            side: 1,
            qty: SCALE,
            price: 100 * SCALE,
            ccy: "USD".into(),
            event_ts: 2,
            ingest_ts: 2,
            weight: 1,
        };
        circuit
            .advance(
                Some(&feed(
                    1,
                    Relation::Fills,
                    fill_event_batch(&[aapl.clone(), msft]).unwrap(),
                )),
                2,
                2,
            )
            .unwrap();

        // Only AAPL has a mark at t=2 -> MSFT is unpriced -> rollup unrealized/drawdown must be None.
        let views = circuit
            .advance(
                Some(&feed(
                    2,
                    Relation::MarketTicks,
                    market_tick_batch(&[MarketTick {
                        symbol: "AAPL".into(),
                        bid: 109 * SCALE,
                        ask: 111 * SCALE,
                        mid: 110 * SCALE,
                        event_ts: 2,
                        ingest_ts: 2,
                    }])
                    .unwrap(),
                )),
                2,
                2,
            )
            .unwrap();
        let rollup = &decode_rollups(&views)[0];
        assert_eq!(rollup.unrealized_pnl, None);
        assert_eq!(rollup.drawdown, None);

        // Now mark MSFT at 120 (t=3, total=+30) and AAPL at 200 (t=3, total=+120), then drop MSFT to 110 (t=4, total=+110).
        let ticks = vec![
            MarketTick {
                symbol: "MSFT".into(),
                bid: 119 * SCALE,
                ask: 121 * SCALE,
                mid: 120 * SCALE,
                event_ts: 3,
                ingest_ts: 3,
            },
            MarketTick {
                symbol: "AAPL".into(),
                bid: 199 * SCALE,
                ask: 201 * SCALE,
                mid: 200 * SCALE,
                event_ts: 3,
                ingest_ts: 3,
            },
            MarketTick {
                symbol: "MSFT".into(),
                bid: 109 * SCALE,
                ask: 111 * SCALE,
                mid: 110 * SCALE,
                event_ts: 4,
                ingest_ts: 4,
            },
        ];
        let views = circuit
            .advance(
                Some(&feed(
                    3,
                    Relation::MarketTicks,
                    market_tick_batch(&ticks).unwrap(),
                )),
                4,
                4,
            )
            .unwrap();
        assert_eq!(decode_rollups(&views)[0].drawdown, Some(10 * SCALE));

        // Cancel AAPL fill -> remaining MSFT had peak +20 at t=3 and +10 at t=4 -> drawdown remains 10.
        let cancel_aapl = FillEvent {
            ingest_ts: 5,
            weight: -1,
            ..aapl
        };
        let views = circuit
            .advance(
                Some(&feed(
                    4,
                    Relation::Fills,
                    fill_event_batch(&[cancel_aapl]).unwrap(),
                )),
                5,
                5,
            )
            .unwrap();
        let rollup = &decode_rollups(&views)[0];
        assert_eq!(rollup.unrealized_pnl, Some(10 * SCALE));
        assert_eq!(rollup.drawdown, Some(10 * SCALE));
    }
}
