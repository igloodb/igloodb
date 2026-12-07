//! Pure grouped risk calculations. Temporal selection and grouping are owned by DBSP.
use crate::{
    finance::FinanceError,
    pipeline::PipelineError,
    schema::{BookPnl, LimitBreach, LivePosition, RefHierarchy, RefLimit},
};

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Scope {
    pub(super) level: i8,
    pub(super) book_id: Option<String>,
    pub(super) pm_id: Option<String>,
    pub(super) strategy: Option<String>,
    pub(super) desk: String,
}

pub(super) fn scopes(book: &RefHierarchy) -> [Scope; 4] {
    [
        Scope {
            level: 0,
            book_id: Some(book.book_id.clone()),
            pm_id: Some(book.pm_id.clone()),
            strategy: Some(book.strategy.clone()),
            desk: book.desk.clone(),
        },
        Scope {
            level: 1,
            book_id: None,
            pm_id: Some(book.pm_id.clone()),
            strategy: Some(book.strategy.clone()),
            desk: book.desk.clone(),
        },
        Scope {
            level: 2,
            book_id: None,
            pm_id: None,
            strategy: Some(book.strategy.clone()),
            desk: book.desk.clone(),
        },
        Scope {
            level: 3,
            book_id: None,
            pm_id: None,
            strategy: None,
            desk: book.desk.clone(),
        },
    ]
}

fn sum_metric(
    positions: &[LivePosition],
    metric: impl Fn(&LivePosition) -> Option<i128>,
) -> Result<Option<i128>, PipelineError> {
    if positions.iter().any(|p| metric(p).is_none()) {
        return Ok(None);
    }
    positions
        .iter()
        .try_fold(Some(0_i128), |sum, p| match (sum, metric(p)) {
            (Some(a), Some(b)) => Ok(Some(a.checked_add(b).ok_or(FinanceError::Overflow)?)),
            _ => Ok(None),
        })
}

pub(super) fn rollup(
    scope: &Scope,
    base_ccy: &str,
    event_ts: i64,
    ingest_ts: i64,
    positions: &[LivePosition],
    peak: Option<i128>,
) -> Result<BookPnl, PipelineError> {
    if positions
        .iter()
        .any(|position| position.base_ccy != base_ccy)
    {
        return Err(PipelineError::Invalid(
            "rollup position base currency differs from scope".into(),
        ));
    }
    let realized = sum_metric(positions, |p| p.realized_pnl_base)?;
    let unrealized = sum_metric(positions, |p| p.unrealized_pnl_base)?;
    let gross = sum_metric(positions, |p| p.gross_exposure)?;
    let net = sum_metric(positions, |p| p.net_exposure)?;
    let drawdown = match (peak, realized, unrealized) {
        (Some(peak), Some(realized), Some(unrealized)) => {
            let total = realized
                .checked_add(unrealized)
                .ok_or(FinanceError::Overflow)?;
            if total >= peak.max(0) {
                Some(0)
            } else {
                Some(
                    peak.max(0)
                        .checked_sub(total)
                        .ok_or(FinanceError::Overflow)?,
                )
            }
        }
        _ => None,
    };
    Ok(BookPnl {
        level: scope.level,
        book_id: scope.book_id.clone(),
        pm_id: scope.pm_id.clone(),
        strategy: scope.strategy.clone(),
        desk: scope.desk.clone(),
        base_ccy: base_ccy.to_owned(),
        realized_pnl: realized,
        unrealized_pnl: unrealized,
        gross_exposure: gross,
        net_exposure: net,
        drawdown,
        event_ts,
        ingest_ts,
    })
}

pub(super) fn breaches(
    rollup: &BookPnl,
    limit: &RefLimit,
) -> Result<Vec<LimitBreach>, PipelineError> {
    if rollup.level != limit.level
        || rollup.book_id != limit.book_id
        || rollup.pm_id != limit.pm_id
        || rollup.strategy != limit.strategy
        || rollup.desk != limit.desk
        || rollup.base_ccy != limit.base_ccy
    {
        return Ok(Vec::new());
    }
    let net = match (rollup.net_exposure, limit.max_abs_net) {
        (Some(net), Some(_)) => Some(net.checked_abs().ok_or(FinanceError::Overflow)?),
        _ => None,
    };
    let mut result = Vec::new();
    for (metric, observed, threshold) in [
        (0, rollup.gross_exposure, limit.max_gross),
        (1, net, limit.max_abs_net),
        (2, rollup.drawdown, limit.max_drawdown),
    ] {
        if let (Some(observed), Some(threshold)) = (observed, threshold) {
            if observed > threshold {
                result.push(LimitBreach {
                    limit_id: limit.limit_id.clone(),
                    metric,
                    level: rollup.level,
                    book_id: rollup.book_id.clone(),
                    pm_id: rollup.pm_id.clone(),
                    strategy: rollup.strategy.clone(),
                    desk: rollup.desk.clone(),
                    base_ccy: rollup.base_ccy.clone(),
                    observed,
                    threshold,
                    event_ts: rollup.event_ts.max(limit.event_ts),
                    ingest_ts: rollup.ingest_ts.max(limit.ingest_ts),
                });
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hierarchy(book: &str, desk: &str) -> RefHierarchy {
        RefHierarchy {
            book_id: book.into(),
            pm_id: "pm".into(),
            strategy: "strategy".into(),
            desk: desk.into(),
            event_ts: 0,
            ingest_ts: 0,
            weight: 1,
        }
    }
    fn position(
        book: &str,
        realized: Option<i128>,
        unrealized: Option<i128>,
        gross: Option<i128>,
        net: Option<i128>,
    ) -> LivePosition {
        LivePosition {
            book_id: book.into(),
            symbol: "sym".into(),
            ccy: "USD".into(),
            base_ccy: "USD".into(),
            net_qty: -1,
            vwap_cost: None,
            realized_pnl: 0,
            unrealized_pnl: unrealized,
            mark_price: None,
            realized_pnl_base: realized,
            unrealized_pnl_base: unrealized,
            gross_exposure: gross,
            net_exposure: net,
            event_ts: 0,
            ingest_ts: 0,
        }
    }
    fn limit(row: &BookPnl) -> RefLimit {
        RefLimit {
            limit_id: "limit".into(),
            level: row.level,
            book_id: row.book_id.clone(),
            pm_id: row.pm_id.clone(),
            strategy: row.strategy.clone(),
            desk: row.desk.clone(),
            base_ccy: row.base_ccy.clone(),
            max_gross: Some(150),
            max_abs_net: Some(50),
            max_drawdown: Some(25),
            event_ts: 5,
            ingest_ts: 8,
            weight: 1,
        }
    }
    #[test]
    fn scope_dimensions_keep_ancestors() {
        let a = scopes(&hierarchy("book1", "desk1"));
        let b = scopes(&hierarchy("book2", "desk1"));
        let c = scopes(&hierarchy("book1", "desk2"));
        assert_ne!(a[0], b[0]);
        assert_eq!(a[1], b[1]);
        assert_ne!(a[1], c[1]);
        assert_eq!(a[0].book_id.as_deref(), Some("book1"));
        assert_eq!(a[1].book_id, None);
        assert_eq!(a[2].pm_id, None);
        assert_eq!(a[3].strategy, None);
        assert_eq!(
            a.iter().map(|s| s.level).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
    }
    #[test]
    fn rollups_preserve_sign_and_propagate_each_null() {
        let scope = &scopes(&hierarchy("a", "desk"))[3];
        let positions = [
            position("a", Some(20), Some(-30), Some(100), Some(-100)),
            position("b", Some(10), Some(5), Some(50), Some(50)),
        ];
        let row = rollup(scope, "USD", 10, 11, &positions, Some(25)).unwrap();
        assert_eq!(
            (
                row.realized_pnl,
                row.unrealized_pnl,
                row.gross_exposure,
                row.net_exposure,
                row.drawdown
            ),
            (Some(30), Some(-25), Some(150), Some(-50), Some(20))
        );
        let mut missing = positions;
        missing[1].unrealized_pnl_base = None;
        missing[1].gross_exposure = None;
        missing[1].net_exposure = None;
        let row = rollup(scope, "USD", 10, 11, &missing, Some(25)).unwrap();
        assert_eq!(
            (
                row.realized_pnl,
                row.unrealized_pnl,
                row.gross_exposure,
                row.net_exposure,
                row.drawdown
            ),
            (Some(30), None, None, None, None)
        );
        assert_eq!(
            rollup(scope, "USD", 10, 11, &[], Some(-20))
                .unwrap()
                .drawdown,
            Some(0)
        );
        assert_eq!(
            rollup(scope, "USD", 10, 11, &[], None).unwrap().drawdown,
            None
        );
        assert!(rollup(scope, "EUR", 10, 11, &missing, None).is_err());
    }
    #[test]
    fn limits_are_strict_and_match_all_dimensions() {
        let scope = &scopes(&hierarchy("a", "desk"))[3];
        let row = rollup(
            scope,
            "USD",
            10,
            11,
            &[position("a", Some(-25), Some(0), Some(150), Some(-50))],
            Some(0),
        )
        .unwrap();
        let mut rule = limit(&row);
        assert!(breaches(&row, &rule).unwrap().is_empty());
        rule.max_gross = Some(149);
        rule.max_abs_net = Some(49);
        rule.max_drawdown = Some(24);
        let result = breaches(&row, &rule).unwrap();
        assert_eq!(
            result
                .iter()
                .map(|b| (b.metric, b.observed, b.threshold))
                .collect::<Vec<_>>(),
            vec![(0, 150, 149), (1, 50, 49), (2, 25, 24)]
        );
        assert!(result.iter().all(|b| b.event_ts == 10 && b.ingest_ts == 11));
        rule.desk = "other".into();
        assert!(breaches(&row, &rule).unwrap().is_empty());
        rule.desk = row.desk.clone();
        rule.base_ccy = "EUR".into();
        assert!(breaches(&row, &rule).unwrap().is_empty());
        rule.base_ccy = "USD".into();
        rule.strategy = Some("other".into());
        assert!(breaches(&row, &rule).unwrap().is_empty());
    }
    #[test]
    fn overflow_is_an_error() {
        let scope = &scopes(&hierarchy("a", "desk"))[3];
        let positions = [
            position("a", Some(i128::MAX), Some(0), Some(0), Some(0)),
            position("b", Some(1), Some(0), Some(0), Some(0)),
        ];
        assert!(rollup(scope, "USD", 0, 0, &positions, None).is_err());
        let positions = [position(
            "a",
            Some(i128::MIN),
            Some(0),
            Some(0),
            Some(i128::MIN),
        )];
        assert!(rollup(scope, "USD", 0, 0, &positions, Some(0)).is_err());
        let row = rollup(scope, "USD", 0, 0, &positions, None).unwrap();
        assert!(breaches(&row, &limit(&row)).is_err());
    }
}
