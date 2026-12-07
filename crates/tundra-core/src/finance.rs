//! Checked eight-decimal weighted-average accounting.
//!
//! Callers must feed executions in business-time order. FX conversion of each
//! closing execution is deliberately left to the caller, which has the temporal
//! reference data needed to select the rate at that execution's timestamp.

use arrow::datatypes::i256;

const SCALE: i128 = 100_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum FinanceError {
    #[error("fixed-point arithmetic overflow")]
    Overflow,
    #[error("execution quantity must be positive and side must be +1 or -1")]
    InvalidExecution,
}

/// Divide a wide signed integer with round-half-to-even semantics.
fn rounded_div(n: i256, d: i256) -> Result<i128, FinanceError> {
    if d <= i256::ZERO {
        return Err(FinanceError::Overflow);
    }
    let q = n.checked_div(d).ok_or(FinanceError::Overflow)?;
    let r = n.checked_rem(d).ok_or(FinanceError::Overflow)?;
    let twice = r
        .checked_abs()
        .and_then(|v| v.checked_mul(i256::from_i128(2)))
        .ok_or(FinanceError::Overflow)?;
    let odd = q
        .checked_rem(i256::from_i128(2))
        .ok_or(FinanceError::Overflow)?
        != i256::ZERO;
    let rounded = if twice > d || (twice == d && odd) {
        let direction = if n < i256::ZERO { -1 } else { 1 };
        q.checked_add(i256::from_i128(direction))
            .ok_or(FinanceError::Overflow)?
    } else {
        q
    };
    rounded.to_i128().ok_or(FinanceError::Overflow)
}

/// Computes `a * b / denominator`, rounding once to nearest, ties to even.
pub fn mul_div(a: i128, b: i128, denominator: i128) -> Result<i128, FinanceError> {
    let n = i256::from_i128(a)
        .checked_mul(i256::from_i128(b))
        .ok_or(FinanceError::Overflow)?;
    rounded_div(n, i256::from_i128(denominator))
}

/// Multiplies two values represented at scale 8.
pub fn multiply(a: i128, b: i128) -> Result<i128, FinanceError> {
    mul_div(a, b, SCALE)
}

/// Position state; open cost is the signed cost of the absolute open quantity.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AverageCost {
    pub quantity: i128,
    pub open_cost: i128,
    pub realized: i128,
}

impl AverageCost {
    /// Applies one execution and returns the realized P&L of this execution.
    /// The state is unchanged when validation or arithmetic fails.
    pub fn execute(&mut self, side: i8, quantity: i128, price: i128) -> Result<i128, FinanceError> {
        if !matches!(side, -1 | 1) || quantity <= 0 {
            return Err(FinanceError::InvalidExecution);
        }
        let execution_notional = multiply(quantity, price)?;
        let mut next = *self;
        let signed = if side == 1 {
            quantity
        } else {
            quantity.checked_neg().ok_or(FinanceError::Overflow)?
        };
        if next.quantity == 0 || next.quantity.signum() == signed.signum() {
            next.quantity = next
                .quantity
                .checked_add(signed)
                .ok_or(FinanceError::Overflow)?;
            next.open_cost = next
                .open_cost
                .checked_add(execution_notional)
                .ok_or(FinanceError::Overflow)?;
            *self = next;
            return Ok(0);
        }
        let old_abs = next.quantity.checked_abs().ok_or(FinanceError::Overflow)?;
        let closed = old_abs.min(quantity);
        let allocated = if closed == old_abs {
            next.open_cost
        } else {
            mul_div(next.open_cost, closed, old_abs)?
        };
        let proceeds = multiply(closed, price)?;
        let pnl = if next.quantity > 0 {
            proceeds.checked_sub(allocated)
        } else {
            allocated.checked_sub(proceeds)
        }
        .ok_or(FinanceError::Overflow)?;
        next.realized = next
            .realized
            .checked_add(pnl)
            .ok_or(FinanceError::Overflow)?;
        next.quantity = next
            .quantity
            .checked_add(signed)
            .ok_or(FinanceError::Overflow)?;
        next.open_cost = next
            .open_cost
            .checked_sub(allocated)
            .ok_or(FinanceError::Overflow)?;
        if quantity > closed {
            next.open_cost = execution_notional
                .checked_sub(proceeds)
                .ok_or(FinanceError::Overflow)?;
        }
        *self = next;
        Ok(pnl)
    }

    pub fn unit_cost(&self) -> Result<Option<i128>, FinanceError> {
        if self.quantity == 0 {
            return Ok(None);
        }
        let abs = self.quantity.checked_abs().ok_or(FinanceError::Overflow)?;
        Ok(Some(mul_div(self.open_cost, SCALE, abs)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ties_even_with_both_signs() {
        assert_eq!(mul_div(1, 1, 2), Ok(0));
        assert_eq!(mul_div(3, 1, 2), Ok(2));
        assert_eq!(mul_div(-1, 1, 2), Ok(0));
        assert_eq!(mul_div(-3, 1, 2), Ok(-2));
    }
    #[test]
    fn negative_price_position_and_close() {
        let mut p = AverageCost::default();
        p.execute(1, 2 * SCALE, -10 * SCALE).unwrap();
        assert_eq!(p.open_cost, -20 * SCALE);
        p.execute(-1, SCALE, 0).unwrap();
        assert_eq!(p.realized, 10 * SCALE);
        assert_eq!(p.open_cost, -10 * SCALE);
    }
    #[test]
    fn fractional_flip_conserves_rounded_notional() {
        let mut p = AverageCost {
            quantity: 1,
            open_cost: 0,
            realized: 0,
        };
        p.execute(-1, 3, SCALE / 2).unwrap();
        assert_eq!(p.quantity, -2);
        assert_eq!(p.open_cost, 2);
    }
    #[test]
    fn long_close_and_flip() {
        let mut p = AverageCost::default();
        for (side, qty, price) in [(1, 10, 100), (1, 10, 120), (-1, 5, 130), (-1, 20, 90)] {
            p.execute(side, qty * SCALE, price * SCALE).unwrap();
        }
        assert_eq!(p.quantity, -5 * SCALE);
        assert_eq!(p.open_cost, 450 * SCALE);
        assert_eq!(p.realized, -200 * SCALE);
        assert_eq!(p.unit_cost(), Ok(Some(90 * SCALE)));
    }
}
