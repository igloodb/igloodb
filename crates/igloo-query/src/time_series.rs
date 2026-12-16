//! Fixed-width, epoch-aligned time buckets for timestamp values.
//!
//! The interval must be a scalar, positive fixed duration with no calendar
//! months, exactly representable in the timestamp's unit. Bucket boundaries
//! outside the timestamp's signed 64-bit range produce an error.

use arrow::array::{make_array, new_null_array, Array, Int64Array, Scalar};
use arrow::compute::kernels::{cmp, numeric, zip};
use arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::prelude::SessionContext;

#[derive(Debug, PartialEq, Eq, Hash)]
struct TimeBucket {
    signature: Signature,
}

impl ScalarUDFImpl for TimeBucket {
    fn name(&self) -> &str {
        "time_bucket"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        match types {
            [DataType::Interval(_), DataType::Timestamp(_, _)] => Ok(types[1].clone()),
            _ => Err(DataFusionError::Plan(
                "time_bucket requires an interval and a timestamp".into(),
            )),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let interval = match &args.args[0] {
            ColumnarValue::Scalar(v) => v,
            _ => {
                return Err(DataFusionError::Execution(
                    "time_bucket interval must be a scalar".into(),
                ))
            }
        };
        let ts_type = args.args[1].data_type();
        let unit = match &ts_type {
            DataType::Timestamp(unit, _) => unit,
            _ => {
                return Err(DataFusionError::Execution(
                    "time_bucket requires a timestamp".into(),
                ))
            }
        };
        let scalar = matches!(&args.args[1], ColumnarValue::Scalar(_));
        let input = args.args[1]
            .clone()
            .into_array(if scalar { 1 } else { args.number_rows })?;
        let nanos = match interval {
            ScalarValue::IntervalMonthDayNano(Some(v)) if v.months == 0 => {
                i128::from(v.days) * 86_400_000_000_000 + i128::from(v.nanoseconds)
            }
            ScalarValue::IntervalDayTime(Some(v)) => {
                i128::from(v.days) * 86_400_000_000_000 + i128::from(v.milliseconds) * 1_000_000
            }
            ScalarValue::IntervalYearMonth(Some(_))
            | ScalarValue::IntervalMonthDayNano(Some(_)) => {
                return Err(DataFusionError::Execution(
                    "time_bucket does not support calendar months".into(),
                ))
            }
            ScalarValue::IntervalMonthDayNano(None)
            | ScalarValue::IntervalDayTime(None)
            | ScalarValue::IntervalYearMonth(None)
            | ScalarValue::Null => {
                let output = new_null_array(&ts_type, input.len());
                return if scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        &output, 0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(output))
                };
            }
            _ => {
                return Err(DataFusionError::Execution(
                    "time_bucket requires an interval".into(),
                ))
            }
        };
        if nanos <= 0 {
            return Err(DataFusionError::Execution(
                "time_bucket interval must be positive".into(),
            ));
        }
        let scale = match unit {
            TimeUnit::Second => 1_000_000_000,
            TimeUnit::Millisecond => 1_000_000,
            TimeUnit::Microsecond => 1_000,
            TimeUnit::Nanosecond => 1,
        };
        if nanos % scale != 0 || nanos / scale > i128::from(i64::MAX) {
            return Err(DataFusionError::Execution(
                "time_bucket interval is not representable in the timestamp unit".into(),
            ));
        }
        let width = Scalar::new(Int64Array::from(vec![(nanos / scale) as i64]));
        let zero = Scalar::new(Int64Array::from(vec![0]));
        let ints = make_array(
            input
                .to_data()
                .into_builder()
                .data_type(DataType::Int64)
                .build()?,
        );
        let remainder = numeric::rem(&ints, &width)?;
        let negative = cmp::lt(&remainder, &zero)?;
        let adjusted = numeric::add_wrapping(&remainder, &width)?;
        let offset = zip::zip(&negative, &adjusted, &remainder)?;
        let buckets = numeric::sub(&ints, &offset)?;
        let output = make_array(
            buckets
                .to_data()
                .into_builder()
                .data_type(ts_type)
                .build()?,
        );
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &output, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

/// Register the fixed-width `time_bucket(interval, timestamp)` function.
pub fn register(ctx: &SessionContext) {
    ctx.register_udf(ScalarUDF::from(TimeBucket {
        signature: Signature::any(2, Volatility::Immutable),
    }));
}
