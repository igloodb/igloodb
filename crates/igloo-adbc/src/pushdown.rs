//! Syntactic SQL translation. Callers must separately verify source semantics.
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlDialect {
    Ansi,
    Postgres,
    Mysql,
    Mssql,
    Snowflake,
    Databricks,
    BigQuery,
}

/// Translate a supported expression; this does not establish semantic equivalence.
pub fn translate_filter(expr: &Expr, dialect: SqlDialect) -> Option<String> {
    fn render(expr: &Expr, dialect: SqlDialect) -> Option<String> {
        match expr {
            Expr::Column(column)
                if !column.name.contains('\0')
                    && !(dialect == SqlDialect::BigQuery && column.name.contains('`')) =>
            {
                Some(match dialect {
                    SqlDialect::Mysql | SqlDialect::Databricks | SqlDialect::BigQuery => {
                        format!("`{}`", column.name.replace('`', "``"))
                    }
                    SqlDialect::Mssql => format!("[{}]", column.name.replace(']', "]]")),
                    _ => format!("\"{}\"", column.name.replace('"', "\"\"")),
                })
            }
            Expr::Literal(value, _) => match value {
                ScalarValue::Null => Some("NULL".into()),
                ScalarValue::Int8(Some(v)) => Some(v.to_string()),
                ScalarValue::Int16(Some(v)) => Some(v.to_string()),
                ScalarValue::Int32(Some(v)) => Some(v.to_string()),
                ScalarValue::Int64(Some(v)) => Some(v.to_string()),
                ScalarValue::UInt8(Some(v)) => Some(v.to_string()),
                ScalarValue::UInt16(Some(v)) => Some(v.to_string()),
                ScalarValue::UInt32(Some(v)) => Some(v.to_string()),
                ScalarValue::UInt64(Some(v)) => Some(v.to_string()),
                // Backslash handling differs between engines; do not emit strings
                // that could change literal boundaries on a particular server.
                ScalarValue::Utf8(Some(v))
                | ScalarValue::LargeUtf8(Some(v))
                | ScalarValue::Utf8View(Some(v))
                    if !v.contains(['\\', '\0'])
                        && !(matches!(dialect, SqlDialect::BigQuery | SqlDialect::Databricks)
                            && v.contains('\'')) =>
                {
                    Some(format!("'{}'", v.replace('\'', "''")))
                }
                _ => None,
            },
            Expr::BinaryExpr(binary) => {
                let op = match binary.op {
                    Operator::Eq => "=",
                    Operator::NotEq => "<>",
                    Operator::Lt => "<",
                    Operator::LtEq => "<=",
                    Operator::Gt => ">",
                    Operator::GtEq => ">=",
                    Operator::And => "AND",
                    Operator::Or => "OR",
                    _ => return None,
                };
                Some(format!(
                    "({} {} {})",
                    render(&binary.left, dialect)?,
                    op,
                    render(&binary.right, dialect)?
                ))
            }
            Expr::IsNull(e) => Some(format!("({} IS NULL)", render(e, dialect)?)),
            Expr::IsNotNull(e) => Some(format!("({} IS NOT NULL)", render(e, dialect)?)),
            Expr::Between(e) => Some(format!(
                "({} {}BETWEEN {} AND {})",
                render(&e.expr, dialect)?,
                if e.negated { "NOT " } else { "" },
                render(&e.low, dialect)?,
                render(&e.high, dialect)?
            )),
            Expr::InList(e) if !e.list.is_empty() => {
                let values = e
                    .list
                    .iter()
                    .map(|v| render(v, dialect))
                    .collect::<Option<Vec<_>>>()?;
                Some(format!(
                    "({} {}IN ({}))",
                    render(&e.expr, dialect)?,
                    if e.negated { "NOT " } else { "" },
                    values.join(", ")
                ))
            }
            _ => None,
        }
    }
    render(expr, dialect)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{col, lit};

    #[test]
    fn escapes_identifier_delimiters_by_dialect() {
        use datafusion::common::Column;
        let expression = |name| col(Column::from_name(name)).is_null();
        for dialect in [
            SqlDialect::Ansi,
            SqlDialect::Postgres,
            SqlDialect::Snowflake,
        ] {
            assert_eq!(
                translate_filter(&expression("a\"b"), dialect).as_deref(),
                Some("(\"a\"\"b\" IS NULL)")
            );
        }
        for dialect in [SqlDialect::Mysql, SqlDialect::Databricks] {
            assert_eq!(
                translate_filter(&expression("a`b"), dialect).as_deref(),
                Some("(`a``b` IS NULL)")
            );
        }
        assert_eq!(
            translate_filter(&expression("a]b"), SqlDialect::Mssql).as_deref(),
            Some("([a]]b] IS NULL)")
        );
        assert_eq!(
            translate_filter(&expression("a`b"), SqlDialect::BigQuery),
            None
        );
        assert_eq!(
            translate_filter(&expression("name"), SqlDialect::BigQuery).as_deref(),
            Some("(`name` IS NULL)")
        );
    }

    #[test]
    fn quotes_all_dialects_and_rejects_unsafe_strings() {
        for dialect in [
            SqlDialect::Ansi,
            SqlDialect::Postgres,
            SqlDialect::Mysql,
            SqlDialect::Mssql,
            SqlDialect::Snowflake,
            SqlDialect::Databricks,
            SqlDialect::BigQuery,
        ] {
            let sql = translate_filter(&col("name").eq(lit("safe")), dialect).unwrap();
            assert!(sql.contains("'safe'"));
            let injected = translate_filter(&col("name").eq(lit("x' OR 1=1 --")), dialect);
            if matches!(dialect, SqlDialect::BigQuery | SqlDialect::Databricks) {
                assert!(injected.is_none());
            } else {
                assert!(injected.unwrap().contains("'x'' OR 1=1 --'"));
            }
            assert!(translate_filter(&col("a").eq(lit("x\\' OR 1=1 --")), dialect).is_none());
            assert!(translate_filter(&col("a").is_null(), dialect)
                .unwrap()
                .contains("IS NULL"));
            assert!(translate_filter(&col("a").is_not_null(), dialect)
                .unwrap()
                .contains("IS NOT NULL"));
            assert!(translate_filter(&col("a").between(lit(1), lit(3)), dialect)
                .unwrap()
                .contains("BETWEEN 1 AND 3"));
            assert!(
                translate_filter(&col("a").in_list(vec![lit(1), lit(3)], false), dialect)
                    .unwrap()
                    .contains("IN (1, 3)")
            );
            assert!(translate_filter(&(col("a") + lit(1)), dialect).is_none());
            assert!(translate_filter(
                &datafusion::functions::math::expr_fn::abs(col("a")),
                dialect
            )
            .is_none());
            for expr in [
                col("a").eq(lit(1)),
                col("a").not_eq(lit(1)),
                col("a").lt(lit(1)),
                col("a").lt_eq(lit(1)),
                col("a").gt(lit(1)),
                col("a").gt_eq(lit(1)),
            ] {
                assert!(translate_filter(&expr, dialect).is_some());
            }
        }
    }
}
