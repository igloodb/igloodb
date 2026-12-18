//! Conservative SQL filter translation contract.
use datafusion::logical_expr::Expr;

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

/// Returns no pushdown until a filter can be translated safely.
pub fn translate_filter(_expr: &Expr, _dialect: SqlDialect) -> Option<String> {
    None
}
