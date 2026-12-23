//! Conservatively validated mutations executed only against private branch snapshots.
use std::collections::HashSet;
use std::sync::Arc;

use datafusion::datasource::MemTable;
use datafusion::execution::context::SQLOptions;
use datafusion::logical_expr::{dml::WriteOp, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::{
    ast::{BinaryOperator, Expr, Statement, UnaryOperator, Value},
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use igloo_branch::TrustedMemorySnapshot;

use crate::agent::{AgentError, MAX_SQL_BYTES};

pub(crate) struct MutationResult {
    pub snapshot: Option<TrustedMemorySnapshot>,
    pub plan: String,
    pub operation: &'static str,
    pub affected_rows_upper_bound: usize,
}

pub(crate) enum BranchCommand {
    Create(String),
    Drop(String),
    Diff(String),
}

impl BranchCommand {
    pub(crate) fn parse(sql: &str) -> Option<Self> {
        if sql.len() > MAX_SQL_BYTES {
            return None;
        }
        let tokens: Vec<_> = Tokenizer::new(&GenericDialect {}, sql)
            .tokenize()
            .ok()?
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .collect();
        let tokens = tokens.strip_suffix(&[Token::SemiColon]).unwrap_or(&tokens);
        let [operation, branch, name, suffix @ ..] = tokens else {
            return None;
        };
        let is_keyword = |token: &Token, keyword: &str| {
            matches!(token, Token::Word(word)
                if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(keyword))
        };
        let Token::Word(name) = name else {
            return None;
        };
        if !is_keyword(branch, "BRANCH")
            || name.value.is_empty()
            || name.value.eq_ignore_ascii_case("main")
            || !name
                .value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return None;
        }
        if is_keyword(operation, "CREATE")
            && (suffix.is_empty()
                || matches!(suffix, [from, parent] if is_keyword(from, "FROM") && is_keyword(parent, "MAIN")))
        {
            Some(Self::Create(name.value.clone()))
        } else if is_keyword(operation, "DROP") && suffix.is_empty() {
            Some(Self::Drop(name.value.clone()))
        } else if is_keyword(operation, "DIFF") && suffix.is_empty() {
            Some(Self::Diff(name.value.clone()))
        } else {
            None
        }
    }

    pub(crate) fn description(&self) -> &'static str {
        match self {
            Self::Create(_) => "create an isolated branch from main",
            Self::Drop(_) => "drop an isolated branch",
            Self::Diff(_) => "diff an isolated branch against its base",
        }
    }
}

pub(crate) fn snapshot_row_count(snapshot: &TrustedMemorySnapshot) -> Option<usize> {
    snapshot
        .batches()
        .iter()
        .try_fold(0usize, |rows, batch| rows.checked_add(batch.num_rows()))
}

// No functions, subqueries, external tables, placeholders, custom operators or
// string concatenation: evaluation must remain within the private snapshot.
fn safe_expr(expr: &Expr, schema: &arrow::datatypes::Schema, allow_pii: bool) -> bool {
    match expr {
        Expr::Identifier(id) => {
            id.quote_style.is_none()
                && schema
                    .field_with_name(&id.value)
                    .is_ok_and(|field| allow_pii || !igloo_branch::is_pii_field(field))
        }
        Expr::Value(v) => matches!(
            v.value,
            Value::Number(_, _) | Value::SingleQuotedString(_) | Value::Boolean(_) | Value::Null
        ),
        Expr::Nested(e)
        | Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::IsTrue(e)
        | Expr::IsNotTrue(e)
        | Expr::IsFalse(e)
        | Expr::IsNotFalse(e) => safe_expr(e, schema, allow_pii),
        Expr::UnaryOp { op, expr } => {
            matches!(
                op,
                UnaryOperator::Plus | UnaryOperator::Minus | UnaryOperator::Not
            ) && safe_expr(expr, schema, allow_pii)
        }
        Expr::BinaryOp { left, op, right } => {
            matches!(
                op,
                BinaryOperator::Plus
                    | BinaryOperator::Minus
                    | BinaryOperator::Multiply
                    | BinaryOperator::Divide
                    | BinaryOperator::Modulo
                    | BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::And
                    | BinaryOperator::Or
            ) && safe_expr(left, schema, allow_pii)
                && safe_expr(right, schema, allow_pii)
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            safe_expr(expr, schema, allow_pii)
                && safe_expr(low, schema, allow_pii)
                && safe_expr(high, schema, allow_pii)
        }
        Expr::InList { expr, list, .. } => {
            list.len() <= 1000
                && safe_expr(expr, schema, allow_pii)
                && list.iter().all(|e| safe_expr(e, schema, allow_pii))
        }
        _ => false,
    }
}

/// Select only a plain, unqualified branch table name; all SQL is validated again below.
pub(crate) fn mutation_target(sql: &str) -> Option<String> {
    if sql.is_empty() || sql.len() > MAX_SQL_BYTES {
        return None;
    }
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let table = match statement {
        Statement::Update(update) => update.table.to_string(),
        Statement::Insert(insert) => insert.table.to_string(),
        Statement::Delete(delete) => delete.from.to_string().strip_prefix("FROM ")?.to_owned(),
        _ => return None,
    };
    crate::config::validate_source_name(&table).ok()?;
    Some(table)
}

fn mutation_kind(
    sql: &str,
    table: &str,
    snapshot: &TrustedMemorySnapshot,
) -> Option<(&'static str, WriteOp)> {
    if sql.is_empty()
        || sql.len() > MAX_SQL_BYTES
        || crate::config::validate_source_name(table).is_err()
    {
        return None;
    }
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let schema = snapshot.schema();
    match statement {
        Statement::Update(update) => {
            if update.assignments.is_empty() {
                return None;
            }
            let mut names = HashSet::new();
            for assignment in &update.assignments {
                let name = assignment.target.to_string();
                let field = schema.field_with_name(&name).ok()?;
                if name == snapshot.key_column()
                    || !safe_expr(&assignment.value, schema, igloo_branch::is_pii_field(field))
                    || !names.insert(name)
                {
                    return None;
                }
            }
            if update
                .selection
                .as_ref()
                .is_some_and(|e| !safe_expr(e, schema, true))
            {
                return None;
            }
            let assignments = update
                .assignments
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            let selection = update
                .selection
                .as_ref()
                .map(|e| format!(" WHERE {e}"))
                .unwrap_or_default();
            if statement.to_string() != format!("UPDATE {table} SET {assignments}{selection}") {
                return None;
            }
            Some(("update", WriteOp::Update))
        }
        Statement::Delete(delete) => {
            if delete
                .selection
                .as_ref()
                .is_some_and(|e| !safe_expr(e, schema, true))
            {
                return None;
            }
            let selection = delete
                .selection
                .as_ref()
                .map(|e| format!(" WHERE {e}"))
                .unwrap_or_default();
            if statement.to_string() != format!("DELETE FROM {table}{selection}") {
                return None;
            }
            Some(("delete", WriteOp::Delete))
        }
        _ => None,
    }
}

/// Accept only a plain snapshot-to-snapshot SELECT; no expressions, functions or external scans.
pub(crate) fn snapshot_copy(sql: &str) -> Option<(&'static str, String, String, String)> {
    if sql.is_empty() || sql.len() > MAX_SQL_BYTES {
        return None;
    }
    let statements = Parser::parse_sql(&GenericDialect {}, sql).ok()?;
    let [statement] = statements.as_slice() else {
        return None;
    };
    let (kind, target, query) = match statement {
        Statement::Insert(insert) => (
            "insert",
            insert.table.to_string(),
            insert.source.as_ref()?.to_string(),
        ),
        Statement::CreateTable(create) => (
            "create_table",
            create.name.to_string(),
            create.query.as_ref()?.to_string(),
        ),
        _ => return None,
    };
    let source = query.strip_prefix("SELECT * FROM ")?.to_owned();
    crate::config::validate_source_name(&source).ok()?;
    crate::config::validate_source_name(&target).ok()?;
    if kind == "create_table" && target == "sample_events" {
        return None;
    }
    let expected = if kind == "insert" {
        format!("INSERT INTO {target} {query}")
    } else {
        format!("CREATE TABLE {target} AS {query}")
    };
    if statement.to_string() != expected {
        return None;
    }
    Some((kind, target, source, query))
}

pub(crate) async fn execute_snapshot_mutation(
    sql: &str,
    table: &str,
    snapshot: &TrustedMemorySnapshot,
    explain: bool,
    max_bytes: usize,
) -> Result<Option<MutationResult>, AgentError> {
    let Some((operation, expected_op)) = mutation_kind(sql, table, snapshot) else {
        return Ok(None);
    };
    let budget_error = || {
        AgentError::new(
            "branch_error",
            "Branch snapshot exceeds the mutation budget.",
            "Increase the branch quota or reduce the source size.",
        )
    };
    let bytes = snapshot
        .batches()
        .iter()
        .try_fold(0usize, |n, b| n.checked_add(b.get_array_memory_size()))
        .ok_or_else(budget_error)?;
    if bytes > max_bytes {
        return Err(budget_error());
    }
    let rows = snapshot_row_count(snapshot).ok_or_else(budget_error)?;
    // Literal string assignments can grow every row; reject a conservative upper bound before execution.
    if operation == "update" && rows.checked_mul(sql.len()).is_none_or(|n| n > max_bytes) {
        return Err(budget_error());
    }
    let ctx = SessionContext::new();
    let mem = MemTable::try_new(snapshot.schema().clone(), vec![snapshot.batches().to_vec()])?;
    ctx.register_table(table, Arc::new(mem))?;
    let plan = ctx.state().create_logical_plan(sql).await?;
    let LogicalPlan::Dml(ref dml) = plan else {
        return Err(AgentError::new(
            "read_only_violation",
            "Invalid branch mutation plan.",
            "Use a supported isolated mutation.",
        ));
    };
    if dml.table_name.table() != table
        || dml.op != expected_op
        || SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false)
            .verify_plan(dml.input.as_ref())
            .is_err()
    {
        return Err(AgentError::new(
            "read_only_violation",
            "Invalid branch mutation plan.",
            "Use a supported isolated mutation.",
        ));
    }
    let display = plan.display_indent_schema().to_string();
    if explain {
        return Ok(Some(MutationResult {
            snapshot: None,
            plan: display,
            operation,
            affected_rows_upper_bound: rows,
        }));
    }
    // MemTable UPDATE/DELETE can mutate during physical planning, so execute only
    // after validating the complete logical plan and only in this private context.
    ctx.execute_logical_plan(plan).await?.collect().await?;
    let batches = ctx.table(table).await?.collect().await?;
    let bytes = batches
        .iter()
        .try_fold(0usize, |n, b| n.checked_add(b.get_array_memory_size()))
        .ok_or_else(budget_error)?;
    if bytes > max_bytes {
        return Err(budget_error());
    }
    let snapshot = TrustedMemorySnapshot::try_new(
        snapshot.schema().clone(),
        batches,
        snapshot.key_column().to_owned(),
    )?;
    Ok(Some(MutationResult {
        snapshot: Some(snapshot),
        plan: display,
        operation,
        affected_rows_upper_bound: rows,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;

    #[test]
    fn snapshot_copy_rejects_expressions_and_external_sources() {
        assert!(snapshot_copy("INSERT INTO dst SELECT * FROM src").is_some());
        assert!(snapshot_copy("CREATE TABLE dst AS SELECT * FROM src").is_some());
        for sql in [
            "INSERT INTO dst SELECT * FROM read_csv('x')",
            "CREATE EXTERNAL TABLE dst AS SELECT * FROM src",
            "INSERT INTO dst SELECT * FROM src; DROP TABLE dst",
            "CREATE TABLE dst AS SELECT id FROM src",
            "INSERT INTO dst SELECT * FROM src WHERE id = 1",
        ] {
            assert!(snapshot_copy(sql).is_none(), "{sql}");
        }
    }

    fn sample() -> TrustedMemorySnapshot {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec![Some("one"), None, Some("three")])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
            ],
        )
        .unwrap();
        TrustedMemorySnapshot::try_new(schema, vec![batch], "id".into()).unwrap()
    }

    #[tokio::test]
    async fn expression_mutations_are_private_and_explain_does_not_execute() {
        let before = sample();
        let explain = execute_snapshot_mutation(
            "UPDATE sample_events SET amount = amount + 5 WHERE id > 1",
            "sample_events",
            &before,
            true,
            1_000_000,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(explain.snapshot.is_none());
        let changed = execute_snapshot_mutation(
            "UPDATE sample_events SET amount = amount + 5 WHERE id > 1",
            "sample_events",
            &before,
            false,
            1_000_000,
        )
        .await
        .unwrap()
        .unwrap()
        .snapshot
        .unwrap();
        let amounts = changed.batches()[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(amounts.values(), &[10, 25, 35]);
        let original = before.batches()[0]
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(original.values(), &[10, 20, 30]);
        let deleted = execute_snapshot_mutation(
            "DELETE FROM sample_events WHERE name IS NULL OR amount BETWEEN 30 AND 40",
            "sample_events",
            &changed,
            false,
            1_000_000,
        )
        .await
        .unwrap()
        .unwrap()
        .snapshot
        .unwrap();
        assert_eq!(
            deleted
                .batches()
                .iter()
                .map(RecordBatch::num_rows)
                .sum::<usize>(),
            1
        );
    }

    #[test]
    fn rejects_external_access_key_updates_and_stacked_statements() {
        let snapshot = sample();
        for sql in [
            "UPDATE sample_events SET id = 4 WHERE id = 1",
            "UPDATE sample_events SET name = (SELECT 'bad') WHERE id = 1",
            "UPDATE sample_events SET name = read_file('/tmp/secret') WHERE id = 1",
            "DELETE FROM sample_events WHERE id IN (SELECT id FROM other)",
            "DELETE FROM sample_events; DROP TABLE sample_events",
            "UPDATE sample_events SET name = 'x' FROM other WHERE id = 1",
        ] {
            assert!(
                mutation_kind(sql, "sample_events", &snapshot).is_none(),
                "{sql}"
            );
        }
    }
}
