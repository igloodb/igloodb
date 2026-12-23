//! Conservative SQLite promotion scripts for the restricted three-column snapshot.
use datafusion::error::{DataFusionError, Result};
use serde_json::Value;
use std::path::Path;

fn invalid() -> DataFusionError {
    DataFusionError::Execution("unsupported SQLite promotion input".into())
}
fn literal(value: &str) -> Result<String> {
    if value.contains('\0') {
        return Err(invalid());
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}
fn rows_sql(table: &str, rows: &Value) -> Result<String> {
    let rows = rows.as_array().ok_or_else(invalid)?;
    let mut sql = String::new();
    for row in rows {
        let obj = row.as_object().ok_or_else(invalid)?;
        if obj.len() != 3 {
            return Err(invalid());
        }
        let id: i64 = obj
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?
            .parse()
            .map_err(|_| invalid())?;
        let account: i64 = obj
            .get("account_id")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?
            .parse()
            .map_err(|_| invalid())?;
        let event = match obj.get("event").ok_or_else(invalid)? {
            Value::Null => "NULL".to_string(),
            Value::String(s) => literal(s)?,
            _ => return Err(invalid()),
        };
        sql.push_str(&format!(
            "INSERT INTO temp.{table} VALUES ({id},{event},{account});\n"
        ));
    }
    Ok(sql)
}
/// Return a transaction to run in a fresh SQLite connection, bound to the canonical
/// database path. The caller MUST stop on the first error and roll back the transaction.
/// Other tables are permitted only when none references sample_events with a foreign key.
pub fn checked_script(path: &Path, before: &Value, after: &Value) -> Result<String> {
    let canonical = path.canonicalize().map_err(|_| invalid())?;
    let db = literal(canonical.to_str().ok_or_else(invalid)?)?;
    let before_sql = rows_sql("igloo_before", before)?;
    let after_sql = rows_sql("igloo_after", after)?;
    if before_sql.len().saturating_add(after_sql.len()) > 262_144 {
        return Err(invalid());
    }
    let equal = |name: &str| {
        format!("NOT EXISTS(SELECT id,event COLLATE BINARY,account_id FROM main.sample_events EXCEPT SELECT id,event COLLATE BINARY,account_id FROM temp.{name}) AND NOT EXISTS(SELECT id,event COLLATE BINARY,account_id FROM temp.{name} EXCEPT SELECT id,event COLLATE BINARY,account_id FROM main.sample_events)")
    };
    let b = equal("igloo_before");
    let a = equal("igloo_after");
    Ok(format!("BEGIN IMMEDIATE;\nCREATE TEMP TABLE igloo_before(id INTEGER PRIMARY KEY,event TEXT,account_id INTEGER NOT NULL);\nCREATE TEMP TABLE igloo_after(id INTEGER PRIMARY KEY,event TEXT,account_id INTEGER NOT NULL);\n{before_sql}{after_sql}CREATE TEMP TABLE igloo_guard(ok INTEGER NOT NULL CHECK(ok=1));\nINSERT OR ROLLBACK INTO temp.igloo_guard SELECT CASE WHEN (SELECT file FROM pragma_database_list WHERE name='main')={db} AND EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='sample_events') AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema AS t, pragma_foreign_key_list(t.name) AS f WHERE t.type='table' AND f.\"table\" COLLATE NOCASE='sample_events') AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type IN ('trigger','view')) AND NOT EXISTS(SELECT 1 FROM pragma_foreign_key_list('sample_events')) AND NOT EXISTS(SELECT 1 FROM main.sample_events WHERE typeof(id)!='integer' OR typeof(account_id)!='integer' OR (event IS NOT NULL AND typeof(event)!='text')) AND (SELECT count(*) FROM pragma_table_info('sample_events'))=3 AND (SELECT count(*) FROM pragma_table_info('sample_events') WHERE (cid=0 AND name='id' AND upper(type)='INTEGER' AND pk=1) OR (cid=1 AND name='event' AND upper(type)='TEXT') OR (cid=2 AND name='account_id' AND upper(type)='INTEGER'))=3 AND (({b}) OR ({a})) THEN 1 ELSE 0 END;\nCREATE TEMP TABLE igloo_apply(flag INTEGER);\nINSERT INTO temp.igloo_apply SELECT CASE WHEN EXISTS(SELECT 1 FROM temp.igloo_guard WHERE ok=1) AND ({b}) AND NOT ({a}) THEN 1 ELSE 0 END;\nDELETE FROM main.sample_events WHERE (SELECT flag FROM temp.igloo_apply)=1;\nINSERT INTO main.sample_events SELECT * FROM temp.igloo_after WHERE (SELECT flag FROM temp.igloo_apply)=1;\nDROP TABLE temp.igloo_before; DROP TABLE temp.igloo_after; DROP TABLE temp.igloo_apply; DROP TABLE temp.igloo_guard;\nCOMMIT;\n"))
}

/// Generate an idempotent checked transaction for an explicitly bound SQLite table.
/// Only Int64 and Utf8 columns are accepted. Schema and foreign-key checks run
/// in the transaction before any source write.
pub fn checked_script_for(
    path: &Path,
    table: &str,
    key: &str,
    schema: &datafusion::arrow::datatypes::Schema,
    before: &Value,
    after: &Value,
) -> Result<String> {
    use datafusion::arrow::datatypes::DataType;
    let quote = |name: &str| -> Result<String> {
        if name.is_empty() || name.contains('\0') {
            return Err(invalid());
        }
        Ok(format!("\"{}\"", name.replace('"', "\"\"")))
    };
    let canonical = path.canonicalize().map_err(|_| invalid())?;
    let db = literal(canonical.to_str().ok_or_else(invalid)?)?;
    let table_sql = quote(table)?;
    let key_idx = schema.index_of(key).map_err(|_| invalid())?;
    if schema.fields().is_empty() || schema.fields().len() > 64 {
        return Err(invalid());
    }
    let mut columns = Vec::new();
    let mut definitions = Vec::new();
    let mut checks = Vec::new();
    let mut type_checks = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        let name = quote(field.name())?;
        let (kind, expected) = match field.data_type() {
            DataType::Int64 => ("INTEGER", "integer"),
            DataType::Utf8 => ("TEXT", "text"),
            _ => return Err(invalid()),
        };
        columns.push(if expected == "text" {
            format!("{name} COLLATE BINARY")
        } else {
            name.clone()
        });
        definitions.push(format!(
            "{name} {kind}{}",
            if i == key_idx {
                " PRIMARY KEY NOT NULL"
            } else {
                ""
            }
        ));
        checks.push(format!(
            "(cid={i} AND name={} AND upper(type)='{kind}'{})",
            literal(field.name())?,
            if i == key_idx {
                " AND pk=1"
            } else {
                " AND pk=0"
            }
        ));
        type_checks.push(format!(
            "({name} IS NOT NULL AND typeof({name})!='{expected}')"
        ));
    }
    let render = |temp: &str, rows: &Value| -> Result<String> {
        let mut sql = String::new();
        for row in rows.as_array().ok_or_else(invalid)? {
            let obj = row.as_object().ok_or_else(invalid)?;
            if obj.len() != schema.fields().len() {
                return Err(invalid());
            }
            let mut values = Vec::new();
            for field in schema.fields() {
                let value = obj.get(field.name()).ok_or_else(invalid)?;
                values.push(match (field.data_type(), value) {
                    (_, Value::Null) => "NULL".to_owned(),
                    (DataType::Int64, Value::String(v)) => {
                        v.parse::<i64>().map_err(|_| invalid())?.to_string()
                    }
                    (DataType::Utf8, Value::String(v)) => literal(v)?,
                    _ => return Err(invalid()),
                });
            }
            sql.push_str(&format!(
                "INSERT INTO temp.{temp} VALUES ({});\n",
                values.join(",")
            ));
        }
        Ok(sql)
    };
    let before_sql = render("igloo_before", before)?;
    let after_sql = render("igloo_after", after)?;
    if before_sql.len().saturating_add(after_sql.len()) > 262_144 {
        return Err(invalid());
    }
    let cols = columns.join(",");
    let equal = |name: &str| {
        format!("NOT EXISTS(SELECT {cols} FROM main.{table_sql} EXCEPT SELECT {cols} FROM temp.{name}) AND NOT EXISTS(SELECT {cols} FROM temp.{name} EXCEPT SELECT {cols} FROM main.{table_sql})")
    };
    let b = equal("igloo_before");
    let a = equal("igloo_after");
    let schema_name = literal(table)?;
    let definitions = definitions.join(",");
    let predicates = checks.join(" OR ");
    let type_checks = type_checks.join(" OR ");
    Ok(format!("BEGIN IMMEDIATE;\nCREATE TEMP TABLE igloo_before({definitions});\nCREATE TEMP TABLE igloo_after({definitions});\n{before_sql}{after_sql}CREATE TEMP TABLE igloo_guard(ok INTEGER NOT NULL CHECK(ok=1));\nINSERT OR ROLLBACK INTO temp.igloo_guard SELECT CASE WHEN (SELECT file FROM pragma_database_list WHERE name='main')={db} AND EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name={schema_name}) AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema AS t, pragma_foreign_key_list(t.name) AS f WHERE t.type='table' AND f.\"table\" COLLATE NOCASE={schema_name}) AND NOT EXISTS(SELECT 1 FROM main.sqlite_schema WHERE type IN ('trigger','view')) AND NOT EXISTS(SELECT 1 FROM pragma_foreign_key_list({schema_name})) AND NOT EXISTS(SELECT 1 FROM main.{table_sql} WHERE {type_checks}) AND (SELECT count(*) FROM pragma_table_info({schema_name}))={count} AND (SELECT count(*) FROM pragma_table_info({schema_name}) WHERE {predicates})={count} AND (({b}) OR ({a})) THEN 1 ELSE 0 END;\nCREATE TEMP TABLE igloo_apply(flag INTEGER);\nINSERT INTO temp.igloo_apply SELECT CASE WHEN EXISTS(SELECT 1 FROM temp.igloo_guard WHERE ok=1) AND ({b}) AND NOT ({a}) THEN 1 ELSE 0 END;\nDELETE FROM main.{table_sql} WHERE (SELECT flag FROM temp.igloo_apply)=1;\nINSERT INTO main.{table_sql} SELECT * FROM temp.igloo_after WHERE (SELECT flag FROM temp.igloo_apply)=1;\nDROP TABLE temp.igloo_before; DROP TABLE temp.igloo_after; DROP TABLE temp.igloo_apply; DROP TABLE temp.igloo_guard;\nCOMMIT;\n",count=schema.fields().len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    fn execute(path: &Path, sql: &str, keep_going: bool) -> bool {
        let runner = r#"import sqlite3, sys
con = sqlite3.connect(sys.argv[1], isolation_level=None)
keep_going = sys.argv[2] == '1'
buf = ''
failed = False
for ch in sys.stdin.read():
    buf += ch
    if ch == ';' and sqlite3.complete_statement(buf):
        try:
            con.execute(buf)
        except sqlite3.Error:
            failed = True
            if not keep_going:
                break
        buf = ''
con.close()
sys.exit(1 if failed else 0)
"#;
        let mut child = Command::new("python3")
            .arg("-c")
            .arg(runner)
            .arg(path)
            .arg(if keep_going { "1" } else { "0" })
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        write!(child.stdin.take().unwrap(), "{sql}").unwrap();
        child.wait().unwrap().success()
    }
    fn run(path: &Path, sql: &str) -> bool {
        execute(path, sql, false)
    }
    #[test]
    fn applies_once_and_rejects_conflict_without_writes() {
        let path = std::env::temp_dir().join(format!(
            "igloo-promotion-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert!(run(&path, "CREATE TABLE sample_events(id INTEGER PRIMARY KEY,event TEXT,account_id INTEGER NOT NULL); CREATE TABLE unrelated(note TEXT); INSERT INTO unrelated VALUES ('untouched'); INSERT INTO sample_events VALUES (1,'old',9);"));
        let path = path.canonicalize().unwrap();
        let before = serde_json::json!([{"id":"1","event":"old","account_id":"9"}]);
        let after = serde_json::json!([{"id":"1","event":"O'Reilly","account_id":"9"}]);
        let script = checked_script(&path, &before, &after).unwrap();
        assert!(run(&path, &script));
        assert!(run(&path, &script));
        assert!(run(&path, "UPDATE sample_events SET event='external';"));
        assert!(!run(&path, &script));
        // A client that continues after errors must not apply a stale proposal.
        assert!(!execute(&path, &script, true));
        let check = Command::new("python3").arg("-c")
            .arg("import sqlite3,sys; print(sqlite3.connect(sys.argv[1]).execute('SELECT event FROM sample_events').fetchone()[0])")
            .arg(&path).output().unwrap();
        assert_eq!(String::from_utf8(check.stdout).unwrap().trim(), "external");
        assert!(run(&path, "UPDATE sample_events SET event='old'; CREATE TABLE child(ref INTEGER REFERENCES SAMPLE_EVENTS(id));"));
        assert!(!run(&path, &script));
        let check = Command::new("python3").arg("-c")
            .arg("import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT event FROM sample_events').fetchone()[0]); print(c.execute('SELECT note FROM unrelated').fetchone()[0])")
            .arg(&path).output().unwrap();
        assert_eq!(
            String::from_utf8(check.stdout).unwrap().trim(),
            "old\nuntouched"
        );
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn arbitrary_identifiers_and_text_keys_are_checked() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let dir = std::env::temp_dir();
        let path = dir.join(format!(
            "igloo-quoted-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        assert!(run(&path, "CREATE TABLE \"odd\"\"table\"(\"sku\" TEXT PRIMARY KEY NOT NULL, \"some name\" TEXT, \"count\" INTEGER); INSERT INTO \"odd\"\"table\" VALUES ('a', 'old', 1);"));
        let path = path.canonicalize().unwrap();
        let schema = Schema::new(vec![
            Field::new("sku", DataType::Utf8, false),
            Field::new("some name", DataType::Utf8, true),
            Field::new("count", DataType::Int64, true),
        ]);
        let before = serde_json::json!([{"sku":"a","some name":"old","count":"1"}]);
        let after = serde_json::json!([{"sku":"a","some name":"O'Reilly","count":"2"}]);
        let script =
            checked_script_for(&path, "odd\"table", "sku", &schema, &before, &after).unwrap();
        assert!(run(&path, &script));
        assert!(run(&path, &script));
        assert!(run(&path, "UPDATE \"odd\"\"table\" SET \"count\"=3;"));
        assert!(!run(&path, &script));
        std::fs::remove_file(path).unwrap();
    }
}
