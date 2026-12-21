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
}
