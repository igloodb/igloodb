//! Fail-closed PostgreSQL promotion for a single ordinary keyed table.
use datafusion::arrow::datatypes::{DataType, Schema};
use datafusion::error::{DataFusionError, Result};
use serde_json::Value;
use std::net::IpAddr;

fn invalid() -> DataFusionError {
    DataFusionError::Execution("unsupported PostgreSQL promotion input".into())
}
fn literal(s: &str) -> Result<String> {
    if s.contains(['\0', '\n', '\r', '\\']) {
        return Err(invalid());
    }
    Ok(format!("'{}'", s.replace('\'', "''")))
}
fn identifier(s: &str) -> Result<String> {
    // Dollar quoting is used for the guard block; reject its delimiter in identifiers.
    if s.is_empty() || s.contains(['\0', '$']) {
        return Err(invalid());
    }
    Ok(format!("\"{}\"", s.replace('"', "\"\"")))
}

/// Build a transaction bound to the exact database, server address, port and
/// schema-qualified table. Execution is a separate, explicit user action.
/// Only a single ordinary table with an Int64 or Utf8 primary key and Int64 /
/// Utf8 columns is supported. Source writes fail closed on drift or unsafe DDL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostgresTarget {
    pub database: String,
    pub server: IpAddr,
    pub port: u16,
    pub namespace: String,
    pub table: String,
}

pub fn checked_script(
    target: &PostgresTarget,
    key: &str,
    schema: &Schema,
    before: &Value,
    after: &Value,
) -> Result<String> {
    let PostgresTarget {
        database,
        server,
        port,
        namespace,
        table,
    } = target;
    if database.is_empty()
        || database.contains(['\0', '$'])
        || *port == 0
        || schema.fields().is_empty()
        || schema.fields().len() > 64
    {
        return Err(invalid());
    }
    let target = format!("{}.{}", identifier(namespace)?, identifier(table)?);
    let key_idx = schema.index_of(key).map_err(|_| invalid())?;
    let mut defs = Vec::new();
    let mut cols = Vec::new();
    let mut checks = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        let col = identifier(field.name())?;
        let kind = match field.data_type() {
            DataType::Int64 => "bigint",
            DataType::Utf8 => "text",
            _ => return Err(invalid()),
        };
        defs.push(format!(
            "{col} {kind}{}",
            if i == key_idx { " PRIMARY KEY" } else { "" }
        ));
        cols.push(if kind == "text" {
            format!("{col} COLLATE \"C\"")
        } else {
            col
        });
        checks.push(format!("(a.attnum={} AND a.attname={} AND pg_catalog.format_type(a.atttypid,a.atttypmod)={} AND a.attgenerated='' AND a.attidentity='')", i + 1, literal(field.name())?, literal(kind)?));
    }
    let render = |name: &str, rows: &Value| -> Result<String> {
        let mut sql = String::new();
        for row in rows.as_array().ok_or_else(invalid)? {
            let obj = row.as_object().ok_or_else(invalid)?;
            if obj.len() != schema.fields().len() {
                return Err(invalid());
            }
            let mut values = Vec::new();
            for field in schema.fields() {
                values.push(
                    match (
                        field.data_type(),
                        obj.get(field.name()).ok_or_else(invalid)?,
                    ) {
                        (_, Value::Null) => "NULL".to_owned(),
                        (DataType::Int64, Value::String(v)) => {
                            v.parse::<i64>().map_err(|_| invalid())?.to_string()
                        }
                        (DataType::Utf8, Value::String(v)) => literal(v)?,
                        _ => return Err(invalid()),
                    },
                );
            }
            sql.push_str(&format!(
                "INSERT INTO pg_temp.{name} VALUES ({});\n",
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
    let relation = literal(&target)?;
    let db = literal(database)?;
    let host = literal(&server.to_string())?;
    let cols = cols.join(",");
    let defs = defs.join(",");
    let checks = checks.join(" OR ");
    let equal = |name: &str| {
        format!("NOT EXISTS (SELECT {cols} FROM {target} EXCEPT SELECT {cols} FROM pg_temp.{name}) AND NOT EXISTS (SELECT {cols} FROM pg_temp.{name} EXCEPT SELECT {cols} FROM {target})")
    };
    let b = equal("igloo_before");
    let a = equal("igloo_after");
    let key = literal(key)?;
    Ok(format!("BEGIN;\nSET LOCAL standard_conforming_strings=on;\nSET LOCAL search_path=pg_catalog,pg_temp;\nDO $igloo$ BEGIN IF current_database() <> {db} OR host(inet_server_addr()) IS DISTINCT FROM {host} OR inet_server_port() IS DISTINCT FROM {port} THEN RAISE EXCEPTION 'promotion target mismatch'; END IF; END $igloo$;\nLOCK TABLE {target} IN ACCESS EXCLUSIVE MODE;\nCREATE TEMP TABLE igloo_before({defs}) ON COMMIT DROP;\nCREATE TEMP TABLE igloo_after({defs}) ON COMMIT DROP;\n{before_sql}{after_sql}DO $igloo$ BEGIN IF NOT (EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid=to_regclass({relation}) AND c.relkind='r' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity) AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=to_regclass({relation}) AND a.attnum>0 AND NOT a.attisdropped)={count} AND (SELECT count(*) FROM pg_catalog.pg_attribute a WHERE a.attrelid=to_regclass({relation}) AND ({checks}))={count} AND EXISTS (SELECT 1 FROM pg_catalog.pg_index i JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=ANY(i.indkey) WHERE i.indrelid=to_regclass({relation}) AND i.indisprimary AND i.indnkeyatts=1 AND a.attname={key}) AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_constraint c WHERE c.contype='f' AND (c.conrelid=to_regclass({relation}) OR c.confrelid=to_regclass({relation}))) AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_trigger t WHERE t.tgrelid=to_regclass({relation}) AND NOT t.tgisinternal) AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_rewrite r WHERE r.ev_class=to_regclass({relation})) AND NOT EXISTS(SELECT 1 FROM pg_catalog.pg_inherits i WHERE i.inhrelid=to_regclass({relation}) OR i.inhparent=to_regclass({relation})) AND (({b}) OR ({a}))) THEN RAISE EXCEPTION 'promotion conflict or unsupported target'; END IF; END $igloo$;\nCREATE TEMP TABLE igloo_apply(flag boolean) ON COMMIT DROP;\nINSERT INTO pg_temp.igloo_apply SELECT ({b}) AND NOT ({a});\nDELETE FROM {target} WHERE (SELECT flag FROM pg_temp.igloo_apply);\nINSERT INTO {target} SELECT * FROM pg_temp.igloo_after WHERE (SELECT flag FROM pg_temp.igloo_apply);\nCOMMIT;\n", count=schema.fields().len()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::Field;
    use std::io::Write;
    use std::process::{Command, Stdio};

    fn run(uri: &str, sql: &str) -> (bool, String) {
        let mut child = Command::new("psql")
            .args(["-X", "-qAt", "-v", "ON_ERROR_STOP=1"])
            .arg("-d")
            .arg(uri)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(sql.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        (out.status.success(), String::from_utf8(out.stdout).unwrap())
    }

    #[test]
    fn live_transaction_replay_conflict_and_target_checks() {
        let Ok(uri) = std::env::var("IGLOO_TEST_POSTGRES_URI") else {
            eprintln!("skipping disposable PostgreSQL promotion test");
            return;
        };
        let (ok, identity) = run(&uri, "SELECT current_database() || '|' || host(inet_server_addr()) || '|' || inet_server_port();");
        assert!(ok);
        let parts: Vec<_> = identity.trim().split('|').collect();
        assert_eq!(parts.len(), 3);
        let server = parts[1].parse().unwrap();
        let port = parts[2].parse().unwrap();
        let ns = format!(
            "igloo_promo_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let create = format!("CREATE SCHEMA \"{ns}\"; CREATE TABLE \"{ns}\".\"odd\"\"table\"(sku text PRIMARY KEY, \"some name\" text, n bigint); INSERT INTO \"{ns}\".\"odd\"\"table\" VALUES ('a','old',1);");
        assert!(run(&uri, &create).0);
        let schema = Schema::new(vec![
            Field::new("sku", DataType::Utf8, false),
            Field::new("some name", DataType::Utf8, true),
            Field::new("n", DataType::Int64, true),
        ]);
        let before = serde_json::json!([{"sku":"a", "some name":"old", "n":"1"}]);
        let after = serde_json::json!([{"sku":"a", "some name":"O'Reilly", "n":"2"}]);
        let target = PostgresTarget {
            database: parts[0].into(),
            server,
            port,
            namespace: ns.clone(),
            table: "odd\"table".into(),
        };
        let script = checked_script(&target, "sku", &schema, &before, &after).unwrap();
        assert!(run(&uri, &script).0);
        assert!(run(&uri, &script).0);
        assert!(run(&uri, &format!("UPDATE \"{ns}\".\"odd\"\"table\" SET n=3;")).0);
        assert!(!run(&uri, &script).0);
        let wrong_target = PostgresTarget {
            database: "wrong_database".into(),
            ..target
        };
        let wrong = checked_script(&wrong_target, "sku", &schema, &before, &after).unwrap();
        assert!(!run(&uri, &wrong).0);
        let (ok, result) = run(&uri, &format!("SELECT n FROM \"{ns}\".\"odd\"\"table\";"));
        assert!(ok);
        assert_eq!(result.trim(), "3");
        assert!(run(&uri, &format!("UPDATE \"{ns}\".\"odd\"\"table\" SET n=1, \"some name\"='old'; CREATE FUNCTION \"{ns}\".block() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END'; CREATE TRIGGER block BEFORE INSERT ON \"{ns}\".\"odd\"\"table\" FOR EACH ROW EXECUTE FUNCTION \"{ns}\".block();")).0);
        assert!(!run(&uri, &script).0);
        let (ok, result) = run(&uri, &format!("SELECT n FROM \"{ns}\".\"odd\"\"table\";"));
        assert!(ok);
        assert_eq!(result.trim(), "1");
        assert!(run(&uri, &format!("DROP SCHEMA \"{ns}\" CASCADE;")).0);
    }
}
