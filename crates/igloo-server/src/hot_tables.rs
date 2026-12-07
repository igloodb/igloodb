use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow_flight::sql::CommandStatementIngest;
use arrow_flight::sql::{TableExistsOption, TableNotExistOption};
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::execution::context::SessionContext;
use tonic::Status;

pub const MAX_REQUEST_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_BATCHES: usize = 65_536;
const MAX_TABLES: usize = 1024;
const MAX_STORE_BYTES: usize = 512 * 1024 * 1024;

#[derive(Default)]
pub struct HotTables {
    tables: HashMap<String, Arc<MemTable>>,
    bytes: usize,
    batches: usize,
}

pub fn validate(command: &CommandStatementIngest) -> Result<(), Status> {
    if command.transaction_id.is_some()
        || command.temporary
        || command.catalog.is_some()
        || command.schema.is_some()
        || !command.options.is_empty()
    {
        return Err(Status::unimplemented(
            "Transactions, temporary tables, catalog, schema and backend options are not supported",
        ));
    }
    let name = command.table.as_bytes();
    if name.is_empty()
        || name.len() > 128
        || !name[0].is_ascii_lowercase()
        || !name
            .iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'_')
    {
        return Err(Status::invalid_argument("Table name must begin with a lowercase ASCII letter and contain only lowercase letters, digits and underscores"));
    }
    let options = command
        .table_definition_options
        .ok_or_else(|| Status::invalid_argument("Table definition options are required"))?;
    match TableNotExistOption::try_from(options.if_not_exist) {
        Ok(TableNotExistOption::Create | TableNotExistOption::Fail) => {}
        _ => return Err(Status::invalid_argument("Invalid if_not_exist option")),
    }
    match TableExistsOption::try_from(options.if_exists) {
        Ok(TableExistsOption::Fail | TableExistsOption::Append) => {}
        Ok(TableExistsOption::Replace) => {
            return Err(Status::unimplemented("Replacing tables is not supported"))
        }
        _ => return Err(Status::invalid_argument("Invalid if_exists option")),
    }
    Ok(())
}

impl HotTables {
    pub async fn commit(
        &mut self,
        ctx: &SessionContext,
        command: &CommandStatementIngest,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        bytes: usize,
    ) -> Result<(), Status> {
        let options = command
            .table_definition_options
            .ok_or_else(|| Status::invalid_argument("Table definition options are required"))?;
        let batch_count = batches.len();
        if self
            .batches
            .checked_add(batch_count)
            .filter(|n| *n <= MAX_BATCHES)
            .is_none()
        {
            return Err(Status::resource_exhausted(
                "Managed table batch limit exceeded",
            ));
        }
        let name = command.table.as_str();
        let exists = ctx
            .table_exist(name)
            .map_err(|e| Status::internal(e.to_string()))?;
        if exists {
            if options.if_exists == TableExistsOption::Fail as i32 {
                return Err(Status::already_exists("Table already exists"));
            }
            let table = self.tables.get(name).ok_or_else(|| {
                Status::failed_precondition("Table is not managed by Flight ingestion")
            })?;
            let current = ctx
                .table_provider(name)
                .await
                .map_err(|e| Status::internal(e.to_string()))?;
            let managed: Arc<dyn TableProvider> = table.clone();
            if !Arc::ptr_eq(&current, &managed) {
                return Err(Status::failed_precondition("Managed table was replaced"));
            }
            if table.schema().as_ref() != schema.as_ref() {
                return Err(Status::invalid_argument(
                    "Arrow schema does not match table schema",
                ));
            }
            if self
                .bytes
                .checked_add(bytes)
                .filter(|n| *n <= MAX_STORE_BYTES)
                .is_none()
            {
                return Err(Status::resource_exhausted(
                    "Managed table storage limit exceeded",
                ));
            }
            table.batches[0].write().await.extend(batches);
        } else {
            if self.tables.contains_key(name) {
                return Err(Status::failed_precondition("Managed table was removed"));
            }
            if options.if_not_exist == TableNotExistOption::Fail as i32 {
                return Err(Status::not_found("Table does not exist"));
            }
            if self
                .bytes
                .checked_add(bytes)
                .filter(|n| *n <= MAX_STORE_BYTES)
                .is_none()
            {
                return Err(Status::resource_exhausted(
                    "Managed table storage limit exceeded",
                ));
            }
            if self.tables.len() >= MAX_TABLES {
                return Err(Status::resource_exhausted(
                    "Managed table count limit exceeded",
                ));
            }
            let table = Arc::new(
                MemTable::try_new(schema, vec![batches])
                    .map_err(|e| Status::invalid_argument(e.to_string()))?,
            );
            ctx.register_table(name, table.clone())
                .map_err(|e| Status::already_exists(e.to_string()))?;
            self.tables.insert(name.to_owned(), table);
        }
        self.bytes += bytes;
        self.batches += batch_count;
        Ok(())
    }
}
