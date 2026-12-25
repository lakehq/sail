// SPDX-License-Identifier: Apache-2.0

//! AWS Glue `RENAME TABLE` support for Delta and Iceberg tables.
//!
//! AWS Glue has no native atomic `RenameTable` API, so renaming is performed as a
//! metadata-only `CreateTable` at the destination followed by `DeleteTable` at the
//! source, matching Apache Iceberg's `GlueCatalog.renameTable`. To protect against
//! data/catalog loss on partial failures or lost replies:
//! - Both `CreateTable` and `DeleteTable` run with SDK retries disabled so indeterminate
//!   failures enter explicit readback verification.
//! - A matching destination cannot identify which caller created it, so an indeterminate
//!   `CreateTable` never triggers deletion of either name.
//! - Per-table mutation locks coordinate renames with in-process table publications,
//!   alterations, creates, and drops targeting the same Glue catalog and table.
//! - Before deleting either registration, verify both sides. Glue does not support
//!   conditional deletion, so external processes must still coordinate with renames.

use aws_sdk_glue::Client;
use aws_sdk_glue::error::{DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_glue::types::{Table, TableInput};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::provider::Namespace;

use crate::provider::{normalize_location_for_comparison, raw_table_location, table_format};
use crate::{GlueCatalogProvider, iceberg, no_retry_config};

pub(crate) async fn rename_glue_table(
    provider: &GlueCatalogProvider,
    database: &Namespace,
    table: &str,
    destination_database: &Namespace,
    destination_table: &str,
) -> CatalogResult<()> {
    let source_db = GlueCatalogProvider::database_name(database)?;
    let dest_db = GlueCatalogProvider::database_name(destination_database)?;
    if table.trim().is_empty() || destination_table.trim().is_empty() {
        return Err(CatalogError::InvalidArgument(
            "Glue table name cannot be empty".to_string(),
        ));
    }

    let mutation_guards = provider
        .lock_table_pair(&source_db, table, &dest_db, destination_table)
        .await?;

    let source_table = provider.fetch_table(database, table).await?;
    let format = table_format(&source_table);
    let is_iceberg = format.eq_ignore_ascii_case("iceberg");
    let is_delta = format.eq_ignore_ascii_case("delta");
    if !is_iceberg && !is_delta {
        return Err(CatalogError::NotSupported(format!(
            "AWS Glue RENAME TABLE is only supported for Delta and Iceberg tables, got '{format}'"
        )));
    }
    if is_iceberg && iceberg::observed_metadata_location(&source_table).is_none() {
        return Err(CatalogError::InvalidArgument(format!(
            "Cannot rename Glue Iceberg table '{source_db}.{table}' without a metadata_location"
        )));
    }
    if is_delta && raw_table_location(&source_table).is_none() {
        return Err(CatalogError::InvalidArgument(format!(
            "Cannot rename Glue Delta table '{source_db}.{table}' without a storage location"
        )));
    }

    let canonical_source_name = source_table.name().to_string();
    if source_db.eq_ignore_ascii_case(&dest_db)
        && canonical_source_name.eq_ignore_ascii_case(destination_table)
    {
        return Ok(());
    }

    if !source_db.eq_ignore_ascii_case(&dest_db) {
        provider.fetch_database(destination_database).await?;
    }

    let client = provider.get_client().await?;
    let catalog_id = provider.catalog_id();

    // Fail fast if the destination already exists, including as a view.
    match client
        .get_table()
        .set_catalog_id(catalog_id.clone())
        .database_name(&dest_db)
        .name(destination_table)
        .send()
        .await
    {
        Ok(output) => {
            let object = if output.table().and_then(|t| t.table_type()) == Some("VIRTUAL_VIEW") {
                CatalogObject::View
            } else {
                CatalogObject::Table
            };
            return Err(CatalogError::AlreadyExists(
                object,
                destination_table.to_string(),
            ));
        }
        Err(sdk_err)
            if sdk_err
                .as_service_error()
                .is_some_and(|e| e.is_entity_not_found_exception()) => {}
        Err(sdk_err) => {
            return Err(map_lookup_error(
                &sdk_err,
                &format!("Failed to check destination Glue table '{dest_db}.{destination_table}'"),
            ));
        }
    }

    // TableInput copies partition keys, but not partition registrations. DeleteTable
    // discards those records, so reject the rename before creating the destination.
    if !source_table.partition_keys().is_empty() {
        let mut pages = client
            .get_partitions()
            .set_catalog_id(catalog_id.clone())
            .database_name(&source_db)
            .table_name(&canonical_source_name)
            .exclude_column_schema(true)
            .max_results(1)
            .into_paginator()
            .send();
        while let Some(page) = pages.next().await {
            let page =
                page.map_err(|err| map_lookup_error(&err, "Failed to check Glue partitions"))?;
            if !page.partitions().is_empty() {
                return Err(CatalogError::NotSupported(format!(
                    "Cannot rename Glue table '{source_db}.{table}' with registered partitions"
                )));
            }
        }
    }

    let mut table_input = GlueCatalogProvider::table_input(&source_table)?;
    table_input.name = destination_table.to_string();

    // Run the 2-step `CreateTable(dest)` -> `DeleteTable(source)` (+ readback/rollback) critical
    // section inside a completion-preserving task so caller cancellation (e.g. in default
    // no-cache sessions) cannot abandon the rename mid-flight with duplicate catalog entries.
    let client = client.clone();
    tokio::spawn(async move {
        let _guards = mutation_guards;
        let rename = GlueRename {
            client: &client,
            catalog_id,
            source_db: &source_db,
            source: &source_table,
            dest_db: &dest_db,
            destination: table_input,
        };
        rename.execute().await
    })
    .await
    .map_err(|e| CatalogError::CommitStateUnknown(e.to_string().into()))?
}

struct GlueRename<'a> {
    client: &'a Client,
    catalog_id: Option<String>,
    source_db: &'a str,
    source: &'a Table,
    dest_db: &'a str,
    destination: TableInput,
}

impl GlueRename<'_> {
    fn unknown(&self, detail: impl std::fmt::Display) -> CatalogError {
        CatalogError::CommitStateUnknown(
            format!(
                "Could not confirm Glue rename of '{}.{}' to '{}.{}': {detail}",
                self.source_db,
                self.source.name(),
                self.dest_db,
                self.destination.name()
            )
            .into(),
        )
    }

    async fn read_table(&self, db: &str, name: &str) -> CatalogResult<Option<Table>> {
        match self
            .client
            .get_table()
            .set_catalog_id(self.catalog_id.clone())
            .database_name(db)
            .name(name)
            .send()
            .await
        {
            Ok(output) => output.table.map(Some).ok_or_else(|| {
                self.unknown(format!(
                    "readback of '{db}.{name}' returned no table metadata"
                ))
            }),
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_entity_not_found_exception()) =>
            {
                Ok(None)
            }
            Err(err) => Err(self.unknown(format!(
                "readback of '{db}.{name}' failed: {}",
                DisplayErrorContext(&err)
            ))),
        }
    }

    // Glue can fold table names to lower case. Compare the full copied descriptor, including
    // columns and parameters. After the first readback, also check the service-generated
    // revision so a recreation with identical input is not mistaken for our destination.
    async fn verify_destination(&self, previous: Option<&Table>) -> CatalogResult<Table> {
        let Some(dest) = self
            .read_table(self.dest_db, self.destination.name())
            .await?
        else {
            return Err(self.unknown("destination is missing"));
        };
        let mut actual = GlueCatalogProvider::table_input(&dest).map_err(|e| self.unknown(e))?;
        if actual.name.eq_ignore_ascii_case(self.destination.name()) {
            actual.name.clone_from(&self.destination.name);
        }
        if actual != self.destination
            || previous.is_some_and(|prior| {
                prior.create_time() != dest.create_time() || prior.version_id() != dest.version_id()
            })
        {
            return Err(self.unknown("destination has changed"));
        }
        Ok(dest)
    }

    async fn execute(&self) -> CatalogResult<()> {
        let source_name = self.source.name();
        if let Err(err) = self
            .client
            .create_table()
            .set_catalog_id(self.catalog_id.clone())
            .database_name(self.dest_db)
            .table_input(self.destination.clone())
            .customize()
            .config_override(no_retry_config())
            .send()
            .await
        {
            if let Some(definitive) = classify_definitive_mutation_error(
                &err,
                CatalogObject::Database,
                self.dest_db,
                self.destination.name(),
                &format!(
                    "Failed to create destination Glue table '{}.{}'",
                    self.dest_db,
                    self.destination.name()
                ),
            ) {
                return Err(definitive);
            }

            // Another caller can have created an identical destination and already
            // be deleting the source. Only a successful create establishes ownership.
            return Err(self.unknown(DisplayErrorContext(&err)));
        }

        // DeleteTable has no version precondition. Check both registrations as close as
        // possible to deletion to avoid discarding a concurrent commit or replacement.
        let destination = self.verify_destination(None).await?;
        let Some(current) = self.read_table(self.source_db, source_name).await? else {
            return Err(self.unknown("source disappeared before deletion"));
        };
        if self.source.version_id() != current.version_id()
            || self.source.create_time() != current.create_time()
            || GlueCatalogProvider::table_input(self.source).map_err(|e| self.unknown(e))?
                != GlueCatalogProvider::table_input(&current).map_err(|e| self.unknown(e))?
        {
            if !is_same_live_glue_source_table(self.source, &current) {
                return Err(self.unknown("source was replaced before deletion"));
            }
            return self
                .rollback(
                    &destination,
                    CatalogError::Conflict(format!(
                        "Glue table '{}.{source_name}' changed during rename",
                        self.source_db
                    )),
                )
                .await;
        }

        if let Err(err) = self
            .client
            .delete_table()
            .set_catalog_id(self.catalog_id.clone())
            .database_name(self.source_db)
            .name(source_name)
            .customize()
            .config_override(no_retry_config())
            .send()
            .await
        {
            let definitive = classify_definitive_mutation_error(
                &err,
                CatalogObject::Table,
                self.source_db,
                source_name,
                &format!(
                    "Failed to delete source Glue table '{}.{source_name}'",
                    self.source_db
                ),
            );
            // Even a definitive rejection does not guarantee another writer left the
            // original source in place. Never remove the last known copy.
            let source = self.read_table(self.source_db, source_name).await?;
            match (&source, definitive) {
                (Some(current), Some(failure))
                    if is_same_live_glue_source_table(self.source, current) =>
                {
                    return self.rollback(&destination, failure).await;
                }
                (None, None) => {
                    self.verify_destination(Some(&destination)).await?;
                }
                (Some(current), None)
                    if is_conclusively_replaced_glue_source(self.source, current) =>
                {
                    self.verify_destination(Some(&destination)).await?;
                }
                _ => {
                    return Err(self.unknown(DisplayErrorContext(&err)));
                }
            }
        }
        Ok(())
    }

    async fn rollback(&self, destination: &Table, failure: CatalogError) -> CatalogResult<()> {
        self.verify_destination(Some(destination)).await?;
        match self
            .client
            .delete_table()
            .set_catalog_id(self.catalog_id.clone())
            .database_name(self.dest_db)
            .name(self.destination.name())
            .customize()
            .config_override(no_retry_config())
            .send()
            .await
        {
            Ok(_) => Err(failure),
            Err(err)
                if err
                    .as_service_error()
                    .is_some_and(|e| e.is_entity_not_found_exception()) =>
            {
                Err(failure)
            }
            Err(err) => {
                Err(self.unknown(format!("rollback failed: {}", DisplayErrorContext(&err))))
            }
        }
    }
}

fn same_glue_table_identity(source: &Table, dest: &Table) -> bool {
    if iceberg::is_iceberg_parameters(source.parameters()) {
        return iceberg::is_iceberg_parameters(dest.parameters())
            && iceberg::observed_metadata_location(source).is_some()
            && iceberg::observed_metadata_location(source)
                == iceberg::observed_metadata_location(dest);
    }
    let source_loc = raw_table_location(source).map(normalize_location_for_comparison);
    let dest_loc = raw_table_location(dest).map(normalize_location_for_comparison);
    table_format(source).eq_ignore_ascii_case(&table_format(dest))
        && source_loc.is_some()
        && source_loc == dest_loc
        && source.parameters() == dest.parameters()
}

/// Checks whether `observed_source` read back after an indeterminate `DeleteTable(source)` is
/// still the original live source table (including after a concurrent in-place `UpdateTable`
/// such as an Iceberg commit or Delta property update) rather than a replacement object.
fn is_same_live_glue_source_table(original_source: &Table, observed_source: &Table) -> bool {
    if observed_source.table_type() == Some("VIRTUAL_VIEW")
        || original_source.create_time() != observed_source.create_time()
    {
        return false;
    }
    if same_glue_table_identity(original_source, observed_source) {
        return true;
    }
    if table_format(original_source).eq_ignore_ascii_case(&table_format(observed_source))
        && let (Some(orig_loc), Some(obs_loc)) = (
            raw_table_location(original_source),
            raw_table_location(observed_source),
        )
        && (sail_common_datafusion::catalog::same_storage_location(orig_loc, obs_loc)
            || normalize_location_for_comparison(orig_loc)
                == normalize_location_for_comparison(obs_loc))
    {
        return true;
    }
    iceberg::is_iceberg_parameters(original_source.parameters())
        && iceberg::is_iceberg_parameters(observed_source.parameters())
        && iceberg::observed_metadata_location(original_source)
            .as_deref()
            .is_some_and(|orig_meta| {
                observed_source
                    .parameters()
                    .and_then(|params| params.get("previous_metadata_location"))
                    .is_some_and(|prev| prev == orig_meta)
            })
}

/// Returns `true` only when `observed_source` cannot be the original table updated in place.
///
/// AWS Glue `UpdateTable` preserves `CreateTime` and does not turn a table into a `VIRTUAL_VIEW`,
/// whereas an in-place `SET LOCATION` or multiple Iceberg commits without a storage location can
/// change both location and `previous_metadata_location` while keeping `CreateTime` unchanged.
fn is_conclusively_replaced_glue_source(original_source: &Table, observed_source: &Table) -> bool {
    observed_source.table_type() == Some("VIRTUAL_VIEW")
        || matches!(
            (original_source.create_time(), observed_source.create_time()),
            (Some(orig_time), Some(obs_time)) if orig_time != obs_time
        )
}

fn map_lookup_error<E>(error: &SdkError<E>, context: &str) -> CatalogError
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let message = format!("{context}: {}", DisplayErrorContext(error));
    if let Some(service) = error.as_service_error() {
        match service.code() {
            Some("AccessDeniedException" | "AccessDenied") => {
                return CatalogError::Forbidden(message);
            }
            Some("InvalidInputException" | "ValidationException") => {
                return CatalogError::InvalidArgument(message);
            }
            _ => {}
        }
    }
    CatalogError::External(message)
}

fn classify_definitive_mutation_error<E>(
    error: &SdkError<E>,
    missing_object: CatalogObject,
    database: &str,
    table: &str,
    context: &str,
) -> Option<CatalogError>
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let message = format!("{context}: {}", DisplayErrorContext(error));
    if matches!(error, SdkError::ConstructionFailure(_)) {
        return Some(CatalogError::External(message));
    }
    let service = error.as_service_error()?;
    match service.code() {
        Some("AlreadyExistsException") => Some(CatalogError::AlreadyExists(
            CatalogObject::Table,
            table.into(),
        )),
        Some("EntityNotFoundException") => {
            let name = if missing_object == CatalogObject::Database {
                database
            } else {
                table
            };
            Some(CatalogError::NotFound(missing_object, name.into()))
        }
        Some("AccessDeniedException" | "AccessDenied") => Some(CatalogError::Forbidden(message)),
        Some("InvalidInputException" | "ValidationException") => {
            Some(CatalogError::InvalidArgument(message))
        }
        Some("ConcurrentModificationException") => Some(CatalogError::Conflict(message)),
        Some("ResourceNumberLimitExceededException") => {
            Some(CatalogError::ResourceExhausted(message))
        }
        Some(
            "OperationTimeoutException"
            | "RequestTimeout"
            | "RequestTimeoutException"
            | "ThrottlingException"
            | "TooManyRequestsException",
        ) => None,
        _ if error.raw_response().is_some_and(|r| {
            let status = r.status().as_u16();
            (400..500).contains(&status) && status != 408 && status != 429
        }) =>
        {
            Some(CatalogError::External(message))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used, clippy::panic)]

    use std::collections::{HashMap, VecDeque};
    use std::sync::{Arc, Mutex};

    use sail_catalog::error::{CatalogError, CatalogObject};
    use sail_catalog::lakehouse::{PublishIcebergTableMode, PublishIcebergTableRequest};
    use sail_catalog::provider::{
        AlterTableOptions, CatalogProvider, CreateFilePartitionOptions, CreateTableMode,
        CreateTableOptions, Namespace,
    };
    use sail_common_datafusion::catalog::iceberg::{IcebergDisplayColumn, IcebergTableDisplay};
    use serde_json::{Value, json};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use crate::{GlueCatalogConfig, GlueCatalogProvider};

    #[derive(Clone)]
    struct Fault {
        action: &'static str,
        status: u16,
        body: String,
        apply_mutation_before_fault: bool,
        post_mutation_insert: Option<((String, String), Value)>,
    }

    struct ActionGate {
        action: &'static str,
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        completed: Arc<tokio::sync::Notify>,
    }

    struct MockGlueState {
        databases: HashMap<String, Value>,
        tables: HashMap<(String, String), Value>,
        partitions: HashMap<(String, String), Vec<Value>>,
        faults: VecDeque<Fault>,
        calls: Vec<(String, Value)>,
        gate: Option<Arc<ActionGate>>,
    }

    impl MockGlueState {
        fn new() -> Self {
            let mut databases = HashMap::new();
            databases.insert("db1".to_string(), json!({"Name": "db1"}));
            databases.insert("db2".to_string(), json!({"Name": "db2"}));
            Self {
                databases,
                tables: HashMap::new(),
                partitions: HashMap::new(),
                faults: VecDeque::new(),
                calls: Vec::new(),
                gate: None,
            }
        }

        fn insert_delta_table(&mut self, db: &str, name: &str, location: &str) {
            self.tables.insert(
                (db.to_string(), name.to_string()),
                json!({
                    "Name": name,
                    "DatabaseName": db,
                    "TableType": "EXTERNAL_TABLE",
                    "Description": "delta orders",
                    "Owner": "analyst",
                    "StorageDescriptor": {
                        "Location": location,
                        "Columns": [{"Name": "id", "Type": "bigint", "Comment": "pk"}],
                        "SerdeInfo": {
                            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                            "Parameters": {"path": location}
                        }
                    },
                    "PartitionKeys": [{"Name": "p", "Type": "string"}],
                    "Parameters": {
                        "spark.sql.sources.provider": "delta",
                        "EXTERNAL": "TRUE",
                        "custom.prop": "keep-me"
                    }
                }),
            );
        }

        fn insert_iceberg_table(
            &mut self,
            db: &str,
            name: &str,
            location: &str,
            metadata_location: &str,
        ) {
            self.tables.insert(
                (db.to_string(), name.to_string()),
                json!({
                    "Name": name,
                    "DatabaseName": db,
                    "TableType": "EXTERNAL_TABLE",
                    "Description": "iceberg orders",
                    "StorageDescriptor": {
                        "Location": location,
                        "AdditionalLocations": [format!("{location}/data")],
                        "Columns": [{
                            "Name": "id",
                            "Type": "bigint",
                            "Parameters": {
                                "iceberg.field.id": "1",
                                "iceberg.field.optional": "false",
                                "iceberg.field.current": "true"
                            }
                        }]
                    },
                    "Parameters": {
                        "table_type": "ICEBERG",
                        "metadata_location": metadata_location,
                        "previous_metadata_location": format!("{location}/metadata/00000-prev.metadata.json")
                    }
                }),
            );
        }
    }

    async fn spawn_mock_glue(state: Arc<Mutex<MockGlueState>>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 4096];
                    let header_end;
                    loop {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                    let headers_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_length: usize = headers_str
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_length {
                        let n = match stream.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        buf.extend_from_slice(&chunk[..n]);
                    }
                    let target = headers_str
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            k.eq_ignore_ascii_case("x-amz-target")
                                .then(|| v.trim().to_string())
                        })
                        .unwrap_or_default();
                    let action = target
                        .strip_prefix("AWSGlue.")
                        .unwrap_or(target.as_str())
                        .to_string();
                    let body: Value =
                        serde_json::from_slice(&buf[header_end..]).unwrap_or_else(|_| json!({}));

                    let gate = {
                        let guard = state.lock().unwrap();
                        guard.gate.as_ref().filter(|g| g.action == action).cloned()
                    };
                    if let Some(gate) = &gate {
                        gate.entered.notify_one();
                        gate.release.notified().await;
                    }

                    let (status, resp_body) = handle_glue_action(&state, &action, body);
                    if let Some(gate) = &gate {
                        gate.completed.notify_one();
                    }
                    let status_text = match status {
                        200 => "OK",
                        400 => "Bad Request",
                        429 => "Too Many Requests",
                        500 => "Internal Server Error",
                        _ => "Error",
                    };
                    let response = format!(
                        "HTTP/1.1 {status} {status_text}\r\n\
                         Content-Type: application/x-amz-json-1.1\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        format!("http://{addr}")
    }

    fn handle_glue_action(
        state: &Arc<Mutex<MockGlueState>>,
        action: &str,
        body: Value,
    ) -> (u16, String) {
        let mut guard = state.lock().unwrap();
        guard.calls.push((action.to_string(), body.clone()));
        let fault = if guard.faults.front().is_some_and(|f| f.action == action) {
            guard.faults.pop_front()
        } else {
            None
        };
        if let Some(fault) = &fault
            && !fault.apply_mutation_before_fault
        {
            if let Some((key, value)) = fault.post_mutation_insert.clone() {
                guard.tables.insert(key, value);
            }
            return (fault.status, fault.body.clone());
        }

        let result = match action {
            "GetPartitions" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let name = body["TableName"].as_str().unwrap_or_default().to_string();
                let partitions = guard
                    .partitions
                    .get(&(db, name))
                    .cloned()
                    .unwrap_or_default();
                (200, json!({"Partitions": partitions}).to_string())
            }
            "BatchCreatePartition" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let name = body["TableName"].as_str().unwrap_or_default().to_string();
                if !guard.tables.contains_key(&(db.clone(), name.clone())) {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Table not found"})
                            .to_string(),
                    )
                } else {
                    let entries = body["PartitionInputList"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    let list = guard.partitions.entry((db, name)).or_default();
                    for mut p in entries {
                        p["DatabaseName"] = body["DatabaseName"].clone();
                        p["TableName"] = body["TableName"].clone();
                        list.push(p);
                    }
                    (200, json!({"Errors": []}).to_string())
                }
            }
            "GetDatabase" => {
                let name = body["Name"].as_str().unwrap_or_default();
                if let Some(db) = guard.databases.get(name) {
                    (200, json!({"Database": db}).to_string())
                } else {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Database not found"})
                            .to_string(),
                    )
                }
            }
            "GetTable" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let name = body["Name"].as_str().unwrap_or_default().to_string();
                if let Some(tbl) = guard.tables.get(&(db, name)) {
                    (200, json!({"Table": tbl}).to_string())
                } else {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Table not found"})
                            .to_string(),
                    )
                }
            }
            "CreateTable" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let mut input = body["TableInput"].clone();
                let name = input["Name"].as_str().unwrap_or_default().to_string();
                if !guard.databases.contains_key(&db) {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Database not found"})
                            .to_string(),
                    )
                } else if guard.tables.contains_key(&(db.clone(), name.clone())) {
                    (
                        400,
                        json!({"__type": "AlreadyExistsException", "Message": "Table already exists"})
                            .to_string(),
                    )
                } else {
                    input["DatabaseName"] = json!(db);
                    guard.tables.insert((db, name), input);
                    (200, "{}".to_string())
                }
            }
            "UpdateTable" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let mut input = body["TableInput"].clone();
                let name = input["Name"].as_str().unwrap_or_default().to_string();
                let expected_version = body["VersionId"].as_str();
                if let Some(existing) = guard.tables.get(&(db.clone(), name.clone())) {
                    if let Some(expected) = expected_version
                        && existing.get("VersionId").and_then(Value::as_str) != Some(expected)
                    {
                        (
                            400,
                            json!({
                                "__type": "ConcurrentModificationException",
                                "Message": "Version mismatch"
                            })
                            .to_string(),
                        )
                    } else {
                        input["DatabaseName"] = json!(db);
                        if let Some(create_time) = existing.get("CreateTime").cloned() {
                            input["CreateTime"] = create_time;
                        }
                        let next_version = existing
                            .get("VersionId")
                            .and_then(Value::as_str)
                            .and_then(|v| v.parse::<u64>().ok())
                            .map_or(1, |v| v + 1);
                        input["VersionId"] = json!(next_version.to_string());
                        guard.tables.insert((db, name), input);
                        (200, "{}".to_string())
                    }
                } else {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Table not found"})
                            .to_string(),
                    )
                }
            }
            "DeleteTable" => {
                let db = body["DatabaseName"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string();
                let name = body["Name"].as_str().unwrap_or_default().to_string();
                if guard.tables.remove(&(db, name)).is_some() {
                    (200, "{}".to_string())
                } else {
                    (
                        400,
                        json!({"__type": "EntityNotFoundException", "Message": "Table not found"})
                            .to_string(),
                    )
                }
            }
            other => (
                400,
                json!({"__type": "InvalidInputException", "Message": format!("unknown {other}")})
                    .to_string(),
            ),
        };

        if let Some(fault) = fault {
            if let Some((key, value)) = fault.post_mutation_insert {
                guard.tables.insert(key, value);
            }
            return (fault.status, fault.body);
        }
        result
    }

    fn provider_for(endpoint: String) -> GlueCatalogProvider {
        GlueCatalogProvider::new_with_static_credentials(
            "glue".to_string(),
            GlueCatalogConfig {
                catalog_id: Some("123456789012".to_string()),
                region: Some("us-east-1".to_string()),
                endpoint_url: Some(endpoint),
                vended_credentials: false,
            },
            "test-ak".to_string(),
            "test-sk".to_string(),
            None,
        )
    }

    #[tokio::test]
    async fn rename_delta_and_iceberg_preserves_metadata_and_supports_cross_db() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "delta_src", "s3://warehouse/db1/delta_src");
            guard.insert_iceberg_table(
                "db1",
                "ice_src",
                "s3://warehouse/db1/ice_src",
                "s3://warehouse/db1/ice_src/metadata/00001-uuid.metadata.json",
            );
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();
        let db2 = Namespace::try_from(vec!["db2"]).unwrap();

        // Delta same-db rename
        provider
            .rename_table(&db1, "delta_src", &db1, "delta_dst")
            .await
            .unwrap();
        {
            let guard = state.lock().unwrap();
            assert!(
                !guard
                    .tables
                    .contains_key(&("db1".into(), "delta_src".into()))
            );
            let dst = &guard.tables[&("db1".into(), "delta_dst".into())];
            assert_eq!(
                dst["StorageDescriptor"]["Location"],
                "s3://warehouse/db1/delta_src"
            );
            assert_eq!(
                dst["StorageDescriptor"]["SerdeInfo"]["Parameters"]["path"],
                "s3://warehouse/db1/delta_src"
            );
            assert_eq!(dst["Parameters"]["spark.sql.sources.provider"], "delta");
            assert_eq!(dst["Parameters"]["custom.prop"], "keep-me");
            assert_eq!(dst["Description"], "delta orders");
            assert_eq!(dst["Owner"], "analyst");
        }

        // Iceberg cross-db rename
        provider
            .rename_table(&db1, "ice_src", &db2, "ice_dst")
            .await
            .unwrap();
        {
            let guard = state.lock().unwrap();
            assert!(!guard.tables.contains_key(&("db1".into(), "ice_src".into())));
            let dst = &guard.tables[&("db2".into(), "ice_dst".into())];
            assert_eq!(dst["Parameters"]["table_type"], "ICEBERG");
            assert_eq!(
                dst["Parameters"]["metadata_location"],
                "s3://warehouse/db1/ice_src/metadata/00001-uuid.metadata.json"
            );
            assert_eq!(
                dst["StorageDescriptor"]["AdditionalLocations"][0],
                "s3://warehouse/db1/ice_src/data"
            );
            assert_eq!(
                dst["StorageDescriptor"]["Columns"][0]["Parameters"]["iceberg.field.id"],
                "1"
            );
        }

        // Same-name rename is an idempotent no-op
        provider
            .rename_table(&db2, "ice_dst", &db2, "ICE_DST")
            .await
            .unwrap();
        assert!(
            state
                .lock()
                .unwrap()
                .tables
                .contains_key(&("db2".into(), "ice_dst".into()))
        );
    }

    #[tokio::test]
    async fn rename_preserves_source_advanced_during_destination_creation() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        let v2 = "s3://warehouse/db1/src/metadata/v2.metadata.json";
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table(
                "db1",
                "src",
                "s3://warehouse/db1/src",
                "s3://warehouse/db1/src/metadata/v1.metadata.json",
            );
            let key = ("db1".to_string(), "src".to_string());
            let mut updated = guard.tables[&key].clone();
            updated["Parameters"]["metadata_location"] = json!(v2);
            guard.faults.push_back(Fault {
                action: "CreateTable",
                status: 200,
                body: "{}".to_string(),
                apply_mutation_before_fault: true,
                post_mutation_insert: Some((key, updated)),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db = Namespace::try_from(vec!["db1"]).unwrap();
        let result = provider.rename_table(&db, "src", &db, "dst").await;

        let guard = state.lock().unwrap();
        assert!(
            matches!(result, Err(CatalogError::Conflict(_))),
            "{result:?}"
        );
        assert_eq!(
            guard.tables[&("db1".into(), "src".into())]["Parameters"]["metadata_location"],
            v2
        );
        assert!(!guard.tables.contains_key(&("db1".into(), "dst".into())));
    }

    #[tokio::test]
    async fn rename_never_deletes_replaced_destination_or_retries_rollback() {
        for replace_on_rollback in [false, true] {
            let state = Arc::new(Mutex::new(MockGlueState::new()));
            let key = ("db1".to_string(), "dst".to_string());
            let replacement = json!({"Name": "dst", "TableType": "VIRTUAL_VIEW"});
            {
                let mut guard = state.lock().unwrap();
                guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
                guard.faults.push_back(Fault {
                    action: "DeleteTable",
                    status: 400,
                    body: json!({"__type": "AccessDeniedException", "Message": "denied"})
                        .to_string(),
                    apply_mutation_before_fault: false,
                    post_mutation_insert: (!replace_on_rollback)
                        .then(|| (key.clone(), replacement.clone())),
                });
                if replace_on_rollback {
                    guard.faults.push_back(Fault {
                        action: "DeleteTable",
                        status: 500,
                        body:
                            json!({"__type": "InternalServiceException", "Message": "lost reply"})
                                .to_string(),
                        apply_mutation_before_fault: true,
                        post_mutation_insert: Some((key.clone(), replacement.clone())),
                    });
                }
            }
            let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
            let db = Namespace::try_from(vec!["db1"]).unwrap();
            let result = provider.rename_table(&db, "src", &db, "dst").await;

            let guard = state.lock().unwrap();
            assert!(
                matches!(result, Err(CatalogError::CommitStateUnknown(_))),
                "{result:?}"
            );
            assert!(guard.tables.contains_key(&("db1".into(), "src".into())));
            assert_eq!(guard.tables[&key], replacement);
            assert_eq!(
                guard
                    .calls
                    .iter()
                    .filter(|(action, body)| action == "DeleteTable" && body["Name"] == "dst")
                    .count(),
                usize::from(replace_on_rollback)
            );
        }
    }

    #[tokio::test]
    async fn rollback_requires_the_observed_revisions_even_with_identical_table_input() {
        for (name, field, value) in [
            ("src", "CreateTime", json!(1_700_000_010)),
            ("dst", "CreateTime", json!(1_700_000_010)),
            ("dst", "VersionId", json!("2")),
        ] {
            let state = Arc::new(Mutex::new(MockGlueState::new()));
            let key = ("db1".to_string(), name.to_string());
            {
                let mut guard = state.lock().unwrap();
                guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
                let source = guard.tables.get_mut(&("db1".into(), "src".into())).unwrap();
                source["CreateTime"] = json!(1_700_000_000);
                let mut replacement = source.clone();
                replacement["Name"] = json!(name);
                if name == "dst" {
                    replacement.as_object_mut().unwrap().remove("CreateTime");
                }
                replacement[field] = value.clone();
                guard.faults.push_back(Fault {
                    action: "DeleteTable",
                    status: 400,
                    body: json!({"__type": "AccessDeniedException", "Message": "denied"})
                        .to_string(),
                    apply_mutation_before_fault: false,
                    post_mutation_insert: Some((key.clone(), replacement)),
                });
            }
            let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
            let db = Namespace::try_from(vec!["db1"]).unwrap();
            let result = provider.rename_table(&db, "src", &db, "dst").await;
            assert!(
                matches!(result, Err(CatalogError::CommitStateUnknown(_))),
                "{result:?}"
            );
            let guard = state.lock().unwrap();
            assert_eq!(guard.tables[&key][field], value);
            assert!(guard.tables.contains_key(&("db1".into(), "dst".into())));
        }
    }

    #[tokio::test]
    async fn rename_delete_failure_rolls_back_destination_leaving_source_intact() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 400,
                body: json!({"__type": "AccessDeniedException", "Message": "denied"}).to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: None,
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let err = provider
            .rename_table(&db1, "src", &db1, "dst")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::Forbidden(_)), "{err:?}");

        let guard = state.lock().unwrap();
        assert!(
            guard.tables.contains_key(&("db1".into(), "src".into())),
            "source table must remain intact after rollback"
        );
        assert!(
            !guard.tables.contains_key(&("db1".into(), "dst".into())),
            "destination table must be cleaned up on rollback"
        );
    }

    #[tokio::test]
    async fn rename_indeterminate_delete_after_server_deleted_source_succeeds_without_data_loss() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table(
                "db1",
                "src",
                "s3://warehouse/db1/src",
                "s3://warehouse/db1/src/metadata/00001-abc.metadata.json",
            );
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "lost reply"})
                    .to_string(),
                apply_mutation_before_fault: true,
                post_mutation_insert: None,
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        // Source was actually deleted on server before 500; readback confirms and succeeds.
        provider
            .rename_table(&db1, "src", &db1, "dst")
            .await
            .unwrap();
        let guard = state.lock().unwrap();
        assert!(!guard.tables.contains_key(&("db1".into(), "src".into())));
        assert!(guard.tables.contains_key(&("db1".into(), "dst".into())));
    }

    #[tokio::test]
    async fn rename_indeterminate_create_preserves_both_registrations() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
            guard.faults.push_back(Fault {
                action: "CreateTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "timeout"})
                    .to_string(),
                apply_mutation_before_fault: true,
                post_mutation_insert: None,
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let err = provider
            .rename_table(&db1, "src", &db1, "dst")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "{err:?}"
        );
        let guard = state.lock().unwrap();
        assert!(guard.tables.contains_key(&("db1".into(), "src".into())));
        assert!(guard.tables.contains_key(&("db1".into(), "dst".into())));
        assert!(
            !guard
                .calls
                .iter()
                .any(|(action, _)| action == "DeleteTable")
        );
    }

    #[tokio::test]
    async fn timed_out_create_must_not_undo_an_overlapping_rename() {
        let gate = |action| {
            Arc::new(ActionGate {
                action,
                entered: Arc::new(tokio::sync::Notify::new()),
                release: Arc::new(tokio::sync::Notify::new()),
                completed: Arc::new(tokio::sync::Notify::new()),
            })
        };
        let first_create = gate("CreateTable");
        let second_delete = gate("DeleteTable");
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
            guard.gate = Some(first_create.clone());
        }
        let endpoint = spawn_mock_glue(Arc::clone(&state)).await;
        let provider = provider_for(endpoint.clone());
        let other_client = provider_for(endpoint).with_isolated_locks();
        let db = Namespace::try_from(vec!["db1"]).unwrap();
        let first = provider.rename_table(&db, "src", &db, "dst");
        tokio::pin!(first);
        tokio::select! {
            result = &mut first => panic!("expected create to be pending, got {result:?}"),
            _ = first_create.entered.notified() => {}
        }

        // An independent caller creates the matching destination and starts deleting src.
        state.lock().unwrap().gate = Some(second_delete.clone());
        let second = other_client.rename_table(&db, "src", &db, "dst");
        tokio::pin!(second);
        tokio::select! {
            result = &mut second => panic!("expected delete to be pending, got {result:?}"),
            _ = second_delete.entered.notified() => {}
        }
        {
            let mut guard = state.lock().unwrap();
            guard.gate = None;
            guard.faults.push_back(Fault {
                action: "CreateTable",
                status: 504,
                body: json!({"__type": "RequestTimeout", "Message": "gateway timeout"}).to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: None,
            });
        }
        first_create.release.notify_one();
        let result = first.await;
        second_delete.release.notify_one();
        second.await.unwrap();
        assert!(
            matches!(result, Err(CatalogError::CommitStateUnknown(_))),
            "{result:?}"
        );
        let guard = state.lock().unwrap();
        assert!(!guard.tables.contains_key(&("db1".into(), "src".into())));
        assert_eq!(
            guard.tables[&("db1".into(), "dst".into())]["StorageDescriptor"]["Location"],
            "s3://warehouse/db1/src"
        );
    }

    #[tokio::test]
    async fn rename_rejects_already_exists_missing_db_and_unsupported_format() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
            guard.insert_delta_table("db1", "existing", "s3://warehouse/db1/existing");
            guard.tables.insert(
                ("db1".to_string(), "parquet_tbl".to_string()),
                json!({
                    "Name": "parquet_tbl",
                    "DatabaseName": "db1",
                    "TableType": "EXTERNAL_TABLE",
                    "StorageDescriptor": {
                        "Location": "s3://warehouse/db1/parquet_tbl",
                        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
                    },
                    "Parameters": {"classification": "parquet"}
                }),
            );
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();
        let missing_db = Namespace::try_from(vec!["missing_db"]).unwrap();

        let err = provider
            .rename_table(&db1, "src", &db1, "existing")
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CatalogError::AlreadyExists(CatalogObject::Table, _)
        ));

        let err = provider
            .rename_table(&db1, "src", &missing_db, "dst")
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CatalogError::NotFound(CatalogObject::Database, _)
        ));

        let err = provider
            .rename_table(&db1, "parquet_tbl", &db1, "dst")
            .await
            .unwrap_err();
        assert!(matches!(err, CatalogError::NotSupported(_)));

        // Source table remains intact after all rejections.
        assert!(
            state
                .lock()
                .unwrap()
                .tables
                .contains_key(&("db1".into(), "src".into()))
        );
    }

    #[tokio::test]
    async fn rename_indeterminate_delete_replaced_source_preserves_destination_and_succeeds() {
        // Case 1: Original Delta source is deleted before HTTP 500 and replaced by a new unrelated
        // table at the same name with a newer `CreateTime`; readback confirms replacement and
        // succeeds without deleting `dst`.
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/original_src");
            guard.tables.get_mut(&("db1".into(), "src".into())).unwrap()["CreateTime"] =
                json!(1_700_000_000);
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "lost reply"})
                    .to_string(),
                apply_mutation_before_fault: true,
                post_mutation_insert: Some((
                    ("db1".to_string(), "src".to_string()),
                    json!({
                        "Name": "src",
                        "DatabaseName": "db1",
                        "TableType": "EXTERNAL_TABLE",
                        "CreateTime": 1_700_000_001,
                        "StorageDescriptor": {"Location": "s3://warehouse/db1/unrelated_new_src"},
                        "Parameters": {"spark.sql.sources.provider": "delta"}
                    }),
                )),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        provider
            .rename_table(&db1, "src", &db1, "dst")
            .await
            .unwrap();
        {
            let guard = state.lock().unwrap();
            assert_eq!(
                guard.tables[&("db1".into(), "dst".into())]["StorageDescriptor"]["Location"],
                "s3://warehouse/db1/original_src"
            );
            assert_eq!(
                guard.tables[&("db1".into(), "src".into())]["StorageDescriptor"]["Location"],
                "s3://warehouse/db1/unrelated_new_src"
            );
        }

        // Case 2: Original Iceberg source is deleted before HTTP 429 throttling and replaced by a
        // VIRTUAL_VIEW; HTTP 429 must be treated as indeterminate (not definitive) and readback
        // must preserve `dst` rather than rolling it back.
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table(
                "db1",
                "ice_src",
                "s3://warehouse/db1/ice_src",
                "s3://warehouse/db1/ice_src/metadata/00001-abc.metadata.json",
            );
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 429,
                body: json!({"__type": "TooManyRequestsException", "Message": "throttled"})
                    .to_string(),
                apply_mutation_before_fault: true,
                post_mutation_insert: Some((
                    ("db1".to_string(), "ice_src".to_string()),
                    json!({
                        "Name": "ice_src",
                        "DatabaseName": "db1",
                        "TableType": "VIRTUAL_VIEW",
                        "Parameters": {
                            "table_type": "ICEBERG",
                            "metadata_location": "s3://warehouse/db1/ice_src/metadata/00001-abc.metadata.json"
                        }
                    }),
                )),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);

        provider
            .rename_table(&db1, "ice_src", &db1, "ice_dst")
            .await
            .unwrap();
        {
            let guard = state.lock().unwrap();
            assert!(guard.tables.contains_key(&("db1".into(), "ice_dst".into())));
            assert_eq!(
                guard.tables[&("db1".into(), "ice_src".into())]["TableType"],
                "VIRTUAL_VIEW"
            );
        }
    }

    #[tokio::test]
    async fn rename_table_is_cancellation_safe_after_create_table() {
        let gate = Arc::new(ActionGate {
            action: "DeleteTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/src");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        {
            let fut = provider.rename_table(&db1, "src", &db1, "dst");
            tokio::pin!(fut);
            tokio::select! {
                res = &mut fut => panic!("rename_table should pause on DeleteTable gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // At this point CreateTable(dst) has completed and DeleteTable(src) is in flight.
            let guard = state.lock().unwrap();
            assert!(guard.tables.contains_key(&("db1".into(), "src".into())));
            assert!(guard.tables.contains_key(&("db1".into(), "dst".into())));
            // Dropping `fut` here simulates caller cancellation mid-flight.
        }

        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok(),
            "spawned rename task should finish DeleteTable after caller cancellation"
        );

        let guard = state.lock().unwrap();
        assert!(
            !guard.tables.contains_key(&("db1".into(), "src".into())),
            "source table must be deleted even after caller cancellation"
        );
        assert!(
            guard.tables.contains_key(&("db1".into(), "dst".into())),
            "destination table must exist after completion"
        );
    }

    #[tokio::test]
    async fn rename_preserves_destination_when_timed_out_source_delete_finishes_later() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        let location = "s3://warehouse/db1/src";
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", location);
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 504,
                body: json!({"__type": "RequestTimeout", "Message": "gateway timeout"}).to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: None,
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db = Namespace::try_from(vec!["db1"]).unwrap();
        let result = provider.rename_table(&db, "src", &db, "dst").await;
        assert!(
            matches!(result, Err(CatalogError::CommitStateUnknown(_))),
            "{result:?}"
        );

        // The server applies the pending request after the client has read back the source.
        let mut guard = state.lock().unwrap();
        assert!(guard.tables.remove(&("db1".into(), "src".into())).is_some());
        assert_eq!(
            guard.tables[&("db1".into(), "dst".into())]["StorageDescriptor"]["Location"],
            location
        );
        assert_eq!(
            guard
                .calls
                .iter()
                .filter(|(action, _)| action == "DeleteTable")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn rename_indeterminate_delete_after_concurrent_iceberg_commit_preserves_dest() {
        for (status, err_type) in [
            (429, "TooManyRequestsException"),
            (500, "InternalServiceException"),
        ] {
            let state = Arc::new(Mutex::new(MockGlueState::new()));
            let v1 = "s3://warehouse/db1/ice_src/metadata/00001-v1.metadata.json";
            let v2 = "s3://warehouse/db1/ice_src/metadata/00002-v2.metadata.json";
            {
                let mut guard = state.lock().unwrap();
                guard.insert_iceberg_table("db1", "ice_src", "s3://warehouse/db1/ice_src", v1);
                guard
                    .tables
                    .get_mut(&("db1".into(), "ice_src".into()))
                    .unwrap()["CreateTime"] = json!(1_700_000_000);

                // Concurrent writer advances `ice_src` in-place (`v1 -> v2`, preserving
                // `CreateTime` and location) while `DeleteTable(ice_src)` fails without deleting.
                let mut updated_src = guard.tables[&("db1".into(), "ice_src".into())].clone();
                updated_src["Parameters"]["metadata_location"] = json!(v2);
                updated_src["Parameters"]["previous_metadata_location"] = json!(v1);

                guard.faults.push_back(Fault {
                    action: "DeleteTable",
                    status,
                    body: json!({"__type": err_type, "Message": "transient delete failure"})
                        .to_string(),
                    apply_mutation_before_fault: false,
                    post_mutation_insert: Some((
                        ("db1".to_string(), "ice_src".to_string()),
                        updated_src,
                    )),
                });
            }
            let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
            let db1 = Namespace::try_from(vec!["db1"]).unwrap();

            let err = provider
                .rename_table(&db1, "ice_src", &db1, "ice_dst")
                .await
                .unwrap_err();
            assert!(
                matches!(err, CatalogError::CommitStateUnknown(_)),
                "expected unknown outcome for status {status}, got {err:?}"
            );

            let guard = state.lock().unwrap();
            assert_eq!(
                guard.tables[&("db1".into(), "ice_dst".into())]["Parameters"]["metadata_location"],
                v1
            );
            assert!(
                guard.tables.contains_key(&("db1".into(), "ice_src".into())),
                "live source at v2 must be preserved"
            );
            let live_src = &guard.tables[&("db1".into(), "ice_src".into())];
            assert_eq!(live_src["Parameters"]["metadata_location"], v2);
            assert_eq!(live_src["Parameters"]["previous_metadata_location"], v1);
        }

        // Also verify `previous_metadata_location` alone identifies the live Iceberg source even
        // when `CreateTime` is absent and the storage location string differs.
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        let v1 = "s3://warehouse/db1/ice_chain/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_chain/metadata/00002-v2.metadata.json";
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "ice_chain", "s3://warehouse/db1/ice_chain", v1);
            let mut updated_src = guard.tables[&("db1".into(), "ice_chain".into())].clone();
            updated_src["StorageDescriptor"]["Location"] =
                json!("s3://warehouse/db1/ice_chain_relocated");
            updated_src["Parameters"]["metadata_location"] = json!(v2);
            updated_src["Parameters"]["previous_metadata_location"] = json!(v1);
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "lost reply"})
                    .to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: Some((
                    ("db1".to_string(), "ice_chain".to_string()),
                    updated_src,
                )),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let err = provider
            .rename_table(&db1, "ice_chain", &db1, "ice_chain_dst")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "{err:?}"
        );
        let guard = state.lock().unwrap();
        assert_eq!(
            guard.tables[&("db1".into(), "ice_chain_dst".into())]["Parameters"]["metadata_location"],
            v1
        );
        assert_eq!(
            guard.tables[&("db1".into(), "ice_chain".into())]["Parameters"]["metadata_location"],
            v2
        );
    }

    #[tokio::test]
    async fn rename_indeterminate_delete_after_concurrent_delta_update_preserves_dest() {
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "delta_src", "s3://warehouse/db1/delta_src");
            guard
                .tables
                .get_mut(&("db1".into(), "delta_src".into()))
                .unwrap()["CreateTime"] = json!(1_700_000_123);

            // Concurrent `ALTER TABLE delta_src SET TBLPROPERTIES` mutates Glue `Parameters`
            // in-place (preserving `CreateTime` and location) while `DeleteTable` fails with 500.
            let mut updated_src = guard.tables[&("db1".into(), "delta_src".into())].clone();
            updated_src["Parameters"]["custom.prop"] = json!("updated-in-place");

            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "transient error"})
                    .to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: Some((
                    ("db1".to_string(), "delta_src".to_string()),
                    updated_src,
                )),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let err = provider
            .rename_table(&db1, "delta_src", &db1, "delta_dst")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "{err:?}"
        );

        let guard = state.lock().unwrap();
        assert_eq!(
            guard.tables[&("db1".into(), "delta_dst".into())]["Parameters"]["custom.prop"],
            "keep-me"
        );
        assert!(
            guard
                .tables
                .contains_key(&("db1".into(), "delta_src".into())),
            "live source table must be preserved"
        );
        let live_src = &guard.tables[&("db1".into(), "delta_src".into())];
        assert_eq!(live_src["Parameters"]["custom.prop"], "updated-in-place");
    }

    #[tokio::test]
    async fn rename_indeterminate_delete_returns_unknown_for_ambiguous_surviving_source() {
        // Case 1: In-place Delta location change (same CreateTime) while DeleteTable fails
        // with HTTP 500 without deleting. Must return CommitStateUnknown instead of Ok(()).
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "src", "s3://warehouse/db1/original_loc");
            guard.tables.get_mut(&("db1".into(), "src".into())).unwrap()["CreateTime"] =
                json!(1_700_000_000);
            let mut relocated = guard.tables[&("db1".into(), "src".into())].clone();
            relocated["StorageDescriptor"]["Location"] = json!("s3://warehouse/db1/new_loc");
            relocated["StorageDescriptor"]["SerdeInfo"]["Parameters"]["path"] =
                json!("s3://warehouse/db1/new_loc");
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "lost reply"})
                    .to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: Some((("db1".to_string(), "src".to_string()), relocated)),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let err = provider
            .rename_table(&db1, "src", &db1, "dst")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "{err:?}"
        );
        {
            let guard = state.lock().unwrap();
            assert_eq!(
                guard.tables[&("db1".into(), "src".into())]["StorageDescriptor"]["Location"],
                "s3://warehouse/db1/new_loc"
            );
            assert_eq!(
                guard.tables[&("db1".into(), "dst".into())]["StorageDescriptor"]["Location"],
                "s3://warehouse/db1/original_loc"
            );
        }

        // Case 2: Multiple Iceberg commits (v1 -> v2 -> v3) on a table without StorageDescriptor
        // Location (same CreateTime) while DeleteTable fails with HTTP 500 without deleting.
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        let v1 = "s3://warehouse/db1/ice_no_loc/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_no_loc/metadata/00002-v2.metadata.json";
        let v3 = "s3://warehouse/db1/ice_no_loc/metadata/00003-v3.metadata.json";
        {
            let mut guard = state.lock().unwrap();
            guard.tables.insert(
                ("db1".to_string(), "ice_no_loc".to_string()),
                json!({
                    "Name": "ice_no_loc",
                    "DatabaseName": "db1",
                    "TableType": "EXTERNAL_TABLE",
                    "CreateTime": 1_700_000_000,
                    "Parameters": {
                        "table_type": "ICEBERG",
                        "metadata_location": v1
                    }
                }),
            );
            let mut advanced = guard.tables[&("db1".into(), "ice_no_loc".into())].clone();
            advanced["Parameters"]["metadata_location"] = json!(v3);
            advanced["Parameters"]["previous_metadata_location"] = json!(v2);
            guard.faults.push_back(Fault {
                action: "DeleteTable",
                status: 500,
                body: json!({"__type": "InternalServiceException", "Message": "lost reply"})
                    .to_string(),
                apply_mutation_before_fault: false,
                post_mutation_insert: Some((
                    ("db1".to_string(), "ice_no_loc".to_string()),
                    advanced,
                )),
            });
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);

        let err = provider
            .rename_table(&db1, "ice_no_loc", &db1, "ice_dst")
            .await
            .unwrap_err();
        assert!(
            matches!(err, CatalogError::CommitStateUnknown(_)),
            "{err:?}"
        );
        {
            let guard = state.lock().unwrap();
            assert_eq!(
                guard.tables[&("db1".into(), "ice_no_loc".into())]["Parameters"]["metadata_location"],
                v3
            );
            assert_eq!(
                guard.tables[&("db1".into(), "ice_dst".into())]["Parameters"]["metadata_location"],
                v1
            );
        }
    }

    #[tokio::test]
    async fn rename_serializes_with_concurrent_iceberg_publish_and_alter_table() {
        let gate = Arc::new(ActionGate {
            action: "DeleteTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let v1 = "s3://warehouse/db1/ice_src/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_src/metadata/00002-v2.metadata.json";
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "ice_src", "s3://warehouse/db1/ice_src", v1);
            guard
                .tables
                .get_mut(&("db1".into(), "ice_src".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let endpoint = spawn_mock_glue(Arc::clone(&state)).await;
        let provider1 = provider_for(endpoint.clone());
        // A second provider instance pointing at the same Glue catalog simulates another session
        // in the same Sail server.
        let provider2 = provider_for(endpoint);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let rename_fut = provider1.rename_table(&db1, "ice_src", &db1, "ice_dst");
        tokio::pin!(rename_fut);
        tokio::select! {
            res = &mut rename_fut => panic!("rename should pause on DeleteTable gate, got {res:?}"),
            _ = gate.entered.notified() => {}
        }

        // Start a concurrent Iceberg commit and an ALTER TABLE on `ice_src` while `rename_table`
        // is between its pre-delete readback and `DeleteTable`.
        let publish_req = PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Update {
                expected_metadata_location: Some(v1.to_string()),
            },
            metadata_location: v2.to_string(),
            display: IcebergTableDisplay {
                columns: vec![IcebergDisplayColumn {
                    name: "id".to_string(),
                    type_name: "bigint".to_string(),
                    field_id: 1,
                    optional: false,
                    current: true,
                    doc: None,
                }],
                location: "s3://warehouse/db1/ice_src".to_string(),
                description: Some("iceberg orders".to_string()),
                additional_locations: vec![],
            },
        };
        let publish_fut = provider2.publish_iceberg_table(&db1, "ICE_SRC", publish_req);
        let alter_fut = provider1.alter_table(
            &db1,
            "ice_src",
            AlterTableOptions::SetTableProperties {
                properties: vec![("k".to_string(), "v".to_string())],
            },
        );
        tokio::pin!(publish_fut);
        tokio::pin!(alter_fut);

        // Neither writer may advance `ice_src` before `DeleteTable` completes.
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut publish_fut)
                .await
                .is_err(),
            "publish_iceberg_table must wait for in-flight rename_table"
        );
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut alter_fut)
                .await
                .is_err(),
            "alter_table must wait for in-flight rename_table"
        );
        assert!(
            !state
                .lock()
                .unwrap()
                .calls
                .iter()
                .any(|(action, _)| action == "UpdateTable"),
            "UpdateTable must not run while rename_table holds the table lock"
        );

        gate.release.notify_one();
        rename_fut.await.unwrap();

        let publish_err = publish_fut.await.unwrap_err();
        assert!(
            matches!(publish_err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{publish_err:?}"
        );
        let alter_err = alter_fut.await.unwrap_err();
        assert!(
            matches!(alter_err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{alter_err:?}"
        );

        let guard = state.lock().unwrap();
        assert!(!guard.tables.contains_key(&("db1".into(), "ice_src".into())));
        assert_eq!(
            guard.tables[&("db1".into(), "ice_dst".into())]["Parameters"]["metadata_location"],
            v1
        );
    }

    #[tokio::test]
    async fn cancelled_rename_keeps_table_lock_until_delete_completes() {
        let gate = Arc::new(ActionGate {
            action: "DeleteTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let v1 = "s3://warehouse/db1/ice_cancel/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_cancel/metadata/00002-v2.metadata.json";
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "ice_cancel", "s3://warehouse/db1/ice_cancel", v1);
            guard
                .tables
                .get_mut(&("db1".into(), "ice_cancel".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        {
            let rename_fut = provider.rename_table(&db1, "ice_cancel", &db1, "ice_cancel_dst");
            tokio::pin!(rename_fut);
            tokio::select! {
                res = &mut rename_fut => panic!("rename should pause on DeleteTable gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // Drop rename_fut to simulate caller cancellation mid-rename.
        }

        let publish_req = PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Update {
                expected_metadata_location: Some(v1.to_string()),
            },
            metadata_location: v2.to_string(),
            display: IcebergTableDisplay {
                columns: vec![IcebergDisplayColumn {
                    name: "id".to_string(),
                    type_name: "bigint".to_string(),
                    field_id: 1,
                    optional: false,
                    current: true,
                    doc: None,
                }],
                location: "s3://warehouse/db1/ice_cancel".to_string(),
                description: None,
                additional_locations: vec![],
            },
        };
        let publish_fut = provider.publish_iceberg_table(&db1, "ice_cancel", publish_req);
        tokio::pin!(publish_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut publish_fut)
                .await
                .is_err(),
            "publish_iceberg_table must stay blocked until the cancelled rename finishes DeleteTable"
        );

        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok()
        );
        let publish_err = publish_fut.await.unwrap_err();
        assert!(
            matches!(publish_err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{publish_err:?}"
        );
    }

    #[tokio::test]
    async fn rename_waits_for_in_flight_iceberg_publish_and_copies_v2() {
        let gate = Arc::new(ActionGate {
            action: "UpdateTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let v1 = "s3://warehouse/db1/ice_wait/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_wait/metadata/00002-v2.metadata.json";
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "ice_wait", "s3://warehouse/db1/ice_wait", v1);
            guard
                .tables
                .get_mut(&("db1".into(), "ice_wait".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let publish_req = PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Update {
                expected_metadata_location: Some(v1.to_string()),
            },
            metadata_location: v2.to_string(),
            display: IcebergTableDisplay {
                columns: vec![IcebergDisplayColumn {
                    name: "id".to_string(),
                    type_name: "bigint".to_string(),
                    field_id: 1,
                    optional: false,
                    current: true,
                    doc: None,
                }],
                location: "s3://warehouse/db1/ice_wait".to_string(),
                description: None,
                additional_locations: vec![],
            },
        };
        let publish_fut = provider.publish_iceberg_table(&db1, "ice_wait", publish_req);
        tokio::pin!(publish_fut);
        tokio::select! {
            res = &mut publish_fut => panic!("publish should pause on UpdateTable gate, got {res:?}"),
            _ = gate.entered.notified() => {}
        }

        let rename_fut = provider.rename_table(&db1, "ice_wait", &db1, "ice_wait_dst");
        tokio::pin!(rename_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut rename_fut)
                .await
                .is_err(),
            "rename_table must wait for in-flight publish_iceberg_table"
        );

        gate.release.notify_one();
        publish_fut.await.unwrap();
        rename_fut.await.unwrap();

        let guard = state.lock().unwrap();
        assert!(
            !guard
                .tables
                .contains_key(&("db1".into(), "ice_wait".into()))
        );
        assert_eq!(
            guard.tables[&("db1".into(), "ice_wait_dst".into())]["Parameters"]["metadata_location"],
            v2
        );
    }

    #[tokio::test]
    async fn rename_and_publish_share_lock_across_omitted_and_explicit_catalog_id() {
        let gate = Arc::new(ActionGate {
            action: "DeleteTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let v1 = "s3://warehouse/db1/ice_alias/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/ice_alias/metadata/00002-v2.metadata.json";
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "ice_alias", "s3://warehouse/db1/ice_alias", v1);
            guard
                .tables
                .get_mut(&("db1".into(), "ice_alias".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let endpoint = spawn_mock_glue(Arc::clone(&state)).await;
        let explicit_catalog_provider = provider_for(endpoint.clone());
        let omitted_catalog_provider = GlueCatalogProvider::new_with_static_credentials(
            "glue".to_string(),
            GlueCatalogConfig {
                catalog_id: None,
                region: Some("us-east-1".to_string()),
                endpoint_url: Some(endpoint),
                vended_credentials: false,
            },
            "test-ak".to_string(),
            "test-sk".to_string(),
            None,
        );
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let rename_fut =
            explicit_catalog_provider.rename_table(&db1, "ice_alias", &db1, "ice_alias_dst");
        tokio::pin!(rename_fut);
        tokio::select! {
            res = &mut rename_fut => panic!("rename should pause on DeleteTable gate, got {res:?}"),
            _ = gate.entered.notified() => {}
        }

        let publish_req = PublishIcebergTableRequest {
            mode: PublishIcebergTableMode::Update {
                expected_metadata_location: Some(v1.to_string()),
            },
            metadata_location: v2.to_string(),
            display: IcebergTableDisplay {
                columns: vec![IcebergDisplayColumn {
                    name: "id".to_string(),
                    type_name: "bigint".to_string(),
                    field_id: 1,
                    optional: false,
                    current: true,
                    doc: None,
                }],
                location: "s3://warehouse/db1/ice_alias".to_string(),
                description: None,
                additional_locations: vec![],
            },
        };
        let publish_fut =
            omitted_catalog_provider.publish_iceberg_table(&db1, "ice_alias", publish_req);
        tokio::pin!(publish_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut publish_fut)
                .await
                .is_err(),
            "omitted catalog_id provider must wait for explicit catalog_id rename"
        );

        gate.release.notify_one();
        rename_fut.await.unwrap();
        let publish_err = publish_fut.await.unwrap_err();
        assert!(
            matches!(publish_err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{publish_err:?}"
        );
    }

    #[tokio::test]
    async fn cancelled_alter_table_and_publish_keep_lock_until_update_completes() {
        // Case 1: Cancelled ALTER TABLE retains the lock until UpdateTable finishes so a
        // concurrent rename observes the updated table properties instead of deleting them.
        let gate = Arc::new(ActionGate {
            action: "UpdateTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "alter_cancel", "s3://warehouse/db1/alter_cancel");
            guard
                .tables
                .get_mut(&("db1".into(), "alter_cancel".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        {
            let alter_fut = provider.alter_table(
                &db1,
                "alter_cancel",
                AlterTableOptions::SetTableProperties {
                    properties: vec![("custom.prop".to_string(), "committed-value".to_string())],
                },
            );
            tokio::pin!(alter_fut);
            tokio::select! {
                res = &mut alter_fut => panic!("alter should pause on UpdateTable gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // Drop alter_fut to simulate caller cancellation while UpdateTable is in flight.
        }

        let rename_fut = provider.rename_table(&db1, "alter_cancel", &db1, "alter_cancel_dst");
        tokio::pin!(rename_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut rename_fut)
                .await
                .is_err(),
            "rename_table must stay blocked until the cancelled ALTER TABLE finishes UpdateTable"
        );

        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok()
        );
        rename_fut.await.unwrap();

        {
            let guard = state.lock().unwrap();
            assert!(
                !guard
                    .tables
                    .contains_key(&("db1".into(), "alter_cancel".into()))
            );
            assert_eq!(
                guard.tables[&("db1".into(), "alter_cancel_dst".into())]["Parameters"]["custom.prop"],
                "committed-value"
            );
        }

        // Case 2: Cancelled publish_iceberg_table retains the lock until UpdateTable finishes
        // so a concurrent rename copies v2 instead of deleting it.
        let gate = Arc::new(ActionGate {
            action: "UpdateTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let v1 = "s3://warehouse/db1/pub_cancel/metadata/00001-v1.metadata.json";
        let v2 = "s3://warehouse/db1/pub_cancel/metadata/00002-v2.metadata.json";
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_iceberg_table("db1", "pub_cancel", "s3://warehouse/db1/pub_cancel", v1);
            guard
                .tables
                .get_mut(&("db1".into(), "pub_cancel".into()))
                .unwrap()["VersionId"] = json!("1");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);

        {
            let publish_req = PublishIcebergTableRequest {
                mode: PublishIcebergTableMode::Update {
                    expected_metadata_location: Some(v1.to_string()),
                },
                metadata_location: v2.to_string(),
                display: IcebergTableDisplay {
                    columns: vec![IcebergDisplayColumn {
                        name: "id".to_string(),
                        type_name: "bigint".to_string(),
                        field_id: 1,
                        optional: false,
                        current: true,
                        doc: None,
                    }],
                    location: "s3://warehouse/db1/pub_cancel".to_string(),
                    description: None,
                    additional_locations: vec![],
                },
            };
            let publish_fut = provider.publish_iceberg_table(&db1, "pub_cancel", publish_req);
            tokio::pin!(publish_fut);
            tokio::select! {
                res = &mut publish_fut => panic!("publish should pause on UpdateTable gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // Drop publish_fut to simulate caller cancellation while UpdateTable is in flight.
        }

        let rename_fut = provider.rename_table(&db1, "pub_cancel", &db1, "pub_cancel_dst");
        tokio::pin!(rename_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut rename_fut)
                .await
                .is_err(),
            "rename_table must stay blocked until the cancelled publish_iceberg_table finishes UpdateTable"
        );

        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok()
        );
        rename_fut.await.unwrap();

        let guard = state.lock().unwrap();
        assert!(
            !guard
                .tables
                .contains_key(&("db1".into(), "pub_cancel".into()))
        );
        assert_eq!(
            guard.tables[&("db1".into(), "pub_cancel_dst".into())]["Parameters"]["metadata_location"],
            v2
        );
    }

    #[tokio::test]
    async fn cancelled_create_hive_table_keeps_lock_until_mutation_completes() {
        let gate = Arc::new(ActionGate {
            action: "CreateTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        {
            let create_fut = provider.create_table(
                &db1,
                "delta_create_cancel",
                CreateTableOptions {
                    columns: vec![],
                    comment: None,
                    constraints: vec![],
                    location: Some("s3://warehouse/db1/delta_create_cancel".to_string()),
                    format: "delta".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: vec![],
                    is_external: true,
                    is_write_precondition: false,
                },
            );
            tokio::pin!(create_fut);
            tokio::select! {
                res = &mut create_fut => panic!("create should pause on CreateTable gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // Drop create_fut to simulate caller cancellation while CreateTable is in flight.
        }

        let rename_fut =
            provider.rename_table(&db1, "delta_create_cancel", &db1, "delta_create_cancel_dst");
        tokio::pin!(rename_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut rename_fut)
                .await
                .is_err(),
            "rename_table must stay blocked until the cancelled create_table finishes CreateTable"
        );

        // Clear gate before releasing so rename_table's own CreateTable proceeds immediately.
        state.lock().unwrap().gate = None;
        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok()
        );
        rename_fut.await.unwrap();

        let guard = state.lock().unwrap();
        assert!(
            !guard
                .tables
                .contains_key(&("db1".into(), "delta_create_cancel".into()))
        );
        assert!(
            guard
                .tables
                .contains_key(&("db1".into(), "delta_create_cancel_dst".into()))
        );
    }

    #[tokio::test]
    async fn rename_serializes_with_create_file_partitions() {
        // Case 1: rename_table paused before DeleteTable (after GetPartitions returned empty)
        // blocks concurrent create_file_partitions so a partition cannot be registered against
        // the doomed source table.
        let gate = Arc::new(ActionGate {
            action: "DeleteTable",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "part_src", "s3://warehouse/db1/part_src");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);
        let db1 = Namespace::try_from(vec!["db1"]).unwrap();

        let rename_fut = provider.rename_table(&db1, "part_src", &db1, "part_dst");
        tokio::pin!(rename_fut);
        tokio::select! {
            res = &mut rename_fut => panic!("rename should pause on DeleteTable gate, got {res:?}"),
            _ = gate.entered.notified() => {}
        }

        let create_part_fut = provider.create_file_partitions(
            &db1,
            "part_src",
            vec![CreateFilePartitionOptions {
                values: vec!["2026".to_string()],
                location: Some("s3://warehouse/db1/part_src/p=2026".to_string()),
                expected_options: vec![],
            }],
            true,
        );
        tokio::pin!(create_part_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut create_part_fut)
                .await
                .is_err(),
            "create_file_partitions must wait for in-flight rename_table"
        );
        assert!(
            !state
                .lock()
                .unwrap()
                .calls
                .iter()
                .any(|(action, _)| action == "BatchCreatePartition"),
            "BatchCreatePartition must not run while rename_table holds the table lock"
        );

        gate.release.notify_one();
        rename_fut.await.unwrap();
        let part_err = create_part_fut.await.unwrap_err();
        assert!(
            matches!(part_err, CatalogError::NotFound(CatalogObject::Table, _)),
            "{part_err:?}"
        );

        // Case 2: Cancelled create_file_partitions paused on BatchCreatePartition keeps the lock
        // until the partition registration finishes so a concurrent rename sees the registered
        // partition and rejects with NotSupported instead of deleting it.
        let gate = Arc::new(ActionGate {
            action: "BatchCreatePartition",
            entered: Arc::new(tokio::sync::Notify::new()),
            release: Arc::new(tokio::sync::Notify::new()),
            completed: Arc::new(tokio::sync::Notify::new()),
        });
        let state = Arc::new(Mutex::new(MockGlueState::new()));
        {
            let mut guard = state.lock().unwrap();
            guard.insert_delta_table("db1", "part_cancel", "s3://warehouse/db1/part_cancel");
            guard.gate = Some(Arc::clone(&gate));
        }
        let provider = provider_for(spawn_mock_glue(Arc::clone(&state)).await);

        {
            let create_part_fut = provider.create_file_partitions(
                &db1,
                "part_cancel",
                vec![CreateFilePartitionOptions {
                    values: vec!["2026".to_string()],
                    location: Some("s3://warehouse/db1/part_cancel/p=2026".to_string()),
                    expected_options: vec![],
                }],
                true,
            );
            tokio::pin!(create_part_fut);
            tokio::select! {
                res = &mut create_part_fut => panic!("create_file_partitions should pause on gate, got {res:?}"),
                _ = gate.entered.notified() => {}
            }
            // Drop create_part_fut to simulate caller cancellation mid-registration.
        }

        let rename_fut = provider.rename_table(&db1, "part_cancel", &db1, "part_cancel_dst");
        tokio::pin!(rename_fut);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut rename_fut)
                .await
                .is_err(),
            "rename_table must wait until cancelled create_file_partitions completes"
        );

        gate.release.notify_one();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.completed.notified())
                .await
                .is_ok()
        );
        let rename_err = rename_fut.await.unwrap_err();
        assert!(
            matches!(rename_err, CatalogError::NotSupported(_)),
            "{rename_err:?}"
        );

        let guard = state.lock().unwrap();
        assert!(
            guard
                .tables
                .contains_key(&("db1".into(), "part_cancel".into()))
        );
        assert!(
            !guard
                .tables
                .contains_key(&("db1".into(), "part_cancel_dst".into()))
        );
        assert_eq!(
            guard.partitions[&("db1".into(), "part_cancel".into())].len(),
            1
        );
    }
}
