// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::datatypes::{Schema, SchemaRef};
use dashmap::{DashMap, Entry};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions,
    CreateTableMetadataRequirement, CreateTableMode, CreateTableOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    StageTableOptions, plain_lakehouse_create_table_metadata_requirement,
};
use sail_catalog::utils::quote_namespace_if_needed;
use sail_common_datafusion::catalog::{
    CatalogPartitionField, DatabaseStatus, TableColumnStatus, TableKind, TableReplacement,
    TableStatus, alter_column_default, alter_column_type,
};
use sail_common_datafusion::column_features::ColumnFeatures;
use tokio::sync::RwLock;

use crate::managed_table;

mod replacement;

static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);
const GATE_CLEANUP_INTERVAL: u64 = 64;

fn next_generation() -> u64 {
    NEXT_GENERATION.fetch_add(1, Ordering::Relaxed)
}

struct MemoryDatabase {
    generation: u64,
    table_generations: HashMap<String, u64>,
    uncertain_tables: HashSet<String>,
    status: DatabaseStatus,
    tables: HashMap<String, TableStatus>,
    views: HashMap<String, TableStatus>,
}

impl MemoryDatabase {
    fn check_known(&self, table: &str) -> CatalogResult<()> {
        if self.uncertain_tables.contains(table) {
            return Err(CatalogError::CommitStateUnknown(
                format!(
                    "replacement of {table} requires storage reconciliation before catalog access"
                )
                .into(),
            ));
        }
        Ok(())
    }

    fn changed(&mut self, table: &str) {
        self.table_generations
            .insert(table.to_string(), next_generation());
    }
}

/// An in-memory catalog provider.
pub struct MemoryCatalogProvider {
    name: String,
    default_namespace: Namespace,
    databases: Arc<DashMap<Namespace, MemoryDatabase>>,
    generation: u64,
    gate_acquisitions: AtomicU64,
    cleanup_gate: Arc<RwLock<()>>,
    namespace_gates: DashMap<Namespace, Arc<RwLock<()>>>,
    table_gates: DashMap<(Namespace, String), Arc<RwLock<()>>>,
}

impl MemoryCatalogProvider {
    pub fn new(
        name: String,
        initial_database: Namespace,
        initial_database_comment: Option<String>,
    ) -> Self {
        let databases = DashMap::new();
        databases.insert(
            initial_database.clone(),
            MemoryDatabase {
                generation: next_generation(),
                table_generations: HashMap::new(),
                uncertain_tables: HashSet::new(),
                status: DatabaseStatus {
                    catalog: name.clone(),
                    database: initial_database.clone().into(),
                    comment: initial_database_comment,
                    location: None,
                    properties: vec![],
                },
                tables: HashMap::new(),
                views: HashMap::new(),
            },
        );
        Self {
            name,
            databases: Arc::new(databases),
            generation: next_generation(),
            gate_acquisitions: AtomicU64::new(0),
            cleanup_gate: Arc::new(RwLock::new(())),
            namespace_gates: DashMap::new(),
            table_gates: DashMap::new(),
            default_namespace: initial_database,
        }
    }

    fn cleanup_idle_gates(&self) {
        // Cloning and eviction share the shard lock. With no Weak handles, a sole
        // registry owner means no holder, waiter, or unpolled acquisition can use it.
        self.namespace_gates
            .retain(|_, gate| Arc::strong_count(gate) > 1);
        self.table_gates
            .retain(|_, gate| Arc::strong_count(gate) > 1);
    }

    fn maybe_cleanup_idle_gates(&self) {
        // Lazy cleanup bounds idle history between sweeps, not immediate quiescence.
        if self
            .gate_acquisitions
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(GATE_CLEANUP_INTERVAL)
        {
            self.cleanup_idle_gates();
        }
    }

    fn namespace_gate(&self, database: &Namespace) -> Arc<RwLock<()>> {
        self.maybe_cleanup_idle_gates();
        self.namespace_gates
            .entry(database.clone())
            .or_default()
            .clone()
    }

    fn table_gate(&self, database: &Namespace, table: &str) -> Arc<RwLock<()>> {
        self.maybe_cleanup_idle_gates();
        self.table_gates
            .entry((database.clone(), table.to_string()))
            .or_default()
            .clone()
    }

    async fn table_access(
        &self,
        database: &Namespace,
        table: &str,
    ) -> (
        tokio::sync::OwnedRwLockReadGuard<()>,
        tokio::sync::OwnedRwLockReadGuard<()>,
    ) {
        let namespace = self.namespace_gate(database).read_owned().await;
        let table = self.table_gate(database, table).read_owned().await;
        (namespace, table)
    }

    async fn ordered_table_access(
        mut gates: Vec<(String, Arc<RwLock<()>>)>,
    ) -> Vec<tokio::sync::OwnedRwLockReadGuard<()>> {
        // Queued publication writers make read lock ordering matter as well.
        gates.sort_by(|left, right| left.0.cmp(&right.0));
        gates.dedup_by(|left, right| left.0 == right.0);
        let mut access = Vec::with_capacity(gates.len());
        for (_, gate) in gates {
            access.push(gate.read_owned().await);
        }
        access
    }

    fn apply_table_alterations(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
        schema: Option<&Schema>,
    ) -> CatalogResult<()> {
        let mut db = self.databases.get_mut(database).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::Database, quote_namespace_if_needed(database))
        })?;
        db.check_known(table)?;
        let status = db
            .tables
            .get_mut(table)
            .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.to_string()))?;
        let mut updated = status.clone();
        if let Some(schema) = schema
            && let TableKind::Table { columns, .. } = &mut updated.kind
        {
            let replace_schema = options
                .iter()
                .any(|option| matches!(option, AlterTableOptions::ReplaceColumns { .. }));
            *columns = schema
                .fields()
                .iter()
                .map(|field| {
                    let previous = columns.iter().find(|column| column.name == *field.name());
                    let inherited = previous.filter(|_| !replace_schema);
                    let features = ColumnFeatures::from_field(field);
                    TableColumnStatus {
                        metadata: field
                            .metadata()
                            .iter()
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                        name: field.name().clone(),
                        data_type: field.data_type().clone(),
                        nullable: field.is_nullable(),
                        comment: field
                            .metadata()
                            .get("comment")
                            .or_else(|| field.metadata().get("doc"))
                            .cloned(),
                        // Formats may store typed defaults instead of SQL expressions.
                        default: features
                            .current_default()
                            .or_else(|| inherited.and_then(|column| column.default.clone())),
                        generated_always_as: features.generation_expression().or_else(|| {
                            inherited.and_then(|column| column.generated_always_as.clone())
                        }),
                        identity: features
                            .identity()
                            .or_else(|| inherited.and_then(|column| column.identity.clone())),
                        is_partition: previous.is_some_and(|column| column.is_partition),
                        is_bucket: previous.is_some_and(|column| column.is_bucket),
                        is_cluster: previous.is_some_and(|column| column.is_cluster),
                    }
                })
                .collect();
        }
        for options in options {
            match &mut updated.kind {
                TableKind::Table {
                    columns,
                    comment,
                    properties,
                    partition_by,
                    location,
                    ..
                } => match options {
                    AlterTableOptions::AlterSnapshotReference { .. }
                    | AlterTableOptions::AlterIdentifierFields { .. }
                    | AlterTableOptions::AlterPartitionSpec { .. } => Ok(()),
                    AlterTableOptions::SetPartitioning {
                        partition_by: updated,
                    } => {
                        *partition_by = updated;
                        for column in columns.iter_mut() {
                            column.is_partition =
                                partition_by.iter().any(|field| field.column == column.name);
                        }
                        Ok(())
                    }
                    AlterTableOptions::SetWriteOrder { distribution, .. } => {
                        if let Some(value) = distribution {
                            properties.retain(|(key, _)| key != "write.distribution-mode");
                            properties.push(("write.distribution-mode".into(), value));
                        }
                        Ok(())
                    }
                    AlterTableOptions::SetLocation { location: updated } => {
                        *location = Some(updated);
                        Ok(())
                    }
                    AlterTableOptions::ReplaceColumns {
                        fields: replacement,
                        ..
                    } => {
                        if schema.is_none() {
                            sail_common_datafusion::catalog::replace_columns(
                                columns,
                                &arrow::datatypes::Schema::new(replacement),
                            );
                        }
                        Ok(())
                    }
                    AlterTableOptions::AlterColumns {
                        changes,
                        case_sensitive,
                    } => {
                        for change in &changes {
                            if let sail_catalog::provider::ColumnChange::Rename { path, name } =
                                change
                                && let [old] = path.as_slice()
                            {
                                for partition in partition_by.iter_mut() {
                                    if partition.column.eq_ignore_ascii_case(old) {
                                        partition.column = name.clone();
                                    }
                                }
                            }
                        }
                        if schema.is_none() {
                            sail_common_datafusion::catalog::alter_columns(
                                columns,
                                &changes,
                                case_sensitive,
                            )
                            .map_err(|e| CatalogError::InvalidArgument(e.to_string()))?;
                        }
                        for column in columns.iter_mut() {
                            column.is_partition = partition_by.iter().any(|partition| {
                                partition.column.eq_ignore_ascii_case(&column.name)
                            });
                        }
                        Ok(())
                    }
                    AlterTableOptions::SetTableProperties {
                        properties: new_props,
                    } => {
                        managed_table::validate_metadata_location_precondition(
                            table, properties, &new_props,
                        )?;
                        for (key, value) in new_props {
                            if key == "comment" {
                                *comment = Some(value.clone());
                            }
                            if let Some(existing) = properties.iter_mut().find(|(k, _)| k == &key) {
                                existing.1 = value;
                            } else {
                                properties.push((key, value));
                            }
                        }
                        Ok(())
                    }
                    AlterTableOptions::UnsetTableProperties { keys, if_exists } => {
                        for key in &keys {
                            let found = properties.iter().any(|(k, _)| k == key)
                                || (key == "comment" && comment.is_some());
                            if !found && !if_exists {
                                return Err(CatalogError::NotFound(
                                    CatalogObject::Table,
                                    format!("property '{key}' not found on table '{table}'"),
                                ));
                            }
                            if key == "comment" {
                                *comment = None;
                            }
                            properties.retain(|(k, _)| k != key);
                        }
                        Ok(())
                    }
                    AlterTableOptions::AlterColumnType {
                        name,
                        data_type,
                        metadata,
                        ..
                    } => alter_column_type(columns, &name, data_type, metadata).map_err(|e| {
                        CatalogError::InvalidArgument(format!(
                            "failed to alter column type for '{}': {e}",
                            name.join(".")
                        ))
                    }),
                    AlterTableOptions::AlterColumnDefault { name, default } => {
                        alter_column_default(columns, &name, default).map_err(|e| {
                            CatalogError::InvalidArgument(format!(
                                "failed to alter column default for '{}': {e}",
                                name.join(".")
                            ))
                        })
                    }
                    AlterTableOptions::AddCheckConstraint { .. }
                    | AlterTableOptions::DropCheckConstraint { .. } => {
                        Err(CatalogError::NotSupported(
                            "CHECK constraints are handled by lake sources".to_string(),
                        ))
                    }
                },
                _ => Err(CatalogError::NotSupported(
                    "ALTER TABLE is not supported for views".to_string(),
                )),
            }?;
        }
        *status = updated;
        db.changed(table);
        Ok(())
    }
}

fn validate_create_table_options(
    format: &str,
    partition_by: &[CatalogPartitionField],
) -> CatalogResult<()> {
    if !format.eq_ignore_ascii_case("iceberg") && partition_by.iter().any(|f| f.transform.is_some())
    {
        return Err(CatalogError::NotSupported(
            "partition transforms are not supported by memory catalog".to_string(),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl CatalogProvider for MemoryCatalogProvider {
    fn get_name(&self) -> &str {
        &self.name
    }

    fn default_namespace(&self) -> Namespace {
        self.default_namespace.clone()
    }

    fn is_session_local(&self) -> bool {
        true
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let _access = self.namespace_gate(database).write_owned().await;
        let CreateDatabaseOptions {
            if_not_exists,
            comment,
            location,
            properties,
        } = options;
        let entry = self.databases.entry(database.clone());
        match entry {
            Entry::Occupied(entry) => {
                if if_not_exists {
                    Ok(entry.get().status.clone())
                } else {
                    Err(CatalogError::AlreadyExists(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ))
                }
            }
            Entry::Vacant(entry) => {
                let status = DatabaseStatus {
                    catalog: self.name.clone(),
                    database: database.clone().into(),
                    comment,
                    location,
                    properties,
                };
                let db = MemoryDatabase {
                    generation: next_generation(),
                    table_generations: HashMap::new(),
                    uncertain_tables: HashSet::new(),
                    status: status.clone(),
                    tables: HashMap::new(),
                    views: HashMap::new(),
                };
                entry.insert(db);
                Ok(status)
            }
        }
    }

    async fn get_database(&self, database: &Namespace) -> CatalogResult<DatabaseStatus> {
        match self.databases.get(database) {
            Some(db) => Ok(db.status.clone()),
            _ => Err(CatalogError::NotFound(
                CatalogObject::Database,
                quote_namespace_if_needed(database),
            )),
        }
    }

    async fn list_databases(
        &self,
        prefix: Option<&Namespace>,
    ) -> CatalogResult<Vec<DatabaseStatus>> {
        Ok(self
            .databases
            .iter()
            .filter(|item| {
                if let Some(prefix) = prefix {
                    prefix.is_parent_of(item.key())
                } else {
                    item.key().tail.is_empty()
                }
            })
            .map(|item| item.value().status.clone())
            .collect())
    }

    async fn drop_database(
        &self,
        database: &Namespace,
        options: DropDatabaseOptions,
    ) -> CatalogResult<()> {
        let _access = self.namespace_gate(database).write_owned().await;
        let DropDatabaseOptions { if_exists, cascade } = options;
        match self.databases.entry(database.clone()) {
            Entry::Occupied(entry) => {
                for table in &entry.get().uncertain_tables {
                    entry.get().check_known(table)?;
                }
                if !cascade && (!entry.get().tables.is_empty() || !entry.get().views.is_empty()) {
                    return Err(CatalogError::InvalidArgument(format!(
                        "Cannot drop non-empty database '{}', use CASCADE",
                        quote_namespace_if_needed(database),
                    )));
                }
                let _ = entry.remove_entry();
                Ok(())
            }
            Entry::Vacant(_) => {
                if if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ))
                }
            }
        }
    }

    async fn create_table(
        &self,
        database: &Namespace,
        table: &str,
        options: CreateTableOptions,
    ) -> CatalogResult<TableStatus> {
        let _cleanup = self.cleanup_gate.read().await;
        let _access = self.table_access(database, table).await;
        let CreateTableOptions {
            columns,
            comment,
            constraints,
            location,
            format,
            partition_by,
            sort_by,
            bucket_by,
            mode,
            properties,
            is_external,
            is_write_precondition: _,
        } = options;
        validate_create_table_options(&format, &partition_by)?;
        let mut db = self.databases.get_mut(database).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::Database, quote_namespace_if_needed(database))
        })?;
        db.check_known(table)?;
        if db.views.contains_key(table) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::View,
                table.into(),
            ));
        }
        if let Some(status) = db.tables.get(table) {
            match mode {
                CreateTableMode::CreateIfNotExists => return Ok(status.clone()),
                CreateTableMode::CreateOrReplace | CreateTableMode::Replace => {
                    db.tables.remove(table);
                }
                CreateTableMode::Create => {
                    return Err(CatalogError::AlreadyExists(
                        CatalogObject::Table,
                        table.to_string(),
                    ));
                }
            }
        } else if mode.replace_requires_existing() {
            return Err(CatalogError::NotFound(
                CatalogObject::Table,
                table.to_string(),
            ));
        }
        let columns = columns
            .into_iter()
            .map(|x| {
                let CreateTableColumnOptions {
                    metadata,
                    name,
                    data_type,
                    nullable,
                    comment,
                    default,
                    generated_always_as,
                    identity,
                } = x;
                let is_partition = partition_by
                    .iter()
                    .any(|x| x.column.eq_ignore_ascii_case(&name));
                let is_bucket = bucket_by
                    .as_ref()
                    .is_some_and(|b| b.columns.iter().any(|x| x.eq_ignore_ascii_case(&name)));
                TableColumnStatus {
                    metadata,
                    name,
                    data_type,
                    nullable,
                    comment,
                    default,
                    generated_always_as,
                    identity,
                    is_partition,
                    is_bucket,
                    is_cluster: false,
                }
            })
            .collect();
        let status = TableStatus {
            catalog: Some(self.name.clone()),
            database: database.clone().into(),
            name: table.to_string(),
            kind: TableKind::Table {
                columns,
                comment,
                constraints,
                location,
                format,
                partition_by,
                sort_by,
                bucket_by,
                properties,
                is_external,
            },
        };
        db.tables.insert(table.to_string(), status.clone());
        db.changed(table);
        Ok(status)
    }

    async fn stage_table_replacement(
        &self,
        database: &Namespace,
        table: &str,
        options: StageTableOptions,
    ) -> CatalogResult<TableReplacement> {
        self.stage_replacement(database, table, options).await
    }

    async fn publish_table_replacement(
        &self,
        replacement: TableReplacement,
        publication: sail_catalog::provider::TablePublication,
    ) -> CatalogResult<()> {
        self.publish_replacement(replacement, publication).await
    }

    fn create_table_metadata_requirement(
        &self,
        options: &CreateTableOptions,
    ) -> CatalogResult<CreateTableMetadataRequirement> {
        validate_create_table_options(&options.format, &options.partition_by)?;
        Ok(plain_lakehouse_create_table_metadata_requirement(options))
    }

    async fn get_table(&self, database: &Namespace, table: &str) -> CatalogResult<TableStatus> {
        let _access = self.table_access(database, table).await;
        if let Some(db) = self.databases.get(database) {
            db.check_known(table)?;
            if let Some(status) = db.tables.get(table) {
                return Ok(status.clone());
            }
        }
        Err(CatalogError::NotFound(
            CatalogObject::Table,
            table.to_string(),
        ))
    }

    async fn list_tables(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        // Publications hold shared namespace access until they install their catalog status.
        let _namespace = self.namespace_gate(database).write_owned().await;
        match self.databases.get(database) {
            Some(db) => {
                for table in &db.uncertain_tables {
                    db.check_known(table)?;
                }
                Ok(db.tables.values().cloned().collect())
            }
            _ => Err(CatalogError::NotFound(
                CatalogObject::Database,
                quote_namespace_if_needed(database),
            )),
        }
    }

    async fn drop_table(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
    ) -> CatalogResult<()> {
        let _access = self.table_access(database, table).await;
        // Managed table data cleanup is performed by the catalog command executor
        // once the table metadata is removed here; `PURGE` has no separate trash step.
        let DropTableOptions {
            if_exists,
            purge: _,
        } = options;
        match self.databases.get_mut(database) {
            Some(mut db) => {
                db.check_known(table)?;
                db.changed(table);
                if db.tables.remove(table).is_some() || if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::Table,
                        table.to_string(),
                    ))
                }
            }
            _ => {
                if if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ))
                }
            }
        }
    }

    async fn drop_table_with_cleanup(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
        cleanup: sail_catalog::provider::ManagedTableCleanup,
    ) -> CatalogResult<()> {
        let databases = self.databases.clone();
        let cleanup_gate = self.cleanup_gate.clone();
        let namespace_gate = self.namespace_gate(database);
        let table_gate = self.table_gate(database, table);
        let database = database.clone();
        let table = table.to_string();
        // Run cleanup and metadata removal in a spawned task owning the lifecycle guards so
        // cancelling the caller cannot release locks while storage deletion is still in flight.
        tokio::spawn(async move {
            let _cleanup = cleanup_gate.write_owned().await;
            let _namespace = namespace_gate.write_owned().await;
            let _table = table_gate.write_owned().await;
            let DropTableOptions {
                if_exists,
                purge: _,
            } = options;
            let cleanup_location = {
                let Some(db) = databases.get(&database) else {
                    return if if_exists {
                        Ok(())
                    } else {
                        Err(CatalogError::NotFound(
                            CatalogObject::Database,
                            quote_namespace_if_needed(&database),
                        ))
                    };
                };
                db.check_known(&table)?;
                let Some(status) = db.tables.get(&table) else {
                    return if if_exists {
                        Ok(())
                    } else {
                        Err(CatalogError::NotFound(CatalogObject::Table, table.clone()))
                    };
                };
                match &status.kind {
                    TableKind::Table {
                        location: Some(location),
                        is_external: false,
                        properties,
                        ..
                    } => {
                        let is_migration_backup = properties.iter().any(|(k, v)| {
                            k == sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY
                                && v == "true"
                        });
                        if is_migration_backup {
                            None
                        } else {
                            Some(location.clone())
                        }
                    }
                    _ => None,
                }
            };
            let cleanup_location = cleanup_location.filter(|location| {
                let target = canonical_location_key(location);
                let overlaps_other_table = databases.iter().any(|entry| {
                    let other_db = entry.key();
                    let db_value = entry.value();
                    let protects_database_root =
                        db_value.status.location.as_deref().is_some_and(|db_loc| {
                            let db_key = canonical_location_key(db_loc);
                            location_key_contains_or_equals(&target, &db_key)
                        });
                    if protects_database_root {
                        return true;
                    }
                    db_value.tables.iter().any(|(other_name, other_status)| {
                        if other_db == &database && other_name == &table {
                            return false;
                        }
                        matches!(
                            &other_status.kind,
                            TableKind::Table {
                                location: Some(other_loc),
                                ..
                            } if location_keys_overlap(&target, &canonical_location_key(other_loc))
                        )
                    })
                });
                !overlaps_other_table
            });
            if let Some(location) = cleanup_location {
                cleanup(location).await?;
            }
            if let Some(mut db) = databases.get_mut(&database) {
                db.changed(&table);
                db.tables.remove(&table);
            }
            Ok(())
        })
        .await
        .map_err(|e| CatalogError::External(format!("Failed to execute drop_table cleanup: {e}")))?
    }

    async fn rename_table(
        &self,
        database: &Namespace,
        table: &str,
        destination_database: &Namespace,
        destination_table: &str,
    ) -> CatalogResult<()> {
        let _namespace = self.namespace_gate(database).read_owned().await;
        let _access = Self::ordered_table_access(vec![
            (table.to_string(), self.table_gate(database, table)),
            (
                destination_table.to_string(),
                self.table_gate(database, destination_table),
            ),
        ])
        .await;
        if database != destination_database {
            return Err(CatalogError::NotSupported(
                "Memory catalog cannot rename across databases".into(),
            ));
        }
        let mut db = self.databases.get_mut(database).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::Database, quote_namespace_if_needed(database))
        })?;
        db.check_known(table)?;
        db.check_known(destination_table)?;
        if !db.tables.contains_key(table) {
            return Err(CatalogError::NotFound(CatalogObject::Table, table.into()));
        }
        if db.tables.contains_key(destination_table) || db.views.contains_key(destination_table) {
            return Err(CatalogError::AlreadyExists(
                CatalogObject::Table,
                destination_table.into(),
            ));
        }
        let mut status = db
            .tables
            .remove(table)
            .ok_or_else(|| CatalogError::NotFound(CatalogObject::Table, table.into()))?;
        status.name = destination_table.into();
        db.tables.insert(destination_table.into(), status);
        db.changed(table);
        db.changed(destination_table);
        Ok(())
    }

    async fn alter_table(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
    ) -> CatalogResult<()> {
        self.alter_table_atomically(database, table, vec![options])
            .await
    }

    async fn alter_table_with_schema(
        &self,
        database: &Namespace,
        table: &str,
        options: AlterTableOptions,
        schema: SchemaRef,
    ) -> CatalogResult<()> {
        let _cleanup = self.cleanup_gate.read().await;
        let _access = self.table_access(database, table).await;
        self.apply_table_alterations(database, table, vec![options], Some(schema.as_ref()))
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let _cleanup = self.cleanup_gate.read().await;
        let _access = self.table_access(database, table).await;
        self.apply_table_alterations(database, table, options, None)
    }

    async fn create_view(
        &self,
        database: &Namespace,
        view: &str,
        options: CreateViewOptions,
    ) -> CatalogResult<TableStatus> {
        let _access = self.table_access(database, view).await;
        let CreateViewOptions {
            columns,
            definition,
            if_not_exists,
            replace,
            comment,
            properties,
        } = options;
        let mut db = self.databases.get_mut(database).ok_or_else(|| {
            CatalogError::NotFound(CatalogObject::Database, quote_namespace_if_needed(database))
        })?;
        db.check_known(view)?;
        if let Some(status) = db.views.get(view) {
            if if_not_exists {
                return Ok(status.clone());
            } else if replace {
                db.views.remove(view);
            } else {
                return Err(CatalogError::AlreadyExists(
                    CatalogObject::View,
                    view.to_string(),
                ));
            }
        }
        let columns = columns
            .into_iter()
            .map(|x| {
                let CreateViewColumnOptions {
                    name,
                    data_type,
                    nullable,
                    comment,
                } = x;
                TableColumnStatus {
                    metadata: Default::default(),
                    name,
                    data_type,
                    nullable,
                    comment,
                    default: None,
                    generated_always_as: None,
                    identity: None,
                    is_partition: false,
                    is_bucket: false,
                    is_cluster: false,
                }
            })
            .collect();
        let status = TableStatus {
            catalog: Some(self.name.clone()),
            database: database.clone().into(),
            name: view.to_string(),
            kind: TableKind::View {
                columns,
                definition,
                comment,
                properties: properties.into_iter().collect(),
            },
        };
        db.views.insert(view.to_string(), status.clone());
        db.changed(view);
        Ok(status)
    }

    async fn get_view(&self, database: &Namespace, view: &str) -> CatalogResult<TableStatus> {
        if let Some(db) = self.databases.get(database)
            && let Some(status) = db.views.get(view)
        {
            return Ok(status.clone());
        }
        Err(CatalogError::NotFound(
            CatalogObject::View,
            view.to_string(),
        ))
    }

    async fn list_views(&self, database: &Namespace) -> CatalogResult<Vec<TableStatus>> {
        match self.databases.get(database) {
            Some(db) => Ok(db.views.values().cloned().collect()),
            _ => Err(CatalogError::NotFound(
                CatalogObject::Database,
                quote_namespace_if_needed(database),
            )),
        }
    }

    async fn drop_view(
        &self,
        database: &Namespace,
        view: &str,
        options: DropViewOptions,
    ) -> CatalogResult<()> {
        let _access = self.table_access(database, view).await;
        let DropViewOptions { if_exists } = options;
        match self.databases.get_mut(database) {
            Some(mut db) => {
                db.check_known(view)?;
                db.changed(view);
                if db.views.remove(view).is_some() || if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::View,
                        view.to_string(),
                    ))
                }
            }
            _ => {
                if if_exists {
                    Ok(())
                } else {
                    Err(CatalogError::NotFound(
                        CatalogObject::Database,
                        quote_namespace_if_needed(database),
                    ))
                }
            }
        }
    }
}

fn location_key_contains_or_equals(ancestor: &str, descendant: &str) -> bool {
    ancestor == descendant
        || descendant
            .strip_prefix(ancestor)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn location_keys_overlap(a: &str, b: &str) -> bool {
    location_key_contains_or_equals(a, b) || location_key_contains_or_equals(b, a)
}

fn normalize_url_path(path: &str) -> String {
    let mut segments: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            other => segments.push(other),
        }
    }
    if segments.is_empty() {
        String::new()
    } else {
        format!("/{}", segments.join("/"))
    }
}

fn normalize_local_path_lexically(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};

    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                if !matches!(
                    out.components().next_back(),
                    None | Some(Component::RootDir | Component::Prefix(_))
                ) {
                    out.pop();
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn canonical_location_key(location: &str) -> String {
    let trimmed = location.trim();
    if trimmed
        .get(..5)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("file:"))
        && let Ok(parsed) = url::Url::parse(trimmed)
        && let Ok(path) = parsed.to_file_path()
    {
        return format_local_location_key(path);
    }
    if trimmed.split_once(':').is_some_and(|(scheme, _)| {
        scheme.len() > 1
            && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
            && scheme
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    }) {
        if let Ok(parsed) = url::Url::parse(trimmed) {
            let path = normalize_url_path(parsed.path());
            return format!(
                "url:{}://{}{}",
                parsed.scheme().to_ascii_lowercase(),
                parsed.authority().to_ascii_lowercase(),
                path,
            );
        }
        return format!("raw:{}", trimmed.trim_end_matches('/'));
    }
    let path = std::path::PathBuf::from(trimmed);
    let abs = if path.is_absolute() {
        path
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(path)
    } else {
        path
    };
    format_local_location_key(abs)
}

fn format_local_location_key(path: std::path::PathBuf) -> String {
    let resolved =
        std::fs::canonicalize(&path).unwrap_or_else(|_| normalize_local_path_lexically(&path));
    let s = resolved.to_string_lossy();
    format!("local:{}", s.trim_end_matches('/'))
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use sail_catalog::provider::{CatalogProvider, CreateTableMode, CreateTableOptions};
    use tokio::sync::Notify;

    use super::*;

    #[tokio::test]
    async fn drop_table_with_cleanup_blocks_concurrent_create_until_cleanup_finishes() {
        let provider = Arc::new(MemoryCatalogProvider::new(
            "spark_catalog".to_string(),
            Namespace::try_from(vec!["default".to_string()]).unwrap(),
            None,
        ));
        let db = Namespace::try_from(vec!["default".to_string()]).unwrap();
        let make_opts = || CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("/tmp/shared_dir".to_string()),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };
        provider.create_table(&db, "t", make_opts()).await.unwrap();

        let cleanup_started = Arc::new(Notify::new());
        let release_cleanup = Arc::new(Notify::new());
        let cleanup_done = Arc::new(AtomicBool::new(false));
        let create_saw_cleanup_done = Arc::new(AtomicBool::new(false));

        let drop_provider = provider.clone();
        let drop_db = db.clone();
        let started = cleanup_started.clone();
        let release = release_cleanup.clone();
        let done = cleanup_done.clone();
        let drop_task = tokio::spawn(async move {
            drop_provider
                .drop_table_with_cleanup(
                    &drop_db,
                    "t",
                    DropTableOptions {
                        if_exists: false,
                        purge: false,
                    },
                    Box::new(move |_| {
                        Box::pin(async move {
                            started.notify_one();
                            release.notified().await;
                            done.store(true, Ordering::SeqCst);
                            Ok(())
                        })
                    }),
                )
                .await
                .unwrap();
        });

        cleanup_started.notified().await;

        let create_provider = provider.clone();
        let create_db = db.clone();
        let done_check = cleanup_done.clone();
        let saw_done = create_saw_cleanup_done.clone();
        let create_task = tokio::spawn(async move {
            create_provider
                .create_table(&create_db, "t", make_opts())
                .await
                .unwrap();
            saw_done.store(done_check.load(Ordering::SeqCst), Ordering::SeqCst);
        });

        tokio::task::yield_now().await;
        assert!(!create_task.is_finished());
        release_cleanup.notify_one();

        drop_task.await.unwrap();
        create_task.await.unwrap();
        assert!(create_saw_cleanup_done.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn drop_table_with_cleanup_skips_migration_backup_and_shared_locations() {
        let provider = MemoryCatalogProvider::new(
            "spark_catalog".to_string(),
            Namespace::try_from(vec!["default".to_string()]).unwrap(),
            None,
        );
        let db = Namespace::try_from(vec!["default".to_string()]).unwrap();
        let make_opts = |location: &str, properties: Vec<(String, String)>| CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some(location.to_string()),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: CreateTableMode::Create,
            properties,
            is_external: false,
            is_write_precondition: false,
        };

        // 1. Migration backup must not delete the live table's storage.
        provider
            .create_table(
                &db,
                "t_backup",
                make_opts(
                    "/tmp/live_table",
                    vec![(
                        sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY
                            .to_string(),
                        "true".to_string(),
                    )],
                ),
            )
            .await
            .unwrap();
        let backup_cleaned = Arc::new(AtomicBool::new(false));
        let flag = backup_cleaned.clone();
        provider
            .drop_table_with_cleanup(
                &db,
                "t_backup",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Box::new(move |_| {
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        assert!(!backup_cleaned.load(Ordering::SeqCst));

        // 2. Shared location across two tables (including bare path vs file:// URI alias)
        // must not delete while another table references it.
        provider
            .create_table(&db, "a", make_opts("/tmp/shared_loc", vec![]))
            .await
            .unwrap();
        provider
            .create_table(&db, "b", make_opts("file:///tmp/shared_loc/", vec![]))
            .await
            .unwrap();
        let shared_cleaned = Arc::new(AtomicBool::new(false));
        let flag = shared_cleaned.clone();
        provider
            .drop_table_with_cleanup(
                &db,
                "a",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Box::new(move |_| {
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        assert!(!shared_cleaned.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn drop_table_with_cleanup_blocks_cross_namespace_registration_until_cleanup_finishes() {
        let provider = Arc::new(MemoryCatalogProvider::new(
            "spark_catalog".to_string(),
            Namespace::try_from(vec!["db1".to_string()]).unwrap(),
            None,
        ));
        let db1 = Namespace::try_from(vec!["db1".to_string()]).unwrap();
        let db2 = Namespace::try_from(vec!["db2".to_string()]).unwrap();
        provider
            .create_database(
                &db2,
                CreateDatabaseOptions {
                    comment: None,
                    location: None,
                    if_not_exists: false,
                    properties: vec![],
                },
            )
            .await
            .unwrap();
        let make_opts = || CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some("/tmp/cross_ns_shared".to_string()),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };
        provider.create_table(&db1, "t", make_opts()).await.unwrap();

        let cleanup_started = Arc::new(Notify::new());
        let release_cleanup = Arc::new(Notify::new());
        let cleanup_done = Arc::new(AtomicBool::new(false));
        let create_saw_cleanup_done = Arc::new(AtomicBool::new(false));

        let drop_provider = provider.clone();
        let drop_db = db1.clone();
        let started = cleanup_started.clone();
        let release = release_cleanup.clone();
        let done = cleanup_done.clone();
        let drop_task = tokio::spawn(async move {
            drop_provider
                .drop_table_with_cleanup(
                    &drop_db,
                    "t",
                    DropTableOptions {
                        if_exists: false,
                        purge: false,
                    },
                    Box::new(move |_| {
                        Box::pin(async move {
                            started.notify_one();
                            release.notified().await;
                            done.store(true, Ordering::SeqCst);
                            Ok(())
                        })
                    }),
                )
                .await
                .unwrap();
        });

        cleanup_started.notified().await;

        let create_provider = provider.clone();
        let create_db = db2.clone();
        let done_check = cleanup_done.clone();
        let saw_done = create_saw_cleanup_done.clone();
        let create_task = tokio::spawn(async move {
            create_provider
                .create_table(&create_db, "other", make_opts())
                .await
                .unwrap();
            saw_done.store(done_check.load(Ordering::SeqCst), Ordering::SeqCst);
        });

        tokio::task::yield_now().await;
        assert!(!create_task.is_finished());
        release_cleanup.notify_one();

        drop_task.await.unwrap();
        create_task.await.unwrap();
        assert!(create_saw_cleanup_done.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn drop_table_with_cleanup_protects_overlapping_and_database_root_locations() {
        let provider = MemoryCatalogProvider::new(
            "spark_catalog".to_string(),
            Namespace::try_from(vec!["default".to_string()]).unwrap(),
            None,
        );
        let db = Namespace::try_from(vec!["db".to_string()]).unwrap();
        provider
            .create_database(
                &db,
                CreateDatabaseOptions {
                    comment: None,
                    location: Some("s3://bucket/warehouse/db".to_string()),
                    if_not_exists: false,
                    properties: vec![],
                },
            )
            .await
            .unwrap();

        let make_opts = |location: &str| CreateTableOptions {
            columns: vec![],
            comment: None,
            constraints: vec![],
            location: Some(location.to_string()),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            mode: CreateTableMode::Create,
            properties: vec![],
            is_external: false,
            is_write_precondition: false,
        };

        // 1. Remote URL with `..` normalizing to a sibling table's path must not delete.
        provider
            .create_table(&db, "target_a", make_opts("s3://bucket/a/../shared"))
            .await
            .unwrap();
        provider
            .create_table(&db, "target_b", make_opts("s3://bucket/shared/child"))
            .await
            .unwrap();
        let cleaned = Arc::new(AtomicBool::new(false));
        let flag = cleaned.clone();
        provider
            .drop_table_with_cleanup(
                &db,
                "target_a",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Box::new(move |_| {
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        assert!(!cleaned.load(Ordering::SeqCst));

        // 2. Managed table pointing at the database root itself must not delete the database dir.
        provider
            .create_table(&db, "at_db_root", make_opts("s3://bucket/warehouse/db/"))
            .await
            .unwrap();
        let db_cleaned = Arc::new(AtomicBool::new(false));
        let flag = db_cleaned.clone();
        provider
            .drop_table_with_cleanup(
                &db,
                "at_db_root",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Box::new(move |_| {
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        assert!(!db_cleaned.load(Ordering::SeqCst));

        // 3. Normal managed table with prefix-similar sibling (`t` vs `t2`) still cleans up.
        provider
            .create_table(&db, "t", make_opts("s3://bucket/warehouse/db/t"))
            .await
            .unwrap();
        provider
            .create_table(&db, "t2", make_opts("s3://bucket/warehouse/db/t2"))
            .await
            .unwrap();
        let sibling_cleaned = Arc::new(AtomicBool::new(false));
        let flag = sibling_cleaned.clone();
        provider
            .drop_table_with_cleanup(
                &db,
                "t",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Box::new(move |_| {
                    Box::pin(async move {
                        flag.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                }),
            )
            .await
            .unwrap();
        assert!(sibling_cleaned.load(Ordering::SeqCst));
    }
}
