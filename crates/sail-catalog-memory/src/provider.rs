// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::datatypes::{Schema, SchemaRef};
use dashmap::{DashMap, Entry};
use sail_catalog::error::{CatalogError, CatalogObject, CatalogResult};
use sail_catalog::lakehouse::StagedTableReplacement;
use sail_catalog::provider::{
    AlterTableOptions, CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions,
    CreateTableMetadataRequirement, CreateTableMode, CreateTableOptions, CreateViewColumnOptions,
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions, Namespace,
    StageTableOptions, plain_lakehouse_create_table_metadata_requirement,
};
use sail_catalog::utils::{
    normalize_remote_table_location, quote_namespace_if_needed, resolve_local_table_dir,
};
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

fn same_remote_location(left: &str, right: &str) -> bool {
    if left == right
        || (!left.is_empty() && left.trim_end_matches('/') == right.trim_end_matches('/'))
    {
        return true;
    }
    match (
        normalize_remote_table_location(left),
        normalize_remote_table_location(right),
    ) {
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}

/// Empty tables can be registered before their directories exist. Resolve
/// symlinks in the existing prefix and preserve the missing path components.
fn physical_table_directory(mut path: std::path::PathBuf) -> Option<std::path::PathBuf> {
    let mut missing = Vec::new();
    loop {
        match path.canonicalize() {
            Ok(mut resolved) => {
                resolved.extend(missing.into_iter().rev());
                return Some(resolved);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
        // read_link needs the link itself, without a trailing directory separator.
        let parent = path.parent()?;
        let name = path.file_name()?;
        if let Ok(target) = parent.join(name).read_link() {
            path = parent.join(target);
        } else {
            missing.push(name.to_owned());
            path.pop();
        }
    }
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
                    AlterTableOptions::ClusterBy {
                        columns: cluster_cols,
                        case_sensitive,
                    } => {
                        for col in columns.iter_mut() {
                            col.is_cluster = cluster_cols.iter().any(|path| {
                                path.len() == 1
                                    && if case_sensitive {
                                        col.name == path[0]
                                    } else {
                                        col.name.eq_ignore_ascii_case(&path[0])
                                    }
                            });
                        }
                        Ok(())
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

    async fn is_table_location_registered(
        &self,
        database: &Namespace,
        candidate: &str,
        local_dir: Option<&std::path::Path>,
    ) -> CatalogResult<bool> {
        let current_db_location = self
            .databases
            .get(database)
            .and_then(|db| db.status.location.clone());
        let current_db_dir = current_db_location.as_deref().and_then(|loc| {
            let loc = if loc.is_empty() { "." } else { loc };
            resolve_local_table_dir(loc, "CREATE TABLE")
                .ok()
                .flatten()
                .map(sail_catalog::utils::normalize_local_table_dir)
        });
        let mut locations = HashSet::new();
        let mut db_locations = HashSet::new();
        for db in self.databases.iter() {
            if db.key() != database
                && let Some(current_loc) = current_db_location.as_deref()
                && let Some(other_loc) = db.status.location.as_deref()
            {
                if same_remote_location(other_loc, current_loc) {
                    return Ok(true);
                }
                if let Some(cur_dir) = current_db_dir.as_deref() {
                    let other_loc = if other_loc.is_empty() { "." } else { other_loc };
                    if let Ok(Some(path)) = resolve_local_table_dir(other_loc, "CREATE TABLE") {
                        let path = sail_catalog::utils::normalize_local_table_dir(path);
                        if path == cur_dir {
                            return Ok(true);
                        }
                        db_locations.insert(path);
                    }
                }
            }
            for status in db.tables.values() {
                let Some(location) = status.kind.location() else {
                    continue;
                };
                if same_remote_location(location, candidate) {
                    return Ok(true);
                }
                let Some(dir) = local_dir else {
                    continue;
                };
                // An empty file source scans the working directory.
                let location = if location.is_empty() { "." } else { location };
                // A registered table may use a location that cannot be resolved
                // locally. Only the requested CREATE location must be valid.
                let Ok(Some(path)) = resolve_local_table_dir(location, "CREATE TABLE") else {
                    continue;
                };
                let path = sail_catalog::utils::normalize_local_table_dir(path);
                if path == dir {
                    return Ok(true);
                }
                locations.insert(path);
            }
        }
        let table_check = local_dir
            .filter(|_| !locations.is_empty())
            .map(std::path::Path::to_path_buf);
        let db_check = current_db_dir.filter(|_| !db_locations.is_empty());
        if table_check.is_none() && db_check.is_none() {
            return Ok(false);
        }
        // A symlink can alias the warehouse or table itself under a different
        // name. Do filesystem work outside the catalog locks.
        tokio::task::spawn_blocking(move || {
            if let Some(dir) = table_check
                && let Some(dir) = physical_table_directory(dir)
                && locations
                    .into_iter()
                    .filter_map(physical_table_directory)
                    .any(|path| path == dir)
            {
                return true;
            }
            if let Some(dir) = db_check
                && let Some(dir) = physical_table_directory(dir)
                && db_locations
                    .into_iter()
                    .filter_map(physical_table_directory)
                    .any(|path| path == dir)
            {
                return true;
            }
            false
        })
        .await
        .map_err(|e| CatalogError::External(format!("cannot check table directory: {e}")))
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
            cluster_by,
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
                let is_cluster = cluster_by.as_ref().is_some_and(|cols| {
                    cols.iter()
                        .any(|path| path.len() == 1 && path[0].eq_ignore_ascii_case(&name))
                });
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
                    is_cluster,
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
            catalog_metadata: vec![],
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
    ) -> CatalogResult<Option<StagedTableReplacement>> {
        self.stage_replacement(database, table, options)
            .await
            .map(|replacement| Some(StagedTableReplacement::without_credentials(replacement)))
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
        // In Spark, the `DROP TABLE ... PURGE` SQL statement deletes data if the table
        // is managed by the Hive metastore. `PURGE` is ignored if the table is external.
        // In Sail, all tables are external, so we ignore the `purge` option.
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
        let _access = self.table_access(database, table).await;
        self.apply_table_alterations(database, table, vec![options], Some(schema.as_ref()))
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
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
            catalog_metadata: vec![],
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

#[cfg(test)]
mod tests {
    use arrow::datatypes::DataType;
    use sail_catalog::error::CatalogResult;
    use sail_catalog::provider::{
        CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions, CreateTableMode,
        CreateTableOptions, Namespace,
    };

    use super::MemoryCatalogProvider;

    #[tokio::test]
    async fn test_is_table_location_registered_matches_remote_across_namespaces()
    -> CatalogResult<()> {
        let provider = MemoryCatalogProvider::new(
            "sail".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let first = Namespace::try_from(vec!["db1".to_string()])?;
        let second = Namespace::try_from(vec!["db2".to_string()])?;
        provider
            .create_database(
                &first,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: Some("s3://bucket/warehouse".to_string()),
                    properties: vec![],
                },
            )
            .await?;
        provider
            .create_database(
                &second,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: Some("s3://bucket/warehouse".to_string()),
                    properties: vec![],
                },
            )
            .await?;
        provider
            .create_table(
                &first,
                "item",
                CreateTableOptions {
                    columns: vec![CreateTableColumnOptions {
                        name: "id".to_string(),
                        data_type: DataType::Int64,
                        nullable: true,
                        comment: None,
                        default: None,
                        generated_always_as: None,
                        identity: None,
                        metadata: Default::default(),
                    }],
                    comment: None,
                    constraints: vec![],
                    location: Some("s3://bucket/warehouse/item".to_string()),
                    format: "parquet".to_string(),
                    partition_by: vec![],
                    sort_by: vec![],
                    bucket_by: None,
                    cluster_by: None,
                    mode: CreateTableMode::Create,
                    properties: vec![],
                    is_external: false,
                    is_write_precondition: false,
                },
            )
            .await?;

        let third = Namespace::try_from(vec!["db3".to_string()])?;
        provider
            .create_database(
                &third,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: Some("s3://bucket/other_warehouse".to_string()),
                    properties: vec![],
                },
            )
            .await?;

        // Shared warehouse (db1 and db2) always isolates new managed tables.
        assert!(
            provider
                .is_table_location_registered(&second, "s3://bucket/warehouse/item", None)
                .await?
        );
        assert!(
            provider
                .is_table_location_registered(&second, "s3://bucket/warehouse/fresh", None)
                .await?
        );
        let aliased = Namespace::try_from(vec!["db4".to_string()])?;
        provider
            .create_database(
                &aliased,
                CreateDatabaseOptions {
                    if_not_exists: false,
                    comment: None,
                    location: Some("s3://bucket/unused/../warehouse".to_string()),
                    properties: vec![],
                },
            )
            .await?;

        // Shared warehouse via remote alias (`unused/..`) isolates new managed tables.
        assert!(
            provider
                .is_table_location_registered(
                    &aliased,
                    "s3://bucket/unused/../warehouse/fresh",
                    None
                )
                .await?
        );
        // Unshared warehouse (db3) still matches normalized remote table locations across namespaces.
        assert!(
            provider
                .is_table_location_registered(&third, "s3://bucket/warehouse/item", None)
                .await?
        );
        assert!(
            provider
                .is_table_location_registered(&third, "s3://bucket/warehouse/item/", None)
                .await?
        );
        assert!(
            provider
                .is_table_location_registered(&third, "s3://bucket/unused/../warehouse/item", None)
                .await?
        );
        assert!(
            provider
                .is_table_location_registered(&third, "s3a://bucket/./warehouse/item", None)
                .await?
        );
        assert!(
            provider
                .is_table_location_registered(&third, "s3://bucket/warehouse/%69tem", None)
                .await?
        );
        assert!(
            !provider
                .is_table_location_registered(&third, "s3://bucket/other_warehouse/fresh", None)
                .await?
        );
        Ok(())
    }
}
