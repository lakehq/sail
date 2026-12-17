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
    CreateViewOptions, DropDatabaseOptions, DropTableOptions, DropViewOptions,
    ManagedTableDropStorage, Namespace, StageTableOptions,
    plain_lakehouse_create_table_metadata_requirement,
};
use sail_catalog::utils::{
    IcebergMetadataSource, LocalIcebergMetadata, catalog_url_scheme, iceberg_storage_location,
    normalize_remote_table_location, quote_namespace_if_needed, remote_location_prefix_matches,
    remote_location_store_root, resolve_local_table_dir,
};
use sail_common_datafusion::catalog::{
    CatalogPartitionField, DatabaseStatus, ManagedLocationReservation, TableColumnStatus,
    TableKind, TableReplacement, TableStatus, alter_column_default, alter_column_type,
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

fn local_iceberg_metadata(
    dir: &std::path::Path,
    source: IcebergMetadataSource,
) -> CatalogResult<Vec<LocalIcebergMetadata>> {
    use sail_catalog::utils::read_local_iceberg_metadata_properties as read;
    let default = read(dir, &source.default_directory())?;
    let mut metadata = Vec::new();
    if let Some(extra) = source.additional(default.is_some()) {
        metadata.extend(read(dir, &extra)?);
    }
    metadata.extend(default);
    Ok(metadata)
}

async fn remote_iceberg_metadata(
    storage: &dyn ManagedTableDropStorage,
    location: &str,
    source: IcebergMetadataSource,
) -> CatalogResult<Vec<LocalIcebergMetadata>> {
    let default = storage
        .read_iceberg_metadata(location, &source.default_directory())
        .await?;
    let mut metadata = Vec::new();
    if let Some(extra) = source.additional(default.is_some()) {
        metadata.extend(storage.read_iceberg_metadata(location, &extra).await?);
    }
    metadata.extend(default);
    Ok(metadata)
}

fn remote_overlap(target: &str, other: &str, is_table: bool) -> bool {
    normalize_remote_table_location(other).is_some_and(|other| {
        remote_location_prefix_matches(target, &other)
            || (is_table && remote_location_prefix_matches(&other, target))
    })
}

struct RemoteIcebergCheck {
    location: String,
    source: IcebergMetadataSource,
    same_store: bool,
    same_session: bool,
    storage: Option<Arc<dyn ManagedTableDropStorage>>,
}

enum RemoteOverlap {
    Confirmed,
    Disjoint,
    Unknown,
}

impl RemoteIcebergCheck {
    async fn overlap(self, target: String) -> CatalogResult<RemoteOverlap> {
        // Never use the dropping session's credentials to inspect a peer's table
        // or return its storage errors (which may contain private paths).
        let Some(storage) = self.storage else {
            return Ok(RemoteOverlap::Unknown);
        };
        let sanitize = |err| {
            if self.same_session {
                err
            } else {
                CatalogError::External("Cannot verify Iceberg references in another session".into())
            }
        };
        let metadata =
            match remote_iceberg_metadata(storage.as_ref(), &self.location, self.source).await {
                Ok(metadata) => metadata,
                // Even another bucket can retain statistics under the target.
                // Allow catalog removal, but never infer safety from a failed read.
                Err(_) if !self.same_store => return Ok(RemoteOverlap::Unknown),
                Err(err) => return Err(sanitize(err)),
            };
        let overlaps = |path: &str| remote_overlap(&target, path, true);
        for meta in metadata {
            let base = meta.location.as_deref().unwrap_or(&self.location);
            if meta.location.as_deref().is_some_and(overlaps)
                || sail_catalog::utils::iceberg_protected_paths_from_remote_properties(
                    meta.properties
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str())),
                    Some(base),
                )
                .iter()
                .any(|path| overlaps(path))
            {
                return Ok(RemoteOverlap::Confirmed);
            }
            // Retained statistics may live outside the table's own store.
            if let Some(bytes) = &meta.snapshot_metadata {
                let files = match storage.iceberg_snapshot_files(bytes).await {
                    Ok(files) => files,
                    // An incomplete inventory in a different store must not
                    // block the catalog drop. Preserve the directory instead.
                    Err(_) if !self.same_store => return Ok(RemoteOverlap::Unknown),
                    Err(err) => return Err(sanitize(err)),
                };
                if files.iter().any(|path| overlaps(path)) {
                    return Ok(RemoteOverlap::Confirmed);
                }
            }
        }
        Ok(RemoteOverlap::Disjoint)
    }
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

enum CatalogLocation {
    Database(String),
    Table(String),
}

fn strip_trailing_separators_and_dots(path: &std::path::Path) -> std::path::PathBuf {
    use std::path::{Component, PathBuf};

    let mut out = PathBuf::new();
    for component in path.components() {
        if component == Component::CurDir {
            continue;
        }
        out.push(component.as_os_str());
    }
    if out.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        out
    }
}

/// Resolves the parent directory canonically while preserving the final path component
/// so a trailing symlink itself is not followed.
fn canonicalize_parent_preserve_leaf(
    path: &std::path::Path,
) -> CatalogResult<Option<std::path::PathBuf>> {
    let stripped = strip_trailing_separators_and_dots(path);
    let Some(file_name) = stripped.file_name() else {
        return Ok(None);
    };
    let parent = match stripped.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => std::path::Path::new("."),
    };
    match parent.canonicalize() {
        Ok(canon_parent) => Ok(Some(canon_parent.join(file_name))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(CatalogError::External(format!(
            "Cannot resolve parent directory {}: {e}",
            parent.display()
        ))),
    }
}

/// Inspect intermediate links as well as the final destination. Canonicalizing
/// the entire path would hide dependencies on links inside the deleted tree.
fn traverses_target(
    other: &std::path::Path,
    target: &std::path::Path,
    table: bool,
) -> CatalogResult<bool> {
    use std::path::{Component, PathBuf};

    let mut pending = other.to_path_buf();
    let mut resolved = PathBuf::new();
    // Bound link expansion even for cycles with a growing suffix.
    for _ in 0..=64 {
        let mut parts = pending.components();
        loop {
            match parts.next() {
                None => return Ok(table && target.starts_with(&resolved)),
                Some(Component::ParentDir) => {
                    resolved.pop();
                }
                Some(Component::Normal(name)) => {
                    resolved.push(name);
                    if resolved == target {
                        return Ok(true);
                    }
                    match resolved.symlink_metadata() {
                        Ok(meta) if meta.is_symlink() => {
                            let link = resolved.read_link().map_err(|e| {
                                CatalogError::External(format!(
                                    "Cannot read table link {}: {e}",
                                    resolved.display()
                                ))
                            })?;
                            resolved.pop();
                            pending = link.join(parts.as_path());
                            break;
                        }
                        Ok(_) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                        Err(e) => {
                            return Err(CatalogError::External(format!(
                                "Cannot inspect table reference {}: {e}",
                                resolved.display()
                            )));
                        }
                    }
                }
                Some(part) => resolved.push(part),
            }
        }
    }
    Err(CatalogError::InvalidArgument(format!(
        "Too many symlinks in table reference {}",
        other.display()
    )))
}

fn local_iceberg_references(
    other_dir: &std::path::Path,
    source: IcebergMetadataSource,
    storage: Option<&dyn ManagedTableDropStorage>,
) -> CatalogResult<Vec<CatalogLocation>> {
    let mut locations = Vec::new();
    for meta in local_iceberg_metadata(other_dir, source)? {
        if let Some(bytes) = &meta.snapshot_metadata {
            let backend = storage.ok_or_else(|| {
                CatalogError::NotSupported("Iceberg snapshot discovery requires storage".into())
            })?;
            let files = tokio::runtime::Handle::current()
                .block_on(backend.iceberg_snapshot_files(bytes))?;
            locations.extend(files.into_iter().map(CatalogLocation::Table));
        }
        let meta_base = meta
            .location
            .as_deref()
            .and_then(|loc| {
                resolve_local_table_dir(loc, "DROP TABLE PURGE")
                    .ok()
                    .flatten()
                    .map(sail_catalog::utils::normalize_local_table_dir)
            })
            .unwrap_or_else(|| other_dir.to_path_buf());
        if let Some(meta_loc) = meta.location {
            locations.push(CatalogLocation::Table(meta_loc));
        }
        for path in sail_catalog::utils::iceberg_protected_paths_from_properties(
            meta.properties
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
            Some(&meta_base),
        ) {
            locations.push(CatalogLocation::Table(path));
        }
    }
    Ok(locations)
}

/// Renames preserve storage and distinct databases can share a warehouse. Resolve aliases
/// before deletion, keeping filesystem calls outside DashMap guards.
fn purge_directory(
    dir: &std::path::Path,
    locations: Vec<CatalogLocation>,
    iceberg_references: impl Iterator<Item = CatalogResult<Vec<CatalogLocation>>>,
) -> CatalogResult<()> {
    let dir = strip_trailing_separators_and_dots(dir);
    if dir
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(CatalogError::InvalidArgument(format!(
            "Unsafe DROP TABLE PURGE location: {}",
            dir.display()
        )));
    }
    let metadata = match std::fs::symlink_metadata(&dir) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(CatalogError::External(format!(
                "Cannot inspect table location {}: {e}",
                dir.display()
            )));
        }
    };
    let is_symlink = metadata.file_type().is_symlink();
    let is_file = metadata.is_file();

    let Some(mut physical) = canonicalize_parent_preserve_leaf(&dir)? else {
        if dir.parent().is_none() {
            return Err(CatalogError::InvalidArgument(format!(
                "Unsafe DROP TABLE PURGE location: {}",
                dir.display()
            )));
        }
        return Ok(());
    };
    if !is_symlink {
        physical = dir.canonicalize().map_err(|e| {
            CatalogError::External(format!(
                "Cannot resolve table directory {}: {e}",
                dir.display()
            ))
        })?;
        let cwd = std::env::current_dir()
            .and_then(std::fs::canonicalize)
            .map_err(|e| {
                CatalogError::External(format!("Cannot resolve working directory: {e}"))
            })?;
        if cwd.starts_with(&physical) {
            return Err(CatalogError::InvalidArgument(format!(
                "Unsafe DROP TABLE PURGE location: {}",
                dir.display()
            )));
        }
    }
    // Only load other Iceberg inventories if the target exists and the
    // registered locations do not already require preserving it.
    for batch in std::iter::once(Ok(locations)).chain(iceberg_references) {
        for location in batch? {
            // Database warehouses normally contain the target. A table containing the
            // target can own files inside it, such as Delta logs or Iceberg data.
            let (location, table) = match location {
                CatalogLocation::Database(path) => (path, false),
                CatalogLocation::Table(path) => (path, true),
            };
            let overlaps = |target: &std::path::Path, other: &std::path::Path| {
                other.starts_with(target) || (table && target.starts_with(other))
            };
            let Some(other) = sail_catalog::utils::resolve_purge_reference(&location)? else {
                continue;
            };
            // File listings collapse parent segments before following symlinks.
            // Protect both that path and the physical directory of the registration.
            let normalized = other
                .components()
                .any(|part| part == std::path::Component::ParentDir)
                .then(|| sail_catalog::utils::normalize_local_table_dir(other.clone()));
            for path in normalized.iter().chain(std::iter::once(&other)) {
                if overlaps(&dir, path) {
                    return Ok(());
                }
                // Canonicalization also accounts for platform-specific path prefixes
                // and case normalization that component-wise link traversal misses.
                if traverses_target(path, &physical, table)?
                    || path.canonicalize().is_ok_and(|p| overlaps(&physical, &p))
                {
                    return Ok(());
                }
            }
        }
    }
    // Unlink symlinks and regular files directly so dropping a symlinked table path
    // never deletes the symlink target directory.
    if is_symlink || is_file {
        return match std::fs::remove_file(&dir) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(CatalogError::External(format!(
                "failed to purge table location at {}: {e}",
                dir.display()
            ))),
        };
    }
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(CatalogError::External(format!(
            "failed to purge table directory at {}: {e}",
            dir.display()
        ))),
    }
}

struct ReservedLocation {
    database: Namespace,
    table: String,
    location: String,
    catalog_owned: bool,
}

/// Server-wide coordination for session-local catalogs that can reference
/// the same storage. Registrations never keep a catalog or session alive.
#[derive(Default)]
pub struct MemoryCatalogLocations {
    gate: Arc<RwLock<()>>,
    providers: DashMap<u64, std::sync::Weak<MemoryCatalogProvider>>,
}

#[derive(Clone)]
pub struct MemoryCatalogSession {
    storage: Option<Arc<dyn ManagedTableDropStorage>>,
    locations: Arc<MemoryCatalogLocations>,
    id: u64,
}

impl MemoryCatalogLocations {
    pub fn session(self: &Arc<Self>) -> MemoryCatalogSession {
        self.providers
            .retain(|_, provider| provider.strong_count() != 0);
        MemoryCatalogSession {
            storage: None,
            locations: self.clone(),
            id: next_generation(),
        }
    }
}

impl MemoryCatalogSession {
    pub fn with_storage(mut self, storage: Arc<dyn ManagedTableDropStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    pub fn register(&self, mut provider: MemoryCatalogProvider) -> Arc<MemoryCatalogProvider> {
        provider.location_gate = self.locations.gate.clone();
        provider.shared_locations = Some(self.clone());
        let provider = Arc::new(provider);
        self.locations
            .providers
            .insert(provider.generation, Arc::downgrade(&provider));
        provider
    }
}

struct LocationSource {
    own: bool,
    same_session: bool,
    storage: Option<Arc<dyn ManagedTableDropStorage>>,
    databases: Arc<DashMap<Namespace, MemoryDatabase>>,
    reservations: Arc<DashMap<u64, ReservedLocation>>,
}

/// An in-memory catalog provider.
pub struct MemoryCatalogProvider {
    name: String,
    default_namespace: Namespace,
    databases: Arc<DashMap<Namespace, MemoryDatabase>>,
    generation: u64,
    gate_acquisitions: AtomicU64,
    // Take before namespace and table locks when installing a location or checking aliases.
    location_gate: Arc<RwLock<()>>,
    shared_locations: Option<MemoryCatalogSession>,
    reserved_locations: Arc<DashMap<u64, ReservedLocation>>,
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
            location_gate: Arc::default(),
            shared_locations: None,
            reserved_locations: Arc::new(DashMap::new()),
            namespace_gates: DashMap::new(),
            table_gates: DashMap::new(),
            default_namespace: initial_database,
        }
    }

    fn location_sources(&self, location: &str) -> Vec<LocationSource> {
        let source = |provider: &Self, same_session| LocationSource {
            own: self.generation == provider.generation,
            same_session,
            storage: provider
                .shared_locations
                .as_ref()
                .and_then(|session| session.storage.clone()),
            databases: provider.databases.clone(),
            reservations: provider.reserved_locations.clone(),
        };
        let mut sources = vec![source(self, true)];
        if let Some(session) = &self.shared_locations {
            // memory:// is backed by the session's own runtime registry.
            let private_store = catalog_url_scheme(location)
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case("memory"));
            for entry in session.locations.providers.iter() {
                if *entry.key() == self.generation {
                    continue;
                }
                if let Some(peer) = entry.upgrade() {
                    let same_session = peer
                        .shared_locations
                        .as_ref()
                        .is_some_and(|other| other.id == session.id);
                    if same_session || !private_store {
                        sources.push(source(&peer, same_session));
                    }
                }
            }
        }
        sources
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

    async fn reserve_managed_table_location(
        &self,
        database: &Namespace,
        table: &str,
        candidate: &str,
        empty_dir: Option<&std::path::Path>,
        reserve: bool,
    ) -> CatalogResult<Option<ManagedLocationReservation>> {
        let _location = self.location_gate.write().await;
        let mut locations = HashSet::new();
        for source in self.location_sources(candidate) {
            for db in source.databases.iter() {
                for status in db.tables.values() {
                    let Some(location) = status.kind.location() else {
                        continue;
                    };
                    if (reserve || (source.own && db.key() == database))
                        && same_remote_location(location, candidate)
                    {
                        return Ok(None);
                    }
                    let Some(dir) = empty_dir else {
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
                        return Ok(None);
                    }
                    locations.insert(path);
                }
            }
            for entry in source.reservations.iter() {
                let reserved = entry.value();
                if (reserve || (source.own && &reserved.database == database))
                    && same_remote_location(&reserved.location, candidate)
                {
                    return Ok(None);
                }
                let Some(dir) = empty_dir else {
                    continue;
                };
                let location = if reserved.location.is_empty() {
                    "."
                } else {
                    reserved.location.as_str()
                };
                let Ok(Some(path)) = resolve_local_table_dir(location, "CREATE TABLE") else {
                    continue;
                };
                let path = sail_catalog::utils::normalize_local_table_dir(path);
                if path == dir {
                    return Ok(None);
                }
                locations.insert(path);
            }
        }
        if let Some(dir) = empty_dir.filter(|_| !locations.is_empty()) {
            // A symlink can alias the table itself under a different name, not
            // just the warehouse. Do filesystem work outside the catalog locks.
            let dir = dir.to_path_buf();
            let aliased = tokio::task::spawn_blocking(move || {
                let Some(dir) = physical_table_directory(dir) else {
                    return false;
                };
                locations
                    .into_iter()
                    .filter_map(physical_table_directory)
                    .any(|path| path == dir)
            })
            .await
            .map_err(|e| CatalogError::External(format!("cannot check table directory: {e}")))?;
            if aliased {
                return Ok(None);
            }
        }
        if reserve {
            let id = next_generation();
            self.reserved_locations.insert(
                id,
                ReservedLocation {
                    database: database.clone(),
                    table: table.to_string(),
                    location: candidate.to_string(),
                    catalog_owned: false,
                },
            );
            let reserved_locations = self.reserved_locations.clone();
            return Ok(Some(ManagedLocationReservation::new(move || {
                reserved_locations.remove_if(&id, |_, reserved| !reserved.catalog_owned);
            })));
        }
        Ok(Some(ManagedLocationReservation::noop()))
    }

    async fn create_database(
        &self,
        database: &Namespace,
        options: CreateDatabaseOptions,
    ) -> CatalogResult<DatabaseStatus> {
        let _location = self.location_gate.read().await;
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
                self.reserved_locations.retain(|_, reserved| {
                    !(&reserved.database == database && reserved.catalog_owned)
                });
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
        let _location = self.location_gate.read().await;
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
        let published_location = status.kind.location().map(str::to_owned);
        db.tables.insert(table.to_string(), status.clone());
        db.changed(table);
        if let Some(published_location) = published_location {
            self.reserved_locations.retain(|_, reserved| {
                !(&reserved.database == database
                    && reserved.table == table
                    && reserved.location == published_location)
            });
        }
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
        self.drop_table_with_storage(database, table, options, None)
            .await
    }

    async fn drop_table_with_storage(
        &self,
        database: &Namespace,
        table: &str,
        options: DropTableOptions,
        storage: Option<Arc<dyn ManagedTableDropStorage>>,
    ) -> CatalogResult<()> {
        enum DropStorageTarget {
            Local {
                dir: std::path::PathBuf,
                iceberg: Option<IcebergMetadataSource>,
            },
            Remote {
                location: String,
                iceberg: Option<IcebergMetadataSource>,
            },
        }

        let DropTableOptions { if_exists, purge } = options;
        // Keep the alias check and deletion serialized with renames and re-creation.
        let location_guard = self.location_gate.clone().write_owned().await;
        let namespace_guard = self.namespace_gate(database).write_owned().await;
        let purge_guards = Some((location_guard, namespace_guard));
        let drop_target = {
            let Some(mut db) = self.databases.get_mut(database) else {
                if if_exists {
                    return Ok(());
                }
                return Err(CatalogError::NotFound(
                    CatalogObject::Database,
                    quote_namespace_if_needed(database),
                ));
            };
            db.check_known(table)?;
            let drop_target = match db.tables.get(table).map(|status| &status.kind) {
                Some(TableKind::Table {
                    format,
                    properties,
                    is_external: false,
                    location: Some(location),
                    ..
                }) => {
                    let is_iceberg = format.eq_ignore_ascii_case("iceberg");
                    let is_migration_backup = properties.iter().any(|(key, value)| {
                        key == sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY
                            && value.eq_ignore_ascii_case("true")
                    });
                    // Migration backups share storage with the migrated Iceberg table and must
                    // never delete underlying files on drop. For Iceberg managed tables,
                    // DROP TABLE without PURGE is metadata-only (matching Iceberg
                    // SparkCatalog.dropTable). For non-Iceberg managed tables (Delta, Parquet,
                    // etc.), DROP TABLE deletes managed data like Spark's InMemoryCatalog.
                    let should_delete_storage = !is_migration_backup && (purge || !is_iceberg);
                    if !should_delete_storage {
                        None
                    } else {
                        if is_iceberg
                            && properties.iter().any(|(key, value)| {
                                key == "gc.enabled" && !value.eq_ignore_ascii_case("true")
                            })
                        {
                            return Err(CatalogError::InvalidArgument(
                                "Cannot purge Iceberg table: GC is disabled".into(),
                            ));
                        }
                        let operation = if purge {
                            "DROP TABLE PURGE"
                        } else {
                            "DROP TABLE"
                        };
                        let iceberg =
                            is_iceberg.then(|| IcebergMetadataSource::from_properties(properties));
                        let physical;
                        let location = if is_iceberg {
                            physical = iceberg_storage_location(location)?;
                            &physical
                        } else {
                            location
                        };
                        match resolve_local_table_dir(location, operation)? {
                            Some(dir) => Some(DropStorageTarget::Local {
                                dir: sail_catalog::utils::normalize_local_table_dir(dir),
                                iceberg,
                            }),
                            None => {
                                if storage.is_none() {
                                    if purge {
                                        return Err(CatalogError::NotSupported(format!(
                                            "DROP TABLE PURGE for non-local table location: {location}"
                                        )));
                                    }
                                    None
                                } else {
                                    Some(DropStorageTarget::Remote {
                                        location: location.clone(),
                                        iceberg,
                                    })
                                }
                            }
                        }
                    }
                }
                _ => None,
            };
            let Some(drop_target) = drop_target else {
                db.changed(table);
                let removed = db.tables.remove(table).is_some();
                self.reserved_locations.retain(|_, reserved| {
                    !(&reserved.database == database
                        && reserved.table == table
                        && reserved.catalog_owned)
                });
                if removed || if_exists {
                    return Ok(());
                }
                return Err(CatalogError::NotFound(CatalogObject::Table, table.into()));
            };
            drop_target
        };
        match drop_target {
            DropStorageTarget::Local { dir, iceberg } => {
                let sources = self.location_sources("");
                let databases = self.databases.clone();
                let reserved_locations = self.reserved_locations.clone();
                let database = database.clone();
                let table = table.to_owned();
                tokio::task::spawn_blocking(move || -> CatalogResult<()> {
                    let _guards = purge_guards;
                    // Revalidate Iceberg GC policy under the exclusive location and namespace
                    // locks so concurrent ALTER/RENAME/REPLACE cannot race with directory removal.
                    if let Some(source) = iceberg {
                        let metadata = local_iceberg_metadata(&dir, source)?;
                        if metadata.is_empty() && dir.join("metadata").exists() {
                            return Err(CatalogError::InvalidArgument(
                                "Cannot verify Iceberg GC policy".into(),
                            ));
                        }
                        for meta in metadata {
                            if meta.properties.get("gc.enabled")
                                .is_some_and(|value| !value.eq_ignore_ascii_case("true"))
                            {
                                return Err(CatalogError::InvalidArgument(
                                    "Cannot purge Iceberg table: GC is disabled".into(),
                                ));
                            }
                        }
                    }
                    let mut locations = Vec::new();
                    let mut iceberg_tables = Vec::new();
                    for source in sources {
                        for db in source.databases.iter() {
                            locations.extend(
                                db.status
                                    .location
                                    .iter()
                                    .cloned()
                                    .map(CatalogLocation::Database),
                            );
                            for (name, status) in &db.tables {
                                if source.own && db.key() == &database && name == &table {
                                    continue;
                                }
                                if let TableKind::Table {
                                    format,
                                    location,
                                    properties,
                                    ..
                                } = &status.kind
                                {
                                    if let Some(location) = location {
                                        locations.push(CatalogLocation::Table(location.to_owned()));
                                    }
                                    let physical = location.as_deref().filter(|_| format.eq_ignore_ascii_case("iceberg"))
                                        .map(iceberg_storage_location).transpose()?;
                                    if let Some(path) = &physical {
                                        locations.push(CatalogLocation::Table(path.clone()));
                                    }
                                    let other_dir = physical.as_deref().or(location.as_deref()).and_then(|loc| {
                                        resolve_local_table_dir(loc, "DROP TABLE PURGE")
                                            .ok()
                                            .flatten()
                                            .map(sail_catalog::utils::normalize_local_table_dir)
                                    });
                                    for path in
                                        sail_catalog::utils::iceberg_protected_paths_from_properties(
                                            properties.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                                            other_dir.as_deref(),
                                        )
                                    {
                                        locations.push(CatalogLocation::Table(path));
                                    }
                                    if format.eq_ignore_ascii_case("iceberg")
                                        && let Some(other_dir) = other_dir.as_deref()
                                    {
                                        iceberg_tables.push((
                                            other_dir.to_owned(),
                                            IcebergMetadataSource::from_properties(properties),
                                            source.same_session,
                                            if source.same_session { storage.clone() } else { source.storage.clone() },
                                        ));
                                    }
                                } else if let Some(location) = status.kind.location() {
                                    locations.push(CatalogLocation::Table(location.to_owned()));
                                }
                            }
                        }
                        for entry in source.reservations.iter() {
                            let reserved = entry.value();
                            if !source.own || reserved.database != database || reserved.table != table {
                                locations.push(CatalogLocation::Table(reserved.location.clone()));
                            }
                        }
                    }
                    let iceberg_references = iceberg_tables.into_iter().map(|(other_dir, source, same_session, backend)| {
                        local_iceberg_references(&other_dir, source, backend.as_deref())
                            .map_err(|error| if same_session { error } else {
                                CatalogError::External("Cannot verify Iceberg references in another session".into())
                            })
                    });
                    purge_directory(&dir, locations, iceberg_references)?;
                    if let Some(mut db) = databases.get_mut(&database) {
                        db.changed(&table);
                        db.tables.remove(&table);
                    }
                    reserved_locations.retain(|_, reserved| {
                        !(reserved.database == database
                            && reserved.table == table
                            && reserved.catalog_owned)
                    });
                    Ok(())
                })
                .await
                .map_err(|e| CatalogError::External(format!("DROP TABLE task failed: {e}")))?
            }
            DropStorageTarget::Remote { location, iceberg } => {
                let target_norm = normalize_remote_table_location(&location).ok_or_else(|| {
                    CatalogError::InvalidArgument(format!("Unsafe DROP TABLE location: {location}"))
                })?;
                let Some(storage) = storage else {
                    return Err(CatalogError::Internal(
                        "missing storage backend for remote DROP TABLE".into(),
                    ));
                };
                let sources = self.location_sources(&location);
                let databases = self.databases.clone();
                let reserved_locations = self.reserved_locations.clone();
                let database = database.clone();
                let table = table.to_owned();
                // Run remote deletion and metadata removal in a spawned task owning the
                // location/namespace guards so cancelling the caller cannot release locks
                // while remote storage cleanup is still in flight.
                tokio::spawn(async move {
                    let _guards = purge_guards;
                    if let Some(source) = iceberg {
                        for meta in remote_iceberg_metadata(storage.as_ref(), &location, source).await? {
                            if meta.properties.get("gc.enabled")
                                .is_some_and(|value| !value.eq_ignore_ascii_case("true"))
                            {
                                return Err(CatalogError::InvalidArgument(
                                    "Cannot purge Iceberg table: GC is disabled".into(),
                                ));
                            }
                        }
                    }
                    // Collect other catalog locations before awaiting remote I/O so
                    // DashMap guards are never held across an await point.
                    let (locations, other_remote_iceberg_tables) = {
                        let mut locations = Vec::new();
                        let mut other_remote_iceberg_tables = Vec::new();
                        for source in sources {
                            for db in source.databases.iter() {
                                locations.extend(
                                    db.status
                                        .location
                                        .iter()
                                        .cloned()
                                        .map(CatalogLocation::Database),
                                );
                                for (name, status) in &db.tables {
                                    if source.own && db.key() == &database && name == &table {
                                        continue;
                                    }
                                    if let TableKind::Table {
                                        format,
                                        location: other_loc,
                                        properties,
                                        ..
                                    } = &status.kind
                                    {
                                        if let Some(other_loc) = other_loc {
                                            locations.push(CatalogLocation::Table(other_loc.to_owned()));
                                            let physical = format.eq_ignore_ascii_case("iceberg")
                                                .then(|| iceberg_storage_location(other_loc)).transpose()?;
                                            if let Some(path) = &physical {
                                                locations.push(CatalogLocation::Table(path.clone()));
                                            }
                                            let other_loc = physical.as_ref().unwrap_or(other_loc);
                                            if format.eq_ignore_ascii_case("iceberg")
                                                && let Some(other_norm) =
                                                    normalize_remote_table_location(other_loc)
                                            {
                                                let same_store =
                                                    remote_location_store_root(&target_norm).is_some()
                                                        && remote_location_store_root(&target_norm)
                                                            == remote_location_store_root(&other_norm);
                                                other_remote_iceberg_tables.push(RemoteIcebergCheck {
                                                    location: other_loc.to_owned(),
                                                    source: IcebergMetadataSource::from_properties(properties),
                                                    same_store,
                                                    same_session: source.same_session,
                                                    storage: if source.same_session { Some(storage.clone()) } else { source.storage.clone() },
                                                });
                                            }
                                        }
                                        for path in
                                            sail_catalog::utils::iceberg_protected_paths_from_remote_properties(
                                                properties
                                                    .iter()
                                                    .map(|(k, v)| (k.as_str(), v.as_str())),
                                                other_loc.as_deref(),
                                            )
                                        {
                                            locations.push(CatalogLocation::Table(path));
                                        }
                                    } else if let Some(other_loc) = status.kind.location() {
                                        locations.push(CatalogLocation::Table(other_loc.to_owned()));
                                    }
                                }
                            }
                            for entry in source.reservations.iter() {
                                let reserved = entry.value();
                                if !source.own || reserved.database != database || reserved.table != table {
                                    locations.push(CatalogLocation::Table(reserved.location.clone()));
                                }
                            }
                        }
                        (locations, other_remote_iceberg_tables)
                    };

                    let mut has_overlap = locations.iter().any(|loc| {
                        let (other_loc, is_table) = match loc {
                            CatalogLocation::Database(p) => (p.as_str(), false),
                            CatalogLocation::Table(p) => (p.as_str(), true),
                        };
                        remote_overlap(&target_norm, other_loc, is_table)
                    });

                    // Only read other remote Iceberg tables' storage metadata when catalog
                    // registrations did not already establish an overlap. Use bounded
                    // concurrency and fail closed if a sibling Iceberg table on the same
                    // canonical store cannot be read.
                    if !has_overlap && !other_remote_iceberg_tables.is_empty() {
                        const MAX_CONCURRENT_METADATA_READS: usize = 8;
                        let mut pending = other_remote_iceberg_tables.into_iter();
                        let mut join_set = tokio::task::JoinSet::new();
                        for check in pending.by_ref().take(MAX_CONCURRENT_METADATA_READS) {
                            join_set.spawn(check.overlap(target_norm.clone()));
                        }
                        // An unreadable cross-store table protects the directory but
                        // must not mask a same-store error that prevents catalog removal.
                        let mut failure = None;
                        while let Some(joined) = join_set.join_next().await {
                            match joined.map_err(|_| CatalogError::External(
                                "DROP TABLE Iceberg metadata check failed".into()
                            ))? {
                                Ok(RemoteOverlap::Confirmed) => {
                                    has_overlap = true;
                                    failure = None;
                                    break;
                                }
                                Ok(RemoteOverlap::Disjoint) => {}
                                Ok(RemoteOverlap::Unknown) => has_overlap = true,
                                Err(err) => failure = Some(err),
                            }
                            if let Some(check) = pending.next() {
                                join_set.spawn(check.overlap(target_norm.clone()));
                            }
                        }
                        if let Some(err) = failure {
                            return Err(err);
                        }
                    }

                    if !has_overlap {
                        storage.delete_table_location(&location).await?;
                    }
                    if let Some(mut db) = databases.get_mut(&database) {
                        db.changed(&table);
                        db.tables.remove(&table);
                    }
                    reserved_locations.retain(|_, reserved| {
                        !(reserved.database == database
                            && reserved.table == table
                            && reserved.catalog_owned)
                    });
                    Ok(())
                })
                .await
                .map_err(|e| CatalogError::External(format!("DROP TABLE task failed: {e}")))?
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
        let _location = self.location_gate.read().await;
        let _access = self.table_access(database, table).await;
        self.apply_table_alterations(database, table, vec![options], Some(schema.as_ref()))
    }

    async fn alter_table_atomically(
        &self,
        database: &Namespace,
        table: &str,
        options: Vec<AlterTableOptions>,
    ) -> CatalogResult<()> {
        let _location = self.location_gate.read().await;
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
    use std::sync::Arc;

    use sail_catalog::provider::{
        CatalogProvider, CreateDatabaseOptions, CreateTableColumnOptions, CreateTableMode,
        CreateTableOptions, DropTableOptions, Namespace,
    };

    use super::MemoryCatalogProvider;

    fn make_table_options(location: String, is_external: bool) -> CreateTableOptions {
        CreateTableOptions {
            columns: vec![CreateTableColumnOptions {
                name: "id".to_string(),
                data_type: arrow::datatypes::DataType::Int32,
                nullable: true,
                comment: None,
                default: None,
                generated_always_as: None,
                identity: None,
                metadata: Default::default(),
            }],
            comment: None,
            constraints: vec![],
            location: Some(location),
            format: "parquet".to_string(),
            partition_by: vec![],
            sort_by: vec![],
            bucket_by: None,
            cluster_by: None,
            mode: CreateTableMode::Create,
            properties: vec![],
            is_external,
            is_write_precondition: false,
        }
    }

    #[tokio::test]
    async fn drop_table_purge_removes_managed_dir_and_preserves_external_dir()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let db = Namespace::try_from(vec!["default".to_string()])?;

        let base = std::env::temp_dir().join(format!(
            "sail-drop-purge-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        let managed_purge_dir = base.join("managed_purge");
        let managed_drop_dir = base.join("managed_drop");
        let managed_iceberg_keep_dir = base.join("managed_iceberg_keep");
        let external_purge_dir = base.join("external_purge");
        for dir in [
            &managed_purge_dir,
            &managed_drop_dir,
            &managed_iceberg_keep_dir,
            &external_purge_dir,
        ] {
            std::fs::create_dir_all(dir)?;
            std::fs::write(dir.join("data.parquet"), b"rows")?;
        }

        provider
            .create_table(
                &db,
                "managed_purge",
                make_table_options(managed_purge_dir.to_string_lossy().into_owned(), false),
            )
            .await?;
        provider
            .create_table(
                &db,
                "managed_drop",
                make_table_options(managed_drop_dir.to_string_lossy().into_owned(), false),
            )
            .await?;
        let mut iceberg_opts = make_table_options(
            managed_iceberg_keep_dir.to_string_lossy().into_owned(),
            false,
        );
        iceberg_opts.format = "iceberg".to_string();
        provider
            .create_table(&db, "managed_iceberg_keep", iceberg_opts)
            .await?;
        provider
            .create_table(
                &db,
                "external_purge",
                make_table_options(external_purge_dir.to_string_lossy().into_owned(), true),
            )
            .await?;

        // PURGE on managed table removes directory.
        provider
            .drop_table(
                &db,
                "managed_purge",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
            )
            .await?;
        assert!(!managed_purge_dir.exists());

        // DROP without PURGE on non-Iceberg managed table also removes directory.
        provider
            .drop_table(
                &db,
                "managed_drop",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await?;
        assert!(!managed_drop_dir.exists());

        // DROP without PURGE on managed Iceberg table preserves directory.
        provider
            .drop_table(
                &db,
                "managed_iceberg_keep",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await?;
        assert!(managed_iceberg_keep_dir.exists());

        // PURGE on external table preserves external directory.
        provider
            .drop_table(
                &db,
                "external_purge",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
            )
            .await?;
        assert!(external_purge_dir.exists());

        // IF EXISTS + PURGE on missing table succeeds.
        provider
            .drop_table(
                &db,
                "does_not_exist",
                DropTableOptions {
                    if_exists: true,
                    purge: true,
                },
            )
            .await?;

        let _ = std::fs::remove_dir_all(&base);
        Ok(())
    }

    #[tokio::test]
    async fn drop_table_with_storage_respects_aliases_backups_and_gc_policy()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;
        use std::sync::Mutex;

        use sail_catalog::error::{CatalogError, CatalogResult};
        use sail_catalog::provider::ManagedTableDropStorage;

        struct MockDropStorage {
            deleted: Mutex<Vec<String>>,
            gc_disabled_locations: Vec<String>,
        }

        #[async_trait::async_trait]
        impl ManagedTableDropStorage for MockDropStorage {
            async fn read_iceberg_metadata(
                &self,
                location: &str,
                _source: &sail_catalog::utils::IcebergMetadataSource,
            ) -> CatalogResult<Option<sail_catalog::utils::LocalIcebergMetadata>> {
                if self.gc_disabled_locations.iter().any(|loc| loc == location) {
                    Ok(Some(sail_catalog::utils::LocalIcebergMetadata {
                        snapshot_metadata: None,
                        location: Some(location.to_string()),
                        properties: HashMap::from([("gc.enabled".into(), "false".into())]),
                    }))
                } else {
                    Ok(None)
                }
            }

            async fn delete_table_location(&self, location: &str) -> CatalogResult<()> {
                self.deleted
                    .lock()
                    .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                    .push(location.to_string());
                Ok(())
            }
        }

        let provider = MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let db = Namespace::try_from(vec!["default".to_string()])?;

        let storage = Arc::new(MockDropStorage {
            deleted: Mutex::new(Vec::new()),
            gc_disabled_locations: vec!["memory://bucket/warehouse/iceberg_gc_off".to_string()],
        });

        let mut managed_opts =
            make_table_options("memory://bucket/warehouse/managed_tbl".to_string(), false);
        managed_opts.format = "delta".to_string();
        provider
            .create_table(&db, "managed_tbl", managed_opts)
            .await?;

        let mut backup_opts =
            make_table_options("memory://bucket/warehouse/backup_tbl".to_string(), false);
        backup_opts.properties.push((
            sail_common_datafusion::catalog::iceberg::MIGRATION_BACKUP_PROPERTY.to_string(),
            "true".to_string(),
        ));
        provider
            .create_table(&db, "backup_tbl", backup_opts)
            .await?;

        let mut iceberg_gc_off = make_table_options(
            "memory://bucket/warehouse/iceberg_gc_off".to_string(),
            false,
        );
        iceberg_gc_off.format = "iceberg".to_string();
        provider
            .create_table(&db, "iceberg_gc_off", iceberg_gc_off)
            .await?;

        provider
            .create_table(
                &db,
                "external_tbl",
                make_table_options("memory://bucket/warehouse/external_tbl".to_string(), true),
            )
            .await?;
        provider
            .create_table(
                &db,
                "aliased_tbl",
                make_table_options("memory://bucket/warehouse/aliased_tbl".to_string(), false),
            )
            .await?;
        provider
            .create_table(
                &db,
                "aliased_ref",
                make_table_options("memory://bucket/warehouse/aliased_tbl/".to_string(), true),
            )
            .await?;

        // Managed Delta table on remote storage triggers storage deletion.
        provider
            .drop_table_with_storage(
                &db,
                "managed_tbl",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;

        // Migration backup table preserves storage even when managed.
        provider
            .drop_table_with_storage(
                &db,
                "backup_tbl",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;

        // External remote table preserves storage.
        provider
            .drop_table_with_storage(
                &db,
                "external_tbl",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;

        // Aliased remote table preserves storage.
        provider
            .drop_table_with_storage(
                &db,
                "aliased_tbl",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;

        // Iceberg PURGE with gc.enabled=false in remote metadata fails without deleting.
        let result = provider
            .drop_table_with_storage(
                &db,
                "iceberg_gc_off",
                DropTableOptions {
                    if_exists: false,
                    purge: true,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await;
        assert!(
            matches!(&result, Err(err) if err.to_string().contains("GC is disabled")),
            "expected GC disabled error, got: {result:?}"
        );

        let deleted = storage
            .deleted
            .lock()
            .map_err(|_| CatalogError::Internal("lock poisoned".into()))?;
        assert_eq!(
            *deleted,
            vec!["memory://bucket/warehouse/managed_tbl".to_string()]
        );
        Ok(())
    }

    #[tokio::test]
    async fn drop_table_with_storage_protects_remote_iceberg_metadata_relative_paths_and_scheme_aliases()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::HashMap;
        use std::sync::Mutex;

        use sail_catalog::error::{CatalogError, CatalogResult};
        use sail_catalog::provider::ManagedTableDropStorage;

        struct MetadataMockStorage {
            deleted: Mutex<Vec<String>>,
            metadata_by_location: HashMap<String, sail_catalog::utils::LocalIcebergMetadata>,
        }

        #[async_trait::async_trait]
        impl ManagedTableDropStorage for MetadataMockStorage {
            async fn read_iceberg_metadata(
                &self,
                location: &str,
                _source: &sail_catalog::utils::IcebergMetadataSource,
            ) -> CatalogResult<Option<sail_catalog::utils::LocalIcebergMetadata>> {
                Ok(self.metadata_by_location.get(location).map(|meta| {
                    sail_catalog::utils::LocalIcebergMetadata {
                        snapshot_metadata: None,
                        location: meta.location.clone(),
                        properties: meta.properties.clone(),
                    }
                }))
            }

            async fn delete_table_location(&self, location: &str) -> CatalogResult<()> {
                self.deleted
                    .lock()
                    .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                    .push(location.to_string());
                Ok(())
            }
        }

        let provider = MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let db = Namespace::try_from(vec!["default".to_string()])?;

        let storage = Arc::new(MetadataMockStorage {
            deleted: Mutex::new(Vec::new()),
            metadata_by_location: HashMap::from([(
                "abfs://container@acct/wh/iceberg_ext".to_string(),
                sail_catalog::utils::LocalIcebergMetadata {
                    snapshot_metadata: None,
                    location: Some("abfs://container@acct/wh/iceberg_ext".to_string()),
                    properties: HashMap::from([(
                        "write.data.path".to_string(),
                        "../shared_from_meta".to_string(),
                    )]),
                },
            )]),
        });

        // 1. Managed table whose location is referenced via another Iceberg table's
        //    storage metadata relative `write.data.path = "../shared_from_meta"`.
        let mut shared_from_meta = make_table_options(
            "abfss://container@acct/wh/shared_from_meta".to_string(),
            false,
        );
        shared_from_meta.format = "delta".to_string();
        provider
            .create_table(&db, "shared_from_meta", shared_from_meta)
            .await?;

        let mut iceberg_ext =
            make_table_options("abfs://container@acct/wh/iceberg_ext".to_string(), true);
        iceberg_ext.format = "iceberg".to_string();
        provider
            .create_table(&db, "iceberg_ext", iceberg_ext)
            .await?;

        // 2. Managed table whose location is referenced via catalog property relative path.
        let mut shared_from_prop =
            make_table_options("s3://bucket/wh/shared_from_prop".to_string(), false);
        shared_from_prop.format = "delta".to_string();
        provider
            .create_table(&db, "shared_from_prop", shared_from_prop)
            .await?;

        let mut iceberg_prop_ref =
            make_table_options("s3://bucket/wh/iceberg_prop_ref".to_string(), true);
        iceberg_prop_ref.format = "iceberg".to_string();
        iceberg_prop_ref.properties.push((
            "write.data.path".to_string(),
            "../shared_from_prop".to_string(),
        ));
        provider
            .create_table(&db, "iceberg_prop_ref", iceberg_prop_ref)
            .await?;

        // 3. Managed table aliased via wasbs:// vs abfss:// scheme alias.
        let mut alias_scheme_managed = make_table_options(
            "abfss://container@acct/wh/scheme_aliased".to_string(),
            false,
        );
        alias_scheme_managed.format = "delta".to_string();
        provider
            .create_table(&db, "scheme_aliased", alias_scheme_managed)
            .await?;
        provider
            .create_table(
                &db,
                "scheme_aliased_ext",
                make_table_options("wasbs://container@acct/wh/scheme_aliased".to_string(), true),
            )
            .await?;

        provider
            .create_table(
                &db,
                "s3_managed",
                make_table_options("s3://bucket/wh/t".into(), false),
            )
            .await?;
        provider
            .create_table(
                &db,
                "s3_alias",
                make_table_options("https://bucket.s3.amazonaws.com/wh/t".into(), true),
            )
            .await?;

        provider
            .create_table(
                &db,
                "azure_managed",
                make_table_options("abfss://c@acct.dfs.core.windows.net/wh/t".into(), false),
            )
            .await?;
        provider
            .create_table(
                &db,
                "azure_alias",
                make_table_options("az://c/wh/t".into(), true),
            )
            .await?;

        for name in [
            "azure_managed",
            "shared_from_meta",
            "shared_from_prop",
            "scheme_aliased",
            "s3_managed",
        ] {
            provider
                .drop_table_with_storage(
                    &db,
                    name,
                    DropTableOptions {
                        if_exists: false,
                        purge: false,
                    },
                    Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
                )
                .await?;
        }

        let deleted = storage
            .deleted
            .lock()
            .map_err(|_| CatalogError::Internal("lock poisoned".into()))?;
        assert!(
            deleted.is_empty(),
            "expected all protected remote locations to be skipped, deleted: {deleted:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn drop_table_with_storage_fails_closed_on_same_store_iceberg_error_and_short_circuits()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use sail_catalog::error::{CatalogError, CatalogResult};
        use sail_catalog::provider::ManagedTableDropStorage;

        struct FailingIcebergStorage {
            fail_location: String,
            metadata_reads: AtomicUsize,
            deleted: Mutex<Vec<String>>,
        }

        #[async_trait::async_trait]
        impl ManagedTableDropStorage for FailingIcebergStorage {
            async fn read_iceberg_metadata(
                &self,
                location: &str,
                _source: &sail_catalog::utils::IcebergMetadataSource,
            ) -> CatalogResult<Option<sail_catalog::utils::LocalIcebergMetadata>> {
                self.metadata_reads.fetch_add(1, Ordering::Relaxed);
                if location == "s3://unreachable/table" {
                    return Err(CatalogError::External("unavailable bucket".into()));
                }
                if location == "s3://unrelated/iceberg" {
                    return Ok(Some(sail_catalog::utils::LocalIcebergMetadata {
                        snapshot_metadata: Some(vec![]),
                        location: Some(location.to_owned()),
                        properties: Default::default(),
                    }));
                }
                if location == self.fail_location {
                    tokio::task::yield_now().await;
                    Err(CatalogError::External("transient storage error".into()))
                } else {
                    Ok(None)
                }
            }

            async fn delete_table_location(&self, location: &str) -> CatalogResult<()> {
                self.deleted
                    .lock()
                    .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                    .push(location.to_string());
                Ok(())
            }
        }

        let db = Namespace::try_from(vec!["default".to_string()])?;

        // 1. Same-store sibling Iceberg metadata failure fails closed without deleting or dropping.
        let provider = MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let mut target_opts =
            make_table_options("abfss://container@acct/wh/target".to_string(), false);
        target_opts.format = "delta".to_string();
        provider.create_table(&db, "target", target_opts).await?;

        let mut broken_same_store =
            make_table_options("wasbs://container@acct/wh/broken_iceberg".to_string(), true);
        broken_same_store.format = "iceberg".to_string();
        provider
            .create_table(&db, "broken_iceberg", broken_same_store)
            .await?;

        let storage = Arc::new(FailingIcebergStorage {
            fail_location: "wasbs://container@acct/wh/broken_iceberg".to_string(),
            metadata_reads: AtomicUsize::new(0),
            deleted: Mutex::new(Vec::new()),
        });
        let err = provider
            .drop_table_with_storage(
                &db,
                "target",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await;
        assert!(
            matches!(&err, Err(e) if e.to_string().contains("transient storage error")),
            "expected same-store error to fail closed, got: {err:?}"
        );
        assert!(provider.get_table(&db, "target").await.is_ok());
        assert!(
            storage
                .deleted
                .lock()
                .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                .is_empty()
        );

        // A faster cross-store failure must not hide the same-store error.
        let mut unreachable = make_table_options("s3://unreachable/table".into(), true);
        unreachable.format = "iceberg".into();
        provider
            .create_table(&db, "unreachable", unreachable)
            .await?;
        let err = provider
            .drop_table_with_storage(
                &db,
                "target",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(storage.clone()),
            )
            .await;
        assert!(
            matches!(err, Err(CatalogError::External(message)) if message == "transient storage error")
        );
        assert!(provider.get_table(&db, "target").await.is_ok());

        // 2. When catalog registrations already overlap, remote Iceberg metadata is not read.
        provider
            .create_table(
                &db,
                "target_alias",
                make_table_options("abfss://container@acct/wh/target/".to_string(), true),
            )
            .await?;
        let reads_before = storage.metadata_reads.load(Ordering::Relaxed);
        provider
            .drop_table_with_storage(
                &db,
                "target",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;
        assert_eq!(storage.metadata_reads.load(Ordering::Relaxed), reads_before);
        assert!(
            storage
                .deleted
                .lock()
                .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                .is_empty()
        );

        // 3. Different-store Iceberg metadata failure does not block dropping active-store tables.
        let mut other_store_target =
            make_table_options("s3://other-bucket/wh/managed".to_string(), false);
        other_store_target.format = "delta".to_string();
        provider
            .create_table(&db, "other_store_managed", other_store_target)
            .await?;
        provider
            .drop_table_with_storage(
                &db,
                "other_store_managed",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(Arc::clone(&storage) as Arc<dyn ManagedTableDropStorage>),
            )
            .await?;
        assert!(
            provider
                .get_table(&db, "other_store_managed")
                .await
                .is_err()
        );
        assert!(
            storage
                .deleted
                .lock()
                .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                .is_empty()
        );

        // Isolate the inventory failure below from the metadata failure above.
        let provider = MemoryCatalogProvider::new("mem".into(), db.clone(), None);
        // Readable metadata with an unavailable cross-store inventory allows
        // catalog removal but cannot prove it is safe to delete any files.
        let mut incomplete = make_table_options("s3://unrelated/iceberg".into(), true);
        incomplete.format = "iceberg".into();
        provider.create_table(&db, "incomplete", incomplete).await?;
        provider
            .create_table(
                &db,
                "keep",
                make_table_options("s3://other-bucket/wh/keep".into(), false),
            )
            .await?;
        provider
            .drop_table_with_storage(
                &db,
                "keep",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(storage.clone()),
            )
            .await?;
        assert!(provider.get_table(&db, "keep").await.is_err());
        assert!(
            storage
                .deleted
                .lock()
                .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                .is_empty()
        );

        // A peer's failed check uses its own backend and must not expose its error.
        let locations = Arc::new(super::MemoryCatalogLocations::default());
        let owner = locations
            .session()
            .with_storage(storage.clone())
            .register(MemoryCatalogProvider::new("owner".into(), db.clone(), None));
        let caller = locations.session().register(MemoryCatalogProvider::new(
            "caller".into(),
            db.clone(),
            None,
        ));
        let mut peer_table = make_table_options(storage.fail_location.clone(), true);
        peer_table.format = "iceberg".into();
        owner.create_table(&db, "peer", peer_table).await?;
        caller
            .create_table(
                &db,
                "target",
                make_table_options("abfss://container@acct/wh/target".into(), false),
            )
            .await?;
        let caller_storage = Arc::new(FailingIcebergStorage {
            fail_location: String::new(),
            metadata_reads: AtomicUsize::new(0),
            deleted: Mutex::new(Vec::new()),
        });
        let reads_before = storage.metadata_reads.load(Ordering::Relaxed);
        let err = caller
            .drop_table_with_storage(
                &db,
                "target",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
                Some(caller_storage.clone()),
            )
            .await;
        assert!(
            matches!(err, Err(CatalogError::External(message)) if message == "Cannot verify Iceberg references in another session")
        );
        assert_eq!(
            storage.metadata_reads.load(Ordering::Relaxed),
            reads_before + 1
        );
        assert_eq!(caller_storage.metadata_reads.load(Ordering::Relaxed), 0);
        assert!(
            caller_storage
                .deleted
                .lock()
                .map_err(|_| CatalogError::Internal("lock poisoned".into()))?
                .is_empty()
        );
        assert!(caller.get_table(&db, "target").await.is_ok());

        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn strip_trailing_separators_and_dots_preserves_non_utf8_and_strips_dot_suffix() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;
        use std::path::Path;

        let raw = Path::new(OsStr::from_bytes(b"/tmp/dir_\xff/link/./"));
        let stripped = super::strip_trailing_separators_and_dots(raw);
        assert_eq!(stripped.as_os_str().as_bytes(), b"/tmp/dir_\xff/link");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn drop_table_preserves_symlink_target_with_trailing_dot_and_parent_alias()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::symlink;

        let base = std::env::temp_dir().join(format!(
            "sail-drop-symlink-edge-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        let warehouse = base.join("warehouse");
        let warehouse_alias = base.join("warehouse_alias");
        let target_dot = base.join("target_dot");
        let target_shared = base.join("target_shared");
        for dir in [&warehouse, &target_dot, &target_shared] {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(target_dot.join("keep.txt"), b"dot")?;
        std::fs::write(target_shared.join("keep.txt"), b"shared")?;
        symlink(&warehouse, &warehouse_alias)?;

        let link_dot = warehouse.join("link_dot");
        let link_shared = warehouse.join("link_shared");
        symlink(&target_dot, &link_dot)?;
        symlink(&target_shared, &link_shared)?;

        let provider = MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        );
        let db = Namespace::try_from(vec!["default".to_string()])?;

        // 1. Trailing `/.` on a symlinked managed table location must unlink only the symlink.
        provider
            .create_table(
                &db,
                "t_dot",
                make_table_options(format!("{}/.", link_dot.display()), false),
            )
            .await?;
        provider
            .drop_table(
                &db,
                "t_dot",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await?;
        assert!(!link_dot.is_symlink());
        assert!(target_dot.join("keep.txt").exists());

        // 2. Another table registered through `/warehouse_alias/link_shared` must prevent
        //    unlinking the shared symlink `/warehouse/link_shared`.
        provider
            .create_table(
                &db,
                "t_shared_managed",
                make_table_options(link_shared.to_string_lossy().into_owned(), false),
            )
            .await?;
        provider
            .create_table(
                &db,
                "t_shared_alias",
                make_table_options(
                    warehouse_alias
                        .join("link_shared")
                        .to_string_lossy()
                        .into_owned(),
                    true,
                ),
            )
            .await?;
        provider
            .drop_table(
                &db,
                "t_shared_managed",
                DropTableOptions {
                    if_exists: false,
                    purge: false,
                },
            )
            .await?;
        assert!(link_shared.is_symlink());
        assert!(target_shared.join("keep.txt").exists());

        let _ = std::fs::remove_dir_all(&base);
        Ok(())
    }

    #[tokio::test]
    async fn reserve_managed_table_location_prevents_concurrent_collision()
    -> Result<(), Box<dyn std::error::Error>> {
        let provider = Arc::new(MemoryCatalogProvider::new(
            "mem".to_string(),
            Namespace::try_from(vec!["default".to_string()])?,
            None,
        ));
        let db1 = Namespace::try_from(vec!["db1".to_string()])?;
        let db2 = Namespace::try_from(vec!["db2".to_string()])?;
        let base = std::env::temp_dir().join(format!(
            "sail-reserve-loc-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos()
        ));
        std::fs::create_dir_all(&base)?;
        let shared = base.to_string_lossy().into_owned();
        for db in [&db1, &db2] {
            provider
                .create_database(
                    db,
                    CreateDatabaseOptions {
                        if_not_exists: false,
                        comment: None,
                        location: Some(shared.clone()),
                        properties: vec![],
                    },
                )
                .await?;
        }
        let target_dir = base.join("t");
        let target_loc = target_dir.to_string_lossy().into_owned();

        let (r1, r2) = tokio::join!(
            provider.reserve_managed_table_location(
                &db1,
                "t",
                &target_loc,
                Some(target_dir.as_path()),
                true,
            ),
            provider.reserve_managed_table_location(
                &db2,
                "t",
                &target_loc,
                Some(target_dir.as_path()),
                true,
            ),
        );
        let (r1, r2) = (r1?, r2?);
        // Exactly one caller wins the reservation; the other sees a collision.
        assert_ne!(r1.is_some(), r2.is_some());

        // Dropping the winner's reservation (abandoned/failed op) releases the location.
        drop((r1, r2));
        let re_reserved = provider
            .reserve_managed_table_location(
                &db1,
                "t",
                &target_loc,
                Some(target_dir.as_path()),
                true,
            )
            .await?;
        assert!(re_reserved.is_some());

        // Once the winner publishes, the reservation is cleared and the table entry blocks reuse.
        provider
            .create_table(&db1, "t", make_table_options(target_loc.clone(), false))
            .await?;
        drop(re_reserved);
        assert!(
            provider
                .reserve_managed_table_location(
                    &db2,
                    "t",
                    &target_loc,
                    Some(target_dir.as_path()),
                    true,
                )
                .await?
                .is_none()
        );

        // Remote warehouses (local_dir = None) also prevent cross-namespace collisions,
        // including normalized URL aliases (trailing slashes, dot segments, scheme aliases,
        // and percent-encoded paths).
        let remote_loc = "s3://bucket/shared/t";
        let remote_res = provider
            .reserve_managed_table_location(&db1, "t_remote", remote_loc, None, true)
            .await?;
        assert!(remote_res.is_some());
        for alias in [
            "s3://bucket/shared/t",
            "s3://bucket/shared/t/",
            "s3://bucket/unused/../shared/t",
            "s3a://bucket/./shared/t",
            "s3://bucket/shared/%74",
        ] {
            assert!(
                provider
                    .reserve_managed_table_location(&db2, "t_remote", alias, None, true)
                    .await?
                    .is_none(),
                "expected remote alias {alias} to conflict with reservation"
            );
        }
        drop(remote_res);

        let _ = std::fs::remove_dir_all(&base);
        Ok(())
    }
}
