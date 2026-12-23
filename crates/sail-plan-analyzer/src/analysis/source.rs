// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::{
    DataType, DataTypeId, Deferred, Field, Metadata, MetadataEntry, Origin, PlanGraph, Relation,
    RelationId, RelationKind, RelationSchema, Schema, SiteId, SnapshotDefinition, SnapshotId,
    SnapshotKey, SnapshotMetadata, SnapshotSelector, SourceCapabilities, SourceDefinition,
    SourceId, SourceKey, SourceSyntax, SymbolId, SymbolTable, TimestampZone, UnionField,
};
use sail_plan_macros::rule;

/// Pending scan source request collected from a `PlanGraph`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSourceItem {
    pub relation: RelationId,
    pub site: SiteId,
    pub syntax: SourceSyntax,
    pub selector: SnapshotSelector,
}

/// Self-contained portable source and snapshot description returned by the service.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExternalSourceDescription {
    pub symbols: SymbolTable,
    pub data_types: Vec<DataType>,
    pub key_format: SymbolId,
    pub key_identifier: SymbolId,
    pub schema: Schema,
    pub capabilities: SourceCapabilities,
    pub snapshot_version: Option<SymbolId>,
    pub snapshot_row_count_exact: Option<u64>,
}

/// One resolved scan source answer paired with its target relation and site.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSourceEntry {
    pub relation: RelationId,
    pub site: SiteId,
    pub description: ExternalSourceDescription,
}

/// Imports validated external source and snapshot descriptions into a `PlanGraph`.
#[rule(
    method = run,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportResolvedSources {
    pub resolved: Vec<ResolvedSourceEntry>,
}

impl ImportResolvedSources {
    fn run(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        import_resolved_sources(&mut graph, self.resolved.as_slice())?;
        Ok(graph)
    }
}

/// Collects all reachable scans whose source or snapshot is still pending.
pub fn collect_pending_sources(graph: &PlanGraph) -> PlanResult<Vec<PendingSourceItem>> {
    if !graph.is_valid_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let reachable = graph.reachable_relations();
    let mut pending = Vec::new();
    for (i, relation) in graph.relations().iter().enumerate() {
        if i < reachable.len()
            && reachable[i]
            && let Some(item) = pending_source_from_relation(RelationId(i as u32), relation)
        {
            pending.push(item);
        }
    }
    Ok(pending)
}

fn pending_source_from_relation(id: RelationId, relation: &Relation) -> Option<PendingSourceItem> {
    let RelationKind::Scan(scan) = &relation.kind else {
        return None;
    };
    let Deferred::Pending(syntax) = &scan.source else {
        return None;
    };
    let selector = match &scan.snapshot {
        Deferred::Pending(selector) => selector.clone(),
        Deferred::Ready(_) => SnapshotSelector::Latest,
    };
    Some(PendingSourceItem {
        relation: id,
        site: scan.site,
        syntax: syntax.clone(),
        selector,
    })
}

fn import_resolved_sources(
    graph: &mut PlanGraph,
    entries: &[ResolvedSourceEntry],
) -> PlanResult<()> {
    for entry in entries {
        import_resolved_source(graph, entry)?;
    }
    Ok(())
}

fn import_resolved_source(graph: &mut PlanGraph, entry: &ResolvedSourceEntry) -> PlanResult<()> {
    let (source_id, snapshot_id, schema) = import_external_source(graph, &entry.description)?;
    let attributes = graph.allocate_attributes(schema.fields.as_slice())?;
    let relation_schema = RelationSchema {
        attributes,
        metadata: schema.metadata,
    };
    let Some(relation) = graph.relation_mut(entry.relation) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    let RelationKind::Scan(scan) = &mut relation.kind else {
        return Err(PlanError::InvalidResponse {
            origin: relation.origin,
        });
    };
    if scan.site != entry.site {
        return Err(PlanError::InvalidResponse {
            origin: relation.origin,
        });
    }
    scan.source = Deferred::Ready(source_id);
    scan.snapshot = Deferred::Ready(snapshot_id);
    relation.schema = Deferred::Ready(relation_schema);
    Ok(())
}

fn import_external_source(
    graph: &mut PlanGraph,
    description: &ExternalSourceDescription,
) -> PlanResult<(SourceId, Option<SnapshotId>, Schema)> {
    let symbol_map = remap_symbol_table(graph, &description.symbols)?;
    let type_map = remap_data_type_table(
        graph,
        description.data_types.as_slice(),
        symbol_map.as_slice(),
    )?;

    let key_format = require_mapped_symbol(description.key_format, symbol_map.as_slice())?;
    let key_identifier = require_mapped_symbol(description.key_identifier, symbol_map.as_slice())?;
    let schema = remap_schema(
        &description.schema,
        symbol_map.as_slice(),
        type_map.as_slice(),
    )?;

    let source_id = graph.add_source(SourceDefinition {
        key: SourceKey {
            format: key_format,
            identifier: key_identifier,
        },
        schema: schema.clone(),
        capabilities: description.capabilities,
    })?;

    let snapshot_id = match description.snapshot_version {
        Some(version) => {
            let version = require_mapped_symbol(version, symbol_map.as_slice())?;
            let snapshot_id = graph.add_snapshot(SnapshotDefinition {
                source: source_id,
                key: SnapshotKey { version },
                metadata: SnapshotMetadata {
                    row_count_exact: description.snapshot_row_count_exact,
                },
            })?;
            Some(snapshot_id)
        }
        None => None,
    };

    Ok((source_id, snapshot_id, schema))
}

fn remap_symbol_table(graph: &mut PlanGraph, symbols: &SymbolTable) -> PlanResult<Vec<SymbolId>> {
    let mut symbol_map = Vec::with_capacity(symbols.len());
    for i in 0..symbols.len() {
        let Some(text) = symbols.get(SymbolId(i as u32)) else {
            return Err(PlanError::InvalidResponse {
                origin: Origin::none(),
            });
        };
        let mapped = graph.intern_symbol(text)?;
        symbol_map.push(mapped);
    }
    Ok(symbol_map)
}

fn remap_data_type_table(
    graph: &mut PlanGraph,
    data_types: &[DataType],
    symbol_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map = Vec::with_capacity(data_types.len());
    for data_type in data_types {
        let remapped = remap_data_type(data_type, symbol_map, type_map.as_slice())?;
        let id = graph.add_data_type(remapped)?;
        type_map.push(id);
    }
    Ok(type_map)
}

fn require_mapped_symbol(id: SymbolId, symbol_map: &[SymbolId]) -> PlanResult<SymbolId> {
    let Some(&mapped) = symbol_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

fn require_mapped_data_type(id: DataTypeId, type_map: &[DataTypeId]) -> PlanResult<DataTypeId> {
    let Some(&mapped) = type_map.get(id.0 as usize) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    Ok(mapped)
}

fn remap_schema(
    schema: &Schema,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Schema> {
    let fields = remap_fields(schema.fields.as_slice(), symbol_map, type_map)?;
    let metadata = remap_metadata(&schema.metadata, symbol_map)?;
    Ok(Schema { fields, metadata })
}

fn remap_fields(
    fields: &[Field],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Field>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for field in fields {
        remapped.push(remap_field(field, symbol_map, type_map)?);
    }
    Ok(remapped)
}

fn remap_field(
    field: &Field,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Field> {
    Ok(Field {
        name: require_mapped_symbol(field.name, symbol_map)?,
        data_type: require_mapped_data_type(field.data_type, type_map)?,
        nullable: field.nullable,
        metadata: remap_metadata(&field.metadata, symbol_map)?,
    })
}

fn remap_union_fields(
    fields: &[UnionField],
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<UnionField>> {
    let mut remapped = Vec::with_capacity(fields.len());
    for union_field in fields {
        let field = remap_field(&union_field.field, symbol_map, type_map)?;
        remapped.push(UnionField {
            tag: union_field.tag,
            field,
        });
    }
    Ok(remapped)
}

fn remap_metadata(metadata: &Metadata, symbol_map: &[SymbolId]) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    for entry in &metadata.entries {
        entries.push(MetadataEntry {
            key: require_mapped_symbol(entry.key, symbol_map)?,
            value: require_mapped_symbol(entry.value, symbol_map)?,
        });
    }
    Ok(Metadata { entries })
}

fn remap_data_type(
    data_type: &DataType,
    symbol_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<DataType> {
    match data_type {
        DataType::Null => Ok(DataType::Null),
        DataType::Boolean => Ok(DataType::Boolean),
        DataType::Int8 => Ok(DataType::Int8),
        DataType::Int16 => Ok(DataType::Int16),
        DataType::Int32 => Ok(DataType::Int32),
        DataType::Int64 => Ok(DataType::Int64),
        DataType::UInt8 => Ok(DataType::UInt8),
        DataType::UInt16 => Ok(DataType::UInt16),
        DataType::UInt32 => Ok(DataType::UInt32),
        DataType::UInt64 => Ok(DataType::UInt64),
        DataType::Float16 => Ok(DataType::Float16),
        DataType::Float32 => Ok(DataType::Float32),
        DataType::Float64 => Ok(DataType::Float64),
        DataType::Decimal128 { precision, scale } => Ok(DataType::Decimal128 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Decimal256 { precision, scale } => Ok(DataType::Decimal256 {
            precision: *precision,
            scale: *scale,
        }),
        DataType::Utf8 => Ok(DataType::Utf8),
        DataType::LargeUtf8 => Ok(DataType::LargeUtf8),
        DataType::Utf8View => Ok(DataType::Utf8View),
        DataType::Binary => Ok(DataType::Binary),
        DataType::LargeBinary => Ok(DataType::LargeBinary),
        DataType::BinaryView => Ok(DataType::BinaryView),
        DataType::FixedSizeBinary { size } => Ok(DataType::FixedSizeBinary { size: *size }),
        DataType::Date32 => Ok(DataType::Date32),
        DataType::Date64 => Ok(DataType::Date64),
        DataType::Time32 { unit } => Ok(DataType::Time32 { unit: *unit }),
        DataType::Time64 { unit } => Ok(DataType::Time64 { unit: *unit }),
        DataType::Timestamp { unit, zone } => {
            let zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(symbol) => {
                    TimestampZone::Named(require_mapped_symbol(*symbol, symbol_map)?)
                }
            };
            Ok(DataType::Timestamp { unit: *unit, zone })
        }
        DataType::Duration { unit } => Ok(DataType::Duration { unit: *unit }),
        DataType::Interval { unit } => Ok(DataType::Interval { unit: *unit }),
        DataType::List { item } => Ok(DataType::List {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field(item, symbol_map, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field(item, symbol_map, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_fields(fields.as_slice(), symbol_map, type_map)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: require_mapped_symbol(*entry_name, symbol_map)?,
            key: remap_field(key, symbol_map, type_map)?,
            value: remap_field(value, symbol_map, type_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields(fields.as_slice(), symbol_map, type_map)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: require_mapped_data_type(*key, type_map)?,
            value: require_mapped_data_type(*value, type_map)?,
        }),
    }
}
