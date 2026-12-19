// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use sail_plan_core::error::{PlanError, PlanResult};
use sail_plan_core::graph::PlanGraph;
use sail_plan_core::graph::data_type::{
    Attribute, DataType, Field, RelationSchema, Schema, TimestampZone, UnionField,
};
use sail_plan_core::graph::deferred::Deferred;
use sail_plan_core::graph::id::{DataTypeId, RelationId, SiteId, SnapshotId, SourceId, SymbolId};
use sail_plan_core::graph::metadata::{Metadata, MetadataEntry};
use sail_plan_core::graph::origin::Origin;
use sail_plan_core::graph::relation::{Relation, RelationKind, SnapshotSelector, SourceSyntax};
use sail_plan_core::graph::resources::{
    SnapshotDefinition, SnapshotKey, SnapshotMetadata, SourceCapabilities, SourceDefinition,
    SourceKey,
};
use sail_plan_core::graph::symbol::SymbolTable;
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
    pub types: Vec<DataType>,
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

fn pending_source_from_relation(rid: RelationId, rel: &Relation) -> Option<PendingSourceItem> {
    match &rel.kind {
        RelationKind::Scan(scan) => match &scan.source {
            Deferred::Pending(syntax) => {
                let selector = match &scan.snapshot {
                    Deferred::Pending(sel) => sel.clone(),
                    Deferred::Ready(_) => SnapshotSelector::Latest,
                };
                Some(PendingSourceItem {
                    relation: rid,
                    site: scan.site,
                    syntax: syntax.clone(),
                    selector,
                })
            }
            Deferred::Ready(_) => None,
        },
        _ => None,
    }
}

/// Collects all reachable scans whose source or snapshot is still pending.
pub fn collect_pending_sources(graph: &PlanGraph) -> PlanResult<Vec<PendingSourceItem>> {
    if !graph.validate_storage() {
        return Err(PlanError::InvalidStorage {
            origin: Origin::none(),
        });
    }
    let rel_reach = graph.reachable_relations();
    let rels = graph.relations();
    let mut pending: Vec<PendingSourceItem> = Vec::new();
    let mut ridx: usize = 0;
    while ridx < rels.len() {
        let is_reach = ridx < rel_reach.len() && rel_reach[ridx];
        if is_reach
            && let Some(item) = pending_source_from_relation(RelationId(ridx as u32), &rels[ridx])
        {
            pending.push(item);
        }
        ridx += 1;
    }
    Ok(pending)
}

fn allocate_scan_attributes(graph: &mut PlanGraph, fields: &[Field]) -> PlanResult<Vec<Attribute>> {
    let mut attributes: Vec<Attribute> = Vec::with_capacity(fields.len());
    let mut fidx: usize = 0;
    let mut err: Option<PlanError> = None;
    while fidx < fields.len() && err.is_none() {
        match graph.allocate_attribute_id() {
            Ok(attr_id) => attributes.push(Attribute {
                id: attr_id,
                field: fields[fidx].clone(),
            }),
            Err(e) => err = Some(e),
        }
        fidx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(attributes),
    }
}

fn import_one_resolved_source(
    graph: &mut PlanGraph,
    entry: &ResolvedSourceEntry,
) -> PlanResult<()> {
    let (source_id, snapshot_id, schema) = import_external_source(graph, &entry.description)?;
    let attributes = allocate_scan_attributes(graph, schema.fields.as_slice())?;
    let rel_schema = RelationSchema {
        attributes,
        metadata: schema.metadata,
    };
    let Some(rel) = graph.relation_mut(entry.relation) else {
        return Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        });
    };
    match &mut rel.kind {
        RelationKind::Scan(scan) => {
            if scan.site != entry.site {
                return Err(PlanError::InvalidResponse { origin: rel.origin });
            }
            scan.source = Deferred::Ready(source_id);
            scan.snapshot = Deferred::Ready(snapshot_id);
            rel.schema = Deferred::Ready(rel_schema);
            Ok(())
        }
        _ => Err(PlanError::InvalidResponse { origin: rel.origin }),
    }
}

/// Imports validated external source and snapshot descriptions into a `PlanGraph`.
#[rule(
    method = import_sources,
    requires(InputSyntaxValid),
    ensures(InputSyntaxValid),
    preserves(),
)]
pub struct ImportResolvedSources {
    pub resolved: Vec<ResolvedSourceEntry>,
}

impl ImportResolvedSources {
    fn import_sources(&self, mut graph: PlanGraph) -> PlanResult<PlanGraph> {
        let mut idx: usize = 0;
        let mut err: Option<PlanError> = None;
        while idx < self.resolved.len() && err.is_none() {
            if let Err(e) = import_one_resolved_source(&mut graph, &self.resolved[idx]) {
                err = Some(e);
            }
            idx += 1;
        }
        match err {
            Some(e) => Err(e),
            None => Ok(graph),
        }
    }
}

fn copy_symbol_bytes(symbols: &SymbolTable, id: SymbolId) -> Option<Vec<u8>> {
    let bytes = symbols.get_bytes(id)?;
    Some(bytes.to_vec())
}

fn remap_symbol_table(graph: &mut PlanGraph, symbols: &SymbolTable) -> PlanResult<Vec<SymbolId>> {
    let mut sym_map: Vec<SymbolId> = Vec::with_capacity(symbols.len());
    let mut sidx: usize = 0;
    let mut err: Option<PlanError> = None;
    while sidx < symbols.len() && err.is_none() {
        match copy_symbol_bytes(symbols, SymbolId(sidx as u32)) {
            None => {
                err = Some(PlanError::InvalidResponse {
                    origin: Origin::none(),
                });
            }
            Some(bytes) => match graph.intern_symbol(bytes) {
                Ok(mapped) => sym_map.push(mapped),
                Err(e) => err = Some(e),
            },
        }
        sidx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(sym_map),
    }
}

fn remap_type_table(
    graph: &mut PlanGraph,
    types: &[DataType],
    sym_map: &[SymbolId],
) -> PlanResult<Vec<DataTypeId>> {
    let mut type_map: Vec<DataTypeId> = Vec::with_capacity(types.len());
    let mut tidx: usize = 0;
    let mut err: Option<PlanError> = None;
    while tidx < types.len() && err.is_none() {
        match remap_data_type(&types[tidx], sym_map, type_map.as_slice()) {
            Ok(mapped_dt) => match graph.add_data_type(mapped_dt) {
                Ok(new_id) => type_map.push(new_id),
                Err(e) => err = Some(e),
            },
            Err(e) => err = Some(e),
        }
        tidx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(type_map),
    }
}

fn import_external_source(
    graph: &mut PlanGraph,
    desc: &ExternalSourceDescription,
) -> PlanResult<(SourceId, Option<SnapshotId>, Schema)> {
    let sym_map = remap_symbol_table(graph, &desc.symbols)?;
    let type_map = remap_type_table(graph, desc.types.as_slice(), sym_map.as_slice())?;

    let key_format = map_sym(desc.key_format, sym_map.as_slice())?;
    let key_identifier = map_sym(desc.key_identifier, sym_map.as_slice())?;
    let schema = remap_schema(&desc.schema, sym_map.as_slice(), type_map.as_slice())?;

    let source_id = graph.add_source(SourceDefinition {
        key: SourceKey {
            format: key_format,
            identifier: key_identifier,
        },
        schema: schema.clone(),
        capabilities: desc.capabilities,
    })?;

    let snapshot_id = match desc.snapshot_version {
        Some(ver) => {
            let mapped_ver = map_sym(ver, sym_map.as_slice())?;
            let sid = graph.add_snapshot(SnapshotDefinition {
                source: source_id,
                key: SnapshotKey {
                    version: mapped_ver,
                },
                metadata: SnapshotMetadata {
                    row_count_exact: desc.snapshot_row_count_exact,
                },
            })?;
            Some(sid)
        }
        None => None,
    };

    Ok((source_id, snapshot_id, schema))
}

fn map_sym(id: SymbolId, sym_map: &[SymbolId]) -> PlanResult<SymbolId> {
    let idx = id.0 as usize;
    if idx < sym_map.len() {
        Ok(sym_map[idx])
    } else {
        Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        })
    }
}

fn map_type(id: DataTypeId, type_map: &[DataTypeId]) -> PlanResult<DataTypeId> {
    let idx = id.0 as usize;
    if idx < type_map.len() {
        Ok(type_map[idx])
    } else {
        Err(PlanError::InvalidResponse {
            origin: Origin::none(),
        })
    }
}

fn remap_metadata_entry(entry: &MetadataEntry, sym_map: &[SymbolId]) -> PlanResult<MetadataEntry> {
    Ok(MetadataEntry {
        key: map_sym(entry.key, sym_map)?,
        value: map_sym(entry.value, sym_map)?,
    })
}

fn remap_metadata(metadata: &Metadata, sym_map: &[SymbolId]) -> PlanResult<Metadata> {
    let mut entries = Vec::with_capacity(metadata.entries.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < metadata.entries.len() && err.is_none() {
        match remap_metadata_entry(&metadata.entries[idx], sym_map) {
            Ok(e) => entries.push(e),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(Metadata { entries }),
    }
}

fn remap_field(field: &Field, sym_map: &[SymbolId], type_map: &[DataTypeId]) -> PlanResult<Field> {
    Ok(Field {
        name: map_sym(field.name, sym_map)?,
        data_type: map_type(field.data_type, type_map)?,
        nullable: field.nullable,
        metadata: remap_metadata(&field.metadata, sym_map)?,
    })
}

fn remap_fields(
    fields_in: &[Field],
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<Field>> {
    let mut fields = Vec::with_capacity(fields_in.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < fields_in.len() && err.is_none() {
        match remap_field(&fields_in[idx], sym_map, type_map) {
            Ok(f) => fields.push(f),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(fields),
    }
}

fn remap_union_fields(
    fields_in: &[UnionField],
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Vec<UnionField>> {
    let mut mapped = Vec::with_capacity(fields_in.len());
    let mut idx: usize = 0;
    let mut err: Option<PlanError> = None;
    while idx < fields_in.len() && err.is_none() {
        let uf = &fields_in[idx];
        match remap_field(&uf.field, sym_map, type_map) {
            Ok(field) => mapped.push(UnionField { tag: uf.tag, field }),
            Err(e) => err = Some(e),
        }
        idx += 1;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(mapped),
    }
}

fn remap_schema(
    schema: &Schema,
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<Schema> {
    let fields = remap_fields(schema.fields.as_slice(), sym_map, type_map)?;
    let metadata = remap_metadata(&schema.metadata, sym_map)?;
    Ok(Schema { fields, metadata })
}

fn remap_data_type(
    dt: &DataType,
    sym_map: &[SymbolId],
    type_map: &[DataTypeId],
) -> PlanResult<DataType> {
    match dt {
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
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => TimestampZone::Named(map_sym(*sym, sym_map)?),
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::Duration { unit } => Ok(DataType::Duration { unit: *unit }),
        DataType::Interval { unit } => Ok(DataType::Interval { unit: *unit }),
        DataType::List { item } => Ok(DataType::List {
            item: remap_field(item, sym_map, type_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_field(item, sym_map, type_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_field(item, sym_map, type_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => Ok(DataType::Struct {
            fields: remap_fields(fields.as_slice(), sym_map, type_map)?,
        }),
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: map_sym(*entry_name, sym_map)?,
            key: remap_field(key, sym_map, type_map)?,
            value: remap_field(value, sym_map, type_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => Ok(DataType::Union {
            fields: remap_union_fields(fields.as_slice(), sym_map, type_map)?,
            mode: *mode,
        }),
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: map_type(*key, type_map)?,
            value: map_type(*value, type_map)?,
        }),
    }
}
