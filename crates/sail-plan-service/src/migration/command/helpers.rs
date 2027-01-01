// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_backend::arrow::data_type_from_arrow;
use sail_plan_core::graph::{
    Command, CommandKind, CommandOption, DataType, DataTypeId, ExplainMode, Field, Metadata,
    MetadataEntry, ObjectName, Origin, PartitionItem, SymbolId, SymbolTable, TimestampZone,
    UnionField,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

pub(crate) fn translate_explain_mode(mode: &spec::ExplainMode) -> ExplainMode {
    match mode {
        spec::ExplainMode::Unspecified => ExplainMode::Unspecified,
        spec::ExplainMode::Simple => ExplainMode::Simple,
        spec::ExplainMode::Analyze => ExplainMode::Analyze,
        spec::ExplainMode::Verbose => ExplainMode::Verbose,
        spec::ExplainMode::Extended => ExplainMode::Extended,
        spec::ExplainMode::Codegen => ExplainMode::Codegen,
        spec::ExplainMode::Cost => ExplainMode::Cost,
        spec::ExplainMode::Formatted => ExplainMode::Formatted,
    }
}

impl SpecTranslator<'_> {
    pub(crate) fn intern_name(&mut self, name: &spec::ObjectName) -> PlanServiceResult<ObjectName> {
        Ok(ObjectName::new(self.intern_object_name(name)?))
    }

    pub(crate) fn intern_optional_name(
        &mut self,
        name: Option<&spec::ObjectName>,
    ) -> PlanServiceResult<Option<ObjectName>> {
        name.map(|n| self.intern_name(n)).transpose()
    }

    pub(crate) fn intern_optional_string(
        &mut self,
        value: Option<&str>,
    ) -> PlanServiceResult<Option<SymbolId>> {
        value.map(|s| self.intern(s)).transpose()
    }

    pub(crate) fn intern_command_options(
        &mut self,
        pairs: &[(String, String)],
    ) -> PlanServiceResult<Vec<CommandOption>> {
        let mut out = Vec::with_capacity(pairs.len());
        for (k, v) in pairs {
            out.push(CommandOption {
                key: self.intern(k)?,
                value: self.intern(v)?,
            });
        }
        Ok(out)
    }

    pub(crate) fn translate_partition_items(
        &mut self,
        items: &[(spec::Identifier, Option<spec::Expr>)],
        plan_id: Option<i64>,
    ) -> PlanServiceResult<Vec<PartitionItem>> {
        use sail_function::scalar::datetime::timestamp::TimestampParser;

        let mut out = Vec::with_capacity(items.len());
        for (col, val) in items {
            let column = self.intern(col.as_ref())?;
            let value = match val {
                Some(spec::Expr::UnresolvedTimestamp {
                    value,
                    timestamp_type,
                }) => {
                    let effective_type = match timestamp_type {
                        spec::TimestampType::Configured
                            if TimestampParser::has_explicit_timezone(value) =>
                        {
                            spec::TimestampType::WithLocalTimeZone
                        }
                        other => other.clone(),
                    };
                    let default_ntz = self.graph.context().semantic.default_timestamp_type_ntz;
                    let session_tz = self.graph.context().semantic.session_timezone.clone();
                    let (parser, resolved_type) = match (effective_type, default_ntz) {
                        (spec::TimestampType::WithoutTimeZone, _)
                        | (spec::TimestampType::Configured, true) => {
                            (TimestampParser::Ntz, spec::TimestampType::WithoutTimeZone)
                        }
                        _ => (
                            TimestampParser::Ltz {
                                default_timezone: session_tz,
                            },
                            spec::TimestampType::WithLocalTimeZone,
                        ),
                    };
                    let micros = parser
                        .parse_unformatted(value)
                        .map_err(|e| PlanServiceError::InvalidInput(e.to_string()))?;
                    let literal = spec::Literal::TimestampMicrosecond {
                        microseconds: Some(micros),
                        timestamp_type: resolved_type,
                    };
                    Some(self.translate_expression(&spec::Expr::Literal(literal), plan_id)?)
                }
                Some(e) => Some(self.translate_expression(e, plan_id)?),
                None => None,
            };
            out.push(PartitionItem { column, value });
        }
        Ok(out)
    }

    pub(crate) fn add_arrow_data_type(
        &mut self,
        arrow_dt: &arrow_schema::DataType,
    ) -> PlanServiceResult<DataTypeId> {
        let mut temp_symbols = SymbolTable::new();
        let mut tmp_dts = Vec::new();
        let tmp_id = data_type_from_arrow(&mut temp_symbols, &mut tmp_dts, arrow_dt)?;
        let mut sym_map = Vec::with_capacity(temp_symbols.len());
        for i in 0..temp_symbols.len() {
            let text = temp_symbols
                .get(SymbolId(i as u32))
                .ok_or_else(|| PlanServiceError::InvalidInput("missing symbol".to_string()))?;
            sym_map.push(self.intern(text)?);
        }
        let mut dt_map = Vec::with_capacity(tmp_dts.len());
        for dt in &tmp_dts {
            let remapped = remap_portable_data_type(dt, &sym_map, &dt_map)?;
            dt_map.push(self.add_data_type(remapped)?);
        }
        dt_map
            .get(tmp_id.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid data type id".to_string()))
    }

    pub(crate) fn resolve_spec_field_type_and_metadata(
        &mut self,
        col_name: &str,
        data_type: &spec::DataType,
        nullable: bool,
        extra_metadata: &[(String, String)],
    ) -> PlanServiceResult<(DataTypeId, Metadata)> {
        let resolver = self.data_type_resolver();
        let spec_field = spec::Field {
            name: col_name.to_string(),
            data_type: data_type.clone(),
            nullable,
            metadata: extra_metadata.to_vec(),
        };
        let resolved = resolver.resolve_field(&spec_field)?;
        let arrow_field = resolved.as_ref();
        let dt_id = self.add_arrow_data_type(arrow_field.data_type())?;
        let mut entries = Vec::with_capacity(arrow_field.metadata().len());
        let mut sorted: Vec<(&String, &String)> = arrow_field.metadata().iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in sorted {
            entries.push(MetadataEntry {
                key: self.intern(k)?,
                value: self.intern(v)?,
            });
        }
        Ok((dt_id, Metadata { entries }))
    }

    pub(crate) fn set_root_command(
        &mut self,
        kind: CommandKind,
        origin: Origin,
    ) -> PlanServiceResult<()> {
        let cmd_id = self
            .graph
            .add_command(Command::new(kind, origin))
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        self.graph
            .set_command_root(cmd_id)
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        Ok(())
    }

    pub(crate) fn set_root_site_command(
        &mut self,
        kind: CommandKind,
        origin: Origin,
    ) -> PlanServiceResult<()> {
        let site = self.alloc_site()?;
        let cmd_id = self
            .graph
            .add_command(Command::new(kind, origin).with_site(site))
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        self.graph
            .set_command_root(cmd_id)
            .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins))?;
        Ok(())
    }
}

fn remap_portable_data_type(
    dt: &DataType,
    sym_map: &[SymbolId],
    dt_map: &[DataTypeId],
) -> PlanServiceResult<DataType> {
    match dt {
        DataType::Timestamp { unit, zone } => {
            let mapped_zone = match zone {
                TimestampZone::None => TimestampZone::None,
                TimestampZone::Local => TimestampZone::Local,
                TimestampZone::Named(sym) => {
                    TimestampZone::Named(sym_map.get(sym.0 as usize).copied().ok_or_else(|| {
                        PlanServiceError::InvalidInput("invalid symbol".to_string())
                    })?)
                }
            };
            Ok(DataType::Timestamp {
                unit: *unit,
                zone: mapped_zone,
            })
        }
        DataType::List { item } => Ok(DataType::List {
            item: remap_portable_field(item, sym_map, dt_map)?,
        }),
        DataType::LargeList { item } => Ok(DataType::LargeList {
            item: remap_portable_field(item, sym_map, dt_map)?,
        }),
        DataType::FixedSizeList { item, length } => Ok(DataType::FixedSizeList {
            item: remap_portable_field(item, sym_map, dt_map)?,
            length: *length,
        }),
        DataType::Struct { fields } => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(remap_portable_field(f, sym_map, dt_map)?);
            }
            Ok(DataType::Struct { fields: out })
        }
        DataType::Map {
            entry_name,
            key,
            value,
            keys_sorted,
        } => Ok(DataType::Map {
            entry_name: sym_map
                .get(entry_name.0 as usize)
                .copied()
                .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol".to_string()))?,
            key: remap_portable_field(key, sym_map, dt_map)?,
            value: remap_portable_field(value, sym_map, dt_map)?,
            keys_sorted: *keys_sorted,
        }),
        DataType::Union { fields, mode } => {
            let mut out = Vec::with_capacity(fields.len());
            for f in fields {
                out.push(UnionField {
                    tag: f.tag,
                    field: remap_portable_field(&f.field, sym_map, dt_map)?,
                });
            }
            Ok(DataType::Union {
                fields: out,
                mode: *mode,
            })
        }
        DataType::Dictionary { key, value } => Ok(DataType::Dictionary {
            key: dt_map.get(key.0 as usize).copied().ok_or_else(|| {
                PlanServiceError::InvalidInput("invalid data type id".to_string())
            })?,
            value: dt_map.get(value.0 as usize).copied().ok_or_else(|| {
                PlanServiceError::InvalidInput("invalid data type id".to_string())
            })?,
        }),
        DataType::RunEndEncoded { run_ends, values } => Ok(DataType::RunEndEncoded {
            run_ends: remap_portable_field(run_ends, sym_map, dt_map)?,
            values: remap_portable_field(values, sym_map, dt_map)?,
        }),
        other => Ok(other.clone()),
    }
}

fn remap_portable_field(
    field: &Field,
    sym_map: &[SymbolId],
    dt_map: &[DataTypeId],
) -> PlanServiceResult<Field> {
    let name = sym_map
        .get(field.name.0 as usize)
        .copied()
        .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
    let data_type = dt_map
        .get(field.data_type.0 as usize)
        .copied()
        .ok_or_else(|| PlanServiceError::InvalidInput("invalid data type id".to_string()))?;
    let metadata = remap_portable_metadata(&field.metadata, sym_map)?;
    Ok(Field {
        name,
        data_type,
        nullable: field.nullable,
        metadata,
    })
}

fn remap_portable_metadata(meta: &Metadata, sym_map: &[SymbolId]) -> PlanServiceResult<Metadata> {
    let mut entries = Vec::with_capacity(meta.entries.len());
    for entry in &meta.entries {
        let key = sym_map
            .get(entry.key.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
        let value = sym_map
            .get(entry.value.0 as usize)
            .copied()
            .ok_or_else(|| PlanServiceError::InvalidInput("invalid symbol id".to_string()))?;
        entries.push(MetadataEntry { key, value });
    }
    Ok(Metadata { entries })
}
