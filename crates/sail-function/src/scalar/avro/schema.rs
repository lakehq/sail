// SPDX-License-Identifier: Apache-2.0

//! The mapping between Avro schemas and Spark (Arrow) types, following Spark's
//! `SchemaConverters.toSqlType`.

use std::collections::HashSet;
use std::sync::Arc;

use apache_avro::Schema;
use apache_avro::schema::{Name, NamesRef, ResolvedSchema, UnionSchema};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use datafusion_common::{DataFusionError, Result, exec_err, plan_err};
use sail_common::spec::{SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};

/// The state shared by the conversions of one Avro schema.
pub struct AvroContext<'a> {
    pub names: NamesRef<'a>,
    /// The time zone of `TIMESTAMP` values (the session time zone).
    pub timezone: Option<Arc<str>>,
    /// Make every field nullable, as `from_avro` does so that malformed records can be nulls.
    pub force_nullable: bool,
}

impl<'a> AvroContext<'a> {
    pub fn new(
        resolved: &'a ResolvedSchema<'a>,
        timezone: Option<Arc<str>>,
        force_nullable: bool,
    ) -> Self {
        Self {
            names: resolved.get_names().clone(),
            timezone,
            force_nullable,
        }
    }

    /// Follows a named reference to the schema that it names.
    pub fn resolve(&self, schema: &'a Schema) -> Result<&'a Schema> {
        match schema {
            Schema::Ref { name } => self.lookup(name),
            other => Ok(other),
        }
    }

    fn lookup(&self, name: &Name) -> Result<&'a Schema> {
        self.names.get(name).copied().ok_or_else(|| {
            DataFusionError::Execution(format!("unknown Avro type reference {name:?}"))
        })
    }
}

/// How a union maps to a Spark type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnionShape {
    /// One member and no `null`: that member.
    Single(usize),
    /// One member and a `null`: that member, nullable.
    Nullable(usize),
    /// `int` and `long`: `BIGINT`.
    WidenLong { nullable: bool },
    /// `float` and `double`: `DOUBLE`.
    WidenDouble { nullable: bool },
    /// Any other union: a struct with a field `member<k>` for each non-null member.
    Struct { members: Vec<usize>, nullable: bool },
}

pub fn union_shape(union: &UnionSchema, ctx: &AvroContext<'_>) -> Result<UnionShape> {
    let variants = union.variants();
    let mut members = Vec::new();
    for (i, variant) in variants.iter().enumerate() {
        if !matches!(ctx.resolve(variant)?, Schema::Null) {
            members.push(i);
        }
    }
    let nullable = members.len() != variants.len();
    Ok(match members.as_slice() {
        [i] if nullable => UnionShape::Nullable(*i),
        [i] => UnionShape::Single(*i),
        [a, b] => {
            let kinds = [ctx.resolve(&variants[*a])?, ctx.resolve(&variants[*b])?];
            let has = |s: &Schema| {
                kinds
                    .iter()
                    .any(|k| std::mem::discriminant(*k) == std::mem::discriminant(s))
            };
            if has(&Schema::Int) && has(&Schema::Long) {
                UnionShape::WidenLong { nullable }
            } else if has(&Schema::Float) && has(&Schema::Double) {
                UnionShape::WidenDouble { nullable }
            } else {
                UnionShape::Struct { members, nullable }
            }
        }
        _ => UnionShape::Struct { members, nullable },
    })
}

/// The Arrow field of the entries of a map.
pub fn map_entries_field(value: DataType, value_nullable: bool) -> FieldRef {
    Arc::new(Field::new(
        SAIL_MAP_FIELD_NAME,
        DataType::Struct(Fields::from(vec![
            Field::new(SAIL_MAP_KEY_FIELD_NAME, DataType::Utf8, false),
            Field::new(SAIL_MAP_VALUE_FIELD_NAME, value, value_nullable),
        ])),
        false,
    ))
}

/// The Spark type of an Avro schema and whether it is nullable.
pub fn map_type(schema: &Schema, ctx: &AvroContext<'_>) -> Result<(DataType, bool)> {
    map_type_inner(schema, ctx, &mut HashSet::new())
}

fn map_type_inner(
    schema: &Schema,
    ctx: &AvroContext<'_>,
    visiting: &mut HashSet<String>,
) -> Result<(DataType, bool)> {
    let schema = ctx.resolve(schema)?;
    let micros = TimeUnit::Microsecond;
    let (data_type, nullable) = match schema {
        Schema::Null => (DataType::Null, true),
        Schema::Boolean => (DataType::Boolean, false),
        Schema::Int | Schema::TimeMillis => (DataType::Int32, false),
        Schema::Long | Schema::TimeMicros => (DataType::Int64, false),
        Schema::Float => (DataType::Float32, false),
        Schema::Double => (DataType::Float64, false),
        Schema::Bytes | Schema::Fixed(_) => (DataType::Binary, false),
        Schema::String | Schema::Enum(_) | Schema::Uuid(_) => (DataType::Utf8, false),
        Schema::Date => (DataType::Date32, false),
        Schema::Decimal(d) => {
            let precision = u8::try_from(d.precision.get())
                .ok()
                .filter(|p| *p <= 38)
                .ok_or_else(|| {
                    DataFusionError::Execution("unsupported decimal precision".into())
                })?;
            let scale = i8::try_from(d.scale)
                .map_err(|_| DataFusionError::Execution("unsupported decimal scale".into()))?;
            (DataType::Decimal128(precision, scale), false)
        }
        Schema::TimestampMillis | Schema::TimestampMicros => {
            (DataType::Timestamp(micros, ctx.timezone.clone()), false)
        }
        Schema::LocalTimestampMillis | Schema::LocalTimestampMicros => {
            (DataType::Timestamp(micros, None), false)
        }
        Schema::Array(a) => {
            let (item, nullable) = map_type_inner(&a.items, ctx, visiting)?;
            let nullable = nullable || ctx.force_nullable;
            (
                DataType::List(Arc::new(Field::new("item", item, nullable))),
                false,
            )
        }
        Schema::Map(m) => {
            let (value, nullable) = map_type_inner(&m.types, ctx, visiting)?;
            let nullable = nullable || ctx.force_nullable;
            (
                DataType::Map(map_entries_field(value, nullable), false),
                false,
            )
        }
        Schema::Record(r) => {
            let key = r.name.fullname(None);
            if !visiting.insert(key.clone()) {
                return exec_err!(
                    "Found recursive reference in Avro schema, which can not be processed by \
                     Spark by default: {key}"
                );
            }
            let mut fields = Vec::with_capacity(r.fields.len());
            for field in &r.fields {
                let (dt, nullable) = map_type_inner(&field.schema, ctx, visiting)?;
                fields.push(Field::new(&field.name, dt, nullable || ctx.force_nullable));
            }
            visiting.remove(&key);
            (DataType::Struct(Fields::from(fields)), false)
        }
        Schema::Union(u) => match union_shape(u, ctx)? {
            UnionShape::Single(i) => {
                let (dt, nullable) = map_type_inner(&u.variants()[i], ctx, visiting)?;
                (dt, nullable)
            }
            UnionShape::Nullable(i) => (map_type_inner(&u.variants()[i], ctx, visiting)?.0, true),
            UnionShape::WidenLong { nullable } => (DataType::Int64, nullable),
            UnionShape::WidenDouble { nullable } => (DataType::Float64, nullable),
            UnionShape::Struct { members, nullable } => {
                let mut fields = Vec::with_capacity(members.len());
                for (k, i) in members.iter().enumerate() {
                    let (dt, _) = map_type_inner(&u.variants()[*i], ctx, visiting)?;
                    fields.push(Field::new(format!("member{k}"), dt, true));
                }
                (DataType::Struct(Fields::from(fields)), nullable)
            }
        },
        other => {
            return plan_err!("the Avro type {other:?} is not supported");
        }
    };
    Ok((data_type, nullable))
}

/// The Spark DDL of a type, as `schema_of_avro` prints it.
pub fn ddl(data_type: &DataType) -> String {
    match data_type {
        DataType::Null => "VOID".to_string(),
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INT".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => "STRING".to_string(),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => "BINARY".to_string(),
        DataType::Date32 => "DATE".to_string(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_string(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_string(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        DataType::List(f) => format!("ARRAY<{}>", ddl(f.data_type())),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) if kv.len() == 2 => format!(
                "MAP<{}, {}>",
                ddl(kv[0].data_type()),
                ddl(kv[1].data_type())
            ),
            other => format!("MAP<{}>", ddl(other)),
        },
        DataType::Struct(fields) => {
            let body = fields
                .iter()
                .map(|f| {
                    let not_null = if f.is_nullable() { "" } else { " NOT NULL" };
                    format!("{}: {}{}", f.name(), ddl(f.data_type()), not_null)
                })
                .collect::<Vec<_>>()
                .join(", ");
            format!("STRUCT<{body}>")
        }
        other => other.to_string(),
    }
}

/// Parses an Avro schema given as JSON.
pub fn parse_schema(function: &str, json: &str) -> Result<Schema> {
    Schema::parse_str(json).map_err(|e| {
        DataFusionError::Execution(format!("[{function}] cannot parse the Avro schema: {e}"))
    })
}
