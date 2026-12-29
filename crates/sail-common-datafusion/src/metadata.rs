// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit, TimeUnit};
use arrow_schema::Metadata;
use arrow_schema::extension::{
    EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType,
};
use datafusion_common::error::_plan_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{DFSchema, DataFusionError, ScalarValue};
use datafusion_expr::{Cast, Expr};
pub use sail_common::spec::SPARK_TIME_PRECISION_METADATA_KEY;
use sail_common::spec::{
    SAIL_SPARK_INTERVAL_METADATA_KEY, SAIL_SPARK_UDT_METADATA_KEY, SparkIntervalMetadata,
};

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion/blob/90b55e38b5de8e74a17e24bf7ea7259cbcdab022/datafusion/common/src/metadata.rs#L108-L175
/// Compute the field metadata to propagate for an expression whose result
/// may come from any one of several inputs coerced to a common type, such as
/// `COALESCE`, `NVL2`, or `CASE WHEN`.
///
/// Metadata is merged across the fields whose data type is not `Null` (an
/// untyped NULL literal carries no metadata and cannot contribute a typed
/// value), with earlier fields taking precedence for repeated keys. Unrelated
/// keys are not required to agree: metadata that arrived with the data (e.g.
/// from an Arrow file or an embedded Arrow schema in a Parquet file) must not
/// cause an extension type to be silently dropped from the result.
///
/// The Arrow extension type keys are handled as a unit, like in
/// [`Expr::Cast`] output field derivation:
/// - Differing values of `ARROW:extension:name` produce a planning error;
///   the inputs are of different logical types even though they were coerced
///   to a common storage type.
/// - `ARROW:extension:metadata` is taken from the field that supplied the
///   extension name, never combined from another field. Byte-wise differences
///   in the extension metadata of fields that agree on the extension name are
///   tolerated, since extension parameters are often JSON-encoded, where byte
///   equality is too strict.
///
/// [`Expr::Cast`]: https://docs.rs/datafusion/latest/datafusion/logical_expr/enum.Expr.html#variant.Cast
pub fn coerced_fields_metadata<'a>(
    fields: impl IntoIterator<Item = &'a Field>,
) -> Result<FieldMetadata, DataFusionError> {
    let mut merged: BTreeMap<String, String> = BTreeMap::new();
    let mut extension: Option<(String, Option<String>)> = None;

    for field in fields {
        if field.data_type().is_null() {
            continue;
        }
        let metadata = FieldMetadata::new_from_field(field);
        if let Some(name) = metadata.inner().get(EXTENSION_TYPE_NAME_KEY) {
            match &extension {
                Some((first_name, _)) if first_name != name => {
                    return _plan_err!(
                        "Cannot merge field metadata with differing values of \
                         '{EXTENSION_TYPE_NAME_KEY}': '{first_name}' and '{name}'"
                    );
                }
                Some(_) => {}
                None => {
                    extension = Some((
                        name.clone(),
                        metadata.inner().get(EXTENSION_TYPE_METADATA_KEY).cloned(),
                    ));
                }
            }
        }
        for (key, value) in metadata.inner() {
            if key == EXTENSION_TYPE_NAME_KEY || key == EXTENSION_TYPE_METADATA_KEY {
                continue;
            }
            merged.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }

    if let Some((name, extension_metadata)) = extension {
        merged.insert(EXTENSION_TYPE_NAME_KEY.to_string(), name);
        if let Some(extension_metadata) = extension_metadata {
            merged.insert(EXTENSION_TYPE_METADATA_KEY.to_string(), extension_metadata);
        }
    }

    Ok(FieldMetadata::from(merged))
}
// SPDX-SnippetEnd

/// Metadata keys that identify the logical type of a field value rather than
/// column, catalog, or storage properties.
pub const TYPE_METADATA_KEYS: [&str; 5] = [
    EXTENSION_TYPE_NAME_KEY,
    EXTENSION_TYPE_METADATA_KEY,
    SAIL_SPARK_UDT_METADATA_KEY,
    SAIL_SPARK_INTERVAL_METADATA_KEY,
    SPARK_TIME_PRECISION_METADATA_KEY,
];

fn field_encoded_metadata_raw<'a>(field: &'a Field, key: &str) -> Option<&'a str> {
    if let Some(value) = field.metadata().get(key) {
        return Some(value.as_str());
    }
    let mut dt = field.data_type();
    loop {
        match dt {
            DataType::Dictionary(_, values) => dt = values.as_ref(),
            DataType::RunEndEncoded(_, values) => {
                if let Some(value) = values.metadata().get(key) {
                    return Some(value.as_str());
                }
                dt = values.data_type();
            }
            _ => return None,
        }
    }
}

/// Returns the raw time precision metadata value from `field` (`"SPARK::time::precision"`,
/// falling back to inner `RunEndEncoded` `values` metadata).
fn field_time_precision_metadata_raw(field: &Field) -> Option<&str> {
    field_encoded_metadata_raw(field, SPARK_TIME_PRECISION_METADATA_KEY)
}

/// Maps a Spark `TIME(p)` precision (`0..=9`) to its 2-tier physical Arrow `Time64` type
/// (`0..=6` -> `Time64(Microsecond)`, `7..=9` -> `Time64(Nanosecond)`).
pub fn time_data_type_for_precision(precision: u8) -> DataType {
    match precision {
        0..=6 => DataType::Time64(TimeUnit::Microsecond),
        _ => DataType::Time64(TimeUnit::Nanosecond),
    }
}

/// Returns the default Spark `TIME(p)` fractional-second precision for an Arrow `Time32`/`Time64`
/// type (`0`, `3`, `6`, or `9`), or `None` for non-time types.
pub fn time_precision_for_data_type(data_type: &DataType) -> Option<u8> {
    match data_type {
        DataType::Time32(TimeUnit::Second) => Some(0),
        DataType::Time32(TimeUnit::Millisecond) => Some(3),
        DataType::Time64(TimeUnit::Microsecond) => Some(6),
        DataType::Time64(TimeUnit::Nanosecond) => Some(9),
        _ => None,
    }
}

/// Returns the validated Spark `TIME(p)` fractional-second precision from `field`'s
/// [`SPARK_TIME_PRECISION_METADATA_KEY`] metadata if present,
/// enforcing `p <= unit_default_p` for the underlying Arrow `Time32`/`Time64` unit.
///
/// Returns `Ok(None)` when the field has no explicit precision metadata or is not a time type.
pub fn field_time_precision_checked(field: &Field) -> Result<Option<u8>, DataFusionError> {
    let Some(raw) = field_time_precision_metadata_raw(field) else {
        return Ok(None);
    };
    let unwrapped = crate::data_type::unwrap_dictionary_and_ree(field.data_type());
    let Some(default_p) = time_precision_for_data_type(unwrapped) else {
        return Ok(None);
    };
    let precision: u8 = raw.parse().map_err(|_| {
        DataFusionError::Plan(format!(
            "invalid Spark time precision metadata '{raw}' for Arrow type {unwrapped}"
        ))
    })?;
    if precision > default_p {
        return _plan_err!(
            "Spark time precision metadata {precision} exceeds Arrow type {unwrapped} max precision {default_p}"
        );
    }
    Ok(Some(precision))
}

/// Returns the effective Spark `TIME(p)` fractional-second precision for `field`
/// (unwrapping outer `Dictionary` and `RunEndEncoded` layers), or `None` when the
/// underlying type is not `Time32`/`Time64`.
pub fn field_time_precision(field: &Field) -> Option<u8> {
    let default_p = time_precision_for_data_type(crate::data_type::unwrap_dictionary_and_ree(
        field.data_type(),
    ))?;
    let p = field_time_precision_metadata_raw(field)
        .and_then(|raw| raw.parse::<u8>().ok())
        .filter(|&p| p <= default_p)
        .unwrap_or(default_p);
    Some(p)
}

fn data_type_tree_any(data_type: &DataType, pred: &impl Fn(&Field) -> bool) -> bool {
    match data_type {
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::ListView(child)
        | DataType::LargeListView(child)
        | DataType::Map(child, _)
        | DataType::RunEndEncoded(_, child) => field_tree_any(child, pred),
        DataType::Struct(fields) => fields.iter().any(|field| field_tree_any(field, pred)),
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| field_tree_any(field, pred)),
        DataType::Dictionary(_, value_type) => data_type_tree_any(value_type, pred),
        _ => false,
    }
}

fn field_tree_any(field: &Field, pred: &impl Fn(&Field) -> bool) -> bool {
    pred(field) || data_type_tree_any(field.data_type(), pred)
}

/// Returns `true` if `data_type` or any nested descendant data type is an Arrow `Time32`/`Time64`
/// (including inside `Dictionary`, `RunEndEncoded`, `List`, `Struct`, `Map`, and `Union`).
pub fn data_type_contains_time(data_type: &DataType) -> bool {
    match crate::data_type::unwrap_dictionary_and_ree(data_type) {
        DataType::Time32(_) | DataType::Time64(_) => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => data_type_contains_time(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_contains_time(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_time(f.data_type())),
        _ => false,
    }
}

/// Returns `true` if `data_type` or any nested descendant contains a `RunEndEncoded`
/// whose value type is or contains `Time32`/`Time64`.
pub fn data_type_contains_ree_time(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(_, values) => data_type_contains_time(values.data_type()),
        DataType::Dictionary(_, inner) => data_type_contains_ree_time(inner),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::Map(f, _) => data_type_contains_ree_time(f.data_type()),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_contains_ree_time(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_contains_ree_time(f.data_type())),
        _ => false,
    }
}

fn unwrap_field_time_encodings(field: &FieldRef) -> FieldRef {
    unwrap_field_time_encodings_inner(field, true)
}

fn unwrap_field_time_encodings_inner(field: &FieldRef, promote_nullable: bool) -> FieldRef {
    if !data_type_contains_time(field.data_type()) {
        return Arc::clone(field);
    }
    let src_p = field_time_precision(field.as_ref());
    let nullable = field.is_nullable()
        || (promote_nullable && crate::data_type::unpacked_values_nullable(field.data_type()));
    let unwrapped_dt = unwrap_time_encodings(field.data_type());
    let updated = field
        .as_ref()
        .clone()
        .with_data_type(unwrapped_dt)
        .with_nullable(nullable);
    Arc::new(match src_p {
        Some(p) => field_with_time_precision(updated, p),
        None => updated,
    })
}

/// Unwraps `Dictionary` and `RunEndEncoded` encodings around `Time32`/`Time64` values (including
/// inside nested containers), stamping any inner `RunEndEncoded` `"SPARK::time::precision"`
/// metadata onto the enclosing container [`Field`].
pub fn unwrap_time_encodings(dt: &DataType) -> DataType {
    if !data_type_contains_time(dt) {
        return dt.clone();
    }
    match dt {
        DataType::Dictionary(_, inner) => unwrap_time_encodings(inner.as_ref()),
        DataType::RunEndEncoded(_, values) => unwrap_time_encodings(values.data_type()),
        DataType::List(f) => DataType::List(unwrap_field_time_encodings(f)),
        DataType::LargeList(f) => DataType::LargeList(unwrap_field_time_encodings(f)),
        DataType::FixedSizeList(f, n) => {
            DataType::FixedSizeList(unwrap_field_time_encodings(f), *n)
        }
        DataType::ListView(f) => DataType::ListView(unwrap_field_time_encodings(f)),
        DataType::LargeListView(f) => DataType::LargeListView(unwrap_field_time_encodings(f)),
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(unwrap_field_time_encodings).collect())
        }
        DataType::Map(entries, sorted) => {
            let entries_dt = match entries.data_type() {
                DataType::Struct(kv) if let [key_field, val_field] = kv.as_ref() => {
                    DataType::Struct(
                        vec![
                            unwrap_field_time_encodings_inner(key_field, false),
                            unwrap_field_time_encodings_inner(val_field, true),
                        ]
                        .into(),
                    )
                }
                other => unwrap_time_encodings(other),
            };
            let updated_entries = entries
                .as_ref()
                .clone()
                .with_data_type(entries_dt)
                .with_nullable(false);
            DataType::Map(Arc::new(updated_entries), *sorted)
        }
        DataType::Union(fields, mode) => {
            let (type_ids, new_fields): (Vec<i8>, Vec<FieldRef>) = fields
                .iter()
                .map(|(id, f)| (id, unwrap_field_time_encodings(f)))
                .unzip();
            arrow::datatypes::UnionFields::try_new(type_ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| dt.clone())
        }
        other => other.clone(),
    }
}

/// Returns `true` if `field` or any nested child field carries time precision metadata.
pub fn contains_time_precision_metadata(field: &Field) -> bool {
    field_tree_any(field, &|f| {
        f.metadata().contains_key(SPARK_TIME_PRECISION_METADATA_KEY)
    })
}

/// Attaches [`SPARK_TIME_PRECISION_METADATA_KEY`] to `field` when `precision` is narrower
/// than the Arrow `Time32`/`Time64` unit's default precision (`0`, `3`, `6`, or `9`), and
/// removes any redundant or stale time precision metadata otherwise.
pub fn field_with_time_precision(field: Field, precision: u8) -> Field {
    match time_precision_for_data_type(crate::data_type::unwrap_dictionary_and_ree(
        field.data_type(),
    )) {
        Some(default_p) if precision < default_p => {
            let mut metadata = field.metadata().clone();
            metadata.insert(
                SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                precision.to_string(),
            );
            field.with_metadata(metadata)
        }
        _ if field
            .metadata()
            .contains_key(SPARK_TIME_PRECISION_METADATA_KEY) =>
        {
            let mut metadata = field.metadata().clone();
            metadata.remove(SPARK_TIME_PRECISION_METADATA_KEY);
            field.with_metadata(metadata)
        }
        _ => field,
    }
}

/// Returns the raw JSON value of [`SAIL_SPARK_INTERVAL_METADATA_KEY`] from `field`, falling back
/// to the inner `values` field when `field.data_type()` wraps `RunEndEncoded`.
pub fn field_spark_interval_metadata_raw(field: &Field) -> Option<&str> {
    field_encoded_metadata_raw(field, SAIL_SPARK_INTERVAL_METADATA_KEY)
}

/// Parses [`SparkIntervalMetadata`] from `field` (checking outer `field.metadata()` with inner
/// `RunEndEncoded` `values.metadata()` fallback).
pub fn field_spark_interval_metadata(
    field: &Field,
) -> Result<Option<SparkIntervalMetadata>, DataFusionError> {
    field_spark_interval_metadata_raw(field)
        .map(|value| {
            SparkIntervalMetadata::from_json(value)
                .map_err(|error| DataFusionError::Plan(error.to_string()))
        })
        .transpose()
}

/// Keeps only the field metadata that describes the type of a value, such as an Arrow
/// extension type, a Spark UDT or a Spark interval type.
///
/// Use it for expressions whose result takes its type from an argument (e.g. `min`, `max` and
/// `coalesce`). The rest of the metadata describes the argument column itself, such as Spark
/// column metadata or storage field ids. Like Spark, which only keeps column metadata for
/// expressions that refer to a column or a struct field directly, the result must not inherit it.
pub fn type_metadata(metadata: &FieldMetadata) -> FieldMetadata {
    FieldMetadata::from(
        metadata
            .inner()
            .iter()
            .filter(|(key, _)| TYPE_METADATA_KEYS.contains(&key.as_str()))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>(),
    )
}

/// Builds a field with `source`'s data type and only its logical-type metadata
/// (stripping column, catalog, and storage metadata), using the caller's `name`
/// and `nullable`.
pub fn field_with_type_metadata(name: impl Into<String>, source: &Field, nullable: bool) -> Field {
    let field = Field::new(name, source.data_type().clone(), nullable);
    let source_metadata = source.metadata();
    if source_metadata.is_empty() {
        return field;
    }
    let mut filtered: HashMap<String, String> = HashMap::new();
    for (key, value) in source_metadata {
        if TYPE_METADATA_KEYS.contains(&key.as_str()) {
            filtered.insert(key.clone(), value.clone());
        }
    }
    if filtered.is_empty() {
        field
    } else {
        field.with_metadata(filtered)
    }
}

/// Returns `true` iff `a` and `b` have identical physical Arrow `DataType` (including nested
/// field names, nullability, and nested metadata) and identical top-level [`TYPE_METADATA_KEYS`].
pub fn fields_have_same_logical_type(a: &Field, b: &Field) -> bool {
    a.data_type() == b.data_type()
        && TYPE_METADATA_KEYS
            .iter()
            .all(|&key| a.metadata().get(key) == b.metadata().get(key))
}

/// Returns `true` if `field` or any nested descendant field carries any key in
/// [`TYPE_METADATA_KEYS`].
pub fn field_has_type_metadata(field: &Field) -> bool {
    field_tree_any(field, &|f| {
        TYPE_METADATA_KEYS
            .iter()
            .any(|&key| f.metadata().contains_key(key))
    })
}

/// Effective outer nullability after casting `src_field` to `target_dt`, accounting for inner
/// nulls exposed when unpacking `Dictionary` or `RunEndEncoded` columns.
pub fn cast_output_nullable(src_field: &Field, target_dt: &DataType) -> bool {
    src_field.is_nullable()
        || (!matches!(
            target_dt,
            DataType::Dictionary(..) | DataType::RunEndEncoded(..)
        ) && crate::data_type::unpacked_values_nullable(src_field.data_type()))
}

/// Wraps `expr` in an explicit-target `Expr::Cast` (`name = "cast"`, `is_type_only == false`)
/// whose target `Field` preserves only [`TYPE_METADATA_KEYS`] from `target_field`.
pub fn cast_with_type_metadata(expr: Expr, target_field: &Field) -> Expr {
    let field = Arc::new(field_with_type_metadata(
        "cast",
        target_field,
        target_field.is_nullable(),
    ));
    Expr::Cast(Cast::new_from_field(Box::new(expr), field))
}

/// Pre-widens top-level `Time32`/`Time64` arguments when `arguments` mixes distinct Arrow time
/// units (such as `Time64(Microsecond)` for `TIME(0..6)` and `Time64(Nanosecond)` for
/// `TIME(7..9)`), stamping each argument's effective `"SPARK::time::precision"` onto its
/// `Expr::Cast` target `Field`.
///
/// Upstream DataFusion's `Expr::ScalarFunction::to_field` runs `verify_function_arguments` ->
/// `udf.coerce_types(&[DataType])` and overwrites each argument `Field`'s `DataType` in-memory
/// before calling `return_field_from_args` (including in pre-`TypeCoercion` callers like
/// `typeof(...)`). Without this explicit metadata-preserving cast, a unit-default argument such as
/// `TIME(6)` (`Time64(Microsecond)` with empty metadata) has its `DataType` overwritten to
/// `Time64(Nanosecond)` with empty metadata and would be misread as `TIME(9)`.
pub fn widen_mixed_time_arguments(arguments: Vec<Expr>, schema: &DFSchema) -> Vec<Expr> {
    use datafusion_expr::ExprSchemable as _;

    let fields = arguments
        .iter()
        .map(|e| e.to_field(schema).ok().map(|(_, f)| f))
        .collect::<Vec<_>>();
    let mut common_time: Option<DataType> = None;
    let mut saw_distinct_unit = false;
    let mut saw_encoded_time = false;
    let mut saw_ree_time = false;
    let mut non_null_time_count = 0usize;
    for f in fields.iter().flatten() {
        let dt = crate::data_type::unwrap_dictionary_and_ree(f.data_type());
        if !matches!(dt, DataType::Time32(_) | DataType::Time64(_)) {
            if !dt.is_null() {
                return arguments;
            }
            continue;
        }
        non_null_time_count += 1;
        if f.data_type() != dt {
            saw_encoded_time = true;
        }
        if data_type_contains_ree_time(f.data_type()) {
            saw_ree_time = true;
        }
        common_time = match common_time {
            None => Some(dt.clone()),
            Some(prev) => {
                if &prev != dt {
                    saw_distinct_unit = true;
                }
                crate::type_coercion::binary_type_coercion::time_coercion(&prev, dt).or(Some(prev))
            }
        };
    }
    let needs_cast =
        saw_distinct_unit || saw_ree_time || (non_null_time_count > 1 && saw_encoded_time);
    let (Some(target_dt), true) = (common_time, needs_cast) else {
        return arguments;
    };
    arguments
        .into_iter()
        .zip(fields)
        .map(|(arg, opt_f)| {
            let Some(src_field) = opt_f else {
                return arg;
            };
            if src_field.data_type().is_null() || src_field.data_type() == &target_dt {
                return arg;
            }
            let Some(src_p) = field_time_precision(src_field.as_ref()) else {
                return arg;
            };
            let nullable = cast_output_nullable(src_field.as_ref(), &target_dt);
            let target_field =
                field_with_time_precision(Field::new("cast", target_dt.clone(), nullable), src_p);
            cast_with_type_metadata(arg, &target_field)
        })
        .collect()
}

/// Casts `expr` (whose current field is `src_field`) to `target_field`, emitting an
/// explicit-target `Expr::Cast` (`name = "cast"`, `is_type_only == false`) carrying only
/// [`TYPE_METADATA_KEYS`] from `target_field` whenever either side carries logical-type metadata
/// (top-level or nested).
pub fn cast_expr_to_field(expr: Expr, src_field: &Field, target_field: &Field) -> Expr {
    if fields_have_same_logical_type(src_field, target_field) {
        return expr;
    }
    let casted = if field_has_type_metadata(src_field) || field_has_type_metadata(target_field) {
        let inner_explicit_nullable = matches!(
            &expr,
            Expr::Cast(inner) if !inner.field.name().is_empty() && inner.field.is_nullable()
        );
        let field = Arc::new(field_with_type_metadata(
            "cast",
            target_field,
            inner_explicit_nullable || cast_output_nullable(src_field, target_field.data_type()),
        ));
        match expr {
            Expr::Cast(inner)
                if inner.field.name().is_empty()
                    && inner.field.is_nullable()
                    && inner.field.metadata().is_empty()
                    && inner.field.data_type() == target_field.data_type() =>
            {
                Expr::Cast(Cast::new_from_field(inner.expr, field))
            }
            other => Expr::Cast(Cast::new_from_field(Box::new(other), field)),
        }
    } else if src_field.data_type() != target_field.data_type() {
        Expr::Cast(Cast::new(Box::new(expr), target_field.data_type().clone()))
    } else {
        expr
    };
    crate::time_truncate::truncate_time_expr_for_coercion_if_needed(
        casted,
        Some(src_field),
        target_field,
    )
}

fn has_aligned_field_names(target_fields: &[FieldRef], source_fields: &[FieldRef]) -> bool {
    target_fields.len() == source_fields.len()
        && target_fields
            .iter()
            .zip(source_fields)
            .all(|(t, s)| t.name() == s.name())
}

pub(crate) fn has_unique_field_names(fields: &[FieldRef]) -> bool {
    let mut seen = BTreeSet::new();
    fields
        .iter()
        .all(|field| seen.insert(field.name().as_str()))
}

/// Builds a name-to-field lookup map when `target_fields` and `source_fields` have the same
/// length and contain the same unique set of field names in a different order. Returns `None`
/// when names already align positionally or cannot be uniquely matched by name, signaling
/// positional lookup.
pub(crate) fn struct_fields_by_name<'a>(
    target_fields: &[FieldRef],
    source_fields: &'a [FieldRef],
    target_unique_names: bool,
) -> Option<BTreeMap<&'a str, &'a FieldRef>> {
    if !target_unique_names
        || source_fields.len() != target_fields.len()
        || has_aligned_field_names(target_fields, source_fields)
    {
        return None;
    }
    let by_name: BTreeMap<&'a str, &'a FieldRef> = source_fields
        .iter()
        .map(|field| (field.name().as_str(), field))
        .collect();
    (by_name.len() == target_fields.len()
        && target_fields
            .iter()
            .all(|field| by_name.contains_key(field.name().as_str())))
    .then_some(by_name)
}

fn mark_variant_storage_type(data_type: &DataType) -> DataType {
    let DataType::Struct(fields) = data_type else {
        return data_type.clone();
    };
    DataType::Struct(
        fields
            .iter()
            .map(|field| {
                if field.name() == crate::variant::VARIANT_METADATA_FIELD_NAME
                    && crate::variant::is_binary_variant_field(field)
                {
                    Arc::new(crate::variant::variant_metadata_field(
                        field.data_type().clone(),
                        field.is_nullable(),
                    ))
                } else {
                    Arc::clone(field)
                }
            })
            .collect(),
    )
}

/// Attach type identity from the original inputs to a resolved physical field, recursively.
/// Untyped NULL is neutral, but a typed fixed[16] without the UUID marker is not UUID.
/// Names and nullability come from the resolved target, not from a source column.
pub fn coerced_type_field(target: &Field, sources: &[&Field]) -> Result<Field, DataFusionError> {
    use crate::uuid::{UUID_EXTENSION_NAME, is_uuid_field};

    let sources = sources
        .iter()
        .copied()
        .filter(|field| !field.data_type().is_null())
        .collect::<Vec<_>>();
    let mut metadata = type_metadata(&coerced_fields_metadata(sources.iter().copied())?)
        .inner()
        .clone();
    metadata.remove(SAIL_SPARK_INTERVAL_METADATA_KEY);
    if matches!(
        crate::data_type::unwrap_dictionary_and_ree(target.data_type()),
        DataType::Duration(_) | DataType::Interval(IntervalUnit::DayTime | IntervalUnit::YearMonth)
    ) {
        // Typed intervals, including typed NULLs, contribute their declared range.
        if let Some(interval) =
            widest_interval_metadata(sources.iter().map(|field| (*field, None)))?
        {
            metadata.insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), interval);
        }
    }
    metadata.remove(SPARK_TIME_PRECISION_METADATA_KEY);
    let widest_time_precision = if time_precision_for_data_type(
        crate::data_type::unwrap_dictionary_and_ree(target.data_type()),
    )
    .is_some()
    {
        sources
            .iter()
            .copied()
            .filter_map(field_time_precision)
            .max()
    } else {
        None
    };
    if metadata.get(EXTENSION_TYPE_NAME_KEY).map(String::as_str) == Some(UUID_EXTENSION_NAME)
        && (target.data_type() != &DataType::FixedSizeBinary(16)
            || sources.is_empty()
            || !sources.iter().all(|field| is_uuid_field(field)))
    {
        metadata.remove(EXTENSION_TYPE_NAME_KEY);
        metadata.remove(EXTENSION_TYPE_METADATA_KEY);
    }
    let is_opaque = metadata.contains_key(EXTENSION_TYPE_NAME_KEY)
        || metadata.contains_key(SAIL_SPARK_UDT_METADATA_KEY)
        || crate::schema::is_opaque_storage_field(target)
        || sources
            .iter()
            .any(|source| crate::variant::is_variant_storage_field(source));
    let data_type = if is_opaque {
        let is_variant = metadata.get(EXTENSION_TYPE_NAME_KEY).map(String::as_str)
            == Some(crate::variant::VariantType::NAME)
            || sources
                .iter()
                .any(|source| crate::variant::is_marked_variant_storage_type(source.data_type()));
        if is_variant
            && crate::variant::is_variant_storage_type(target.data_type())
            && !crate::variant::is_marked_variant_storage_type(target.data_type())
        {
            mark_variant_storage_type(target.data_type())
        } else {
            target.data_type().clone()
        }
    } else {
        let child = |field: &Field| {
            let children = sources
                .iter()
                .filter_map(|source| {
                    match crate::data_type::unwrap_dictionary_and_ree(source.data_type()) {
                        DataType::List(child)
                        | DataType::LargeList(child)
                        | DataType::FixedSizeList(child, _)
                        | DataType::ListView(child)
                        | DataType::LargeListView(child)
                        | DataType::Map(child, _) => Some(child.as_ref()),
                        _ => None,
                    }
                })
                .collect::<Vec<_>>();
            coerced_type_field(field, &children).map(Arc::new)
        };
        match target.data_type() {
            DataType::List(field) => DataType::List(child(field)?),
            DataType::LargeList(field) => DataType::LargeList(child(field)?),
            DataType::FixedSizeList(field, size) => DataType::FixedSizeList(child(field)?, *size),
            DataType::ListView(field) => DataType::ListView(child(field)?),
            DataType::LargeListView(field) => DataType::LargeListView(child(field)?),
            DataType::Map(field, sorted) => DataType::Map(child(field)?, *sorted),
            DataType::Struct(fields) => {
                // Decide alignment once per source, not once per child. Repeated full-struct
                // name scans make metadata propagation cubic for wide structs.
                let struct_sources = sources
                    .iter()
                    .filter_map(|source| {
                        match crate::data_type::unwrap_dictionary_and_ree(source.data_type()) {
                            DataType::Struct(source_fields) => Some(source_fields),
                            _ => None,
                        }
                    })
                    .collect::<Vec<_>>();
                let unique_names = if struct_sources
                    .iter()
                    .all(|source| has_aligned_field_names(fields, source))
                {
                    false
                } else {
                    has_unique_field_names(fields)
                };
                let sources = struct_sources
                    .into_iter()
                    .map(|source| {
                        // Duplicate or already-aligned names use positional lookup.
                        let by_name = struct_fields_by_name(fields, source, unique_names);
                        (source, by_name)
                    })
                    .collect::<Vec<_>>();
                DataType::Struct(
                    fields
                        .iter()
                        .enumerate()
                        .map(|(index, field)| {
                            let children = sources
                                .iter()
                                .filter_map(|(source, by_name)| {
                                    by_name.as_ref().map_or_else(
                                        || source.get(index),
                                        |by_name| by_name.get(field.name().as_str()).copied(),
                                    )
                                })
                                .map(AsRef::as_ref)
                                .collect::<Vec<_>>();
                            coerced_type_field(field, &children).map(Arc::new)
                        })
                        .collect::<Result<Vec<_>, _>>()?
                        .into(),
                )
            }
            DataType::Union(fields, mode) => {
                let source_unions = sources
                    .iter()
                    .filter_map(|source| {
                        match crate::data_type::unwrap_dictionary_and_ree(source.data_type()) {
                            DataType::Union(source_fields, _) => Some(
                                source_fields
                                    .iter()
                                    .map(|(id, field)| (id, field.as_ref()))
                                    .collect::<BTreeMap<_, _>>(),
                            ),
                            _ => None,
                        }
                    })
                    .collect::<Vec<_>>();
                let coerced = fields
                    .iter()
                    .map(|(id, field)| {
                        let children = source_unions
                            .iter()
                            .filter_map(|source| source.get(&id).copied())
                            .collect::<Vec<_>>();
                        Ok((id, Arc::new(coerced_type_field(field, &children)?)))
                    })
                    .collect::<Result<Vec<_>, DataFusionError>>()?;
                DataType::Union(coerced.into_iter().collect(), *mode)
            }
            DataType::RunEndEncoded(run_ends, values) => {
                let target_leaf = crate::data_type::unwrap_dictionary_and_ree(values.data_type());
                let target_is_time = time_precision_for_data_type(target_leaf).is_some();
                let owned_value_sources = sources
                    .iter()
                    .copied()
                    .filter_map(|source| match source.data_type() {
                        DataType::RunEndEncoded(_, source_values) => {
                            Some(source_values.as_ref().clone())
                        }
                        other => {
                            let source_leaf = crate::data_type::unwrap_dictionary_and_ree(other);
                            (source_leaf == target_leaf
                                || (source_leaf.is_nested() && target_leaf.is_nested()))
                            .then(|| source.clone())
                        }
                    })
                    .collect::<Vec<_>>();
                let value_source_refs = owned_value_sources.iter().collect::<Vec<_>>();
                let mut coerced_values = coerced_type_field(values, &value_source_refs)?;
                if target_is_time {
                    // Time precision lives on the outer `Field` (set via `widest_time_precision`
                    // below), never on `RunEndEncoded`'s inner `values` `Field`, because Arrow's
                    // `RunArray::try_new` resets `values` metadata to `{}`.
                    coerced_values
                        .metadata_mut()
                        .remove(SPARK_TIME_PRECISION_METADATA_KEY);
                }
                DataType::RunEndEncoded(Arc::clone(run_ends), Arc::new(coerced_values))
            }
            DataType::Dictionary(key_type, value_type) => {
                if may_contain_nested_field_metadata(value_type) {
                    let owned_value_sources = sources
                        .iter()
                        .copied()
                        .map(|source| match source.data_type() {
                            DataType::Dictionary(_, source_value) => {
                                source.clone().with_data_type(source_value.as_ref().clone())
                            }
                            DataType::RunEndEncoded(_, source_values) => {
                                source_values.as_ref().clone()
                            }
                            _ => source.clone(),
                        })
                        .collect::<Vec<_>>();
                    let value_source_refs = owned_value_sources.iter().collect::<Vec<_>>();
                    let target_value = Field::new("", value_type.as_ref().clone(), true);
                    let coerced_value = coerced_type_field(&target_value, &value_source_refs)?;
                    DataType::Dictionary(
                        key_type.clone(),
                        Box::new(coerced_value.data_type().clone()),
                    )
                } else {
                    DataType::Dictionary(key_type.clone(), value_type.clone())
                }
            }
            data_type => data_type.clone(),
        }
    };
    let field = FieldMetadata::from(metadata).add_to_field(Field::new(
        target.name(),
        data_type,
        target.is_nullable(),
    ));
    Ok(match widest_time_precision {
        Some(precision) => field_with_time_precision(field, precision),
        None => field,
    })
}

fn overlay_type_metadata_data_type(base_dt: &DataType, typed_dt: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(typed_dt) {
        return typed_dt.clone();
    }
    match (base_dt, typed_dt) {
        (
            DataType::List(base_child)
            | DataType::LargeList(base_child)
            | DataType::FixedSizeList(base_child, _)
            | DataType::ListView(base_child)
            | DataType::LargeListView(base_child),
            DataType::List(typed_child)
            | DataType::LargeList(typed_child)
            | DataType::FixedSizeList(typed_child, _)
            | DataType::ListView(typed_child)
            | DataType::LargeListView(typed_child),
        ) => {
            let child = Arc::new(overlay_type_metadata(base_child, typed_child));
            match typed_dt {
                DataType::List(_) => DataType::List(child),
                DataType::LargeList(_) => DataType::LargeList(child),
                DataType::FixedSizeList(_, size) => DataType::FixedSizeList(child, *size),
                DataType::ListView(_) => DataType::ListView(child),
                DataType::LargeListView(_) => DataType::LargeListView(child),
                _ => typed_dt.clone(),
            }
        }
        (DataType::Map(base_child, _), DataType::Map(typed_child, sorted)) => DataType::Map(
            Arc::new(overlay_type_metadata(base_child, typed_child)),
            *sorted,
        ),
        (DataType::Struct(base_fields), DataType::Struct(typed_fields)) => {
            if base_fields.len() != typed_fields.len() {
                return typed_dt.clone();
            }
            let unique_names = if has_aligned_field_names(typed_fields, base_fields) {
                false
            } else {
                has_unique_field_names(typed_fields)
            };
            let by_name = struct_fields_by_name(typed_fields, base_fields, unique_names);
            DataType::Struct(
                typed_fields
                    .iter()
                    .enumerate()
                    .map(|(index, typed_child)| {
                        let base_child = by_name.as_ref().map_or_else(
                            || base_fields.get(index),
                            |by_name| by_name.get(typed_child.name().as_str()).copied(),
                        );
                        match base_child {
                            Some(base_child) => {
                                Arc::new(overlay_type_metadata(base_child, typed_child))
                            }
                            None => Arc::clone(typed_child),
                        }
                    })
                    .collect(),
            )
        }
        (DataType::Union(base_fields, _), DataType::Union(typed_fields, mode)) => {
            let base_by_id: BTreeMap<i8, &Field> = base_fields
                .iter()
                .map(|(id, field)| (id, field.as_ref()))
                .collect();
            DataType::Union(
                typed_fields
                    .iter()
                    .map(|(id, typed_child)| {
                        let overlaid = base_by_id.get(&id).copied().map_or_else(
                            || Arc::clone(typed_child),
                            |base_child| Arc::new(overlay_type_metadata(base_child, typed_child)),
                        );
                        (id, overlaid)
                    })
                    .collect(),
                *mode,
            )
        }
        (
            DataType::RunEndEncoded(_, base_values),
            DataType::RunEndEncoded(typed_run_ends, typed_values),
        ) => DataType::RunEndEncoded(
            Arc::clone(typed_run_ends),
            Arc::new(overlay_type_metadata(base_values, typed_values)),
        ),
        (DataType::Dictionary(_, base_value), DataType::Dictionary(typed_key, typed_value)) => {
            DataType::Dictionary(
                typed_key.clone(),
                Box::new(overlay_type_metadata_data_type(base_value, typed_value)),
            )
        }
        (DataType::RunEndEncoded(_, base_values), _) => {
            overlay_type_metadata_data_type(base_values.data_type(), typed_dt)
        }
        (DataType::Dictionary(_, base_value), _) => {
            overlay_type_metadata_data_type(base_value, typed_dt)
        }
        (_, DataType::RunEndEncoded(typed_run_ends, typed_values)) => {
            let values = if crate::schema::is_opaque_storage_field(typed_values) {
                Arc::clone(typed_values)
            } else {
                Arc::new(typed_values.as_ref().clone().with_data_type(
                    overlay_type_metadata_data_type(base_dt, typed_values.data_type()),
                ))
            };
            DataType::RunEndEncoded(Arc::clone(typed_run_ends), values)
        }
        (_, DataType::Dictionary(typed_key, typed_value)) => DataType::Dictionary(
            typed_key.clone(),
            Box::new(overlay_type_metadata_data_type(base_dt, typed_value)),
        ),
        _ => typed_dt.clone(),
    }
}

/// Builds a metadata map preserving all non-type metadata from `base` while
/// synchronizing only [`TYPE_METADATA_KEYS`] from `typed`.
pub fn sync_top_level_type_metadata(base: &Metadata, typed: &Metadata) -> Metadata {
    let mut metadata = base.clone();
    for key in TYPE_METADATA_KEYS {
        if let Some(value) = typed.get(key) {
            metadata.insert(key, value.clone());
        } else {
            metadata.remove(key);
        }
    }
    metadata
}

/// Builds a [`Field`] with `typed`'s name, nullability, and `DataType` structure,
/// preserving all non-type metadata from `base` recursively while replacing only
/// [`TYPE_METADATA_KEYS`] at every matching level from `typed`.
pub fn overlay_type_metadata(base: &Field, typed: &Field) -> Field {
    let metadata = sync_top_level_type_metadata(base.metadata(), typed.metadata());
    let data_type = if crate::schema::is_opaque_storage_field(typed) {
        typed.data_type().clone()
    } else {
        overlay_type_metadata_data_type(base.data_type(), typed.data_type())
    };
    let field = Field::new(typed.name(), data_type, typed.is_nullable());
    if metadata.is_empty() {
        field
    } else {
        field.with_metadata(metadata)
    }
}

/// Makes nested fields of `data_type` nullable if the corresponding fields of `source` are
/// nullable.
pub(crate) fn with_nested_nullability(data_type: DataType, source: &DataType) -> DataType {
    if crate::variant::is_marked_variant_storage_type(&data_type) {
        return data_type;
    }
    let field = |field: &FieldRef, source: &FieldRef| {
        let data_type = if crate::schema::is_opaque_storage_field(field) {
            field.data_type().clone()
        } else {
            with_nested_nullability(field.data_type().clone(), source.data_type())
        };
        let is_nullable = field.is_nullable()
            || source.is_nullable()
            || crate::type_coercion::binary_type_coercion::cast_may_produce_null(
                source.data_type(),
                &data_type,
            );
        Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(data_type)
                .with_nullable(is_nullable),
        )
    };
    match (&data_type, source) {
        (DataType::Struct(fields), DataType::Struct(sources)) => {
            if has_aligned_field_names(fields, sources) {
                return DataType::Struct(
                    fields
                        .iter()
                        .zip(sources.iter())
                        .map(|(f, source)| field(f, source))
                        .collect(),
                );
            }
            let by_name = struct_fields_by_name(fields, sources, has_unique_field_names(fields));
            let aligned = if let Some(by_name) = by_name {
                fields
                    .iter()
                    .filter_map(|f| by_name.get(f.name().as_str()).copied())
                    .collect::<Vec<_>>()
            } else if fields.len() == sources.len() {
                sources.iter().collect::<Vec<_>>()
            } else {
                return data_type;
            };
            DataType::Struct(
                fields
                    .iter()
                    .zip(aligned)
                    .map(|(f, source)| field(f, source))
                    .collect(),
            )
        }
        (
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::ListView(f)
            | DataType::LargeListView(f),
            DataType::List(source)
            | DataType::LargeList(source)
            | DataType::FixedSizeList(source, _)
            | DataType::ListView(source)
            | DataType::LargeListView(source),
        ) => match &data_type {
            DataType::List(_) => DataType::List(field(f, source)),
            DataType::LargeList(_) => DataType::LargeList(field(f, source)),
            DataType::FixedSizeList(_, size) => DataType::FixedSizeList(field(f, source), *size),
            DataType::ListView(_) => DataType::ListView(field(f, source)),
            DataType::LargeListView(_) => DataType::LargeListView(field(f, source)),
            _ => data_type,
        },
        (DataType::Map(f, sorted), DataType::Map(source, _)) => {
            let mut updated_entries = field(f, source);
            if updated_entries.is_nullable() {
                updated_entries = Arc::new(updated_entries.as_ref().clone().with_nullable(false));
            }
            if let (DataType::Struct(tgt_kv), DataType::Struct(src_kv), DataType::Struct(new_kv)) = (
                f.data_type(),
                source.data_type(),
                updated_entries.data_type(),
            ) && let ([tk, _], [sk, _], [nk, nv]) =
                (tgt_kv.as_ref(), src_kv.as_ref(), new_kv.as_ref())
            {
                let key_nullable = tk.is_nullable() || sk.is_nullable();
                if nk.is_nullable() != key_nullable {
                    let fixed_key = Arc::new(nk.as_ref().clone().with_nullable(key_nullable));
                    let fixed_entries_dt = DataType::Struct(vec![fixed_key, Arc::clone(nv)].into());
                    updated_entries = Arc::new(
                        updated_entries
                            .as_ref()
                            .clone()
                            .with_data_type(fixed_entries_dt)
                            .with_nullable(false),
                    );
                }
            }
            DataType::Map(updated_entries, *sorted)
        }
        (DataType::Union(fields, mode), DataType::Union(source_fields, _)) => {
            let coerced = fields
                .iter()
                .map(|(id, f)| {
                    let merged = source_fields
                        .iter()
                        .find(|(source_id, _)| *source_id == id)
                        .map_or_else(|| Arc::clone(f), |(_, sf)| field(f, sf));
                    (id, merged)
                })
                .collect();
            DataType::Union(coerced, *mode)
        }
        (DataType::Dictionary(key_type, values), DataType::Dictionary(_, source_values)) => {
            DataType::Dictionary(
                key_type.clone(),
                Box::new(with_nested_nullability(
                    values.as_ref().clone(),
                    source_values,
                )),
            )
        }
        (DataType::Dictionary(key_type, values), other) => DataType::Dictionary(
            key_type.clone(),
            Box::new(with_nested_nullability(values.as_ref().clone(), other)),
        ),
        (_, DataType::Dictionary(_, source_values)) => {
            with_nested_nullability(data_type, source_values)
        }
        (DataType::RunEndEncoded(run_ends, values), DataType::RunEndEncoded(_, source_values)) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), field(values, source_values))
        }
        (DataType::RunEndEncoded(run_ends, values), other) => {
            let inner = if crate::schema::is_opaque_storage_field(values) {
                values.data_type().clone()
            } else {
                with_nested_nullability(values.data_type().clone(), other)
            };
            DataType::RunEndEncoded(
                Arc::clone(run_ends),
                Arc::new(values.as_ref().clone().with_data_type(inner)),
            )
        }
        (_, DataType::RunEndEncoded(_, source_values)) => {
            with_nested_nullability(data_type, source_values.data_type())
        }
        _ => data_type,
    }
}

pub fn may_contain_nested_field_metadata(data_type: &DataType) -> bool {
    match data_type {
        DataType::Dictionary(_, value_type) => may_contain_nested_field_metadata(value_type),
        DataType::RunEndEncoded(_, _) => true,
        other => other.is_nested(),
    }
}

/// Resolves nested field nullability and logical-type metadata (interval qualifiers, extension
/// types, UUID consensus, Variant markers, time precision) for a coerced common type across
/// `sources`.
pub fn coerce_nested_type(
    target: DataType,
    sources: &[&DataType],
) -> Result<DataType, DataFusionError> {
    if !may_contain_nested_field_metadata(&target) {
        return Ok(target);
    }
    if sources.iter().any(|s| **s == target) && sources.iter().all(|s| **s == target || s.is_null())
    {
        return Ok(target);
    }
    let target = sources
        .iter()
        .fold(target, |acc, source| with_nested_nullability(acc, source));
    let source_fields = sources
        .iter()
        .map(|data_type| Field::new("", (*data_type).clone(), true))
        .collect::<Vec<_>>();
    let source_refs = source_fields.iter().collect::<Vec<_>>();
    let coerced = coerced_type_field(&Field::new("", target, true), &source_refs)?;
    Ok(coerced.data_type().clone())
}

fn is_non_opaque_merged_container(field: &Field, sources: &[&Field]) -> bool {
    if field
        .metadata()
        .keys()
        .any(|k| k == EXTENSION_TYPE_NAME_KEY || k == SAIL_SPARK_UDT_METADATA_KEY)
        || crate::schema::is_opaque_storage_field(field)
        || sources.iter().any(|s| {
            s.metadata()
                .keys()
                .any(|k| k == EXTENSION_TYPE_NAME_KEY || k == SAIL_SPARK_UDT_METADATA_KEY)
                || crate::variant::is_variant_storage_field(s)
        })
    {
        return false;
    }
    matches!(
        field.data_type(),
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Struct(_)
            | DataType::Map(_, _)
    )
}

pub fn merge_compatible_container_fields(
    left: &Field,
    right: &Field,
    nullable: bool,
) -> Result<Option<Field>, DataFusionError> {
    let Some(data_type) = merge_compatible_container_types(left.data_type(), right.data_type())?
    else {
        return Ok(None);
    };
    let name = if left.name().is_empty() {
        right.name()
    } else {
        left.name()
    };
    let target = Field::new(name, data_type, nullable);
    if is_non_opaque_merged_container(&target, &[left, right]) {
        Ok(Some(target))
    } else {
        coerced_type_field(&target, &[left, right]).map(Some)
    }
}

/// Merges two container or leaf [`DataType`]s that must represent the same logical type up to
/// nullability, `DataType::Null` children, and `TIME(0..9)` (`Time32`/`Time64`) precision widening,
/// propagating [`TYPE_METADATA_KEYS`] recursively via [`coerced_type_field`].
pub fn merge_compatible_container_types(
    left: &DataType,
    right: &DataType,
) -> Result<Option<DataType>, DataFusionError> {
    if crate::variant::is_marked_variant_storage_type(left)
        || crate::variant::is_marked_variant_storage_type(right)
    {
        return Ok((crate::variant::is_marked_variant_storage_type(left)
            && crate::variant::is_marked_variant_storage_type(right))
        .then(|| left.clone()));
    }
    if let (DataType::Null, other) | (other, DataType::Null) = (left, right) {
        let field = Field::new("", other.clone(), true);
        return Ok(Some(
            coerced_type_field(&field, &[&field])?.data_type().clone(),
        ));
    }
    if let Some(dt) = crate::type_coercion::binary_type_coercion::time_coercion(
        crate::data_type::unwrap_dictionary_and_ree(left),
        crate::data_type::unwrap_dictionary_and_ree(right),
    ) {
        return Ok(Some(dt));
    }
    match (left, right) {
        (DataType::List(l), DataType::List(r)) => {
            Ok(
                merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                    .map(|f| DataType::List(Arc::new(f))),
            )
        }
        (DataType::LargeList(l), DataType::LargeList(r)) => {
            Ok(
                merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                    .map(|f| DataType::LargeList(Arc::new(f))),
            )
        }
        (DataType::FixedSizeList(l, sl), DataType::FixedSizeList(r, sr)) if sl == sr => Ok(
            merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                .map(|f| DataType::FixedSizeList(Arc::new(f), *sl)),
        ),
        (DataType::ListView(l), DataType::ListView(r)) => {
            Ok(
                merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                    .map(|f| DataType::ListView(Arc::new(f))),
            )
        }
        (DataType::LargeListView(l), DataType::LargeListView(r)) => Ok(
            merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                .map(|f| DataType::LargeListView(Arc::new(f))),
        ),
        (DataType::Struct(lf), DataType::Struct(rf)) if lf.len() == rf.len() => {
            let mut merged_fields = Vec::with_capacity(lf.len());
            for (l, r) in lf.iter().zip(rf.iter()) {
                if !sail_common::utils::string::spark_case_insensitive_name_eq(l.name(), r.name()) {
                    return Ok(None);
                }
                let Some(merged) =
                    merge_compatible_container_fields(l, r, l.is_nullable() || r.is_nullable())?
                else {
                    return Ok(None);
                };
                merged_fields.push(Arc::new(merged));
            }
            Ok(Some(DataType::Struct(merged_fields.into())))
        }
        (DataType::Map(le, ls), DataType::Map(re, rs)) => {
            let (DataType::Struct(lkv), DataType::Struct(rkv)) = (le.data_type(), re.data_type())
            else {
                return Ok(None);
            };
            let ([lk, lv], [rk, rv]) = (lkv.as_ref(), rkv.as_ref()) else {
                return Ok(None);
            };
            if lk.data_type().is_null() || rk.data_type().is_null() {
                return Ok(None);
            }
            let Some(key_field) = merge_compatible_container_fields(lk, rk, false)? else {
                return Ok(None);
            };
            let Some(val_field) =
                merge_compatible_container_fields(lv, rv, lv.is_nullable() || rv.is_nullable())?
            else {
                return Ok(None);
            };
            let entries_dt =
                DataType::Struct(vec![Arc::new(key_field), Arc::new(val_field)].into());
            Ok(Some(DataType::Map(
                Arc::new(Field::new(le.name(), entries_dt, false)),
                *ls && *rs,
            )))
        }
        _ if left.equals_datatype(right) => {
            let field = Field::new("", left.clone(), true);
            Ok(Some(
                coerced_type_field(&field, &[&field])?.data_type().clone(),
            ))
        }
        _ => Ok(None),
    }
}

/// Compares two [`Field`]s for Spark structural logical-type equality (ignoring field names and
/// nullability while enforcing matching `TIME(p)` precisions, Arrow extension types, and UDTs at
/// every nesting level).
pub fn fields_equal_logical_type_structurally(left: &Field, right: &Field) -> bool {
    if field_time_precision(left) != field_time_precision(right)
        || left.extension_type_name() != right.extension_type_name()
        || left.metadata().get(SAIL_SPARK_UDT_METADATA_KEY)
            != right.metadata().get(SAIL_SPARK_UDT_METADATA_KEY)
    {
        return false;
    }
    if crate::schema::is_opaque_storage_field(left) || crate::schema::is_opaque_storage_field(right)
    {
        return crate::schema::is_opaque_storage_field(left)
            == crate::schema::is_opaque_storage_field(right)
            && crate::data_type::equals_structurally_ignore_nullability(
                left.data_type(),
                right.data_type(),
            );
    }
    data_types_equal_logical_type_structurally(left.data_type(), right.data_type())
}

fn data_types_equal_logical_type_structurally(left: &DataType, right: &DataType) -> bool {
    if crate::variant::is_marked_variant_storage_type(left)
        || crate::variant::is_marked_variant_storage_type(right)
    {
        return crate::variant::is_marked_variant_storage_type(left)
            && crate::variant::is_marked_variant_storage_type(right);
    }
    match (left, right) {
        (DataType::List(l), DataType::List(r))
        | (DataType::LargeList(l), DataType::LargeList(r))
        | (DataType::ListView(l), DataType::ListView(r))
        | (DataType::LargeListView(l), DataType::LargeListView(r)) => {
            fields_equal_logical_type_structurally(l, r)
        }
        (DataType::FixedSizeList(l, sl), DataType::FixedSizeList(r, sr)) => {
            sl == sr && fields_equal_logical_type_structurally(l, r)
        }
        (DataType::Struct(lf), DataType::Struct(rf)) => {
            lf.len() == rf.len()
                && lf
                    .iter()
                    .zip(rf.iter())
                    .all(|(l, r)| fields_equal_logical_type_structurally(l, r))
        }
        (DataType::Map(l, _), DataType::Map(r, _)) => fields_equal_logical_type_structurally(l, r),
        (DataType::Dictionary(lk, lv), DataType::Dictionary(rk, rv)) => {
            lk == rk && data_types_equal_logical_type_structurally(lv, rv)
        }
        (DataType::RunEndEncoded(lr, lv), DataType::RunEndEncoded(rr, rv)) => {
            lr.data_type() == rr.data_type() && fields_equal_logical_type_structurally(lv, rv)
        }
        (DataType::Union(lf, lm), DataType::Union(rf, rm)) => {
            lm == rm
                && lf.len() == rf.len()
                && lf.iter().zip(rf.iter()).all(|((lid, l), (rid, r))| {
                    lid == rid && fields_equal_logical_type_structurally(l, r)
                })
        }
        _ => left == right,
    }
}

/// The Spark interval metadata of a value that may come from any one of the fields, such as
/// the result of `coalesce`. Like Spark's type coercion for intervals, it is the widest interval
/// range of the fields. Each field comes with its value if it is a literal.
///
/// An interval without the metadata has the default range (`DAY TO SECOND` or
/// `YEAR TO MONTH`), which is the widest range, so the result has it too. A NULL literal
/// supplies no value, so it does not contribute unless it has the metadata.
pub fn widest_interval_metadata<'a>(
    fields: impl IntoIterator<Item = (&'a Field, Option<&'a ScalarValue>)>,
) -> Result<Option<String>, DataFusionError> {
    let mut widest = None::<SparkIntervalMetadata>;
    for (field, value) in fields {
        let Some(value) = field_spark_interval_metadata_raw(field) else {
            let is_interval = matches!(
                crate::data_type::unwrap_dictionary_and_ree(field.data_type()),
                DataType::Duration(_)
                    | DataType::Interval(IntervalUnit::DayTime | IntervalUnit::YearMonth)
            );
            if is_interval && !value.is_some_and(ScalarValue::is_null) {
                return Ok(None);
            }
            continue;
        };
        let candidate = SparkIntervalMetadata::from_json(value)
            .map_err(|error| DataFusionError::Plan(error.to_string()))?;
        widest = Some(match widest {
            None => candidate,
            Some(current) => current.wider(candidate).ok_or_else(|| {
                DataFusionError::Plan("incompatible Spark interval metadata".to_string())
            })?,
        });
    }
    widest
        .map(|metadata| {
            metadata
                .to_json()
                .map_err(|error| DataFusionError::Internal(error.to_string()))
        })
        .transpose()
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn uuid_field(id: &str) -> Field {
        Field::new("source", DataType::FixedSizeBinary(16), true).with_metadata(
            std::collections::HashMap::from([
                (
                    crate::uuid::UUID_METADATA_KEY.to_string(),
                    crate::uuid::UUID_EXTENSION_NAME.to_string(),
                ),
                ("PARQUET:field_id".to_string(), id.to_string()),
                ("doc".to_string(), "source documentation".to_string()),
            ]),
        )
    }

    #[test]
    fn constructor_interval_metadata_uses_declared_ranges_recursively() {
        use sail_common::spec::{IntervalFieldType, IntervalUnit as SparkIntervalUnit};

        let interval = |start, end| {
            SparkIntervalMetadata::try_new(SparkIntervalUnit::YearMonth, Some(start), Some(end))
                .unwrap()
                .unwrap()
                .to_json()
                .unwrap()
        };
        let year = interval(IntervalFieldType::Year, IntervalFieldType::Year);
        let month = interval(IntervalFieldType::Month, IntervalFieldType::Month);
        let wide = interval(IntervalFieldType::Year, IntervalFieldType::Month);
        let target = Field::new("item", DataType::Interval(IntervalUnit::YearMonth), true);
        let field = |metadata: String| {
            target
                .clone()
                .with_metadata(std::collections::HashMap::from([
                    (SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), metadata),
                    ("PARQUET:field_id".to_string(), "1".to_string()),
                ]))
        };
        let year_field = field(year.clone());
        let month_field = field(month);
        let null = Field::new("null", DataType::Null, true);
        for (right, expected) in [
            (&month_field, Some(&wide)),
            (&null, Some(&year)),
            // A typed interval without a qualifier has the default, widest range.
            (&target, None),
        ] {
            for sources in [[&year_field, right], [right, &year_field]] {
                let result = coerced_type_field(&target, &sources).unwrap();
                assert_eq!(
                    result.metadata().get(SAIL_SPARK_INTERVAL_METADATA_KEY),
                    expected
                );
                assert_eq!(result.metadata().len(), usize::from(expected.is_some()));
                let nested_sources = sources
                    .map(|f| Field::new("source", DataType::List(Arc::new(f.clone())), false));
                let nested_target =
                    Field::new("result", DataType::List(Arc::new(target.clone())), false);
                let nested =
                    coerced_type_field(&nested_target, &nested_sources.iter().collect::<Vec<_>>())
                        .unwrap();
                assert_eq!(nested.data_type(), &DataType::List(Arc::new(result)));
                assert!(nested.metadata().is_empty());
            }
        }
    }

    #[test]
    fn constructor_uuid_identity_requires_typed_consensus() {
        let uuid = uuid_field("1");
        let other = uuid_field("2");
        let null = Field::new("null", DataType::Null, true);
        let fixed = Field::new("typed_null", DataType::FixedSizeBinary(16), true);
        let binary = Field::new("binary", DataType::Binary, true);
        for (right, target_type, expected_uuid) in [
            (&other, DataType::FixedSizeBinary(16), true),
            (&null, DataType::FixedSizeBinary(16), true),
            (&fixed, DataType::FixedSizeBinary(16), false),
            (&binary, DataType::Binary, false),
        ] {
            let target = Field::new_list_field(target_type, true);
            for sources in [[&uuid, right], [right, &uuid]] {
                let field = coerced_type_field(&target, &sources).unwrap();
                assert_eq!(crate::uuid::is_uuid_field(&field), expected_uuid);
                assert_eq!(field.name(), target.name());
                assert_eq!(field.is_nullable(), target.is_nullable());
                assert_eq!(field.metadata().len(), usize::from(expected_uuid));
            }
        }
    }

    #[test]
    fn uuid_consensus_removes_extension_parameters_together() {
        let mut uuid = uuid_field("1");
        uuid.metadata_mut()
            .insert(EXTENSION_TYPE_METADATA_KEY, String::new());
        let fixed = Field::new("fixed", DataType::FixedSizeBinary(16), true);
        for sources in [[&uuid, &fixed], [&fixed, &uuid]] {
            // A missing extension name is not a conflicting extension type.
            let merged = coerced_fields_metadata(sources).unwrap();
            assert_eq!(
                merged
                    .inner()
                    .get(EXTENSION_TYPE_NAME_KEY)
                    .map(String::as_str),
                Some(crate::uuid::UUID_EXTENSION_NAME)
            );
            let result = coerced_type_field(&fixed, &sources).unwrap();
            assert!(result.metadata().is_empty());
        }
    }

    #[test]
    fn nested_uuid_coercion_is_order_independent() {
        use crate::type_coercion::binary_type_coercion::{
            comparison_coercion, type_union_coercion,
        };
        let uuid = uuid_field("1");
        let other = uuid_field("2");
        let fixed = Field::new("source", DataType::FixedSizeBinary(16), true);
        let null = Field::new("source", DataType::Null, true);
        let binary = Field::new("source", DataType::Binary, true);
        for (right, expected_uuid) in [
            (&other, true),
            (&fixed, false),
            (&null, true),
            (&binary, false),
        ] {
            for wrap in [
                |field: Field| DataType::List(Arc::new(field)),
                |field: Field| DataType::Struct(vec![field].into()),
                |field: Field| {
                    DataType::Map(
                        Arc::new(Field::new(
                            "entries",
                            DataType::Struct(
                                vec![Field::new("key", DataType::Utf8, false), field].into(),
                            ),
                            false,
                        )),
                        false,
                    )
                },
            ] {
                let left =
                    DataType::List(Arc::new(Field::new_list_field(wrap(uuid.clone()), true)));
                let right =
                    DataType::List(Arc::new(Field::new_list_field(wrap(right.clone()), true)));
                for coerce in [comparison_coercion, type_union_coercion] {
                    let forward = coerce(&left, &right).unwrap();
                    assert_eq!(forward, coerce(&right, &left).unwrap());
                    let result = Field::new("result", forward, true);
                    assert_eq!(crate::uuid::contains_uuid(&result), expected_uuid);
                }
            }
        }
    }

    #[test]
    fn constructor_struct_identity_handles_duplicate_and_reordered_names()
    -> Result<(), DataFusionError> {
        let uuid = uuid_field("1").with_name("x");
        let fixed = Field::new("x", DataType::FixedSizeBinary(16), true);
        for fields in [
            vec![uuid.clone(), fixed.clone()],
            vec![fixed.clone(), uuid.clone()],
        ] {
            let source = Field::new("source", DataType::Struct(fields.clone().into()), true);
            let target = Field::new("result", source.data_type().clone(), true);
            let result = coerced_type_field(&target, &[&source]).unwrap();
            let DataType::Struct(actual) = result.data_type() else {
                return datafusion_common::internal_err!("expected struct");
            };
            for (actual, expected) in actual.iter().zip(&fields) {
                assert_eq!(
                    crate::uuid::is_uuid_field(actual),
                    crate::uuid::is_uuid_field(expected)
                );
            }
        }
        let source = Field::new(
            "source",
            DataType::Struct(vec![uuid.with_name("u"), fixed.with_name("f")].into()),
            true,
        );
        let target = Field::new(
            "result",
            DataType::Struct(
                vec![
                    Field::new("f", DataType::FixedSizeBinary(16), true),
                    Field::new("u", DataType::FixedSizeBinary(16), true),
                ]
                .into(),
            ),
            true,
        );
        let result = coerced_type_field(&target, &[&source]).unwrap();
        let DataType::Struct(fields) = result.data_type() else {
            return datafusion_common::internal_err!("expected struct");
        };
        assert!(!crate::uuid::is_uuid_field(&fields[0]));
        assert!(crate::uuid::is_uuid_field(&fields[1]));
        Ok(())
    }

    #[test]
    fn constructor_struct_alignment_falls_back_to_positions() -> Result<(), DataFusionError> {
        for (target_names, source_names, expected_uuid) in [
            (["u", "f"], ["u", "f"], [true, false]),
            (["f", "u"], ["u", "f"], [false, true]),
            (["u", "f"], ["u", "u"], [true, false]),
            (["u", "u"], ["u", "f"], [true, false]),
            (["u", "f"], ["x", "y"], [true, false]),
            (["u", "f"], ["f", "x"], [true, false]),
        ] {
            let source = Field::new(
                "source",
                DataType::Struct(
                    vec![
                        uuid_field("1").with_name(source_names[0]),
                        Field::new(source_names[1], DataType::FixedSizeBinary(16), true),
                    ]
                    .into(),
                ),
                true,
            );
            let target = Field::new(
                "target",
                DataType::Struct(
                    target_names
                        .map(|name| Field::new(name, DataType::FixedSizeBinary(16), false))
                        .to_vec()
                        .into(),
                ),
                false,
            );
            let result = coerced_type_field(&target, &[&source])?;
            let DataType::Struct(fields) = result.data_type() else {
                return datafusion_common::internal_err!("expected a struct");
            };
            assert_eq!(result.name(), target.name());
            assert!(!result.is_nullable());
            for ((field, name), expected_uuid) in fields.iter().zip(target_names).zip(expected_uuid)
            {
                assert_eq!(field.name(), name);
                assert!(!field.is_nullable());
                assert_eq!(crate::uuid::is_uuid_field(field), expected_uuid);
                assert_eq!(field.metadata().len(), usize::from(expected_uuid));
            }
        }
        Ok(())
    }

    #[test]
    fn constructor_keeps_extension_type_metadata_without_column_metadata() {
        let metadata = std::collections::HashMap::from([
            (
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "geoarrow.wkb".to_string(),
            ),
            (
                EXTENSION_TYPE_METADATA_KEY.to_string(),
                r#"{"edges":"spherical"}"#.to_string(),
            ),
            ("PARQUET:field_id".to_string(), "1".to_string()),
        ]);
        for (data_type, name) in [
            (DataType::Binary, "geoarrow.wkb"),
            (DataType::FixedSizeBinary(16), "other.extension"),
            (
                DataType::Struct(
                    vec![
                        Field::new("metadata", DataType::Binary, false),
                        Field::new("value", DataType::Binary, false),
                    ]
                    .into(),
                ),
                "parquet.variant",
            ),
        ] {
            let mut metadata = metadata.clone();
            metadata.insert(EXTENSION_TYPE_NAME_KEY.into(), name.into());
            let source = Field::new("source", data_type.clone(), true).with_metadata(metadata);
            let target = Field::new_list_field(data_type, true);
            let result = coerced_type_field(&target, &[&source]).unwrap();
            assert_eq!(result.extension_type_name(), Some(name));
            assert_eq!(
                result.extension_type_metadata(),
                source.extension_type_metadata()
            );
            assert!(!result.metadata().contains_key("PARQUET:field_id"));
        }
    }

    #[test]
    fn coerced_fields_metadata_merges_with_earlier_precedence() {
        let a = Field::new("a", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([
                ("k".to_string(), "v1".to_string()),
                ("only_a".to_string(), "a".to_string()),
            ]),
        );
        let b = Field::new("b", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([
                ("k".to_string(), "v2".to_string()),
                ("only_b".to_string(), "b".to_string()),
            ]),
        );
        let result = coerced_fields_metadata([&a, &b]).unwrap();
        assert_eq!(result.inner().get("k").map(String::as_str), Some("v1"));
        assert_eq!(result.inner().get("only_a").map(String::as_str), Some("a"));
        assert_eq!(result.inner().get("only_b").map(String::as_str), Some("b"));
    }

    #[test]
    fn coerced_fields_metadata_skips_null_typed_fields() {
        let null = Field::new("null", DataType::Null, true);
        let b = Field::new("b", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([("k".to_string(), "v".to_string())]),
        );
        let result = coerced_fields_metadata([&null, &b]).unwrap();
        assert_eq!(result.inner().get("k").map(String::as_str), Some("v"));
    }

    #[test]
    fn coerced_fields_metadata_empty_when_no_field_has_any() {
        let a = Field::new("a", DataType::Binary, true);
        let null = Field::new("null", DataType::Null, true);
        assert!(coerced_fields_metadata([&a, &null]).unwrap().is_empty());
    }

    #[test]
    fn coerced_fields_metadata_errors_on_differing_extension_names() {
        let a = Field::new("a", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "arrow.json".to_string(),
            )]),
        );
        let b = Field::new("b", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([(
                EXTENSION_TYPE_NAME_KEY.to_string(),
                "geoarrow.wkb".to_string(),
            )]),
        );
        let err = coerced_fields_metadata([&a, &b]).unwrap_err();
        assert!(err.to_string().contains("arrow.json"), "{err}");
        assert!(err.to_string().contains("geoarrow.wkb"), "{err}");
    }

    #[test]
    fn coerced_fields_metadata_keeps_extension_keys_paired() {
        // The extension metadata travels with the field that supplied the
        // extension name: byte-wise differences for the same name are
        // tolerated, and a bare extension name never picks up another
        // field's parameters.
        let a =
            Field::new("a", DataType::Binary, true).with_metadata(std::collections::HashMap::from(
                [(EXTENSION_TYPE_NAME_KEY.to_string(), "ext.type".to_string())],
            ));
        let b = Field::new("b", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([
                (EXTENSION_TYPE_NAME_KEY.to_string(), "ext.type".to_string()),
                (
                    EXTENSION_TYPE_METADATA_KEY.to_string(),
                    "{\"param\": 1}".to_string(),
                ),
            ]),
        );
        let result = coerced_fields_metadata([&a, &b]).unwrap();
        assert_eq!(
            result
                .inner()
                .get(EXTENSION_TYPE_NAME_KEY)
                .map(String::as_str),
            Some("ext.type")
        );
        // "a" supplied the extension name first and carried no parameters;
        // "b"'s parameters are not grafted onto it.
        assert_eq!(result.inner().get(EXTENSION_TYPE_METADATA_KEY), None);
    }

    #[test]
    fn type_metadata_keeps_only_type_keys() {
        use sail_common::spec::SPARK_METADATA_JSON_KEY;

        let field = Field::new("a", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([
                (EXTENSION_TYPE_NAME_KEY.to_string(), "ext.type".to_string()),
                (EXTENSION_TYPE_METADATA_KEY.to_string(), "{}".to_string()),
                (SAIL_SPARK_UDT_METADATA_KEY.to_string(), "udt".to_string()),
                (
                    SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    "interval".to_string(),
                ),
                (
                    SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                    "3".to_string(),
                ),
                (
                    SPARK_METADATA_JSON_KEY.to_string(),
                    "{\"comment\":\"c\"}".to_string(),
                ),
                ("PARQUET:field_id".to_string(), "1".to_string()),
                ("delta.columnMapping.id".to_string(), "1".to_string()),
            ]),
        );
        let result = type_metadata(&FieldMetadata::from(&field));
        let mut keys = result
            .inner()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                EXTENSION_TYPE_METADATA_KEY,
                EXTENSION_TYPE_NAME_KEY,
                SAIL_SPARK_INTERVAL_METADATA_KEY,
                SAIL_SPARK_UDT_METADATA_KEY,
                SPARK_TIME_PRECISION_METADATA_KEY,
            ]
        );
    }

    #[test]
    fn widest_interval_metadata_widens_the_range() {
        use sail_common::spec::{IntervalFieldType, IntervalUnit as SparkIntervalUnit};

        let interval = |start: IntervalFieldType, end: IntervalFieldType| {
            SparkIntervalMetadata::try_new(SparkIntervalUnit::YearMonth, Some(start), Some(end))
                .unwrap()
                .unwrap()
        };
        let field = |metadata: Option<SparkIntervalMetadata>| {
            let field = Field::new(
                "a",
                DataType::Interval(arrow_schema::IntervalUnit::YearMonth),
                true,
            );
            match metadata {
                Some(metadata) => field.with_metadata(std::collections::HashMap::from([(
                    SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata.to_json().unwrap(),
                )])),
                None => field,
            }
        };
        let year = interval(IntervalFieldType::Year, IntervalFieldType::Year);
        let month = interval(IntervalFieldType::Month, IntervalFieldType::Month);
        let null = ScalarValue::IntervalYearMonth(None);
        let untyped_null = Field::new("a", DataType::Null, true);
        let fields = [
            (field(Some(year)), None),
            (field(None), Some(&null)),
            (untyped_null, Some(&ScalarValue::Null)),
            (field(Some(month)), None),
        ];
        let widest = widest_interval_metadata(fields.iter().map(|(f, v)| (f, *v)))
            .unwrap()
            .unwrap();
        assert_eq!(
            SparkIntervalMetadata::from_json(&widest).unwrap(),
            interval(IntervalFieldType::Year, IntervalFieldType::Month)
        );
        // An interval value without the metadata has the default range.
        let fields = [(field(Some(year)), None), (field(None), None)];
        assert_eq!(
            widest_interval_metadata(fields.iter().map(|(f, v)| (f, *v))).unwrap(),
            None
        );
    }

    #[test]
    fn coerced_type_field_preserves_variant_and_opaque_storage() -> Result<(), DataFusionError> {
        use sail_common::spec::SPARK_METADATA_JSON_KEY;

        use crate::variant::{VariantType, is_marked_variant_storage_type, variant_metadata_field};

        let marked_variant_type = DataType::Struct(
            vec![
                variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let unmarked_variant_type = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let mut variant_with_ext =
            Field::new("v", marked_variant_type.clone(), true).with_extension_type(VariantType);
        variant_with_ext
            .metadata_mut()
            .insert("PARQUET:field_id", "1");
        variant_with_ext
            .metadata_mut()
            .insert(SPARK_METADATA_JSON_KEY, r#"{"comment":"c"}"#);

        // 1. Marked Variant target + Variant extension source keeps inner marker and
        //    top-level extension metadata while dropping column metadata.
        let target = Field::new("out", marked_variant_type.clone(), true);
        let result = coerced_type_field(&target, &[&variant_with_ext])?;
        assert_eq!(result.extension_type_name(), Some(VariantType::NAME));
        assert!(is_marked_variant_storage_type(result.data_type()));
        assert!(!result.metadata().contains_key("PARQUET:field_id"));
        assert!(!result.metadata().contains_key(SPARK_METADATA_JSON_KEY));

        // 2. Marked Variant without top-level extension still keeps inner "variant"="true".
        let marked_only = Field::new("v", marked_variant_type.clone(), true).with_metadata(
            std::collections::HashMap::from([("PARQUET:field_id".to_string(), "2".to_string())]),
        );
        let result = coerced_type_field(&target, &[&marked_only])?;
        assert!(is_marked_variant_storage_type(result.data_type()));
        assert!(result.metadata().is_empty());

        // 3. Unmarked Variant target restores inner "variant"="true" when source indicates Variant.
        let unmarked_target = Field::new("out", unmarked_variant_type.clone(), true);
        let null = Field::new("null", DataType::Null, true);
        for sources in [vec![&variant_with_ext, &null], vec![&null, &marked_only]] {
            let result = coerced_type_field(&unmarked_target, &sources)?;
            assert!(is_marked_variant_storage_type(result.data_type()));
        }

        // 4. Nested Variant inside List preserves both top-level extension and inner marker.
        let list_source = Field::new("xs", DataType::List(Arc::new(variant_with_ext)), true);
        let list_target = Field::new(
            "out",
            DataType::List(Arc::new(Field::new_list_field(unmarked_variant_type, true))),
            true,
        );
        let list_result = coerced_type_field(&list_target, &[&list_source])?;
        let DataType::List(item) = list_result.data_type() else {
            return datafusion_common::internal_err!("expected list");
        };
        assert_eq!(item.extension_type_name(), Some(VariantType::NAME));
        assert!(is_marked_variant_storage_type(item.data_type()));
        assert!(!item.metadata().contains_key("PARQUET:field_id"));

        // 5. Spark UDT with Struct storage keeps UDT metadata and leaves storage untouched.
        let udt_storage = DataType::Struct(
            vec![
                Field::new("type", DataType::Int8, false).with_metadata(
                    std::collections::HashMap::from([("internal".to_string(), "keep".to_string())]),
                ),
                Field::new("values", DataType::Binary, true),
            ]
            .into(),
        );
        let udt_source = Field::new("u", udt_storage.clone(), true).with_metadata(
            std::collections::HashMap::from([
                (
                    SAIL_SPARK_UDT_METADATA_KEY.to_string(),
                    "my.udt".to_string(),
                ),
                ("PARQUET:field_id".to_string(), "9".to_string()),
            ]),
        );
        let udt_target = Field::new("out", udt_storage.clone(), true);
        let udt_result = coerced_type_field(&udt_target, &[&udt_source])?;
        assert_eq!(
            udt_result
                .metadata()
                .get(SAIL_SPARK_UDT_METADATA_KEY)
                .map(String::as_str),
            Some("my.udt")
        );
        assert!(!udt_result.metadata().contains_key("PARQUET:field_id"));
        assert_eq!(udt_result.data_type(), &udt_storage);

        Ok(())
    }

    #[test]
    fn field_with_type_metadata_keeps_logical_metadata_and_strips_column_metadata() {
        use sail_common::spec::SPARK_METADATA_JSON_KEY;

        use crate::variant::{VariantType, is_marked_variant_storage_type, variant_metadata_field};

        let source = Field::new("src", DataType::Binary, true).with_metadata(
            std::collections::HashMap::from([
                (
                    EXTENSION_TYPE_NAME_KEY.to_string(),
                    "geoarrow.wkb".to_string(),
                ),
                (
                    EXTENSION_TYPE_METADATA_KEY.to_string(),
                    r#"{"crs":"SRID:0"}"#.to_string(),
                ),
                (SAIL_SPARK_UDT_METADATA_KEY.to_string(), "udt".to_string()),
                (
                    SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    "interval".to_string(),
                ),
                (
                    SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                    "3".to_string(),
                ),
                (
                    SPARK_METADATA_JSON_KEY.to_string(),
                    r#"{"comment":"column comment"}"#.to_string(),
                ),
                ("PARQUET:field_id".to_string(), "42".to_string()),
                ("delta.columnMapping.id".to_string(), "7".to_string()),
            ]),
        );
        let field = field_with_type_metadata("out", &source, false);
        assert_eq!(field.name(), "out");
        assert!(!field.is_nullable());
        assert_eq!(field.data_type(), &DataType::Binary);
        assert_eq!(field.metadata().len(), TYPE_METADATA_KEYS.len());
        for key in TYPE_METADATA_KEYS {
            assert_eq!(field.metadata().get(key), source.metadata().get(key));
        }
        assert!(!field.metadata().contains_key(SPARK_METADATA_JSON_KEY));
        assert!(!field.metadata().contains_key("PARQUET:field_id"));
        assert!(!field.metadata().contains_key("delta.columnMapping.id"));

        // Nested struct child metadata is preserved while top-level column metadata is stripped.
        let child_meta = std::collections::HashMap::from([(
            SPARK_METADATA_JSON_KEY.to_string(),
            r#"{"comment":"nested"}"#.to_string(),
        )]);
        let struct_type = DataType::Struct(
            vec![Field::new("a", DataType::Int32, true).with_metadata(child_meta)].into(),
        );
        let struct_source = Field::new("s", struct_type.clone(), true).with_metadata(
            std::collections::HashMap::from([
                (
                    SPARK_METADATA_JSON_KEY.to_string(),
                    r#"{"comment":"outer"}"#.to_string(),
                ),
                ("PARQUET:field_id".to_string(), "1".to_string()),
            ]),
        );
        let struct_field = field_with_type_metadata("res", &struct_source, true);
        assert!(struct_field.metadata().is_empty());
        assert_eq!(struct_field.data_type(), &struct_type);

        // Variant keeps both top-level extension and inner "variant"="true".
        let variant_type = DataType::Struct(
            vec![
                variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let mut variant_source =
            Field::new("v", variant_type, true).with_extension_type(VariantType);
        variant_source
            .metadata_mut()
            .insert(SPARK_METADATA_JSON_KEY, r#"{"comment":"v"}"#);
        let variant_field = field_with_type_metadata("out_v", &variant_source, true);
        assert_eq!(variant_field.extension_type_name(), Some(VariantType::NAME));
        assert!(
            !variant_field
                .metadata()
                .contains_key(SPARK_METADATA_JSON_KEY)
        );
        assert!(is_marked_variant_storage_type(variant_field.data_type()));
    }

    #[test]
    fn coerced_type_field_handles_union_and_run_end_encoded() -> Result<(), DataFusionError> {
        use arrow::datatypes::UnionMode;

        use crate::variant::{VariantType, is_marked_variant_storage_type, variant_metadata_field};

        let uuid = uuid_field("1").with_name("u");
        let variant_type = DataType::Struct(
            vec![
                variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let mut variant =
            Field::new("v", variant_type.clone(), true).with_extension_type(VariantType);
        variant.metadata_mut().insert("PARQUET:field_id", "2");
        let plain = Field::new("i", DataType::Int32, false).with_metadata(
            std::collections::HashMap::from([("PARQUET:field_id".to_string(), "3".to_string())]),
        );

        for mode in [UnionMode::Dense, UnionMode::Sparse] {
            let source_union = Field::new(
                "src_union",
                DataType::Union(
                    [
                        (7, Arc::new(uuid.clone())),
                        (3, Arc::new(variant.clone())),
                        (1, Arc::new(plain.clone())),
                    ]
                    .into_iter()
                    .collect(),
                    mode,
                ),
                false,
            );
            let target_union = Field::new(
                "out_union",
                DataType::Union(
                    [
                        (
                            7,
                            Arc::new(Field::new("u", DataType::FixedSizeBinary(16), true)),
                        ),
                        (3, Arc::new(Field::new("v", variant_type.clone(), true))),
                        (1, Arc::new(Field::new("i", DataType::Int32, false))),
                    ]
                    .into_iter()
                    .collect(),
                    mode,
                ),
                false,
            );
            let result = coerced_type_field(&target_union, &[&source_union])?;
            let DataType::Union(fields, actual_mode) = result.data_type() else {
                return datafusion_common::internal_err!("expected union");
            };
            assert_eq!(*actual_mode, mode);
            let by_id: BTreeMap<i8, &Field> = fields
                .iter()
                .map(|(id, field)| (id, field.as_ref()))
                .collect();
            let actual_uuid = by_id
                .get(&7)
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing union id 7"))?;
            assert!(crate::uuid::is_uuid_field(actual_uuid));
            assert!(!actual_uuid.metadata().contains_key("PARQUET:field_id"));
            let actual_variant = by_id
                .get(&3)
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing union id 3"))?;
            assert_eq!(
                actual_variant.extension_type_name(),
                Some(VariantType::NAME)
            );
            assert!(is_marked_variant_storage_type(actual_variant.data_type()));
            assert!(!actual_variant.metadata().contains_key("PARQUET:field_id"));
            let actual_plain = by_id
                .get(&1)
                .ok_or_else(|| datafusion_common::plan_datafusion_err!("missing union id 1"))?;
            assert!(actual_plain.metadata().is_empty());
        }

        // RunEndEncoded preserves run_ends and coerces values metadata (with UUID consensus).
        let run_ends = Arc::new(Field::new("run_ends", DataType::Int32, false));
        let ree_uuid = Field::new(
            "ree_uuid",
            DataType::RunEndEncoded(Arc::clone(&run_ends), Arc::new(uuid)),
            true,
        );
        let ree_fixed = Field::new(
            "ree_fixed",
            DataType::RunEndEncoded(
                Arc::clone(&run_ends),
                Arc::new(Field::new("u", DataType::FixedSizeBinary(16), true)),
            ),
            true,
        );
        let ree_target = Field::new(
            "out_ree",
            DataType::RunEndEncoded(
                Arc::clone(&run_ends),
                Arc::new(Field::new("values", DataType::FixedSizeBinary(16), true)),
            ),
            true,
        );
        let kept = coerced_type_field(&ree_target, &[&ree_uuid])?;
        let DataType::RunEndEncoded(actual_ends, actual_vals) = kept.data_type() else {
            return datafusion_common::internal_err!("expected run end encoded");
        };
        assert_eq!(actual_ends, &run_ends);
        assert!(crate::uuid::is_uuid_field(actual_vals));
        assert!(!actual_vals.metadata().contains_key("PARQUET:field_id"));

        let dropped = coerced_type_field(&ree_target, &[&ree_uuid, &ree_fixed])?;
        let DataType::RunEndEncoded(_, dropped_vals) = dropped.data_type() else {
            return datafusion_common::internal_err!("expected run end encoded");
        };
        assert!(!crate::uuid::is_uuid_field(dropped_vals));
        assert!(dropped_vals.metadata().is_empty());

        Ok(())
    }

    #[test]
    fn with_nested_nullability_preserves_variant_inner_nullability() -> Result<(), DataFusionError>
    {
        use crate::variant::{VariantType, variant_metadata_field};

        let non_null_marked_variant = DataType::Struct(
            vec![
                variant_metadata_field(DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let nullable_marked_variant = DataType::Struct(
            vec![
                variant_metadata_field(DataType::Binary, true),
                Field::new("value", DataType::Binary, true),
            ]
            .into(),
        );
        let non_null_unmarked_variant = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]
            .into(),
        );
        let nullable_unmarked_variant = DataType::Struct(
            vec![
                Field::new("metadata", DataType::Binary, true),
                Field::new("value", DataType::Binary, true),
            ]
            .into(),
        );

        // 1. Direct marked Variant storage struct is not mutated by nullable source fields.
        let direct =
            with_nested_nullability(non_null_marked_variant.clone(), &nullable_marked_variant);
        assert_eq!(direct, non_null_marked_variant);

        // 2. Variant fields inside a Struct widen outer nullability while keeping inner
        //    `metadata` and `value` non-nullable (both marked-only and extension-annotated).
        let target_struct = DataType::Struct(
            vec![
                Field::new("marked", non_null_marked_variant.clone(), false),
                Field::new("ext", non_null_unmarked_variant.clone(), false)
                    .with_extension_type(VariantType),
                Field::new("regular", DataType::Int32, false),
            ]
            .into(),
        );
        let source_struct = DataType::Struct(
            vec![
                Field::new("marked", nullable_marked_variant.clone(), true),
                Field::new("ext", nullable_unmarked_variant.clone(), true)
                    .with_extension_type(VariantType),
                Field::new("regular", DataType::Int32, true),
            ]
            .into(),
        );
        let merged = with_nested_nullability(target_struct, &source_struct);
        let DataType::Struct(fields) = merged else {
            return datafusion_common::internal_err!("expected struct");
        };
        assert!(fields[0].is_nullable());
        assert_eq!(fields[0].data_type(), &non_null_marked_variant);
        assert!(fields[1].is_nullable());
        assert_eq!(fields[1].data_type(), &non_null_unmarked_variant);
        assert!(fields[2].is_nullable());

        // 3. Variant element inside a List widens outer element nullability while keeping inner
        //    storage fields non-nullable.
        let target_list = DataType::List(Arc::new(
            Field::new_list_field(non_null_unmarked_variant.clone(), false)
                .with_extension_type(VariantType),
        ));
        let source_list = DataType::List(Arc::new(
            Field::new_list_field(nullable_unmarked_variant, true).with_extension_type(VariantType),
        ));
        let merged_list = with_nested_nullability(target_list, &source_list);
        let DataType::List(elem) = merged_list else {
            return datafusion_common::internal_err!("expected list");
        };
        assert!(elem.is_nullable());
        assert_eq!(elem.data_type(), &non_null_unmarked_variant);

        Ok(())
    }
}
