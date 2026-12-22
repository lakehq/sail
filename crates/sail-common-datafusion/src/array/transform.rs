// SPDX-License-Identifier: Apache-2.0

//! Thin Wave 1 compatibility pass-through re-exporting Arrow container/timestamp utilities from
//! [`crate::array::record_batch`]. Deleted in Wave 4 once all Wave 2–3 callers migrate.

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::Result;

pub use crate::array::record_batch::{
    TimestampShiftDirection, can_relabel_zero_copy, cast_timestamp_array_tz_and_unit_masked,
    cast_timestamp_relaxed_tz_euclid, cast_with_options_euclid, downscale_temporal_euclid,
    local_to_utc_ticks_array, mask_inactive_slots, prepare_list_values_and_offsets, relabel_array,
    relabel_array_data, relabel_array_timestamps, relabel_data_type_timestamps,
    relabel_field_timestamps, relabel_record_batch_timestamps, relabel_schema_timestamps,
    shift_timestamp_array_ticks, shift_timestamp_array_ticks_masked, time_unit_downscale_divisor,
    transform_arrow_array_with_fields, utc_to_local_ticks_array, visible_offset_slice,
};

/// Compatibility options struct forwarding to [`transform_arrow_array_with_fields`].
#[derive(Clone, Debug, Default)]
pub struct MapArrayOptions {
    pub cast_options: CastOptions<'static>,
    pub mask_inactive_slots: bool,
    pub mask_same_type: bool,
    pub match_struct_fields_by_name: bool,
}

impl MapArrayOptions {
    pub fn strict_masked() -> Self {
        Self {
            cast_options: CastOptions {
                safe: false,
                ..Default::default()
            },
            mask_inactive_slots: true,
            mask_same_type: false,
            match_struct_fields_by_name: false,
        }
    }
}

/// Thin Wave 1 compatibility shim (non-Spark reordered struct matching removed).
pub fn match_reordered_struct_fields(
    _source_fields: &[FieldRef],
    _target_fields: &[FieldRef],
) -> Option<Vec<usize>> {
    None
}

/// Thin Wave 1 compatibility shim (non-Spark reordered struct matching removed).
pub fn equals_datatype_aligned(lhs: &DataType, rhs: &DataType) -> bool {
    lhs.equals_datatype(rhs)
}

/// Thin Wave 1 compatibility alias for [`mask_inactive_slots`].
pub fn mask_primitive_inactive_slots(array: &ArrayRef, active: &NullBuffer) -> Result<ArrayRef> {
    mask_inactive_slots(array, active)
}

/// Thin Wave 1 compatibility wrapper forwarding to [`transform_arrow_array_with_fields`].
pub fn map_arrow_array<F>(
    array: &ArrayRef,
    target_field: &Field,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    let src_field = Field::new("item", array.data_type().clone(), true);
    transform_arrow_array_with_fields(
        array,
        &src_field,
        target_field,
        None,
        &options.cast_options,
        options.mask_inactive_slots,
        &mut |arr, _, tf, mask| leaf_fn(arr, tf, mask),
    )
}

/// Thin Wave 1 compatibility wrapper forwarding to [`transform_arrow_array_with_fields`].
pub fn map_arrow_array_with_fields<F>(
    array: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
    inherited_nulls: Option<&NullBuffer>,
    options: &MapArrayOptions,
    leaf_fn: &F,
) -> Result<ArrayRef>
where
    F: Fn(&ArrayRef, &Field, &Field, Option<&NullBuffer>) -> Result<Option<ArrayRef>>,
{
    transform_arrow_array_with_fields(
        array,
        source_field,
        target_field,
        inherited_nulls,
        &options.cast_options,
        options.mask_inactive_slots,
        &mut |arr, sf, tf, mask| leaf_fn(arr, sf, tf, mask),
    )
}
