// SPDX-License-Identifier: Apache-2.0

mod mode;
mod options;
mod replace;

pub(crate) use crate::services::command::write::insert::normalize::mode::{
    resolve_dataframe_sink_mode, resolve_insert_overwrite_mode_from_analyzed,
};
pub(crate) use crate::services::command::write::insert::normalize::options::{
    NormalizedInsertOptions, find_option_ci, has_replace_matching_options,
    normalize_insert_options, parse_replace_on_expression, parse_replace_using_columns,
};
pub(crate) use crate::services::command::write::insert::normalize::replace::{
    AnalyzedReplaceOnContext, build_analyzed_replace_on, build_analyzed_replace_where,
    disambiguate_replace_on_condition,
};
