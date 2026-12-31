// SPDX-License-Identifier: Apache-2.0

mod options;
mod replace_on;
mod sink_mode;

pub(crate) use options::{find_option_ci, has_replace_matching_options, normalize_insert_options};
pub(crate) use replace_on::{
    AnalyzedReplaceOnContext, build_analyzed_replace_on, build_analyzed_replace_where,
    disambiguate_replace_on_condition,
};
pub(crate) use sink_mode::{
    resolve_dataframe_sink_mode, resolve_insert_overwrite_mode_from_analyzed,
};
