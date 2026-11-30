// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use datafusion::functions_window::cume_dist::{CumeDist, cume_dist_udwf};
use datafusion::functions_window::lead_lag::{WindowShift, lag_udwf, lead_udwf};
use datafusion::functions_window::nth_value::{
    NthValue, first_value_udwf, last_value_udwf, nth_value_udwf,
};
use datafusion::functions_window::rank::{dense_rank_udwf, percent_rank_udwf, rank_udwf};
use datafusion::functions_window::row_number::{RowNumber, row_number_udwf};
use datafusion::logical_expr::WindowUDF;
use prost::Message;
use sail_function::window::{FirstLastValue, FirstLastValueKind, Ntile};

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::ExtendedWindowUdf;
use crate::plan::r#gen::extended_window_udf::UdwfKind;

impl RemoteExecutionCodec {
    pub(super) fn decode_window_udf(&self, name: &str, buf: &[u8]) -> Result<Arc<WindowUDF>> {
        let udwf = ExtendedWindowUdf::decode(buf)
            .map_err(|e| plan_datafusion_err!("failed to decode udwf: {e}"))?;
        let ExtendedWindowUdf { udwf_kind } = udwf;
        match udwf_kind {
            Some(UdwfKind::Standard(r#gen::StandardUdwf {})) => match name {
                "cume_dist" => Ok(cume_dist_udwf()),
                "dense_rank" => Ok(dense_rank_udwf()),
                "first" | "first_value" => Ok(first_value_udwf()),
                "lag" => Ok(lag_udwf()),
                "last" | "last_value" => Ok(last_value_udwf()),
                "lead" => Ok(lead_udwf()),
                "nth_value" => Ok(nth_value_udwf()),
                "ntile" => Ok(Arc::new(WindowUDF::from(Ntile::new()))),
                "rank" => Ok(rank_udwf()),
                "row_number" => Ok(row_number_udwf()),
                "percent_rank" => Ok(percent_rank_udwf()),
                _ => plan_err!("Could not find Window Function: {name}"),
            },
            Some(UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first,
                ignore_nulls,
            })) => {
                let fun = if first {
                    FirstLastValue::first(ignore_nulls)
                } else {
                    FirstLastValue::last(ignore_nulls)
                };
                Ok(Arc::new(WindowUDF::from(fun)))
            }
            None => plan_err!("ExtendedWindowUdf: no UDWF found for {name}"),
        }
    }

    pub(super) fn encode_window_udf(&self, node: &WindowUDF, buf: &mut Vec<u8>) -> Result<()> {
        let udwf_kind = if let Some(func) = node.inner().downcast_ref::<FirstLastValue>() {
            UdwfKind::SparkFirstLastValue(r#gen::SparkFirstLastValueUdwf {
                first: matches!(func.kind(), FirstLastValueKind::First),
                ignore_nulls: func.ignore_nulls(),
            })
        } else if node.inner().is::<Ntile>()
            || node.inner().is::<CumeDist>()
            // Rank::new accepts custom names. Matching every Rank by type would bypass
            // the function registry and send unknown names to the built-in decoder.
            // Keep rank, dense_rank, and percent_rank covered by the name checks below.
            // || node.inner().is::<Rank>()
            // NthValue implements first_value, last_value, and nth_value.
            || node.inner().is::<NthValue>()
            // WindowShift implements lag and lead.
            || node.inner().is::<WindowShift>()
            || node.inner().is::<RowNumber>()
            || matches!(
            // Keep name matching as a fallback if upstream splits these into separate implementations.
            node.name(),
            "cume_dist"
                | "dense_rank"
                | "first"
                | "first_value"
                | "lag"
                | "last"
                | "last_value"
                | "lead"
                | "nth_value"
                | "rank"
                | "row_number"
                | "percent_rank"
        ) {
            UdwfKind::Standard(r#gen::StandardUdwf {})
        } else {
            return Ok(());
        };
        let node = ExtendedWindowUdf {
            udwf_kind: Some(udwf_kind),
        };
        node.encode(buf)
            .map_err(|e| plan_datafusion_err!("failed to encode udwf: {e}"))
    }
}
