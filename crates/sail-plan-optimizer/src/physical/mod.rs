// SPDX-License-Identifier: Apache-2.0

mod bind_columns;
mod command;
mod enforcement;
mod reads;
mod strategies;
mod streaming;

pub use crate::physical::bind_columns::BindColumns;
pub use crate::physical::command::PlanEffects;
pub use crate::physical::enforcement::{EnforcePhysicalRequirements, ValidateExchanges};
pub use crate::physical::reads::{
    FilterPushdownStatus, ImportScanReads, ScanReadCandidate, ScanReadDecision,
    collect_scan_read_candidates,
};
pub use crate::physical::strategies::SelectPhysicalStrategies;
pub use crate::physical::streaming::CheckDomains;
