// SPDX-License-Identifier: Apache-2.0

mod bind_columns;
mod check_domains;
mod command;
mod enforce_requirements;
mod import_scan_reads;
mod select_strategies;
mod validate_exchanges;

pub use crate::physical::bind_columns::BindColumns;
pub use crate::physical::check_domains::CheckDomains;
pub use crate::physical::command::PlanEffects;
pub use crate::physical::enforce_requirements::EnforcePhysicalRequirements;
pub use crate::physical::import_scan_reads::{
    FilterPushdownStatus, ImportScanReads, ScanReadCandidate, ScanReadDecision,
    collect_scan_read_candidates,
};
pub use crate::physical::select_strategies::SelectPhysicalStrategies;
pub use crate::physical::validate_exchanges::ValidateExchanges;
