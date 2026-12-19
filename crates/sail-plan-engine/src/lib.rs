// SPDX-License-Identifier: Apache-2.0

#![no_std]

extern crate alloc;

mod computation;
pub mod runtime;
pub mod schedule;

pub use sail_plan_analyzer::analysis::source::ExternalSourceDescription;
pub use sail_plan_core::rule::Initial;
pub use sail_plan_optimizer::physical::reads::FilterPushdownStatus;
pub use schedule::{
    AnalyzedPlan, Continuation, DispatchPlan, PlanningOperation, PlanningOutput, PlanningStep,
    resume, start,
};
