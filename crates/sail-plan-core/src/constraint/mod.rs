// SPDX-License-Identifier: Apache-2.0

pub mod binding;
pub mod exchanges;
pub mod fragment;
pub mod strategies;
pub mod syntax;
pub mod typing;

/// Entry constraint validating frontend syntax and rejecting injected runtime state.
pub struct InputSyntaxValid;

/// All surface syntax, including wildcards and aliases, has been desugared.
pub struct Desugared;

/// Each column refers to a visible input or lexical binding.
pub struct ColumnsResolved;

/// Each remaining call has a definition, canonical arguments, and explicit coercions.
pub struct FunctionsResolved;

/// Fields, schemas, nullability, collation, and metadata agree.
pub struct WellTyped;

/// No outer references or unresolved subqueries remain.
pub struct Decorrelated;

/// Scans have valid sources, snapshot decisions, and read specifications.
pub struct SourcesPrepared;

/// Commands, writes, checkpoints, and barriers declare their dependencies and execution policies.
pub struct EffectsPlanned;

/// Batch and flow inputs match their consumers with explicit conversions.
pub struct DomainsConsistent;

/// Every required strategy and state layout is locally legal.
pub struct PhysicalStrategiesSelected;

/// Inputs meet ordering, distribution, and alignment requirements.
pub struct PhysicalRequirementsMet;

/// Exchange endpoints agree on routing, placement, sharing, blocking, and limits.
pub struct ExchangesValid;

/// Every physical reference identifies the correct input index, position, and field.
pub struct ColumnSlotsBound;
