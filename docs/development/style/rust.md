---
title: Rust
rank: 50
---

# Rust

This page documents implicit Rust coding conventions followed across the repository.

## Module and File Organization

- Separate distinct code blocks such as module declarations, `use` blocks, item definitions, and `impl` blocks with empty lines after formatting.
- Always use `mod.rs` for directory modules rather than placing a <code><SyntaxText raw="<name>'.rs'" /></code> file alongside a <code><SyntaxText raw="<name>'/'" /></code> directory.
- Start a feature module with <code><SyntaxText raw="<name>'/mod.rs'" /></code> when you expect it to grow into submodules, and keep leaf modules such as `error.rs` or `config.rs` as flat files.
- Avoid adding empty placeholder files ahead of time, keeping stub modules only when they are already wired into an active interface or pipeline.
- Split large files and large `impl` blocks across focused sibling submodules by responsibility (for example, separating accessors, builders, validation, and transformations), keeping `mod.rs` focused on core type definitions and module declarations.
- Co-locate trait implementations with the supporting logic that implements them so readers do not need to jump between files to follow one behavior.
- Organize items inside each file in top-down reading order: public types and constants first, primary inherent `impl` entry points next, then trait implementations, and finally private helpers in call order.
- Keep internal submodules private by default and narrow internal APIs to `pub(crate)` or `pub(super)` instead of exposing them unconditionally.
- Name workspace crates <code><SyntaxText raw="'sail-'<domain>" /></code> in kebab-case, inherit all workspace package metadata and `[lints] workspace = true` from the root `Cargo.toml`, centralize third-party dependency versions in root `[workspace.dependencies]`, group sibling path dependencies separately from external dependencies, use kebab-case for feature flags with <code><SyntaxText raw="'dep:'<crate>" /></code> optional dependencies, and respect crate dependency boundaries (for example, keeping DataFusion out of `sail-common` and placing shared DataFusion utilities in `sail-common-datafusion`).

## Imports, Re-exports, and Constants

- Avoid `pub use` re-exports in `lib.rs` so callers import types through explicit module paths.
  An intentional exception is a cohesive parent module (such as a core data model module) that re-exports the structs and enums of its submodules so downstream code can refer to that vocabulary through one module path.
- Always use <code><SyntaxText raw="'crate::'<path>" /></code> for internal imports rather than <code><SyntaxText raw="'super::'<path>" /></code>.
- Keep enum variants qualified at use sites instead of wildcard-importing them.
- Do not rename imported external structs or enums with library-prefixed aliases (such as adding a crate abbreviation before `Schema` or `Expr`).
  Keep original type names and qualify them by module path if two types share a name.
- Define string identifiers or constants shared across multiple crates in a common crate instead of duplicating literals.

## Naming Conventions

- Prefer complete words in public fields, enum variants, function names, and local variables rather than abbreviations, treating short conventional terms such as `Config` and `id` as complete words.
- Common standalone abbreviations such as `ctx`, `arg`, `args`, `expr`, and `config` are acceptable in local scopes when used consistently, alongside single-letter loop indices (`i`).
  Never mix an abbreviation and its full word within the same scope (such as `arg` and `argument` in the same function), and do not combine an abbreviation with other words when multiple variables represent related concepts (use complete words such as `left_expression` and `right_expression`, or `left`, `right`, and `child_schema`, rather than compound abbreviations or shorthands such as `lhs` and `rhs`).
- Avoid less common abbreviations such as `rel` for relation.
- Prefer shadowing with `let` when transforming a value through sequential steps instead of introducing numbered or <code><SyntaxText raw="'new_'<name>" /></code> variable names.
- Name a single ID parameter `id` when the entity is already clear from the receiver or function name, and qualify it as <code><SyntaxText raw="<entity>'_id'" /></code> when multiple IDs appear or the entity is not obvious.
- Start every boolean predicate with `is_`, `are_`, or `has_`, and use plain singular and plural names for single-item and collection helpers instead of inserting `_one_`.
- Use bare nouns for O(1) indexed or keyed lookups returning `Option`, <code><SyntaxText raw="'require_'<name>" /></code> for lookups returning `Result`, <code><SyntaxText raw="'find_'<name>" /></code> for linear or predicate searches (instead of <code><SyntaxText raw="'lookup_'<name>" /></code>), and `get` only on simple single-entity collection wrappers.
- Use <code><SyntaxText raw="'add_'<name>" /></code> when inserting into arenas or tables (<code><SyntaxText raw="'intern_'<name>" /></code> when deduplicating symbols), and use a consistent <code><SyntaxText raw="<name>'_owned'" /></code> suffix for owned and borrowed method pairs.
- Use `new` for infallible constructors, `try_new` for fallible constructors, <code><SyntaxText raw="'to_'<name>" /></code> and <code><SyntaxText raw="'from_'<name>" /></code> for isomorphic conversions, <code><SyntaxText raw="'translate_'<name>" /></code> when translating between representations, <code><SyntaxText raw="'build_'<name>" /></code> when constructing complex runtime objects, and <code><SyntaxText raw="'with_'<field>" /></code> (taking `mut self` and returning `Self`) for fluent builders.
- Avoid using the term `lower` in module, type, function, or variable names when describing representation transforms, preferring `translate` or a more specific domain verb instead.
- Name physical plan nodes implementing `ExecutionPlan` as <code><SyntaxText raw="<Name>'Exec'" /></code>, logical plan nodes implementing `UserDefinedLogicalNodeCore` as <code><SyntaxText raw="<Name>'Node'" /></code>, optimizer and analyzer rules with verb-phrase `PascalCase` without a `Rule` suffix (`EliminateSorts`, `TypeCoercion`), Python UDF wrappers as <code><SyntaxText raw="'PySpark'<Name>'UDF'" /></code>, configuration and builder structs as <code><SyntaxText raw="<Name>('Config'|'Options'|'Builder')" /></code>, actor and RPC components as <code><SyntaxText raw="<Name>('Actor'|'Handle'|'Event'|'Service'|'Client'|'Server')" /></code>, and codec helpers as <code><SyntaxText raw="'try_'('encode'|'decode')'_'<name>" /></code>.

## Error Handling

- Give each crate that owns a domain boundary its own `#[derive(Debug, thiserror::Error)]` enum named <code><SyntaxText raw="<Domain>'Error'" /></code> paired with a result alias <code><SyntaxText raw="<Domain>'Result<T>'" /></code> in `src/error.rs` so errors from different layers can be imported together without colliding.
  See `crates/sail-common/src/error.rs` and `crates/sail-spark-connect/src/error.rs` for examples.
- Use lowercase prefixes for internal error messages (such as `"missing argument: {0}"`, `"invalid argument: {0}"`, `"not supported: {0}"`, and `"internal error: {0}"`) and provide ergonomic `impl Into<String>` helper constructors such as `missing`, `invalid`, `unsupported`, `internal`, and `todo`.
  Match the Spark error text for user-facing Spark errors.
- Use `#[from]` to wrap external error types (`DataFusionError`, `ArrowError`, `std::io::Error`, and `tonic::Status`), and write manual `From` implementations across Sail crate boundaries to map or flatten variants rather than nesting error wrappers.
- Return an explicit error such as `PlanError::todo` or `not_impl_err!` for unimplemented code paths rather than panicking.
- Prefer helper traits such as `ItemTaker` (`one`, `two`, `three`, and `at_least_one` in `crates/sail-common-datafusion/src/utils/items.rs`) and `ProtoFieldExt::required` (in `crates/sail-spark-connect/src/error.rs`) instead of manual slice indexing or repetitive `Option` matching.

## Implementation Style

- Attach private helpers that share pass or operation state as methods on the struct holding that state rather than repeating the same arguments across free functions.
- Group repeated read-only arguments into a small private context struct to avoid long parameter lists, and pass primary mutable state (such as a shared arena or container) as an explicit method parameter rather than storing a `&mut` reference inside the helper struct.
- Prefer flat control flow using `let ... else` guard clauses and `&& let` chains for early returns, reserving `match` for multi-arm branching.
- Rely on local type inference whenever the type is clear, annotating locals only when disambiguation is needed.
- Return newly built collections by default, and use `&mut Vec<T>` output parameters only when appending into a shared buffer across iterations or traversal stacks.
- Use `educe::Educe` when only selected fields need custom derive behavior rather than writing full manual trait implementations.
- Annotate public <code><SyntaxText raw="<Name>'Options'" /></code> structs with `#[readonly::make]` so callers can read fields directly while mutations stay encapsulated in builder methods inside the defining module, as in `crates/sail-session/src/session_manager/actor/options.rs`.
- Share immutable plans, expressions, schemas, and session extensions through `Arc<T>` or `Arc<dyn Trait>`.
- Use `#[async_trait::async_trait]` only for object-safe (`dyn`) async traits such as `CatalogProvider`, `TableProvider`, and `DataSource`, and use native `impl Future<Output = ...> + Send` return types for non-`dyn` generic traits such as `Actor` and `Mailbox` in `crates/sail-common/src/actor.rs`.
- Seal public traits that should not be implemented outside the defining crate with a private `Sealed` supertrait, as shown in `crates/sail-common/src/actor.rs`.
- Replace repetitive unit structs, uniform newtype wrappers, or Arrow primitive-type dispatch with a parameterized struct or a small module-local `macro_rules!` macro when doing so removes boilerplate cleanly.

## Domain-Specific Patterns

### DataFusion

- Return `datafusion_common::Result<T>` from DataFusion trait implementations (`ExecutionPlan`, `ScalarUDFImpl`, `OptimizerRule`, `UserDefinedLogicalNodeCore`, and `TableProvider`) and construct errors with `plan_err!`, `exec_err!`, `internal_err!`, `not_impl_err!`, and their `*_datafusion_err!` counterparts.
- Wrap structured custom errors that must cross a DataFusion or RPC boundary in `DataFusionError::External(Box::new(...))`.
- Attach and look up Sail services through `SessionExtension` and `SessionExtensionAccessor::extension` in `crates/sail-common-datafusion/src/extension.rs`.
- Use `educe::Educe` to skip `DFSchemaRef` fields when deriving `PartialOrd` on custom logical plan nodes, as in `crates/sail-logical-plan/src/merge.rs`.

### Distributed Execution

- Register every new `ScalarUDF`, `AggregateUDF`, `WindowUDF`, `HigherOrderUDF`, `PhysicalExpr`, or `ExecutionPlan` for distributed execution in `crates/sail-execution/src/proto/codec.rs` and update the companion encoder, decoder, and converter modules when required.

### Async Runtimes

- Separate async work across the two Tokio runtimes managed by `RuntimeHandle` in `crates/sail-common/src/runtime.rs`, running RPC servers, actors, heartbeats, shutdown handling, catalog and object-store I/O, and shuffle transport on `primary`, and running DataFusion planning, query execution, Arrow and Flight codecs, and Python UDF execution on `compute`.
- Cross runtime boundaries through `HandleExt` helpers (`run`, `spawn_abortable`, `spawn_detached`, and `spawn_stream`) so cancellation semantics remain explicit.

### Actor Model

- Own child tasks through `JoinSet` in actors implementing `sail_common::actor::Actor`.
- Offload non-sequential async work via `ActorContext::spawn` so the mailbox loop is never blocked.

### Logging and Tracing

- Use the `log` crate (`log::trace!`, `log::debug!`, `log::info!`, `log::warn!`, and `log::error!`) for application logging, which `crates/sail-telemetry/src/telemetry.rs` routes to `env_logger`, OpenTelemetry logs, and active span events.
- Use `fastrace` (`fastrace::Span`, `#[fastrace::trace]`, and `FutureExt::in_span`) for distributed tracing spans.
- Do not use the `tracing` crate for application logging, as it is reserved solely for suppressing verbose AWS SDK diagnostics.

### Lean-Extracted Crates

- Declare `#![no_std]` with `extern crate alloc` in crates targeted for formal verification with [Lean](../recipes/lean-verification) to prevent accidental `std` I/O or non-deterministic collections from entering verified code.
- Use explicit `for` loops in extracted crates rather than iterator combinator chains, while non-extracted `std` crates can use iterator combinators (`map`, `filter`, `try_collect`) freely whenever they read better.
- Keep Lean-compatible Rust patterns unadorned when they are already clean Rust, adding a brief comment only when a workaround would otherwise look surprising to a Rust reader.
- Keep defensive `Result` checks for user errors, untrusted boundary inputs, and capacity limits, and keep internal invariant checks until panic-freedom proofs exist for that code.
  If proved-unreachable checks are later simplified into panics, use only unformatted panics (`unreachable!()`, `.unwrap()`, or direct indexing) so formatting code is not pulled into extraction.

## Testing

- Reserve Rust tests for internal utilities, parsers, codecs, optimizers, and storage internals whose inputs and outputs are easy to construct and verify in Rust, and verify SQL semantics, query execution, and Arrow data through BDD or Python tests instead.
- Prefer crate-level integration tests in <code><SyntaxText raw="'tests/'<name>'.rs'" /></code> over inline `#[cfg(test)]` modules in `src/`, especially in crates extracted to Lean, and omit redundant `_tests` suffixes from integration test filenames.
- Return `Result<()>` or a crate result alias such as `TestResult` from `#[test]` and `#[tokio::test]` functions so test bodies propagate errors with `?`.
- Scope `#[expect(clippy::unwrap_used, clippy::expect_used, clippy::panic)]` to the test module or function when test helpers require assertions or unwraps rather than suppressing crate-wide.
- Do not edit JSON gold data files manually.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
