---
title: Unified Query Plan Design
rank: 3
---

# Unified Query Plan Design

This proposal gives Sail one plan representation from SQL or Spark Connect input to distributed tasks.
Code links in this document reference [Sail v0.8.0](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7) and DataFusion 56.
Migration milestones target compatibility with the latest `main` branch and catch up whenever the existing planner is updated.
The Rust examples sketch the proposed interfaces. The verification section describes work still to do.

In the [current planner](/concepts/query-planning/), Sail translates a [query specification](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/plan.rs) into a DataFusion logical plan.
The [session planner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs) builds a physical plan. Local execution can run that plan directly.
In cluster mode, the [job planner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/planner.rs) rewrites it again before splitting it into stages.
Some decisions depend on information spread across these representations.
For example, the job planner must decide whether tasks can safely recompute a join input or need to read one materialized result.

The proposal keeps those decisions in a Sail `PlanGraph`.
Analysis assigns column identities. Logical planning lowers subqueries and rewrites the query while preserving its meaning.
Physical planning plans reads, formats, and algorithms and makes data movement explicit.
The scheduler cuts the graph at exchanges. Only task execution builds a DataFusion `ExecutionPlan`.

## A Query Walkthrough

Consider a self-join that gives both result columns the same name.

```sql
SELECT l.k AS k, r.k AS k
FROM t AS l JOIN t AS r ON l.k = r.k
WHERE l.v > 0
ORDER BY l.k
LIMIT 2 OFFSET 1
```

Suppose `t` has columns `k` and `v`, with keys `[1, 1, 2]` and all values of `v` positive.
Each of the two rows with key `1` matches both rows with that key on the other side.
The sorted join produces four `(1, 1)` rows and one `(2, 2)` row. The query skips one row and returns two `(1, 1)` rows.

1. **Analyze.** Both scans share the same table version and source schema `[k, v]`.
   The analyzer assigns each scan its own relation schema with distinct bindings, `[k#1, v#2]` on the left and `[k#3, v#4]` on the right.
   The join compares `#1` with `#3`. The projection produces `[k#5 ← #1, k#6 ← #3]`, so the sort can refer to `#5` even though both columns display as `k`.
2. **Optimize.** The optimizer moves `l.v > 0` to the left input and drops the unused `#4` on the right. It keeps all matching pairs.
3. **Prepare reads.** Row-group statistics may rule out entire groups without proving that every remaining row satisfies `v > 0`.
   The left scan keeps `#2` until the filter has run. The right scan needs only `#3`.
4. **Plan execution.** One legal plan shuffles both inputs by key for a partitioned hash join.
   Each partition can return its first three sorted rows. After an ordered merge, a global limit skips one row and takes two.
   Skipping a row in every partition could discard rows that belong in the result.
5. **Bind and dispatch.** Both join keys now occupy slot 0, each on a different input.
   The scheduler sends each task its [fragment](#from-exchanges-to-jobgraph) and the bindings it needs to run.

Three distinctions make this possible. A column has an identity independent of its name and position.
A scan owns its read decisions even when it shares a snapshot with another scan.
A global ordering requirement survives the choice of a local sorting algorithm.

## Architecture

A **rule** transforms a graph synchronously. A **schedule** composes rules and can pause for external work.
The engine owns the schedule, the service performs I/O, and the backend holds live resources.
This split lets the same planning code run against recorded answers in tests.

| Proposed crate        | Responsibility                                                                                        |
| --------------------- | ----------------------------------------------------------------------------------------------------- |
| `sail-plan-core`      | Graph, constraints, rule contracts, property checks, fragment extraction, and reference evaluation    |
| `sail-plan-macros`    | Generate rule contracts from `#[rule]` declarations                                                   |
| `sail-plan-analyzer`  | Resolve names, functions, scopes, types, and commands                                                 |
| `sail-plan-optimizer` | Lower subqueries, rewrite relations, plan reads and formats, select strategies, and validate rewrites |
| `sail-plan-engine`    | Track rule guarantees, run schedules, and suspend or resume planning                                  |
| `sail-plan-service`   | Expose async APIs, fulfill requests, manage caches, and coordinate execution                          |
| `sail-plan-backend`   | Admit plans, manage leases, bind kernels, and build task-local DataFusion plans                       |
| `sail-plan-function`  | Register primitive contracts and matching kernel factories                                            |

The diagram and dependency table show the target architecture after [migration](#migration-and-acceptance).
Arrows point from each planner crate to its direct dependencies. Dashed arrows mark compile-time dependencies.

<SvgDiagram :svg="data['crate-dependencies.dot']" />

The engine uses the analyzer and optimizer independently. Both share the core and macros.
The service connects the engine to the catalog, format providers, and backend.
Keep I/O, live handles, and cost estimation outside the code targeted for [Lean extraction](#lean-extraction).

The existing `sail-execution` crate builds the job graph, schedules tasks, and handles transport.
It needs the core and backend interfaces to run a fragment. A worker can therefore run without invoking the analyzer or optimizer.
The [CLI](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-cli/src/runner.rs) selects the process role. Server and worker processes must register compatible versions of the primitives used by the plan.

`sail-session` initializes one immutable `FunctionPrimitiveRegistry` per process. Local workers can share the server registry.

::: details Crate dependencies, including external libraries

| Consumer                            | Direct dependencies                                                                                     |
| ----------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `sail-spark-connect`, `sail-flight` | `sail-session`, `sail-plan-service`                                                                     |
| `sail-session`                      | `sail-plan-service`, `sail-plan-function`, `sail-plan-backend`, `sail-execution`, formats               |
| `sail-plan-service`                 | `sail-plan-engine`, `sail-plan-backend`, `sail-plan-core`, `sail-sql-analyzer`, `sail-catalog`, formats |
| `sail-plan-engine`                  | `sail-plan-core`, `sail-plan-analyzer`, `sail-plan-optimizer`                                           |
| `sail-plan-analyzer`                | `sail-plan-core`, `sail-plan-macros` (compile time)                                                     |
| `sail-plan-optimizer`               | `sail-plan-core`, `sail-plan-macros` (compile time)                                                     |
| `sail-execution`                    | `sail-plan-backend`, `sail-plan-core`                                                                   |
| formats, `sail-physical-plan`       | `sail-plan-backend`, `sail-common-datafusion`, `sail-plan-core`                                         |
| `sail-plan-backend`                 | `sail-plan-core`, `sail-common-datafusion`, Arrow, kernel APIs                                          |
| `sail-plan-function`                | `sail-plan-core`, `sail-plan-backend`, `sail-function`, `sail-python-udf`, Arrow, DataFusion            |
| `sail-catalog`, `sail-sql-analyzer` | `sail-plan-core`                                                                                        |
| `sail-plan-core`                    | Rust `core` and `alloc`                                                                                 |
| `sail-plan-macros`                  | Proc-macro parsing and quoting libraries                                                                |

:::

::: details Module layout

Use `mod.rs` for directory modules. Keep construction, validation, and interpretation separate.
For example, the core defines joins in `graph/relation/join.rs` and checks their strategies in `constraint/strategies.rs`.
The optimizer selects a strategy in `physical/join_strategy.rs` and enforces properties in `physical/enforcement.rs`.
The backend instantiates it in `kernel/join.rs`.

| Crate                 | Modules                                                                                                                                              |
| --------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `sail-plan-core`      | `graph/` (including `resources/` and `fragment.rs`), `error.rs`, `rule/`, `constraint/`, `boundary/`, `properties/`, `rewrite/`, `evaluation/`       |
| `sail-plan-macros`    | `parse.rs` and `expand.rs`                                                                                                                           |
| `sail-plan-analyzer`  | `analysis/`, including the function resolver registry                                                                                                |
| `sail-plan-function`  | `registry/` and one module per function family, including `scalar/`, `aggregate/`, and `window/`                                                     |
| `sail-plan-optimizer` | `logical/`, `physical/` (including reads, formats, streaming, `join_reorder/`, and `scan_partitions.rs`), and `statistics/`                          |
| `sail-plan-engine`    | Private `computation/` for composition, `runtime/` for batches, IDs, and budgets, and `schedule/` for typed plans, worklists, feedback, and dispatch |
| `sail-plan-service`   | `compile.rs`, `execute.rs`, `explain.rs`, `config.rs`, `error.rs`, `diagnostics.rs`, `services/`, and temporary `migration/` adapters                |
| `sail-plan-backend`   | `error.rs`, `job.rs` (`JobRunner` and `JobService`), `admission/`, `datafusion.rs`, `registry/`, `arrow/`, and `kernel/`                             |
| `sail-execution`      | `job_graph/` for scheduling and exchanges, `proto/` for fragment and payload codecs                                                                  |

Use _plan_ for a relation or command and _graph_ for its storage. Avoid “IR” in code and diagnostics.
Spell out domain names such as `Expression` and `Attribute`. Reserve `Id` for identity types and `Identifier` for SQL names.
Keep protocol spellings and legacy names in their adapters.
Name operators by operation (`Join`), strategies by algorithm (`JoinStrategy::Hash`), rules by transformation (`select_join_strategy`), and predicates by fact (`can_share`).

Keep extractable code first-order with closed enums, checked indices, explicit state, and bounded loops.
Isolate dynamic dispatch, serialization, formatting, async work, and floating-point cost calculations in adapters.

:::

## Plan Graph

A graph owns a plan root and indexed collections (arenas) of relations, commands, expressions, types, values, symbols, and resources.
A relation root returns rows. `Relation.schema` resolves to a `RelationSchema` that binds each column to an `AttributeId`.
`Command.schema` resolves to the client-facing result `Schema`, even when the command returns no rows.
If a relation uses the command result as input, it assigns a fresh `AttributeId` to each field.

`CommandKind` records the input edges. For example, `EXPLAIN` references the plan being explained, and a write references the relation to write.
The command also declares its [preconditions and effects](#formats-and-commands), including the publication policy for a write.

::: details Graph storage and root selection

```rust
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RelationId(pub(super) u32);

pub enum PlanRoot {
    Relation(RelationId),
    Command(CommandId),
}

pub struct PlanGraph {
    root: PlanRoot,
    context: PlanContext,
    symbols: SymbolTable,
    types: Vec<DataType>,
    values: ValueStore,
    expressions: Vec<Expression>,
    relations: Vec<Relation>,
    commands: Vec<Command>,
    resources: PlanResources,
}

pub struct Relation {
    kind: RelationKind,
    schema: Deferred<RelationSchema>,
    origin: Origin,
}

pub struct Command {
    kind: CommandKind,
    schema: Deferred<Schema>,
    origin: Origin,
    // Preconditions and effects omitted.
}

pub struct Expression {
    kind: ExpressionKind,
    field: Deferred<Field>,
    properties: Deferred<ExpressionProperties>,
    origin: Origin,
}

pub struct Field {
    pub name: SymbolId,
    pub data_type: DataTypeId,
    pub nullable: bool,
    pub metadata: Metadata,
}

pub struct Schema {
    pub fields: Vec<Field>,
    pub metadata: Metadata,
}

pub struct Attribute {
    pub id: AttributeId,
    pub field: Field,
}

pub struct RelationSchema {
    pub attributes: Vec<Attribute>,
    pub metadata: Metadata,
}

pub enum Deferred<T, U = ()> {
    Pending(U),
    Ready(T),
}

pub enum ColumnReference {
    Unresolved(UnresolvedColumn),
    Resolved(AttributeId),
    Bound { attribute: AttributeId, slot: InputSlot },
}

pub struct InputSlot {
    input: InputIndex,
    position: u32,
}
```

Start from a valid leaf such as `PlanGraph::from_scan`, `Values`, or a leaf command.
Relation operator methods accept explicit input IDs in input order and return `PlanResult<RelationId>`.
`prepare_relation` checks edges and limits before the append reserves space.
Adding an expression, type, value, or resource leaves the root unchanged.
Use `select_relation_root` or its command counterpart to restore an enclosing root after constructing a subquery.
Existing indices survive suspension and remain valid until compaction.

:::

### Identity and Scope

A `Schema` describes an ordered list of fields and carries schema-level metadata. It has no column bindings.
A `RelationSchema` lists the attributes of a relation in column order. Each `Attribute` pairs a field with its binding identity.
In the [self-join](#a-query-walkthrough), the two scans share a `Schema` but have distinct `RelationSchema` values.

`Field.metadata` describes one field. `Schema.metadata` and `RelationSchema.metadata` describe the collection as a whole.
Removing binding IDs from a `RelationSchema` yields a `Schema` with the same field order and both levels of metadata.
Filters and rename-only projections preserve both levels.
When an operator combines inputs or derives new fields, its contract specifies how to propagate metadata at each level.

| Identity                                                                       | Meaning                                                                                            |
| ------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------- |
| `RelationId`, `CommandId`, `ExpressionId`, `DataTypeId`, `ValueId`, `SymbolId` | Checked `u32` positions within one graph. Compare decoded content across graphs.                   |
| `AttributeId`                                                                  | A column binding. IDs are unique within a `RelationSchema`, while display names may repeat.        |
| `SiteId`                                                                       | An occurrence in the plan tracked across rewrites. Duplicating a computation creates a fresh site. |
| `CteId`, `SubqueryId`, `LambdaId`                                              | Lexical bindings for common table expressions (CTEs), subquery results, and lambdas                |
| Connect `plan_id`                                                              | A DataFrame reference interpreted in the scope supplied by the client                              |
| `SourceId`, `SnapshotId`, `FunctionId`                                         | Local indices into `PlanResources`                                                                 |
| `SourceKey`, `SnapshotKey`, `FunctionKey`                                      | Portable identities for external definitions and versions. Access requires separate authorization. |

A projection can forward an unambiguous binding. Aliases, self-join inputs, and CTE readers introduce fresh bindings.
An outer join can make a field nullable while preserving the `AttributeId`.
Two parents that point to the same arena entry share storage. To guarantee a single evaluation, the graph must explicitly materialize the result and identify its readers.

### Operators and Expressions

Keep each decision on the operator that owns it.
`Deferred<T, U = ()>` holds either `Pending(U)`, with any syntax needed later, or `Ready(T)`.
For example, analysis can resolve a join condition while its strategy is still pending.

```rust
pub struct Join {
    pub left: RelationId,
    pub right: RelationId,
    pub kind: JoinKind,
    pub condition: Deferred<JoinPredicate, JoinSyntax>,
    pub strategy: Deferred<JoinStrategy>,
}

pub enum JoinStrategy {
    Hash(HashJoinOptions),
    SortMerge(SortMergeJoinOptions),
    NestedLoop(NestedLoopJoinOptions),
    PiecewiseMerge(PiecewiseMergeJoinOptions),
    Cross,
}

pub struct SortMergeJoinOptions {
    pub ordering: Vec<SortOptions>,
}

pub struct NestedLoopJoinOptions {
    pub build_side: BuildSide,
}

pub struct PiecewiseMergeJoinOptions {
    pub inequality: ExpressionId,
}
```

A hash join needs compatible keys. If a rewrite removes the last equality key, it must choose another legal strategy or reset the choice to pending.
A filter needs a typed predicate and has no strategy field.
A sort records its requested scope separately from `SortStrategy`, which selects a full or partial sort.
Operations with separate inputs, state, or results get their own nodes, including partial and final aggregation, ordered merge, and exchange.

Preserve syntax until the analyzer can interpret it. For example, a call retains named arguments, `DISTINCT`, filters, ordering, window clauses, and null treatment.
A column starts as a name, resolves to an `AttributeId`, and finally gains an input slot.
Source spans and protocol locations belong in a separate `OriginMap`. Text that affects meaning, such as a default expression or view body, stays in the plan.

Represent each [data type](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/data_type.rs) with its logical meaning and Arrow storage layout.
Preserve nested field names, metadata, and nullability as well as decimal precision and scale, timestamp units and zone labels, collations, and extension type identities.
`TypedValue { data_type: DataTypeId, value: Option<ValueId> }` distinguishes a typed null from an omitted argument.
Keep the original floating-point bits even when SQL comparison treats two representations as equal.
A batch with no columns still has a row count.

::: details Type layouts and expression forms

Preserve configured defaults separately from explicit syntax until analysis.
Carry the following information through views, catalogs, and worker codecs.

| Family         | Required Information                                                                                                                           |
| -------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Primitive      | Null, Boolean, signed/unsigned integers, raw IEEE 16/32/64 bits, Decimal128/256 (signed scale, precision, checked coefficient)                 |
| Text and bytes | `CHAR`/`VARCHAR`/unbounded string constraints, collation ID and strength, binary/fixed width, 32/64-bit offsets or view layout                 |
| Temporal       | Date32/64, Time32/64, timestamp unit, time zone policy, exact Arrow label, duration, interval unit and start/end fields                        |
| Nested         | List/large/fixed/view, positional struct, map entries (key, value, sorted flag), dense/sparse union with tag map, dictionary, run-end encoding |
| Extended       | UUID, Variant, geometry/geography (SRID, interpolation), JVM/Python UDT (serialized identity and underlying SQL type)                          |

Store child values before their parents in `ValueStore`. Normalize only where a comparison requires it.

- **Syntax** retains metadata flags, aliases, wildcard modifiers (`ILIKE`, `EXCEPT`, `REPLACE`), field updates, lambdas, inline UDFs, `COLLATE`, dynamic identifiers, placeholders, `DEFAULT`, table arguments, generators, and DataFrame references.
  Keep cast names and `is_try` independent of ANSI mode.
- **Context** determines which expressions a slot accepts. Use `SelectItem`, `CallArgument`, `SortOrder`, `GroupingItem`, `WindowSpecification`, `InsertValue`, and `PartitionItem` to represent named arguments, `ROLLUP`, `CUBE`, grouping sets, frames, null order, and static or dynamic partitions.
- **Analyzed expressions** include literals, columns, outer references, Boolean and comparison operators, `BETWEEN`, patterns, casts, `CASE`, `IN`, lambdas, subqueries, scalar results, and file metadata.
  Represent negation explicitly. For example, `IS DISTINCT FROM` negates null-safe equality.
- **Calls** use one variant throughout resolution. Keep the spelling and argument display names for diagnostics and output naming.
  Analysis replaces the expression or resolves `Pending(FunctionSyntax)` to `Ready(FunctionId)`.
  The enclosing expression holds the result field and properties. Coerced children supply the parameter types.

```rust
pub struct FunctionCall {
    pub site: SiteId,
    pub function: Deferred<FunctionId, FunctionSyntax>,
    pub arguments: Vec<CallArgument>,
    // Family-specific clauses and call options omitted.
}
```

:::

::: details Operator families and invalidation rules

| Family                 | Operators and Decisions                                                                                                                                                                                                   |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sources                | `Scan` (catalog, temporal, dynamic, path/format, local, cached, checkpoint, table functions), `Range`, `Values`, `Empty`, and one-row empty tuple.                                                                        |
| Relational             | `Project`, `Filter`, `SubqueryAlias`, `Union`, `Interleave`, `Distinct`, `Sample`, `Tail`, `Generate`, `Unnest`, `SchemaPivot`, `MapPartitions`, `EvaluateAsyncFunction`.                                                 |
| Join                   | `Join` (inner, outer, semi, anti, mark, cross) with ordered key pairs, comparison modes, optional residual, null-aware flag, and strategy (`Hash`, `SortMerge`, `NestedLoop`, `PiecewiseMerge`, `Cross`).                 |
| Grouping               | `Aggregate` with grouping sets, grouping ID, calls, modes (`Single`, `SinglePartitioned`, `Partial`, `PartialReduce`, `Final`, `FinalPartitioned`), and strategies (`Hash`, `Ordered`).                                   |
| Window and order       | `Window` (bounded or general), `PartitionedTopK` (rank kind, tie policy, optional rank column), `Sort` (`Global`/`WithinPartitions`, `Full`/`Partial`), `SortPreservingMerge`, `Limit` (skip, fetch, local/global scope). |
| Binding                | `WithCtes`, `CteReference`, `LateralJoin`, `EvaluateScalarSubquery`, `ScalarSubqueryResult`. Reserve `RecursiveRelation` and `WorkTableReference` for future fixpoint support.                                            |
| Exchanges              | `ExchangeWrite`, `ExchangeRead`, and fragment leaf `FragmentInput(FragmentInputId)`.                                                                                                                                      |
| Partition and metadata | `Repartition` (explicit vs. optimizer origin), `CoalescePartitions`, `GatherPartitions`, `KeyDistribution`, `Buffer`, `GenerateMonotonicId`, `ComputePartitionId`, `GenerateSeededRandom`, file metadata production.      |
| Control and effects    | `OutputRequirements`, `WriterInput`, `GenerateIdentityValues`, `CheckConstraints`, `CheckMergeCardinality`, `Barrier` (ordered preconditions, skip-on-empty), typed format extensions.                                    |
| Streaming              | Source wrapper, batch adapter, flow projection/filter/limit, collector, and supported sinks. Watermark and incremental state contracts are reserved separately.                                                           |

Swapping join inputs, changing a state-producing aggregate call, or shortening a sort prefix can invalidate a strategy or layout.
If the rewrite cannot reestablish a legal choice, reset the affected field to `Pending(())` and drop `PhysicalStrategiesSelected`.
`CoalescePartitions` reduces the partition count without a shuffle. `GatherPartitions` brings all rows into one partition.
A partial sort records the prefix length.

An aggregate declares its intermediate fields in `state_schema: Schema`. The enclosing `Relation.schema` binds the output attributes for the selected mode.
Partial and final aggregates must agree on the state schema and its physical representation, `state_layout`.
`PiecewiseMergeJoinOptions.inequality` refers to the existing condition expression to avoid duplicating its evaluation.

:::

### Portable Resources

`PlanResources` holds immutable descriptions that rules can inspect without opening a provider.

```rust
pub struct PlanResources {
    sources: Vec<SourceDefinition>,
    functions: Vec<FunctionDefinition>,
    snapshots: Vec<SnapshotDefinition>,
}

pub struct SourceDefinition {
    pub key: SourceKey,
    pub schema: Schema,
    pub capabilities: SourceCapabilities,
}

pub struct FunctionDefinition {
    pub key: FunctionKey,
    pub primitive: FunctionPrimitiveKey,
    pub options: FunctionOptions,
}

pub struct SnapshotDefinition {
    pub source: SourceId,
    pub key: SnapshotKey,
    pub metadata: SnapshotMetadata,
}
```

In the self-join, each `Scan` has its own `SiteId`, projection, pushed predicates, and residual filters.
Both scans refer to the same `SourceId` and `SnapshotId`.
A checked lookup verifies that the snapshot belongs to the source. A pending selector must be resolved before execution.
`Ready(None)` is reserved for sources that need no snapshot.
Calls likewise share a function definition while keeping their own arguments, options, and result fields.

`snapshot(source, id)` rejects mismatched sources. Failed lookups make predicates return false and produce diagnostics at admission.
Keep the source, selector, and read choices independent on each scan.

```rust
pub struct Scan {
    pub site: SiteId,
    pub source: Deferred<SourceId, SourceSyntax>,
    pub snapshot: Deferred<Option<SnapshotId>, SnapshotSelector>,
    pub read: Deferred<ScanRead>,
}
```

### Construction and Rewriting

A published graph is immutable. A rule takes ownership of one plan version and builds the next.

1. **Validate storage.** Check the root, arena sizes, and indices before dereferencing them.
   Every structural edge must decrease a checked topological rank, including edges from exchange readers to writers.
   Check subqueries, command inputs, defaults, windows, pushed filters, extensions, samples, type and value children, and resource definitions.
   Validate fragment input leaves against their fragment inputs.
   Check lexical references against their binders separately and reject unsupported cycles.
2. **Build.** Start with a leaf. Appending a relation checks its inputs in order and reserves space before changing the root.
   Failure leaves the prior entries and root intact. A second branch can become the root temporarily without invalidating the first branch.
3. **Rewrite.** Walk the original entries bottom up with an explicit stack. Append replacements and recompute affected fields and strategies.
   Reuse a result only in the same lexical scope, input layout, demand, and evaluation site.
   Process new work in a later bounded pass.
   Charge graph growth and visits in distinct contexts separately.
4. **Import and compact.** Label each edge by role and use the same enumeration for traversal, import, validation, and serialization.
   Views, format fragments, and execution fragments share one checked import operation.
   Import dependencies first, remap each arena separately, give local binders fresh identities, and check free fragment inputs.
   Merge external definitions only when their keys and decoded contents agree. Reject conflicting schemas or capabilities under one key.
   Compact only at publication and discard caches tied to the previous plan version.
   Retain all entries reachable from the root and its contracts, including expressions used only for routing.

## Rule Contracts

The private engine type `Plan<M>` pairs a graph with a compile-time marker `M` about that plan version.
`Plan<Initial>` wraps a storage-checked, compacted graph with no semantic guarantees. Each successful application returns `Plan<After<R, M>>`.
A consumer states exactly which constraints it needs. Reaching a named stage of the schedule confers no marker.

```rust
// sail-plan-core (re-exported by sail-plan-engine)
pub struct Initial;

// sail-plan-engine/src/schedule/mod.rs
pub struct Plan<M = Initial> {
    graph: PlanGraph,
    marker: PhantomData<fn(M) -> M>,
}

impl<M> Plan<M> {
    fn apply<R: Applicable<M>>(self, rule: &R) -> PlanResult<Plan<After<R, M>>> {
        let graph = <R as Rule>::apply(rule, self.graph)?;
        Ok(Plan { graph, marker: PhantomData })
    }
}
```

Only the private schedule module can construct a typed plan, apply rules to it, or erase its marker for dispatch.
The invariant `PhantomData` field prevents implicit conversions between marker types.
Public entry points select fixed schedules and accept no caller-supplied rules, markers, or callbacks.
`into_graph()` discards the marker. Deserializing a graph or calling `Rule::apply` directly yields no marker.

### Constraints

Each constraint has one definition in `sail-plan-core` and a pure predicate `Constraint::holds(&PlanGraph) -> bool`.
A predicate must terminate and reject malformed inputs. It can inspect the graph and frozen operation settings.
The [meaning of external definitions](#verification) requires a separate check.

`InputSyntaxValid` applies at entry. It checks frontend syntax and rejects injected catalog answers, exchanges, fragment inputs, and task state.
Dispatch requires the following twelve facts.

| Constraint                   | Guarantee                                                                                                                     |
| ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| `Desugared`                  | All surface syntax, including placeholders and `HAVING`, has been lowered.                                                    |
| `ColumnsResolved`            | Each column refers to a visible input or lexical binding.                                                                     |
| `FunctionsResolved`          | Each remaining call has a definition, canonical arguments, and explicit coercions.                                            |
| `WellTyped`                  | Fields, schemas, nullability, collation, and metadata agree.                                                                  |
| `Decorrelated`               | No outer references or unresolved subqueries remain. Every scalar result has a producer that runs before its use.             |
| `SourcesPrepared`            | Scans have valid sources, snapshot decisions, and read specifications.                                                        |
| `EffectsPlanned`             | Commands, writes, checkpoints, and barriers declare their dependencies and execution policies.                                |
| `DomainsConsistent`          | Batch and flow inputs match their consumers, with explicit conversions.                                                       |
| `PhysicalStrategiesSelected` | Every required strategy and state layout is locally legal.                                                                    |
| `PhysicalRequirementsMet`    | Inputs meet ordering, distribution, and alignment requirements. Writer and root requirements hold. Temporary guards are gone. |
| `ExchangesValid`             | Exchange endpoints agree on routing, placement, sharing, blocking, and range parameters within deployment limits.             |
| `ColumnSlotsBound`           | Every physical reference identifies the correct input index, position, and field.                                             |

`FragmentClosed` and `ParametersBound` apply separately to execution fragments and worker tasks. Neither is a full-graph constraint.

### Declaring a Rule

```rust
#[rule(
    method = simplify,
    requires(WellTyped),
    ensures(WellTyped),
    preserves(ColumnsResolved, FunctionsResolved, SourcesPrepared, Decorrelated),
)]
pub struct SimplifyPredicates;

impl SimplifyPredicates {
    fn simplify(&self, graph: PlanGraph) -> PlanResult<PlanGraph> {
        simplify_predicates(graph)
    }
}
```

`SimplifyPredicates` requires a well-typed input and guarantees a well-typed result.
It preserves column resolution if that fact held on entry.
It makes no promise about column slots, so a later consumer that needs `ColumnSlotsBound` must establish it again.

| Clause         | Generated bound                            | Obligation on success                                  |
| -------------- | ------------------------------------------ | ------------------------------------------------------ |
| `requires(C)`  | `Applicable<M>` requires `M: Satisfies<C>` | The caller establishes `C` on entry.                   |
| `ensures(C)`   | `Provides<M, C>`                           | Establish `C` on every output.                         |
| `preserves(C)` | `Provides<M, C>` when `M: Satisfies<C>`    | If `C` held before the rule, it still holds afterward. |

The macro generates the `Rule` implementation and the contract predicates used in contract tests and proofs.
The core defines a single implementation of `Satisfies<C>` for `After<R, M>` that delegates to `R: Provides<M, C>`.
This lets other crates implement `Provides` on their own rule types under Rust orphan rules.
Production schedules call the transformation once. They rely on the declared contracts between rules and recheck predicates at untrusted boundaries.

A rule can rely on a constraint only when the input marker supplies it. A required constraint that must survive belongs in `ensures`.
Omitting a fact from both output clauses forgets it. A successor cannot look through `After` to recover it.
For available input facts `X`, a successful application of rule `R` yields the transfer function `T(R, X) = ensures(R) ∪ (preserves(R) ∩ X)`.

::: details Rule traits and macro checks

```rust
// sail-plan-core
pub trait Constraint {
    fn holds(graph: &PlanGraph) -> bool;
}

pub trait Satisfies<C: Constraint> {}

pub trait Rule {
    fn apply(&self, graph: PlanGraph) -> PlanResult<PlanGraph>;
    fn requires(graph: &PlanGraph) -> bool;
    fn ensures(graph: &PlanGraph) -> bool;
    fn preserves(before: &PlanGraph, after: &PlanGraph) -> bool;
}

pub trait Applicable<M>: Rule {}
pub trait Provides<M, C: Constraint>: Rule {}

pub struct After<R, M>(PhantomData<fn() -> (R, M)>);

impl<R, M, C: Constraint> Satisfies<C> for After<R, M>
where
    R: Provides<M, C>,
{
}
```

Apply `#[rule]` once to a non-generic unit or named-field struct.
The macro delegates to the named inherent method with signature `(&self, PlanGraph) -> PlanResult<PlanGraph>`.
Generate traits and constraint keys through `::sail_plan_core` to avoid local shadowing.
Reject missing or repeated clauses, duplicate keys within a clause, and any `preserves` key also listed in `requires` or `ensures`.
Deny unconditional recursion and check that the analyzer and optimizer have no handwritten rule trait implementations.

The three `Rule` predicates are static. Every instance of a rule type shares one contract.
Freeze behavior-changing settings in `PlanContext`.
`requires` and `ensures` each check a conjunction. `preserves` checks each implication independently, even when the caller lacks a static marker for a true input fact.

:::

## Resumable Planner

The service freezes the effective [session settings](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/config.rs) for each operation after preceding `SET` or `RESET` commands.
`PlanContext` records the operation ID and registry versions.
`SemanticOptions` captures user, namespace, operation start time, time zone, locale, ANSI and legacy behavior, identifier matching, and collation.
`PlanningOptions` captures batch and partition sizes, limits on join inputs and candidate orders, CTE sharing, memory and spill, writer settings, transport, and deployment capabilities.
Credentials stay in the backend.

A rule cannot wait for a catalog lookup. The schedule saves the plan, requests a description, and invokes a rule to import the validated answer.
Only the rule can establish new graph facts.

### Computations

```rust
// sail-plan-engine/src/computation/mod.rs
enum Progress<O, S> {
    Complete(O),
    Suspended(S),
}

trait Runtime {
    type Responses;
    type Error;
}

trait Computation<I, R: Runtime> {
    type Output;
    type Suspension;

    fn start(
        &self,
        input: I,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, R::Error>;

    fn resume(
        &self,
        suspension: Self::Suspension,
        responses: &R::Responses,
        runtime: &mut R,
    ) -> Result<Progress<Self::Output, Self::Suspension>, R::Error>;
}

enum Either<L, R> {
    Left(L),
    Right(R),
}

enum LoopControl<S, O> {
    Continue(S),
    Break(O),
}

enum LoopOutcome<S, O> {
    Completed(O),
    LimitReached(S),
}
```

The computation layer is agnostic to query planning, budgets, and diagnostics.
A computation runs synchronously against a `Runtime` until it completes, fails, or returns `Progress::Suspended`.
Its suspension owns the data needed to resume that invocation. A resumed computation can suspend again.

Write `A: I → M` for a computation with input `I` and output `M`, and `SA` for its suspension type.

| Computation      | Input → Output                                         | Suspension                           | Behavior                                                                                                     |
| ---------------- | ------------------------------------------------------ | ------------------------------------ | ------------------------------------------------------------------------------------------------------------ |
| `Pure<T>`        | `I → O`                                                | Uninhabited `Never`                  | Run a synchronous transform once.                                                                            |
| External lookup  | `I → O`                                                | Saved input and request slot         | Queue a request, then check and interpret its answer.                                                        |
| `Then<A, B>`     | `I → O` for `A: I → M`, `B: M → O`                     | `Either<SA, SB>`                     | Start `B` as soon as `A` completes, including on resume.                                                     |
| `Branch<A, B>`   | `Either<I, J> → O` for `A: I → O`, `B: J → O`          | `Either<SA, SB>`                     | A preceding decision selects one arm. Resume only that arm.                                                  |
| `WithContext<A>` | `(T, I) → (T, M)`                                      | `(T, SA)`                            | Carry an owned value past a child that has no access to it.                                                  |
| `Traverse<A>`    | `Vec<I> → Vec<M>`                                      | `Vec<Progress<M, SA>>`               | Advance independent children in input order. Save completed outputs and resume only suspended children.      |
| `Loop<A>`        | `S → LoopOutcome<S, O>` for `A: S → LoopControl<S, O>` | `LoopSuspension<SA>`                 | Feed `Continue(s)` back into the body up to `max_iterations`, returning `Completed(o)` or `LimitReached(s)`. |
| `Both<A, B>`     | `(I, J) → (M, N)`                                      | `(Progress<M, SA>, Progress<N, SB>)` | Retain progress for two children of different types.                                                         |

`PlanningRuntime` implements `Runtime` with `ResponseBatch` and `PlanError` and owns the shared operation budget, request sequence, and scope tracking.
Small planning adapters connect `Plan<M>`, `Rule`, and `PlanningRuntime` to the generic combinators and enforce budget accounting in one place.
The private `Apply(rule)` adapter lifts a rule into a computation from `Plan<M>` to `Plan<After<R, M>>` when `R: Applicable<M>`, charging the rewrite budget and calling `plan.apply(&rule)` once.
All rule composition happens at the computation layer, so synchronous groups and suspending steps share one set of combinators.

- `Then<A, B>` sequences rules and computations. A later step can restore a fact that an earlier rule dropped.
- `Optional<A>` runs a computation `A: Plan<M> → Plan<N>` when enabled, otherwise passes `Plan<M>` through, and joins both paths into `Plan<Intersection<M, N>>`. For example, `Optional<LowerSubqueries>` can satisfy a successor that requires `Decorrelated` only if the input already guarantees it.
- When two branches produce `Plan<M1>` and `Plan<M2>`, a common successor uses `Plan<Intersection<M1, M2>>`. This conversion leaves the graph unchanged and exposes only facts both branches guarantee. Both arms must preserve the meaning of the same input.
- To bound type growth or express a loop invariant, the engine summarizes a marker at a checkpoint. For each constraint `C` exposed by the summary, the conversion requires `M: Satisfies<C>` and leaves the graph unchanged.
- Planning loop adapters wrap a round body with a shared-budget step charge inside generic `Loop`. Mandatory loops map `LoopOutcome::LimitReached` to `PlanError::ResourceLimit`, while best-effort fixed-point optimization maps `LoopOutcome::LimitReached(plan)` to the last valid graph without claiming convergence.
- Bounded fixed-point optimization runs over a checkpointed `Plan<Inv>` and a round body whose output reestablishes `Inv`. Stop iteration when the canonical graph, including effects and evaluation sites, is unchanged (verify equality after a hash match). Mandatory work such as [subquery lowering](#subquery-lowering) runs outside this loop.

The schedule must justify the identity path of each optional computation and zero-iteration loop, including the preservation of required diagnostics and effects.
Marker intersection checks constraint availability only.

Keep orchestration generic over `M` small. Specialize combinator control flow on the computation type and keep transformations in non-generic methods.
Design the marker representation to avoid exponential growth during trait resolution. Each `Intersection<M, After<R, M>>` repeats the input marker `M`, so chaining `k` optional rules between checkpoints produces a fully expanded type tree of size `O(2^k)`.

For example, a metadata lookup can return an exact answer or decline the shortcut.
Both branches below produce a read description. A decline starts normal scan planning. An authorization failure ends planning.

```rust
let prepare_read = Then(
    inspect_metadata,
    Branch(import_shortcut, prepare_scan),
);
let prepare_reads = Then(
    collect_read_inputs,
    Then(WithContext(Traverse(prepare_read)), import_reads),
);
```

`WithContext` holds the graph while `Traverse` prepares independent reads.
`import_reads` receives the graph and the ordered descriptions together.
Only one computation owns the graph under construction at a time.

### Requests and Responses

```rust
pub enum PlanningStep {
    Complete(PlanningOutput),
    Suspended {
        continuation: Continuation,
        requests: Vec<Request>,
        retired_scopes: Vec<ScopeId>,
    },
    Failed(PlanError),
}

pub fn start(operation: PlanningOperation, input: PlanGraph) -> PlanningStep;
pub fn resume(state: Continuation, responses: Vec<Response>) -> PlanningStep;
```

The service drives the engine through an opaque, single-use `Continuation` that cannot be cloned or serialized.

```rust
let mut step = engine::start(operation, input);
loop {
    match step {
        PlanningStep::Suspended { continuation, requests, retired_scopes } => {
            statement.release_scopes(retired_scopes).await?;
            let responses = statement.fulfill(requests).await?;
            step = engine::resume(continuation, responses);
        }
        PlanningStep::Complete(output) => return statement.finish(output).await,
        PlanningStep::Failed(error) => return Err(error.into()),
    }
}
```

1. A lookup charges the operation budget and receives a single-use `RequestSlot` containing a batch index and a request ID unique within the operation.
   The continuation stores the suspended computation, runtime counters, and ordered expectations.
   Suspending with no requests or completing with outstanding requests is an error.
2. The service runs independent requests concurrently up to a configured limit.
   It can deduplicate equivalent work by content, but must return a response for each request ID in issue order.
3. Before resuming, the engine checks the response count and verifies the operation ID, scope generation, request ID, and kind of each response.
   Each child consumes its slot to access its response and checks the schema, arguments, version, snapshot, and capabilities, including on cache hits.
   Report errors in schedule order.
4. Resume only suspended children. A new lookup receives a fresh slot, even when it uses the same batch index.
   Completed siblings keep their outputs until the parent can import them.

::: details Request ownership and cache lifetime

Only `runtime.request` can issue a slot. It allocates a checked sequence number that cannot repeat within an operation.
The runtime validates each batch before exposing an immutable `ResponseBatch`. Children can only read a response by surrendering its slot.
New requests accumulate in a separate batch.

```rust
// Private fields in the runtime module. No Clone or Copy on RequestSlot.
pub(crate) struct RequestSlot {
    index: usize,
    id: RequestId,
}

pub(crate) struct ResponseBatch(Vec<Response>);

impl ResponseBatch {
    pub(crate) fn get(&self, slot: RequestSlot) -> PlanResult<&Response> {
        match self.0.get(slot.index) {
            Some(response) if response.id == slot.id => Ok(response),
            _ => Err(PlanError::InvalidResponse),
        }
    }
}
```

Group requests by purpose. Names and metadata, SQL and type inference, external function declarations, read-only auxiliary evaluation, and provider planning each have their own response contracts.
Cache by canonical content and authorization scope. Invalidate positive and negative entries when dependencies change.
For example, a new projection may require another scan lookup using the same pinned snapshot.

Box large values such as the analyzed checkpoint when first saving them in a suspension.
Measure stack use during both `start` and `resume`, including values built before the continuation is boxed.

:::

Use explicit worklists for nested scopes, views, and subqueries. Detect view cycles on the active expansion path so sibling references remain legal.
One operation budget covers work items, requests, imports, rewrites, and retries. Reserve allowances for synchronous rule groups, join enumeration, and nested queries before starting them.

Generic `Loop` uses an iterative loop with checked subtraction on its local `max_iterations` before each new body invocation, including the first and every `Continue`.
A zero limit returns `LoopOutcome::LimitReached` without entering the body. Resuming a suspended body continues the same iteration with the saved allowance.
Planning loop adapters prepend a shared-budget step charge before each new body entry so exhausting the operation budget returns `ResourceLimit` before entering the body, and either map `LimitReached` to `ResourceLimit` for mandatory work or return the last valid graph for best-effort optimization.
`ReorderJoins` can stop enumeration early and keep a validated join order.

### Snapshots and Leases

The backend creates one `ResourceRegistry` per operation. It holds live providers, executable functions, snapshot pins, and access leases.
The service can request metadata, parse stored SQL, infer types, analyze Python table functions, or run read-only auxiliary queries for values such as pivot keys.
Auxiliary work inherits the same operation settings and pins.

Concurrent scans of the same live table must agree on its version.
Use a `SnapshotAcquisitionKey` based on the provider, canonical origin, and selection policy.
Projection, predicates, and the choice between a metadata read and a full scan do not affect this key.
Include [catalog-managed mode for Delta](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-delta-lake/src/table/mod.rs). Resolve [Iceberg branches](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-iceberg/src/lake_source.rs) against the same pinned metadata version for a live origin.
Keep explicit time travel and change-feed selectors distinct from live reads.

The first requester atomically reserves a slot, releases the lock during I/O, then installs the validated pin in `LakeSnapshotPins` and wakes other readers.
Each reader derives its `SnapshotKey` from the pin and selector.
On failure or cancellation, notify waiters, release provisional resources, and discard late responses.
Once observed, a pin survives every planning retry.

Each speculative attempt has a resource scope. Retire rejected scopes before the next batch and retain resources still in use elsewhere.
On completion, sweep all provisional scopes, including those retired after the last suspension.
Transfer only reachable execution bindings to an `ExecutionLease` that lives until the last reader finishes.
Shared pools still require authorization for each binding.
For portable results such as a schema or ordinary `EXPLAIN`, release all provisional leases.
An operation guard handles failure and cancellation, including a dropped continuation.

## Analysis

The [SQL analyzer](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-sql-analyzer/src) and [Spark Connect decoder](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/proto) construct the same graph language.
Flight SQL uses the SQL path. Parse embedded SQL, DDL, and expressions at the boundary.
Preserve session-dependent syntax such as `SET TIME ZONE LOCAL` until the service can resolve it.

### Names and Evaluation Sites

Resolve parameters, dynamic identifiers, relations, and CTEs in dependency order.
Expand views under their captured bindings. A projection without an input starts from one row with no columns.
Connect `WithRelations` scopes DataFrame references to the enclosed query or command.
When a `plan_id` appears more than once, use its last entry in that scope.

[Attribute lookup](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/expression/attribute.rs) depends on scope. For example, a lambda parameter shadows an unqualified column, while an explicit DataFrame `plan_id` bypasses lambda lookup.
A nearer struct with an invalid field path still shadows an outer struct of the same name.
After lambda lookup, check `HAVING` aliases, verify DataFrame roots where required, and prefer the most qualified local match.
Then consider lateral aliases from left to right, grouping aliases, hidden fields, literal functions, recoverable missing inputs, and outer scopes.

A sort or filter may need a column that an earlier projection omitted.
Recover it through eligible projections and trim it after use. Respect view and aggregation boundaries.
Discard tentative bindings together if recovery fails.
Expand wildcards, regular expressions, and ordinals against the original visible schema so a recovered column cannot change what `SELECT *` returns.

Preserve the evaluation sites established by [projection](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/project.rs) and [filter](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/filter.rs) resolution.
For example, compute partition IDs and seeded random values before a generator multiplies rows.
Capture file metadata before a shuffle loses file identity. Evaluate a volatile lateral alias once even if several expressions use it.

For [joins](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/join.rs), resolve `ON` against both inputs, including semi joins.
Extract an equality key only when each operand belongs to the appropriate side and can move safely.
A projection above the join restores public column order and coalesces `USING` keys where needed.
Preserve `JoinDataType` struct flags and hidden `USING` or `NATURAL` keys. Record ordered key pairs, a residual, and the join-level `null_aware` flag.
Keep per-key null-safe equality separate from the join-level null handling needed for `NOT IN`.

::: details Analyzer compatibility requirements

Use a worklist so expanded views, table arguments, and bound parameters can re-enter resolution before the plan is published.

| Step                | Required behavior                                                                                                                                                                                                                                                                                                                                      |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Bind                | Resolve positional and named parameters, `IDENTIFIER`, time travel, `table_changes`, limits, samples, named windows, and CTEs in declaration order. Capture `WithRelations` bindings inside created views.                                                                                                                                             |
| Resolve expressions | Handle date parts, named arguments, `COUNT(DISTINCT *)`, and the policy for parameterless counts. Distinguish assignment from comparison coercions. Track implicit, explicit, and indeterminate collation strength and reject unresolved conflicts.                                                                                                    |
| Resolve relations   | Handle `GROUP BY ALL`, grouping sets, ordinals, `HAVING`, `ORDER BY ALL`, and hidden sort aggregates. Check Cartesian joins and Python UDF placement. Align unions by position or recursively by name. Preserve multiplicity for `INTERSECT ALL` and `EXCEPT ALL`.                                                                                     |
| Place computations  | Lift aggregate inputs, compute monotonic IDs before generators, and deduplicate compatible windows. Retain the order of seeded filter conjuncts and correlated predicate subqueries.                                                                                                                                                                   |
| Finalize            | Rewrite functions, resolve lambdas and grouping functions, normalize subquery aliases, apply operator coercions and session timestamp conversions, then extract scalar iterator UDFs. Reject raw `input_file_*` calls in join conditions and ambiguous uses across sources. Propagate CTE types, trim hidden fields, and validate command assignments. |

Use the same path for DataFrame schema and column operations (`ToDf`, `ToSchema`, `WithColumns`, drop, and rename), hints, repartitioning, deduplication, sampling, pivot and unpivot, lateral views, missing-value operations, statistics, grouped maps, and cogroups.
Preserve baseline diagnostics for unsupported cases, including recursive CTE evaluation, cached local lookup, `CollectMetrics`, `Parse`, `WithWatermark`, and `ApplyInPandasWithState`.

:::

### Function Resolution

A surface name can expand to an expression or resolve to a **primitive**, a call that remains in the plan.
The analyzer looks up names in `FunctionResolverRegistry` under the session and catalog rules.
Register each built-in name explicitly as a direct mapping or a custom resolver.
Internal calls use a versioned `FunctionPrimitiveKey` directly and need no surface name.
For example, a user-defined function (UDF) named `coalesce` cannot redirect the built-in expansion of `nvl`.

| Invocation                      | Resolved expression                                     |
| ------------------------------- | ------------------------------------------------------- |
| `length(x)` or `char_length(x)` | The same length primitive after any required conversion |
| `nvl(a, b)`                     | The coalesce primitive with two arguments               |
| `nvl2(x, a, b)`                 | `CASE WHEN x IS NOT NULL THEN a ELSE b END`             |

An expansion must preserve errors, evaluation order, and how often each argument runs.
Keep a primitive if expanding it would duplicate a volatile expression or evaluate an unused branch.

Register each primitive once in `FunctionPrimitiveRegistry` with its planning contract and kernel factory.
The concrete registry can use a `HashMap` of shared objects such as `Arc<dyn ScalarFunctionPrimitive>`.
The session exposes the planning contract through `FunctionContracts` in `sail-plan-core` and the factory through `FunctionKernels` in `sail-plan-backend`.
Built-in typing is synchronous and uses only portable inputs.

```rust
// sail-plan-function
pub trait ScalarFunctionPrimitive: Send + Sync {
    fn resolve(
        &self,
        definition: &FunctionDefinition,
        context: &FunctionContext,
        arguments: &[ArgumentDescriptor],
    ) -> PlanResult<ScalarFunctionResolution>;

    fn create_kernel(
        &self,
        definition: &FunctionDefinition,
        context: &ScalarFunctionKernelContext,
    ) -> PlanBackendResult<ScalarFunctionKernel>;
}

// sail-plan-core
pub struct ScalarFunctionResolution {
    pub coercions: Vec<ArgumentCoercion>,
    pub field: Field,
    pub properties: FunctionProperties,
}
```

A single checked constructor validates arity and argument types, inserts explicit coercions, and records the resulting field and properties together.
`ArgumentDescriptor` contains the complete field and any known constant, including a known null.
Higher-order functions may supply lambda parameter fields before the analyzer resolves the body.
Pass only relevant semantic options and family-specific facts. Aggregate contracts specify state and merge requirements, and window contracts constrain frames.
Table functions declare their return fields in `schema: Schema`. The analyzer assigns fresh bindings when it builds the `RelationSchema` for each call.
Publish the call only if every conversion succeeds, then discard the temporary resolution.
Track demand, strictness, volatility, possible errors, and dependence on order or partition separately.

For example, `coalesce(nullable_int, 0L)` widens the first argument to `BIGINT` and returns a non-nullable `BIGINT`.
The fallback runs only on rows where the first argument is null.
A deterministic expression can still fail, so folding a fallback that divides by zero can introduce an error on rows that never needed it.

Retain options that coercion alone cannot recover. For example, keep the parsed `Schema` when a user supplies a list of fields to `from_json`.
Resolving the canonical call again must require no further conversions and reproduce its field and properties.
When a rewrite changes an argument field, constant, or option, rebuild the call or decline the rewrite.
Outer join null extension is one example where the type stays the same but the field changes.

Pin named UDF declarations through the service and decode inline Python declarations from Connect.
Both become portable definitions. Two Python UDFs can share a primitive while having different commands, evaluation modes, or declared outputs.
Pin the command payload, determinism, and Python version with the definition. Keep argument offsets and keyword bindings at each call.
Treat unknown effects conservatively. A native UDF requires both a Sail contract and an available kernel factory.
Replacing a registered function affects future lookups while active operations retain their definitions.

### Views and Reuse

Persistent SQL views store SQL text and captured resolution context.
A temporary view stores a validated `ViewTemplate` graph template with captured bindings, provider origins, durable payload references, and explicit refresh points.
Close over all symbols and exclude credentials, live handles, and mutable state. The template cannot execute directly.
On use, refresh live sources using the snapshot pins for the current operation and preserve explicit time travel.
Apply the [view compatibility checks](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/temp_view.rs) to all captured fields, including unused ones.
Allow compatible top-level additions, restore the captured names and metadata, and assign fresh sites to CTEs and subqueries.

Plan comparison serves two purposes.

- `same_semantics` compares analyzed graphs after deterministic renaming of local binders. Include decoded values, names, types, stable resource keys, versions, selected snapshots, and semantic options.
  Ignore diagnostic spans, internal aliases, and execution strategies. Always compare the full key after a `semantic_hash` hit.
- `can_share` additionally checks free bindings, repeatability, evaluation sites, snapshot identity, field metadata, which errors are observable, and exact values.
  For example, [scalar subquery keys](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/scalar_subquery_key.rs) must preserve signed zero and NaN bits when a consumer can distinguish them.

Two plans with different canonical forms may still be related by [refinement](#verification), which is the criterion for a legal rewrite.

## Logical Planning

### Subquery Lowering

Run `LowerSubqueries` after analysis and on every restart from the analyzed checkpoint.
It requires and retains `Desugared`, `ColumnsResolved`, `FunctionsResolved`, and `WellTyped`.
Its worklist visits nested CTEs and command inputs and establishes `Decorrelated` even when optional optimization is disabled.
For an uncorrelated scalar subquery, `EvaluateScalarSubquery` produces a value before any `ScalarSubqueryResult` reads it.

Preserve the ordering dependencies in the [baseline optimizer](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-logical-optimizer/src/lib.rs).
Handle simple lateral projections before general lateral joins.
Fold casts on limits, remove irrelevant sorts, and handle correlated limits before converting predicate or scalar subqueries to joins.
Normalize scalar domains and comparison keys before the join rewrite.

Two cases constrain how these rewrites work.

- **Scalar subqueries.** Preserve [cardinality checks](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/expression/subquery.rs) for every demanded key.
  Zero rows yield a typed null and multiple rows raise an error. A global `COUNT(*)` over empty input returns one row containing zero.
  Preserve hidden sort keys for ordered limits and offsets.
- **Predicate subqueries.** A projected `IN` or `NOT IN` can return true, false, or unknown.
  A null-aware anti join suitable for filtering cannot replace a projected result when the caller can distinguish false from unknown.

### Optional Rewrites

Run simplification, join elimination, predicate and limit pushdown, aggregate rewrites, and projection pruning in a bounded fixed-point `Loop`.
Each round must preserve `Decorrelated`.
Remove redundant sorts before limit pushdown turns them into top-k operations.
Prune unused seeded random columns after projection optimization and refresh lambda fields after folding changes their types or nullability.
Retain the [session exclusion of leaf projection pushdown](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/optimizer.rs) until a replacement can preserve the same behavior.

::: details Logical rule order

The table uses the proposed rule names and preserves the ordering dependencies of the baseline optimizer.
`LowerSubqueries` runs the required normalization and decorrelation steps before any optional rounds.
Only optional rewrites belong in the bounded loop.

| Order                   | Rules and Constraints                                                                                                                                                                                                                                              |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| 1. Normalize            | `DecorrelateLateralProjection` before general lateral decorrelation. Then `RewriteSetComparison`, `OptimizeUnions`, `UnionsToFilter`, Sail `SimplifyExpressions`, `SimplifyDeduplicate` (`ReplaceDistinctWithAggregate`), `EliminateJoin`, and limit cast folding. |
| 2. Predicate subqueries | `PullUpCorrelatedFiltersAbovePartitionSensitiveNodes`, `EliminateSorts`, `RemoveExistsLimit`, `DecorrelateLimit`, `RestorePredicateSubqueryCastKeys`, `DecorrelatePredicateSubquery`.                                                                              |
| 3. Scalar and lateral   | `NormalizeScalarSubqueryDomain`, grouped scalar handling, `NormalizeScalarSubqueryKeys` (including floats), `RewriteScalarSubqueriesAsJoins`, `DecorrelateLateralJoin`.                                                                                            |
| 4. Relational           | `ExtractEquijoinPredicate`, `EliminateDuplicateExpressions`, `EliminateFilter`, `EliminateCrossJoin`, `EliminateLimit`, `PropagateEmptyRelation`, `FilterNullJoinKeys`, `EliminateOuterJoin`.                                                                      |
| 5. Pushdown             | Second `EliminateSorts` immediately before Sail `PushDownLimit`, then `PushDownFilter` (protecting file metadata, offsets, and order-sensitive semi/anti/aggregate uses).                                                                                          |
| 6. Reduce work          | `EliminateAggregateDistinct`, `RewriteSingleDistinctAsGroupBy`, `EliminateGroupByConstant`, `EliminateCommonSubexpressions`, `ExtractLeafExpressions`, `OptimizeProjections`, `PruneSeededRandomColumns` (`PushDownLeafProjections` stays disabled).               |
| 7. Finalize             | `RewriteBinaryGrouping`, refresh lambda fields after simplification, recheck schema, effects, and demands.                                                                                                                                                         |

:::

### Shared CTE Decisions

A CTE can be evaluated once for all readers or inlined at each use.
The [CTE coordinator](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/shared_cte.rs) can revisit that decision during logical optimization, and [physical planning](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs) can reveal that retaining a shared result is too expensive.
The proposed schedule handles both cases with the same `Loop`.
Each iteration starts from an analyzed checkpoint with marker `M` and either requests a change or accepts a physical candidate with marker `P`.

```rust
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct CteField {
    cte: CteId,
    position: FieldPosition,
}

struct CtePlanningState<M> {
    analyzed: Box<Plan<M>>,
    excluded: BTreeSet<SiteId>,
    narrowed: BTreeSet<CteField>,
}

enum CteDecision<P> {
    Inline(Vec<SiteId>),
    InlineAllOptional,
    Narrow(Vec<CteField>),
    Accept(Plan<P>),
}
```

The loop body maps `CtePlanningState<M>` to `LoopControl<CtePlanningState<M>, Plan<P>>`.
The `decide` step turns a `CteDecision<P>` into `Continue(updated_state)` or `Break(plan)`.
This keeps CTE-specific decisions out of the generic loop.

```rust
let candidate = Then(
    optimize_readers_and_bodies,
    Branch(return_logical_feedback, plan_physical),
);
let attempts = bounded_loop(
    Then(begin_attempt, Then(WithContext(candidate), decide)),
    attempt_limit,
);
let plan_execution = Then(attempts, Then(try_restriction_once, finalize));
let compile = Then(analyze, Then(checkpoint, Then(plan_execution, dispatch)));
```

1. **Checkpoint.** Analyze each definition once. Give each reader a `RelationSchema` with fresh bindings.
   Keep the public result `Schema` of the query fixed across attempts.
   Keep the analyzed plan and start each attempt with a fresh working graph and resource scope.
   Apply previous exclusions and field refinements, then run mandatory lowering.
2. **Compare readers.** Record the columns, predicates, and limits each reader needs.
   Move eligible deterministic projections to readers and keep volatile computations in the body.
   Group deterministic readers with the same row demand and take the union of their required columns, including hidden fields. A shared filter must retain every row needed by any reader.
   Keep reader-specific residuals and limits. Preserve single evaluation where required, including volatile computations.
3. **Assess the candidate.** Inline isolated or incompatible readers when sharing is optional.
   Mark a nullable CTE field as non-nullable only when the optimized definition alone proves it cannot contain nulls.
   For example, a reader that filters out nulls cannot establish that the shared column is non-nullable.
   Apply the refinement to the corresponding reader attributes without changing their bindings or metadata.
   If no logical change is needed, plan bodies before readers and check memory, spill, retention, and repeated nested-loop builds.
4. **Retry or accept.** A retry must exclude another optional site or refine another field. Discard the rejected candidate and retire its scope.
   Retain the original checkpoint, pins, request counter, and remaining budget.
   Count sites by their stable origin in the checkpoint and narrow each field at most once.
   The maximum number of attempts is one plus the number of optional sites and refinable fields.
5. **Try one restriction.** For a body shared by choice, try an early key filter only if every reader supplies a safe restriction.
   Union the keys, retain the original joins, and recheck reader mappings and partition properties.
   On a permitted decline, release the speculative resources and restore the accepted candidate.

The [empty CTE regression](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev/spark/dataframe/test_shared_cte.py#L461) illustrates a failure that inlining can resolve.
The baseline retries optimization with references inlined. The proposal uses a typed result to distinguish an unsupported sharing choice from a fatal error.
Only the former can trigger `InlineAllOptional` during optimization of the query or a shared body, including after resumption.
Skip physical planning, exclude every remaining optional site, and preserve mandatory sharing.
This fallback can run only once. If no optional choice remains, propagate the error.
If the conservative attempt fails, report its diagnostic. Authorization failures, cancellation, invalid responses, and resource exhaustion propagate immediately.

### Example Across Three Request Batches

Suppose reads A and B can start independently. B needs a metadata lookup only while sharing is enabled.

| Batch | Requests in issue order               | After the responses                                            |
| ----- | ------------------------------------- | -------------------------------------------------------------- |
| 1     | Prepare A (0), inspect B (1)          | Save the completed A. Resume only B.                           |
| 2     | Prepare B (2)                         | Physical planning declines sharing. Restart at the checkpoint. |
| 3     | Prepare A (3), prepare B directly (4) | Accept the new candidate.                                      |

Request 1 can finish before request 0. The service still returns responses in issue order.
The service may reuse cached data for A in batch 3, but must validate it against request 3.
Replaying response 0 fails even though it occupies the same batch position.

## Physical Planning

Physical planning starts with asynchronous provider and format lookups for reads, pushdown, commands, and streaming (`SourcesPrepared`, `EffectsPlanned`, and `DomainsConsistent`).
Once those answers are imported into the graph, strategy selection, physical rewrites, exchange planning, and column binding run synchronously.

### Reads and Pushdown

Determine the stream domain first. Following the [session planner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/planner.rs), share eligible scalar subqueries before metadata rewrites allocate distinct sources.
Before listing all files, try scalar metadata aggregates for Delta and Iceberg, grouped counts on Delta partition columns, and limits with empty projections.
Decline a shortcut when the necessary statistics are unavailable.
Then prepare asynchronous calls, refresh nested nullability casts, and import format fragments.

Tag statistics as `Exact`, `Estimate`, or `Unknown` and record their snapshot, filter stage, projection, and partition scope.
Estimates can guide join ordering. Replacing a scan requires exact evidence that accounts for deletes, filters, nulls, overflow, and empty inputs.
For example, a grouped count over empty input yields no groups, unlike a global count.
Invalidate statistics after a cast, delete, or filter unless the rule can justify carrying them forward.

A pushed filter is a request until the provider confirms what it can enforce.
Suppose the scan sees rows `[0, 1]` and the remaining predicate is `x > 0`.
Fetching one row before applying the predicate would lose the only matching row.
Keep residual columns until the predicate runs and keep skips and limits above it.

More precisely, let `B` be the multiset of visible rows after deletes.
Split total, pure, row-local predicates into exact (`E`), inexact (`I`), and unsupported (`U`) parts.
The candidate rows `C` before projection or slicing must satisfy these multiset bounds.

```text
select(E AND I, B) ≤bag C ≤bag select(E, B)
select(I AND U, C) = select(E AND I AND U, B)
```

The provider may return extra rows for `I` but cannot discard any matching occurrences.
Evaluate `I` and `U` once as residuals.
Preserve partitioning and order wherever the consumer observes them.
Exact pushdown also requires matching null, type, collation, time zone, and error semantics.
Keep fallible or effectful predicates at their original site unless the provider preserves their evaluation behavior.

### Formats and Commands

Split the planning and execution responsibilities of [data sources](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/datasource.rs), [lake sources](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/lakesource.rs), [procedures](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/lakeprocedure.rs), and streaming sources.
In `sail-plan-service`, `FormatPlanner` accepts typed requests for reads, writes, row-level operations, and procedures.
It returns an inline `PlanFragment`, input mappings, and immutable payload descriptions.
The engine validates arity, expressions, schemas, domains, snapshots, effects, and placement during import.
At execution, `KernelFactory` in `sail-plan-backend` builds the selected implementation without calling the server adapters.

Prefer ordinary relational, exchange, barrier, and writer nodes.
A format-specific operator declares its versioned kind, expression slots, payload type, and required worker capabilities.
Each input declaration uses `schema: Schema` to specify the expected fields independently of any plan bindings.
Its contract specifies required and guaranteed properties, ordering barriers, replay policy, effects, and placement.
For example, [Iceberg delete application](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-iceberg/src/physical_plan/delete_apply_exec.rs) requires a single partition and can depend on physical file order.
Moving a sort below it could change which rows a positional delete removes.

Without a complete contract, treat the operator as an opaque barrier to rewrites. Execution still requires a compatible kernel.

A [command](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/spec/plan.rs) declares which effects it can publish.
For writes, preserve assignment rules, defaults, identity generation, constraints, and writer ordering.
For row-level changes, pin the target and self-reads consistently, preserve clause order, and check match cardinality.

Analysis and ordinary `EXPLAIN` may read metadata but cannot publish a write.
For a staged write, check preconditions, stage the work, select one winning attempt per partition, and commit on the driver.
Retry publication only with an idempotency key or after reconciling the previous outcome.
Abort unpublished work on failure. Report failures after commit without replaying committed actions.

::: details Command roots and format responsibilities

| Command Group             | Coverage                                                                                                                                                                        |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Inspection and session    | `ShowString` (including vertical output), `HtmlString`, `Explain` (relation or command root), describe query, `SET`/`RESET`, namespace selection, function registration/refresh |
| Catalog                   | Get, list, show, exists, describe, create, alter, drop, truncate, comment, analyze for catalogs, databases, tables, views, functions, columns, partitions                       |
| Views and cache           | Persistent, temporary, and global temporary views, cache/uncache, clear, refresh, recover partitions, remote checkpoint, storage metadata                                       |
| Writes                    | `Write`, `WriteTo`, `WriteStream`, insert, overwrite directory, load data, CTAS (preserving layered options, assignment policy, partitioning, bucketing, sort, modes)           |
| Row-level and maintenance | Update, delete, merge (ordered matched/unmatched clauses, schema evolution), clone, convert, and format-owned procedures                                                        |

Keep file enumeration, partition filters, schema adaptation, log or manifest reads, and post-scan checks visible during read and format planning.
Row-level plans must identify copy-on-write or merge-on-read work, deletion vectors, and change feed output where applicable.
Maintenance and checkpoint plans distinguish worker results from coordinator actions such as file rewrites, optimization, and vacuum.

:::

### Streaming

The graph distinguishes `Batch` from `Flow` and represents conversions explicitly.
The [flow event schema](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/streaming/event/schema.rs) starts with nullable binary `_marker` and Boolean `_retracted` fields.
User columns start at index 2. Track the domain by type so a user column name cannot turn a batch into a flow.
Projections, unions, aliases, and single-partition literal limits preserve the event fields. Filters pass marker rows even when the data predicate fails.

The [baseline rewriter](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/streaming/rewriter.rs) handles projections, filters, unions, aliases, literal limits, and console, file, and noop sinks.
It rejects positive offsets on streaming scans and lacks support for streaming windows, aggregates, joins, sorts, repartitioning, unnesting, and recursive or materialized CTEs.

The [collector](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/streaming/collector.rs) requires bounded, single-partition input and currently ignores retraction flags.
The proposed contract restricts collection to append-only data until the collector can apply retractions.
The [streaming limit](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/streaming/limit.rs) can close before forwarding all checkpoint markers.
Passing barriers through unchanged also leaves recovery unspecified.
Stateful operators, watermarks, and checkpoint recovery need separate contracts.

### Strategies and Input Requirements

A partitioned hash join may be a legal algorithm even if neither input is partitioned by the join key.
`PhysicalStrategiesSelected` checks the algorithm locally, including supported key types and build side.
`PhysicalRequirementsMet` checks that the actual inputs satisfy its requirements.
The optimizer inserts exchanges, sorts, or merges to close the gap. If no legal arrangement exists, it must revisit the choice or report an error.

Check every reachable operator and primitive call. Reject pending choices, incompatible aggregate layouts, invalid sort prefixes, and unsafe eager evaluation.
Compute `provided(relation)` bottom up and `required(relation, input, demand)` top down.
For partitioned hash joins, check that both sides route matching keys to the same partition.
`satisfies(provided, required)` may miss a valid match but must never accept an invalid one.
When enforcement is necessary, choose the least disruptive legal change that preserves user partition boundaries.

| Property     | What the planner must distinguish                                                                                                                                                                                                                |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Distribution | Track partition count separately from distribution. Distinguish single, unknown, hash, range, row or batch round-robin, and coalesced groups. Compare hash keys in order, hash family, version, seed, and range split identity where applicable. |
| Ordering     | Alternative lexicographic orders with scope, direction, null order, comparison semantics, and provenance. Local order alone cannot establish global order.                                                                                       |
| Equivalence  | Equal expressions, constants, unique keys, and functional dependencies with their null policies                                                                                                                                                  |
| Execution    | Domain, boundedness, state growth, incremental or final output, partition and order sensitivity, replayability, effects, and placement                                                                                                           |

A partition-local constant can cease to be constant after a merge. An outer join can invalidate a uniqueness or equality assumption.
When a rewrite changes a property, reestablish the affected guarantees or run enforcement again.

### Physical Rewrite Order

The [physical optimizer](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/lib.rs) illustrates several ordering dependencies that the new planner must preserve.

- Capture root requirements before rewriting. Estimate join costs while filters are still visible.
  After swapping inputs, restore the original output positions.
- Resolve [writer inputs](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-plan/src/writer_input.rs) before enforcing distribution and ordering.
  Choose `QueryPartitions`, `SinglePartition`, or `Passthrough`. A separate `KeyDistribution` operator can route rows by key.
  Decode dictionary columns when required. Track file order separately from query order.
- Keep hidden sort keys until their last use. Moving a sort below a nonzero offset can change which rows survive.
  Compute local top-k bounds with checked `skip + fetch` arithmetic and preserve required ties and window frames.
- Protect explicit repartitions and partition-sensitive operations before removing redundant exchanges.
  Recheck the main plan and auxiliary plans after CTE feedback and distributed rewrites.

::: details Physical rule order and finalization

The table uses the proposed names for the rules ported from the baseline physical optimizer.

| Step | Rules in Order                                                                                                                                               | Critical Guard                                                                                                            |
| ---- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| 1    | Add `OutputRequirements`, `AggregateStatistics`, `EliminateConstantJoin`                                                                                     | Exact stats only. Preserve demanded input errors and output metadata.                                                     |
| 2    | `Optional<ReorderJoins>`, `SelectJoinStrategy`, `SelectSemiJoinBuildSide`, `LimitedDistinctAggregation`                                                      | Keep cardinality filters visible for costing. Restore original output positions after swaps.                              |
| 3    | `OptimizeCorrelationCasts`, `PushDownFilters`, `WindowTopN`, `WrapInputFileMetadataSource`, `PushDownInputFileMetadata`                                      | Preserve overflow and rank ties. Materialize file metadata before any shuffle can lose it.                                |
| 4    | `ResolveWriterInputs`, `OffsetSafeRequirements`                                                                                                              | Preserve explicit writer ordering, query sort prefixes, and hidden sort keys. Never push a new sort below nonzero offset. |
| 5    | `OptimizeScanPartitions`, `CombinePartialFinalAggregate`, `OptimizeAggregateOrder`, `ContextSafeProjectionPushdown`, remove `OutputRequirements`             | Verify scan coverage and peer alignment. Preserve lambda/input-file scopes and persistent root requirements.              |
| 6    | `TopKAggregation`, `LimitPushPastWindows`, `HashJoinBuffering`, `PushDownLimits`, `TopKRepartition`, second `ContextSafeProjectionPushdown`, `PushDownSorts` | Use checked `skip + fetch`. Retain global skip, peer groups, barriers, window frames, and aggregate state.                |
| 7    | `EnsureCooperative`, `PostFilterPushdown` (mixed numeric specialization), `PushDownStreamedJoinInputFileMetadata`, `RewriteInputFileMetadataFallback`        | Record all kernel choices and dynamic filter links in the graph.                                                          |
| 8    | `KeepPartitionSensitiveInputs`, `RemoveSatisfiedKeyDistribution`, `RewriteExplicitRepartition`, `RewriteCollectLeftHashJoin`, `EnforceBarrierPartitioning`   | Remove only redundant optimizer exchanges. Protect user partitions, seeded/monotonic calls, tail, offset, and writers.    |

After these groups, process physical CTE feedback, plan range samples, apply cluster rules, and optimize exchanges.
Repair and check input requirements, validate scalar nullability, and run `bind_columns` last across the main and auxiliary plans.

:::

### Validating Physical Choices

Physical rules that use heuristics generate and rank candidates internally. They share [cardinality estimation](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/statistics.rs) through `statistics/`.
The verified part of each rule checks the selected candidate against the original inputs before replaying the rewrite.
If the inputs change, discard the candidates. If validation fails, keep the last legal plan.

- **Join order.** `ReorderJoins` searches for a [join order](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/join_reorder/mod.rs) in `physical/join_reorder/` using bounded dynamic programming or a greedy fallback.
  Floating-point costs and fact-table heuristics guide enumeration.
  Check that every leaf occurrence survives, each predicate appears once in a valid scope, and the rewrite respects outer joins, effects, and order-sensitive boundaries.
  Restore the public schema.
- **Early semijoin.** Require a total predicate implied by the original joins and preserve all required rows and multiplicities.
- **Scan partitions.** `OptimizeScanPartitions` groups [Parquet files](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/scan_partitions.rs) in `physical/scan_partitions.rs`.
  Check that each assigned file range or row group appears exactly once. Preserve deletes, partition values, ordering, fetch constraints, and alignment with consumer partition counts.
- **Kernel specialization.** Require a registered specialization that preserves the typed contract, including null and error behavior.

### Distributed Joins and Limits

Move the distributed checks from [`JobGraph::try_new`](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/planner.rs) into physical planning, while the optimizer can still see the full plan.

- **Global limits.** Bring the input to one partition, preserving order when required. A local limit can reduce the input but must leave the offset to the global operator.
- **Collected hash joins.** In `HashJoinPartitionMode::CollectBuild`, gather the selected build side into one partition. For null-aware joins, gather both sides so one task sees all nulls and knows whether the probe is empty.
- **Build-side results.** A full outer join cannot emit an unmatched build row until every possible match has been considered.
  The same issue arises for outer, semi, anti, and mark joins that need match information for build rows.
  With multiple probe tasks, switch those collected joins to `Partitioned` mode with aligned hash routing so one task owns each build row and its matches. For a nested-loop join that needs this information, gather the probe.
- **Empty builds.** Some joins can skip the probe entirely when the build is empty.
  Hashing computed probe keys eagerly can then raise an error the query would never encounter.
  For a single-partition build and bounded probe, gather below the probe projections when needed so a single task can evaluate them on demand.

### Exchanges

```rust
pub struct ExchangeWrite {
    pub input: RelationId,
    pub distribution: ExchangeDistribution,
    pub mode: ExchangeOutputMode,
    pub placement: TaskPlacement,
}

pub struct ExchangeRead {
    pub producer: RelationId,
    pub mode: ExchangeInputMode,
}
```

An `ExchangeRead` refers to exactly one `ExchangeWrite`. Several readers can share a writer.
Only exchange readers may consume its output. Before pushing a filter through a writer, merging producers, or removing an exchange, check the impact on every reader.
Preserve shared evaluation, ordering, replication, placement, barriers, and range dependencies.

A writer declares placement, pipelined or blocking output, and routing by hash, range, round-robin row or batch, or explicit channel.
A reader selects `Forward`, `Merge`, `Shuffle`, `Broadcast`, or `Rescale { partitions }`.
Keep a worker-to-driver exchange wherever a driver commit or maintenance operation needs worker results.

Derive [replica counts and backpressure](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/job_graph/mod.rs) from all readers, including driver reads. Use checked arithmetic for replica counts.
A producer can wait on its reader only when each output has one immediate consumer that drains producers in arrival order and reads its inputs in a fixed order.
Otherwise buffer or spill so a waiting reader cannot block its own dependencies.
Materialize a shared build once if repeated execution could produce different rows.

A single range partition needs no sampling. For multiple partitions, plan a separate sample of the range keys.
Recompute inputs and keys only if they are repeatable and cannot fail. Otherwise materialize them once.
The driver computes ordered split points and binds an actual partition count between one and the requested count.
Bind the splits in a new plan version and validate it before releasing dependent stages. Never change a running stage.

### Column Binding

`bind_columns` is the last structural rewrite of the connected plan.
It turns each physical reference into `Bound { attribute, slot }`.
The slot identifies an input index and column position. Check the binding against the expected `AttributeId` and the field against the expected type, nullability, and storage layout.

| Expression                                                | Binding environment                                                                                          |
| --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Projection, filter, sort, exchange, writer                | Child output                                                                                                 |
| Join keys                                                 | Each key reads its own input.                                                                                |
| Join residual                                             | Both inputs before output reordering and outer null extension                                                |
| Scan predicate                                            | Source schema (`SourceDefinition.schema`) for provider filters, returned projection for residual filters     |
| Aggregate or window                                       | Input attributes for arguments, filters, and ordering. Final aggregation reads the fields in `state_schema`. |
| Scalar result, CTE reader, lambda                         | Dedicated lexical slots                                                                                      |
| Fragment inputs, imported format plans, and range samples | Bound fragment input attributes, including hidden attributes, rechecked after import                         |

Window results follow the child attributes. An empty scalar result binds a nullable field.
Map each scan output attribute to its position in the returned projection.

## Dispatch and Execution

### Plan Admission

The engine checks that the schedule supplies all [dispatch constraints](#constraints) and command-specific guarantees before erasing `M` into an opaque `DispatchPlan`.
The service pairs the plan with its `ExecutionLease`. Public execution APIs cannot accept raw graphs.
In the backend, `AdmittedPlan::try_new` rechecks storage, dispatch predicates, command guards, and lease scope before handing the admitted plan to the [job runner](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common-datafusion/src/session/job.rs).

Resolve every reachable resource by stable key and verify its definition, version, snapshot, schema, and capabilities.
Check authorization and lease validity for each binding.
At both plan and worker admission, reconstruct argument facts from checked children and validate canonical calls against the pinned primitive registry.
Reject mismatches. A display name or a fresh catalog lookup cannot substitute for a missing version.

### From Exchanges to JobGraph

A `PlanFragment` contains a local graph, typed fragment inputs, an output contract, and parameter declarations.
Each bound fragment input carries `schema: RelationSchema`, including hidden attributes.
For an imported format fragment, check that removing the binding IDs yields the declared input `Schema`.
A format provider returns an `Inline` fragment. An execution fragment produces either an `Exchange` output or the final `Result`.

The [self-join](#a-query-walkthrough) illustrates how two hash shuffles and an ordered merge divide one graph into four stages.

| Stage | Inputs               | Work                                                                          | Output                      |
| ----- | -------------------- | ----------------------------------------------------------------------------- | --------------------------- |
| 0     | Left scan            | Filter on `v` and keep `k`                                                    | Hash by left key            |
| 1     | Right scan           | Read `k`                                                                      | Hash by right key           |
| 2     | Shuffle from 0 and 1 | Join, project both keys, and keep the first three rows per partition in order | Sorted partitions           |
| 3     | Merge input from 2   | Merge in order, skip one row, and take two                                    | Result with fields `[k, k]` |

The pure core operation `PlanGraph::extract_fragment` takes either `FragmentRoot::Result` or `FragmentRoot::Producer(RelationId)`.

1. Start at the plan root or a writer input. Copy the writer routing and output mode into the fragment contract.
2. Replace each `ExchangeRead` with a `FragmentInput(input_id)` leaf and record `ExchangeDependency { producer, mode }` for that fragment input.
   Keep scalar results, range splits, and barriers as explicit control dependencies.
3. Compact from the fragment root **and its contracts**. For example, `Hash(a + b)` can be the only reference to `a + b`.
   Remap all indices and include transitive resource and payload dependencies in the manifest.
4. Check `FragmentClosed`. An execution fragment has no exchange nodes, free captures, or pending choices.
   Its fragment inputs, parameters, and manifest account for all external dependencies.

To assemble `JobGraph`, `sail-execution` walks producer dependencies in postorder and creates one producer stage per writer identity.
Each stage holds an `Arc<PlanFragment>`. Identical payloads on distinct writers do not imply shared evaluation.
Reject cycles and verify each producer against its consumer inputs.

### Worker Admission and Task Execution

Replace the [serialized DataFusion plan and routing expressions](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/task/definition.rs) with a versioned Sail fragment and resource manifest.
Derive the fragment codec from the unified plan serialization so both use the same `postcard` binary format.
Send the fragment and manifest once per task definition.
Supply job, stage, partition, and attempt IDs, input routes, replicas, output destinations, and parameter values.
Send scoped credentials separately.

The worker decodes the definition once per batch and validates storage, `FragmentClosed`, `ParametersBound`, routes, the manifest, payloads, and leases.
A worker-local registry binds pinned files, byte ranges, projections, residuals, delete payloads, and versioned functions.
Check primitive versions and call contracts before creating kernels.
Missing payloads and unsupported specializations fail admission. Workers cannot consult the catalog or replan a query.

During [task preparation](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-execution/src/task_runner/preparation.rs), create a fresh `ShuffleReadExec` for each fragment input.
The backend checks the input contracts in `build_execution_plan(task, inputs, context)`.
It builds an `Arc<dyn ExecutionPlan>` bottom up, substitutes `inputs[i]` for `FragmentInput(i)`, and builds expressions from bound slots.
A kernel factory receives the pinned definition, coerced fields, result field, call options, and execution resources.
It may specialize execution but must preserve the analyzed field and coercions.

For eager scalar calls, prefer a Sail `PhysicalExpr` that invokes a Sail kernel or delegates to `ScalarUDF::invoke_with_args`.
Report the full field and volatility, support child traversal and replacement, and check scalar broadcasting and batch lengths.
Sail planning never calls DataFusion for signatures, type inference, coercion, or simplification.

- Share immutable kernels across compatible tasks. Create seeded generators and other partition-dependent state per call site and task attempt.
- Evaluate each `coalesce` argument at most once per demanded row. Use lazy evaluation unless eager evaluation is proven safe.
  Retain native DataFusion expressions where consumers depend on concrete types, such as Parquet nested field access and asynchronous execution.
- Dynamic filters need declared producers and consumers, compatible comparisons, monotone bounds, and acyclic waits.
  Share hash-join filter state locally and preserve the [safeguard for multiple aggregates](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-physical-optimizer/src/filter_pushdown.rs).

Check the execution output against the expected `Schema`. Compare fields by position, including duplicate names and field metadata, and check schema-level metadata separately.
Preserve row counts in zero-column batches.
Check that file assignments are disjoint across partitions and that partition counts and ordering match the output contract.
Attach `ShuffleWriteExec` or the terminal sink, removing any routing-only channel column.
Release unused readers on early exit or cancellation.

## Public APIs and Diagnostics

`sail-plan-service` exposes async `analyze`, `compile`, `input_files`, `explain`, `resolve_type`, and `execute` operations.
They share option capture, authorization, resource cleanup, and error reporting.

Error types follow the crate boundaries.
`sail-plan-core` defines a pure, closed `PlanError` enum and `PlanResult<T> = Result<T, PlanError>` using only `core` and `alloc` (unlike the legacy `sail-plan` error type that wraps DataFusion, Arrow, and catalog errors).
`sail-plan-core`, `sail-plan-analyzer`, `sail-plan-optimizer`, `sail-plan-engine`, and the contract resolution path in `sail-plan-function` all share `PlanResult<T>` with structured, Lean-extractable error variants and `Origin` references.
`sail-plan-backend` defines `PlanBackendError` and `PlanBackendResult<T>` for Arrow, DataFusion, Python UDF, kernel, and lease errors, converting from `PlanError` during plan admission.
`sail-plan-service` defines `PlanServiceError` and `PlanServiceResult<T>` combining `PlanError`, `PlanBackendError`, and async catalog, provider, and cancellation errors, and `diagnostics.rs` renders redacted, client-facing diagnostics using `OriginMap`.
Redact secrets in diagnostics, traces, and explain output.

[Connect execution](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/plan_executor.rs) retains separate paths for queries, commands, writes, streaming starts, checkpoints, and cancellation.
Preserve temporary views, schemas, and metrics. After a settings change, the [Connect configuration manager](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/config_manager.rs) rebuilds affected scalar functions and synchronizes the session time zone.
[Flight SQL](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-flight/src/service.rs) classifies statements by `PlanRoot`, executes commands eagerly, and stores their results.
Preserve query streams and ticket lifetimes. Fetching a ticket must never run the command again.

### Spark Connect Analysis

Preserve the distinctions in the baseline [`AnalyzePlan` handlers](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-spark-connect/src/service/plan_analyzer.rs).
`IsLocal` and `IsStreaming` inspect syntax without I/O.

| Request                            | Behavior                                                                                                                                                                                                                                                                                |
| ---------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `IsLocal`                          | Inspect the root. Commands, local relations, and cached local relations count as local.                                                                                                                                                                                                 |
| `IsStreaming`                      | Follow relational inputs to streaming reads, including CTEs, `WithRelations` references, and grouped-map initial inputs. Commands return false.                                                                                                                                         |
| `Schema` and `TreeString`          | Run analysis, including CTEs and function rewrites. Return visible fields and honor the requested tree depth.                                                                                                                                                                           |
| `InputFiles`                       | [List files](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-data-source/src/listing/input_files.rs) from surviving listing scans after logical planning and before physical read or format rewrites. Deduplicate and percent-encode the URIs. |
| `DdlParse` and `JsonToDdl`         | Parse a type from DDL or render DDL from a JSON type.                                                                                                                                                                                                                                   |
| `SparkVersion`                     | Return the PySpark version.                                                                                                                                                                                                                                                             |
| `Persist` and `Unpersist`          | Preserve the baseline no-op behavior. `GetStorageLevel` returns a placeholder.                                                                                                                                                                                                          |
| `SameSemantics` and `SemanticHash` | Both are unimplemented in the baseline. Verify Spark compatibility before exposing the proposed comparisons.                                                                                                                                                                            |

### EXPLAIN Across Attempts

Capture versions of the unified query plan during a single planning run.
Keep the common prefix and buffer subsequent versions per speculative scope.
Discard a rejected attempt and its nested buffers immediately, even if planning finishes without another suspension.
Keep the accepted candidate while trying a restriction in a child scope.
On a decline discard only the child records. On success replace the affected plan versions with the selected alternative.
Render the selected plan versions in schedule order, including the path to a reported terminal planning error.

Preserve the [baseline explain modes](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/explain.rs), including simple, extended, cost, formatted, verbose, codegen, and analyze.
Show physical choices under their operators. `CODEGEN` reports that whole-stage code generation is unsupported and shows the physical plan.
Label estimates separately from exact statistics.
Ordinary `EXPLAIN` does not execute the target plan. `EXPLAIN ANALYZE` retains the execution lease until execution and metric collection finish.

## Verification

The central question is whether a compiled plan can produce an outcome the analyzed plan forbids.
Fix a world `W` containing the operation settings, time, pinned data, function meanings, collation rules, and access policy.
Use stable identities to interpret resources across graphs.
The consumer determines the **demand**, including which rows, values, and errors it can observe.

```text
W, scope ⊢ syntax ⇓ analyzed | diagnostic
W, bindings, demand ⊢ plan ⇓ outcome
behavior(W, demand, plan) = (public interface, allowed observations of outcomes)
```

A target **refines** a source if their public interfaces agree, the target admits at least one observation, and every target observation is allowed by the source.
When the source permits exactly one observation, the target must produce it.
Refinement composes across rewrites.

| Context                      | What must be observable                                                                                             |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| Public interface             | Root kind, ordered fields, duplicate names, types, nullability, field and schema metadata, domain, and effects      |
| Unordered result             | Rows with exact multiplicities and observable value representations                                                 |
| Ordered or sliced result     | A sequence consistent with the promised ordering and tie policy, sliced once                                        |
| Partition-sensitive consumer | Partition boundaries, including empty partitions, and any observable batch boundaries, seeds, and evaluation counts |
| Command                      | Result or error and the ordered effects, including publication state                                                |
| Flow                         | Every finite prefix of data, retractions, markers, errors, and termination, with a separate progress obligation     |

For example, merging two partitions `[[a], [b]]` into `[[a, b]]` preserves the multiset of rows but changes the partition ID of `b`.
A local rewrite must be valid in every well-typed context, for every demand and all readers that share state.

### Reference Semantics

Build a small, pure interpreter for finite plans in `sail-plan-core`.
Give the interpreter its own `ValueStore` and symbol pool, explicit cursors over partitions, batches, and rows, lexical frames, and per-partition seeds.
Simulate both logical operations and physical strategies, including exchanges, within a fixed budget.
An explicit source of nondeterministic choices makes failures replayable.
Specify the meaning of each logical operator independently of Arrow, DataFusion, and optimizer heuristics.

The reference model must cover SQL three-valued logic, conditional evaluation, null-safe comparison, grouping, collation, and hashing.
For example, `2 IN (1, NULL)` is unknown, filters keep only true, and equal grouping keys must hash alike under the same hash family.
Include multiplicities for joins and set operations, empty-group results, window frames, aggregate state merging, and source visibility.

::: details Reference laws

- `NULL = NULL` is unknown, `NULL AND false` is false, and `CASE NULL WHEN NULL` falls through. Evaluate only demanded branches.
- Compare non-null structs field by field with a consistent ordering for nested nulls. Group nulls together. NaNs compare equal to each other and above positive infinity. Signed zeros compare equal.
- Model named collations as total preorders. Keep original representatives in outputs and require the exact primitive identity for algebraic folds.
- Preserve observable empty partitions after a false filter or zero local fetch. Preserve scalar cardinality and the default results of empty global aggregates.
- Check disjoint and complete partitioning, explicit broadcast replication, promised ordering, and one evaluation per materialization across fragments.
- Future incremental joins need epoch and recovery proofs. For an inner join the change is `ΔL ⋈ Rprev + Lprev ⋈ ΔR + ΔL ⋈ ΔR`. Outer, anti, and mark joins also track transitions in match counts.

:::

Interpret logical operators independently of their strategy fields.
For each strategy, prove that it implements the logical operation assuming its input requirements hold.
Then show that enforcement, exchange validation, and binding establish those assumptions on the actual inputs.
For supported flows, prove prefix preservation and progress under fair scheduling.
Recovery and future incremental operators require additional proofs.

### Lean Extraction

Follow the repository [Lean verification workflow](/development/recipes/lean-verification.md).
Use hax, Charon, and Aeneas to extract the actual Rust implementations and macro expansions in dependency order.
Extract the rule adapters, inherent methods, predicates, combinators, and `Plan::apply` directly. Avoid alternate Rust implementations or duplicate lists of contracts in Lean.

| Proposed scenario | Library         | Scope                                                                                                                      |
| ----------------- | --------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `plan-core`       | `PlanCore`      | Graph, rule contracts, predicates, fragment extraction, and reference evaluation                                           |
| `plan-analyzer`   | `PlanAnalyzer`  | Analysis rules and expanded contracts                                                                                      |
| `plan-optimizer`  | `PlanOptimizer` | Logical lowering and rewrites, physical read and format planning, physical rules, and checked replay of candidate rewrites |
| `plan-engine`     | `PlanEngine`    | Typed plan construction, computation combinators, schedules, requests, budgets, continuations, dispatch                    |

Register each scenario in `hax.toml` and its library in `lakefile.toml`.
Link consumers to the extracted provider definitions. Check generated signatures and mappings in CI so a consumer cannot silently redeclare a provider type.
Start with a small example across all four crates before expanding rule coverage.

::: details Linked extraction and CI

Use the toolchain pinned in `lean-toolchain`. Extract `PlanCore` first, link it into `PlanAnalyzer` and `PlanOptimizer`, then link all three into `PlanEngine`.
Use `-emit-json`, `-external-names`, and `-extra-includes` following the Aeneas [provider](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-lib) and [consumer](https://github.com/pereq-dev/aeneas/tree/41977a5c4d200838c3db2997e962f2e2d079ab68/tests/src/roundtrip-user) examples.
Generated modules import only upstream extractions. Under `lean/scenarios/<scenario>/<Module>/` keep `Extraction.lean`, `Model/`, `Verification/`, and reviewed `Assumptions/FunsExternal.lean`.

The first linked example should exercise `append`, checked resource import, an opaque primitive contract, and one `ExchangeWrite` with two readers.
Apply mandatory `CoerceTypes` before a bounded round containing optional `SimplifyPredicates`.
Suspend inside a branch, retain a completed sibling, and retry from a typed checkpoint.

Once the scenarios and libraries exist, run the following checks in CI.

```bash
for scenario in plan-core plan-analyzer plan-optimizer plan-engine
do
  env PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked "$scenario" || exit 1
done
lake build PlanCore PlanAnalyzer PlanOptimizer PlanEngine
lake build
```

:::

### Proof Obligations

Graph checks establish internal consistency. To show that the plan uses the intended snapshots and functions, require an additional invariant.

```text
ValidInWorld(W, graph) = ResourcesValid(W, graph) ∧ FunctionsValid(W, graph)
```

`ResourcesValid` relates portable definitions to their pinned meanings.
`FunctionsValid` requires every resolved call to satisfy its primitive contract. Pending calls are allowed until `FunctionsResolved` is required.
Every rewrite must preserve this invariant, including when it forgets a static fact.

Specify what each external provider promises, including one observed snapshot per acquisition key.
Prove that import and compaction preserve those meanings, then relate each live binding to the same definition throughout execution.

Assume primitive resolution is deterministic and terminates within its budget.
Document the assumptions for legal coercions, accurate fields, sound properties, justified errors, and successful resolution of supported inputs.
A rewrite can reuse a contract decision only if all inputs agree after decoding, including primitive version, definition, options, fields, constants, and family-specific facts.
Kernel conformance is a separate obligation.

::: details Marker and schedule laws

Use `World`, `Holds`, and `transfer` in Lean for the world `W`, predicate `H`, and transfer function `T` in the equations.

Let `H(C, g)` mean that `C::holds(g)` terminates normally and returns true.
A panic or divergence violates totality.
Let `OK(R, X)` denote applicability with facts `X` and use the [transfer function](#declaring-a-rule) `T(R, X) = ensures(R) ∪ (preserves(R) ∩ X)` for successful outputs.

- `Initial` starts with the empty set. A rule `R` is applicable when `requires(R) ⊆ X`.
  `After<R, M>` satisfies `C` when `C ∈ T(R, X)` for the facts `X` of `M`.
- Sequencing `Then<A, B>` checks `B` against the output facts of `A`.
  `Optional<A>` runs `A: Plan<M> → Plan<N>` or the identity path and exposes `Intersection<M, N>`, which yields only facts guaranteed on both paths (for a single rule `R`, `X ∩ T(R, X)`).
  A bounded fixed-point `Loop` summarizes entry facts into a checkpoint invariant `Inv`, requires the round body to preserve `Inv` on `Continue`, and uses decreasing fuel (`Aeneas.Std.loop.spec_decr_nat`) for termination.
- Prove that adding input facts preserves applicability and can only add output facts.
  A separate lemma must justify diagnostics from intermediate graphs against the original request.
- Prove each computation from its input, suspension, and output invariants for all responses allowed in the same world.
  Relate each saved slot to its issuing child. Permuting I/O completion times must preserve results given the same ordered responses.
  Branches must keep their selected arm and expose only common facts. Check that marker summaries cannot introduce facts.
- Show that every new loop entry decreases both allowances, including after suspension.
  CTE retries must restore the checkpoint marker, preserve mandatory sharing, and strictly grow the exclusions or justified refinements.

:::

::: details Named proof targets

| Proof Target                        | Obligation                                                                                                                                      |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `constraint_reflects_specification` | Every `Constraint::holds` terminates normally and matches its independent mathematical definition.                                              |
| `contract_matches_declaration`      | Generated `Rule` predicates return normally and match their attribute clauses (including empty conjunctions).                                   |
| `computation_composition_sound`     | Composition transfers facts correctly, handles skipped paths and bounded loops, terminates, and preserves refinement and justified diagnostics. |
| `schedule_sound`                    | Suspension preserves refinement. Branches converge safely, collection preserves order, and retries restore checkpoints and make progress.       |
| `schedule_compatible`               | Every schedule edge discharges consumer bounds from unconditional outputs and carried input facts (including loops and restarts).               |
| `append_preserves_prefix`           | Start from a valid leaf. Appends preserve earlier entries, failure is atomic, and the selected root survives suspension.                        |
| `rebuild_preserves_bindings`        | Rebuilding restores lexical frames and edges. Compaction maps reachable entries bijectively to new indices.                                     |
| `resource_import_sound`             | Lookups check types and snapshot ownership. Remapping and encoding preserve reachable definitions and their meanings.                           |
| `resume_sound`                      | Responses match the pending operation and scope generation. Restarts preserve saved state and remaining budget.                                 |
| `dispatch_sound`                    | Authorized schedules discharge all dispatch bounds, erasure preserves the graph, and backend admission checks identical predicates.             |
| `extract_fragment_sound`            | All contract roots are closed and remapped. Substituting producers at fragment inputs recovers the connected plan semantics.                    |
| `materialization_sound`             | Local and worker bindings resolve every required definition to an authorized, compatible object or fail before use.                             |
| `analyze_sound`                     | Elaboration matches the independent judgment, errors are justified, and valid supported inputs succeed given adequate budget.                   |
| `plan_apply_sound`                  | `Plan::apply` invokes `Rule::apply` once, preserving diagnostics on error and attaching one `After` layer on success.                           |
| `rule_refines`                      | Rules return normally, preserve `ValidInWorld`, establish `ensures`/`preserves`, refine semantics, and justify failures.                        |
| `compile_terminates`                | Induction on remaining compiler budget and local traversal measure proves bounded work under finite responses or cancellation.                  |
| `execute_sound`                     | Reference execution of supported finite plans terminates in a valid outcome or permitted SQL error (no stuck states).                           |
| `strategy_refines`                  | Strategy changes preserve logical meaning. Exhaustive checks and enforcement establish the simulation assumptions on actual inputs.             |
| `compile_refines`                   | Every execution observation is allowed by the analyzed plan in the same world `W`.                                                              |

:::

Record the assumptions behind each theorem.
For each heuristic rewrite, prove that validation and replay preserve semantics for any candidate the heuristic returns.
The initial extraction excludes candidate generation, cost estimation, service I/O, primitive implementations, and the backend.
Test the boundaries that remain trusted, including the macro expansion, Rust trait checking, parsing, provider answers, foreign functions, kernels, storage transactions, and scheduling.
Track implementation coverage, test parity, and proof coverage separately.

## Migration and Acceptance

Each migration milestone uses the latest `main` branch as its compatibility reference and catches up whenever the existing planner is updated on `main`.

### Planner Dispatch During Milestones 1 and 2

Spark Connect and Flight SQL currently call `sail_plan::resolve_and_execute_plan` directly. Connect also uses `PlanResolver` for analysis.
Route frontend analysis, execution, and diagnostics, including `EXPLAIN`, through a temporary `Planner` enum in `sail-session`.
`Planner::Legacy` delegates to the unchanged `sail-plan` crate. `Planner::Unified` delegates to `sail-plan-service`.
During migration, `sail-session` depends on both crates. Neither planner depends on the other.

Add a top-level `planner` field to `AppConfig` and mark it `hidden: true` in the [application configuration](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-common/src/config/application.yaml).
The [server session factory](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-session/src/session_factory/server.rs) installs the planner before the first external request.
The default is `legacy`. Set `SAIL_PLANNER=unified` to opt in.
Keep the choice fixed for the entire operation, including auxiliary work.
Never retry a partially executed operation with the other planner.

Both paths accept the Sail spec and submit a DataFusion `ExecutionPlan` to the existing job runner for execution.
Keep temporary conversions in `sail-plan-service/src/migration/` and use the same resource leases as the final path.

### Milestone 1. End-to-End Proof of Concept

Run a query that scans an external source, filters rows with a nullable predicate, and projects columns.

1. Convert the Sail spec to a unified `PlanGraph`. Build and compact the graph, capture the operation context, and register resources.
   Validate the input in the engine before admitting it to the private schedule.
2. Analyze the plan and run logical and physical optimization. Suspend planning for asynchronous source lookups and resume with validated responses.
3. Convert the optimized unified plan to a DataFusion `ExecutionPlan` and pass it to the existing job runner.

Use [linked Lean extraction](#lean-extraction) to prove that the analysis and optimization rules for this subset satisfy their macro-generated contracts.
Verify that suspending and resuming the schedule preserves its guarantees.
Compare results, `AnalyzePlan` responses, diagnostics, and resource cleanup with the legacy planner.
Test exact and inexact pushdown, distributed reads, and rejection of an invalid plan.

### Milestone 2. Planner Coverage

Keep both conversions from milestone 1 while expanding coverage against the latest `main` baseline and catching up with updates to the existing planner.
Check that the conversion steps never cause a logical pass to run twice.

| Milestone | Scope                                                                                                | Acceptance checks                                                                                                                                                                        |
| --------- | ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 2.1       | Analyze all common operators and expressions and implement their logical and physical optimizations. | Check mandatory lowering, bounded rewrites, and intermediate plans even with zero optional rounds. Verify strategy selection, requirement enforcement, and column binding independently. |
| 2.2       | Support all built-in and user-defined functions.                                                     | Check resolution, coercion, nullability, and execution against the function inventory.                                                                                                   |
| 2.3       | Support all data sources and catalog integrations.                                                   | Check views, snapshot pinning, metadata shortcuts, pushdown, streaming reads, and writes.                                                                                                |
| 2.4       | Implement advanced optimizations for subqueries, CTEs, and join reordering.                          | Check correlated subqueries and CTE sharing and retries. Validate and replay candidate join orders.                                                                                      |

### Milestone 3. Unified Planning and Worker Execution

Once coverage, proof, and rollback checks pass, route both frontends directly to `sail-plan-service`.
Remove the `Planner` dispatcher, the legacy plan resolver, and the hidden `SAIL_PLANNER` option.
Update [`EXPLAIN`](#explain-across-attempts) to display the unified query plan.
Keep the Sail spec input adapter until milestone 4.

Pass the admitted unified plan to the job runner and build the [job graph](#from-exchanges-to-jobgraph) directly from it.
Remove the conversion to DataFusion before job submission.
Replace `RemoteExecutionCodec` with the [fragment codec](#worker-admission-and-task-execution) derived from the `postcard` format for unified plans.
Each worker validates its fragment and builds the DataFusion execution plan during task preparation.
Verify local and cluster parity, failure handling, and shuffle round trips with no DataFusion plans on the wire.

Move shared `Range` and `ShowStringFormat` definitions out of `sail-logical-plan` before retiring it.
Retire `sail-plan`, `sail-logical-plan`, `sail-logical-optimizer`, and `sail-physical-optimizer` once their consumers have migrated.
Keep the `sail-physical-plan` name until only kernels remain. Keep low-level access leases and snapshot pins in `sail-common-datafusion`.
Remove the old DataFusion codecs, legacy format planning callbacks, and old job rewrites once their callers have migrated.

### Milestone 4. Direct Input

Build the unified plan directly from the SQL AST or Spark Connect protocol buffer messages. Flight SQL uses the same SQL path.
Update the gold test data to capture the unified plans from both paths and verify that results and diagnostics still match the baseline.

Before deleting `sail-common::spec`, migrate catalog column changes, create modes, snapshot operations, Spark interval and UDT metadata, stored schemas, and wire discriminants such as `PySparkUdfType`.
Remove the Sail spec, its input adapter, and any remaining migration adapters. Keep the coverage inventory, reference model, and proof checks in CI.

### Coverage and Tests

Maintain a machine-readable inventory of the inputs, public APIs, analyzer and optimizer rules, physical strategies, and work outside registered rule lists on the latest `main` branch, and update it whenever the existing planner changes.
Match `QueryNode`, `CommandNode`, `Expr`, `DataType`, `Literal`, and nested slots exhaustively without wildcards.
Record each rule occurrence with feature flags on and off, ordering dependencies, CTE restarts, metadata shortcuts, range planning, and cluster rewrites.
Inventory surface function mappings and primitive versions separately.
Record each item with its owner, proof or external contract, test, and status (`implemented`, `intentionally unsupported`, or `pending`).
Representing a [query](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/query/mod.rs) or [command](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-plan/src/resolver/command/mod.rs) in the graph does not imply execution support.
Preserve diagnostics for intentionally unsupported cases. Any pending entry blocks retirement.

- **Core and contracts.** Test invalid indices, cycles, scope capture, colliding imports, and routing-only expressions.
  Add compile-failure tests for forged markers, invalid macro clauses, missing prerequisites, and feeding `Optional<LowerSubqueries>` into a consumer that requires `Decorrelated`.
  Check generated predicates against mutations and verify that each transformation runs once.
- **Schedules and resources.** Replay the [three request batches](#example-across-three-request-batches) with reordered completion, stale responses, and failed siblings.
  Test zero iteration limits, repeated suspension, no-progress feedback, concurrent snapshot acquisition, and cancellation.
  If planning finishes immediately after a rejection, discard the rejected explain records and release leases held only by that attempt.
  Keep resources that the accepted plan still needs.
- **Functions and execution.** Check primitive keys and factories, UDF shadowing and replacement, lazy errors, and changes to nullability or known constants.
  Reject stale versions, malformed manifests, and expired leases at admission.
  Compare local and cluster results for offsets, ties, empty joins with failing probes, file metadata, deletes, retries, and failures before and after commit.
- **Performance and dependencies.** Measure planning time, peak memory, stack use, graph growth, stage count, scan work, and execution time on nested plans, repeated views, TPC-H, and TPC-DS.
  Measure suspension size, Rust compilation time, and extraction cost for a full schedule with nested branches.
  Check crate dependencies in CI and ensure workers never run catalog lookups or planning passes.
- **Formal checks.** Check generated diffs and provider manifests. Use `#print axioms` to detect proof holes and unreviewed axioms. Keep counterexamples for swapped bindings, missing sorts, lost rows, and dropped commits.

Use [BDD and Python tests](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev) for user-visible behavior, [gold tests](https://github.com/lakehq/sail/tree/2880211d67f8e95eba23636080d06e23dcc3efb7/crates/sail-gold-test) for SQL and plan regressions, and Rust tests for small internal utilities.
Compare analysis and plan fixtures with the baseline and Spark where applicable, including [correlated scalar queries](https://github.com/lakehq/sail/blob/2880211d67f8e95eba23636080d06e23dcc3efb7/python/pysail/tests/_dev/spark/features/correlated_queries.feature).
Record seeds, settings, snapshots, and traces for differential tests.
Compare deterministic rows by multiplicity or tie policy, nondeterministic results by admissibility, and errors by class and observable prefix. Never run live writes or effectful UDFs twice to compare planners.

::: details Boundary and regression tests

| Boundary               | Required tests                                                                                                                                                                                                              |
| ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Dependencies           | Reject dependencies between analyzer and optimizer, from service to optimizer, from engine to service or backend, and from backend or execution to analyzer, optimizer, engine, or service.                                 |
| Markers                | Compile-fail forged plans, unchecked retagging, private field access, forged continuations or dispatch plans, and summaries that expose absent constraints. Test the blanket `Satisfies` implementation across crates.      |
| Macros and composition | Snapshot unit and stateful expansions under name shadowing. Test overlap, missing methods, all three predicates, single invocation without production rescans, checkpoint invariants, early stability, and fuel exhaustion. |
| Requests and feedback  | Reject forged and reused slots. Test a stale ID at the same index, empty traversal, synchronous and resumed retries, budget exhaustion, empty CTE fallback, failed conservative retry, and fatal errors without retry.      |
| Providers              | Race acquisition against commit and cancellation. Test exact pushdown downgraded to inexact with nulls, floating-point edge cases, collations, schema changes, deletion vectors, and positional deletes.                    |
| Functions              | Reject duplicate keys, missing factories, forged fields and effects. Test opaque contracts, inline and catalog UDFs, native field access, and async execution locally and in cluster mode.                                  |
| Execution              | Round-trip two shuffles with no DataFusion payloads on the wire. Test every join build side before and after enforcement, range binding, writer order, spill, duplicate attempts, and cancellation.                         |
| Effects and flow       | Check that ordinary `EXPLAIN` never submits the target job. Test stale handles, ordered markers, retractions, bounded collection, and cleanup before and after commit.                                                      |

:::

<script setup lang="ts">
import SvgDiagram from "@theme/components/SvgDiagram.vue";
import { data } from "./index.data.ts";
</script>
