-- [sail_plan_core]: external functions.
-- Seeded by hax from Extraction/FunsExternal_Template.lean: fill the holes.
-- hax never modifies this file; after re-extraction, compare it against the
-- regenerated template to see what changed.
module
public import Aeneas
public import CoreModels
public import PlanCore.Extraction.Types
public import RustStd.Clone
public import RustStd.NoCodegen
public import RustStd.Option
public import RustStd.PartialEq
public import RustStd.String
@[expose] public section
open CoreModels Aeneas
open Aeneas.Std hiding namespace core alloc
open RustM ControlFlow Error
open Std.Do
set_option linter.dupNamespace false
set_option linter.hashCommand false
set_option linter.unusedVariables false
set_option linter.style.whitespace false
set_option linter.style.setOption false
set_option linter.style.longLine false
set_option linter.internalConstructors false

/- You can set the `maxHeartbeats` value with the `-max-heartbeats` CLI option -/
set_option maxHeartbeats 1000000

/- You can set the `maxRecDepth` value with the `-max-recdepth` CLI option -/
set_option maxRecDepth 2048
open sail_plan_core

deriving instance DecidableEq for graph.metadata.MetadataEntry
deriving instance DecidableEq for graph.metadata.Metadata
deriving instance DecidableEq for graph.data_type.TimeUnit
deriving instance DecidableEq for graph.data_type.TimestampZone
deriving instance DecidableEq for graph.data_type.IntervalUnit
deriving instance DecidableEq for graph.data_type.UnionMode
deriving instance DecidableEq for graph.data_type.Field
deriving instance DecidableEq for graph.data_type.UnionField
deriving instance DecidableEq for graph.data_type.DataType
deriving instance DecidableEq for graph.data_type.Schema
deriving instance DecidableEq for graph.value.Value
deriving instance DecidableEq for graph.expression.BinaryOperator
deriving instance DecidableEq for graph.expression.UnaryOperator
deriving instance DecidableEq for graph.expression.CallArgument
deriving instance DecidableEq for graph.relation.join.JoinKind
deriving instance DecidableEq for graph.relation.scan.SourceOption
deriving instance DecidableEq for graph.relation.scan.SourceSyntax

def graph.data_type.DataType.Insts.CoreCmpPartialEqDataType.eq
    (lhs rhs : graph.data_type.DataType) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.BinaryOperator.Insts.CoreCmpPartialEqBinaryOperator.eq
    (lhs rhs : graph.expression.BinaryOperator) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.UnaryOperator.Insts.CoreCmpPartialEqUnaryOperator.eq
    (lhs rhs : graph.expression.UnaryOperator) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.value.Value.Insts.CoreCmpPartialEqValue.eq
    (lhs rhs : graph.value.Value) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.relation.join.JoinKind.Insts.CoreCmpPartialEqJoinKind.eq
    (lhs rhs : graph.relation.join.JoinKind) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.relation.scan.SourceSyntax.Insts.CoreCmpPartialEqSourceSyntax.eq
    (lhs rhs : graph.relation.scan.SourceSyntax) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

