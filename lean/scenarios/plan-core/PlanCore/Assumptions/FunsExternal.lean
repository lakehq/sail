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
deriving instance DecidableEq for graph.expression.InputSlot
deriving instance DecidableEq for graph.expression.UnresolvedColumn
deriving instance DecidableEq for graph.expression.ColumnReference
deriving instance DecidableEq for graph.expression.BinaryOperator
deriving instance DecidableEq for graph.expression.UnaryOperator
deriving instance DecidableEq for graph.expression.WindowFrameKind
deriving instance DecidableEq for graph.expression.WindowFrameBoundary
deriving instance DecidableEq for graph.expression.WindowFrame
deriving instance DecidableEq for graph.expression.CallArgument
deriving instance DecidableEq for graph.relation.join.JoinKind
deriving instance DecidableEq for graph.relation.scan.SourceOption
deriving instance DecidableEq for graph.relation.scan.SourceSyntax

def graph.data_type.Field.Insts.CoreCmpPartialEqField.eq
    (lhs rhs : graph.data_type.Field) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.data_type.DataType.Insts.CoreCmpPartialEqDataType.eq
    (lhs rhs : graph.data_type.DataType) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.BinaryOperator.Insts.CoreCmpPartialEqBinaryOperator.eq
    (lhs rhs : graph.expression.BinaryOperator) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.UnaryOperator.Insts.CoreCmpPartialEqUnaryOperator.eq
    (lhs rhs : graph.expression.UnaryOperator) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.UnresolvedColumn.Insts.CoreCmpPartialEqUnresolvedColumn.eq
    (lhs rhs : graph.expression.UnresolvedColumn) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.ColumnReference.Insts.CoreCmpPartialEqColumnReference.eq
    (lhs rhs : graph.expression.ColumnReference) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.WindowFrameBoundary.Insts.CoreCmpPartialEqWindowFrameBoundary.eq
    (lhs rhs : graph.expression.WindowFrameBoundary) : RustM Bool :=
  RustStd.PartialEq.eq lhs rhs

def graph.expression.WindowFrame.Insts.CoreCmpPartialEqWindowFrame.eq
    (lhs rhs : graph.expression.WindowFrame) : RustM Bool :=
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

def graph.value.Value.Insts.CoreCloneClone.clone
    (self : graph.value.Value) : RustM graph.value.Value :=
  RustStd.Clone.clone self

def graph.data_type.DataType.Insts.CoreCloneClone.clone
    (self : graph.data_type.DataType) : RustM graph.data_type.DataType :=
  RustStd.Clone.clone self

def graph.context.SemanticOptions.Insts.CoreCloneClone.clone
    (self : graph.context.SemanticOptions) : RustM graph.context.SemanticOptions :=
  RustStd.Clone.clone self

def graph.command.catalog.table.definition.TableRowFormat.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.definition.TableRowFormat) :
    RustM graph.command.catalog.table.definition.TableRowFormat :=
  RustStd.Clone.clone self

def graph.command.write.input.WriteOptions.Insts.CoreCloneClone.clone
    (self : graph.command.write.input.WriteOptions) :
    RustM graph.command.write.input.WriteOptions :=
  RustStd.Clone.clone self

def graph.command.session.SessionCommand.Insts.CoreCloneClone.clone
    (self : graph.command.session.SessionCommand) :
    RustM graph.command.session.SessionCommand :=
  RustStd.Clone.clone self

def graph.command.catalog.table.definition.TableColumnDefinition.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.definition.TableColumnDefinition) :
    RustM graph.command.catalog.table.definition.TableColumnDefinition :=
  RustStd.Clone.clone self

def graph.command.catalog.table.definition.TableDefinition.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.definition.TableDefinition) :
    RustM graph.command.catalog.table.definition.TableDefinition :=
  RustStd.Clone.clone self

def graph.command.catalog.table.alter.AlterTableOperation.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.alter.AlterTableOperation) :
    RustM graph.command.catalog.table.alter.AlterTableOperation :=
  RustStd.Clone.clone self

def graph.command.catalog.CatalogCommand.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.CatalogCommand) :
    RustM graph.command.catalog.CatalogCommand :=
  RustStd.Clone.clone self

def graph.command.catalog.table.alter.ColumnChange.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.alter.ColumnChange) :
    RustM graph.command.catalog.table.alter.ColumnChange :=
  RustStd.Clone.clone self

def graph.command.catalog.table.definition.PartitionTransform.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.table.definition.PartitionTransform) :
    RustM graph.command.catalog.table.definition.PartitionTransform :=
  RustStd.Clone.clone self

def graph.command.catalog.view.CreateView.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.view.CreateView) :
    RustM graph.command.catalog.view.CreateView :=
  RustStd.Clone.clone self

def graph.command.catalog.view.CreateTemporaryView.Insts.CoreCloneClone.clone
    (self : graph.command.catalog.view.CreateTemporaryView) :
    RustM graph.command.catalog.view.CreateTemporaryView :=
  RustStd.Clone.clone self

def graph.command.CommandKind.Insts.CoreCloneClone.clone
    (self : graph.command.CommandKind) : RustM graph.command.CommandKind :=
  RustStd.Clone.clone self

def graph.command.Command.Insts.CoreCloneClone.clone
    (self : graph.command.Command) : RustM graph.command.Command :=
  RustStd.Clone.clone self

def graph.command.streaming.StartStream.Insts.CoreCloneClone.clone
    (self : graph.command.streaming.StartStream) :
    RustM graph.command.streaming.StartStream :=
  RustStd.Clone.clone self

def graph.command.write.merge.Merge.Insts.CoreCloneClone.clone
    (self : graph.command.write.merge.Merge) : RustM graph.command.write.merge.Merge :=
  RustStd.Clone.clone self

def graph.PlanGraph.Insts.CoreCloneClone.clone
    (self : graph.PlanGraph) : RustM graph.PlanGraph :=
  RustStd.Clone.clone self

def graph.expression.fragment.ExpressionFragment.Insts.CoreCloneClone.clone
    (self : graph.expression.fragment.ExpressionFragment) :
    RustM graph.expression.fragment.ExpressionFragment :=
  RustStd.Clone.clone self

def graph.expression.ExpressionKind.Insts.CoreCloneClone.clone
    (self : graph.expression.ExpressionKind) : RustM graph.expression.ExpressionKind :=
  RustStd.Clone.clone self

def graph.expression.FunctionSyntax.Insts.CoreCloneClone.clone
    (self : graph.expression.FunctionSyntax) : RustM graph.expression.FunctionSyntax :=
  RustStd.Clone.clone self

def graph.expression.FunctionCall.Insts.CoreCloneClone.clone
    (self : graph.expression.FunctionCall) : RustM graph.expression.FunctionCall :=
  RustStd.Clone.clone self

def graph.expression.WildcardOptions.Insts.CoreCloneClone.clone
    (self : graph.expression.WildcardOptions) : RustM graph.expression.WildcardOptions :=
  RustStd.Clone.clone self

def graph.relation.aggregate.Aggregate.Insts.CoreCloneClone.clone
    (self : graph.relation.aggregate.Aggregate) :
    RustM graph.relation.aggregate.Aggregate :=
  RustStd.Clone.clone self

def graph.relation.RelationKind.Insts.CoreCloneClone.clone
    (self : graph.relation.RelationKind) : RustM graph.relation.RelationKind :=
  RustStd.Clone.clone self

def graph.relation.scan.SourceSyntax.Insts.CoreCloneClone.clone
    (self : graph.relation.scan.SourceSyntax) : RustM graph.relation.scan.SourceSyntax :=
  RustStd.Clone.clone self

def graph.relation.surface.PivotSyntax.Insts.CoreCloneClone.clone
    (self : graph.relation.surface.PivotSyntax) :
    RustM graph.relation.surface.PivotSyntax :=
  RustStd.Clone.clone self

def graph.relation.surface.SurfaceRelationOp.Insts.CoreCloneClone.clone
    (self : graph.relation.surface.SurfaceRelationOp) :
    RustM graph.relation.surface.SurfaceRelationOp :=
  RustStd.Clone.clone self

def graph.resources.ExternalFunctionBinding.Insts.CoreCloneClone.clone
    (self : graph.resources.ExternalFunctionBinding) :
    RustM graph.resources.ExternalFunctionBinding :=
  RustStd.Clone.clone self

