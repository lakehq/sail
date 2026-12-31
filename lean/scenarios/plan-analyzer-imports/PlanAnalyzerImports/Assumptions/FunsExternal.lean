-- [sail_plan_analyzer]: external functions.
-- Seeded by hax from Extraction/FunsExternal_Template.lean: fill the holes.
-- hax never modifies this file; after re-extraction, compare it against the
-- regenerated template to see what changed.
module
public import Aeneas
public import CoreModels
public import PlanAnalyzerImports.Extraction.Types
public import PlanCore.Extraction
public import RustStd.Clone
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
open sail_plan_analyzer

def analysis.pivot.ExternalPivotResolution.Insts.CoreCloneClone.clone
    (self : analysis.pivot.ExternalPivotResolution) :
    RustM analysis.pivot.ExternalPivotResolution :=
  RustStd.Clone.clone self

def analysis.source.types.ExternalSourceDescription.Insts.CoreCloneClone.clone
    (self : analysis.source.types.ExternalSourceDescription) :
    RustM analysis.source.types.ExternalSourceDescription :=
  RustStd.Clone.clone self

def analysis.source.types.CommandResolutionAction.Insts.CoreCloneClone.clone
    (self : analysis.source.types.CommandResolutionAction) :
    RustM analysis.source.types.CommandResolutionAction :=
  RustStd.Clone.clone self

def analysis.source.types.ExternalInsertMode.Insts.CoreCloneClone.clone
    (self : analysis.source.types.ExternalInsertMode) :
    RustM analysis.source.types.ExternalInsertMode :=
  RustStd.Clone.clone self

def analysis.source.types.ExternalCommandAnalysis.Insts.CoreCloneClone.clone
    (self : analysis.source.types.ExternalCommandAnalysis) :
    RustM analysis.source.types.ExternalCommandAnalysis :=
  RustStd.Clone.clone self

def analysis.source.types.ExternalSchemaDescription.Insts.CoreCloneClone.clone
    (self : analysis.source.types.ExternalSchemaDescription) :
    RustM analysis.source.types.ExternalSchemaDescription :=
  RustStd.Clone.clone self
