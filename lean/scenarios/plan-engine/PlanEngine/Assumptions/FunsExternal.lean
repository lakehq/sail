-- [sail_plan_engine]: external functions.
-- Seeded by hax from Extraction/FunsExternal_Template.lean: fill the holes.
-- hax never modifies this file; after re-extraction, compare it against the
-- regenerated template to see what changed.
module
public import Aeneas
public import CoreModels
public import PlanEngine.Extraction.Types
public import PlanCore.Extraction
public import PlanAnalyzerImports.Extraction
public import PlanAnalyzerScopes.Extraction
public import PlanAnalyzerDesugar.Extraction
public import PlanAnalyzerColumns.Extraction
public import PlanAnalyzerTypes.Extraction
public import PlanOptimizerLogical.Extraction
public import PlanOptimizerSubqueries.Extraction
public import PlanOptimizerPhysical.Extraction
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
open sail_plan_engine

