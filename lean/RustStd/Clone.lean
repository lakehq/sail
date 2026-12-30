-- SPDX-License-Identifier: Apache-2.0

module

public import Aeneas
public import CoreModels

@[expose] public section

/-- Bridges Aeneas `BuiltinClone` instances (`Aeneas.Std.core.clone.Clone`) to
`CoreModels.core.clone.Clone` used in hax extractions. -/
instance {T : Type _} :
    Coe (Aeneas.Std.core.clone.Clone T) (CoreModels.core.clone.Clone T) where
  coe inst := {
    clone := inst.clone
    clone_from := inst.clone_from
  }
