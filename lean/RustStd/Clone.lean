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

namespace CoreModels

def alloc.vec.from_elem_global
    {T : Type _}
    (cloneInst : CoreModels.core.clone.Clone T)
    (item : T)
    (len : Aeneas.Std.Usize) :
    Aeneas.Std.RustM (CoreModels.alloc.vec.Vec T) :=
  CoreModels.alloc.vec.from_elem cloneInst item len

end CoreModels

namespace RustStd.Clone

/-- Identity clone helper for opaque derived `Clone::clone` implementations. -/
def clone {T : Type _} (self : T) : Aeneas.Std.RustM T :=
  .ok self

end RustStd.Clone
