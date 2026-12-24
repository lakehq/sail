-- SPDX-License-Identifier: Apache-2.0

module

public import Aeneas
public import CoreModels

@[expose] public section

open Aeneas Aeneas.Std CoreModels RustM

namespace CoreModels

def core.option.Option.as_deref
    {T Target : Type _}
    (derefInst : core.ops.deref.Deref T Target)
    (self : core.option.Option T) :
    RustM (core.option.Option Target) :=
  match self with
  | .None => ok .None
  | .Some value => do
      let derefed ← derefInst.deref value
      ok (.Some derefed)

def core.option.OptionShared0T.cloned
    {T : Type _}
    (cloneInst : core.clone.Clone T)
    (self : core.option.Option T) :
    RustM (core.option.Option T) :=
  match self with
  | .None => ok .None
  | .Some value => do
      let cloned ← cloneInst.clone value
      ok (.Some cloned)

end CoreModels
