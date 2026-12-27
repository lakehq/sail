-- SPDX-License-Identifier: Apache-2.0

module

public import Aeneas
public import CoreModels

@[expose] public section

open Aeneas Aeneas.Std CoreModels RustM

instance {T : Type _} [DecidableEq T] : DecidableEq (CoreModels.alloc.vec.Vec T) :=
  inferInstanceAs (DecidableEq (Aeneas.Std.Slice T))

instance {T : Type _} [DecidableEq T] : DecidableEq (CoreModels.core.option.Option T)
  | .None, .None => isTrue rfl
  | .None, .Some _ => isFalse (by intro h; cases h)
  | .Some _, .None => isFalse (by intro h; cases h)
  | .Some a, .Some b =>
      match decEq a b with
      | isTrue h => isTrue (by cases h; rfl)
      | isFalse h => isFalse (by intro h'; cases h'; exact h rfl)

namespace RustStd.PartialEq

/-- Structural equality helper for opaque `PartialEq::eq` implementations. -/
def eq {T : Type _} [DecidableEq T] (lhs rhs : T) : RustM Bool :=
  ok (decide (lhs = rhs))

/-- Structural inequality helper for opaque `PartialEq::ne` implementations. -/
def ne {T : Type _} [DecidableEq T] (lhs rhs : T) : RustM Bool :=
  ok (decide (lhs ≠ rhs))

end RustStd.PartialEq
