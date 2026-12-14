-- SPDX-License-Identifier: Apache-2.0

module

public import Aeneas

@[expose] public section

open Aeneas Aeneas.Std Aeneas.Std.WP

/-- Model the Rust standard library contract using the Euclidean integer quotient.
Division by zero and an unrepresentable quotient panic. -/
def CoreModels.core.num.I64.div_euclid (dividend divisor : I64) : RustM I64 :=
  if divisor.val = 0 then
    RustM.fail .panic
  else
    let quotient := dividend.val / divisor.val
    if h : -2 ^ 63 ≤ quotient ∧ quotient < 2 ^ 63 then
      RustM.ok (I64.ofIntCore quotient h)
    else
      RustM.fail .panic

theorem CoreModels.core.num.I64.div_euclid_spec (x y : I64) (hnz : y.val ≠ 0)
    (h : -2 ^ 63 ≤ x.val / y.val ∧ x.val / y.val < 2 ^ 63) :
    CoreModels.core.num.I64.div_euclid x y ⦃ z => z.val = x.val / y.val ⦄ := by
  unfold CoreModels.core.num.I64.div_euclid
  rw [ite_eq_right hnz, dite_eq_left h, spec_ok]
  exact I64.ofInt_val_eq _
