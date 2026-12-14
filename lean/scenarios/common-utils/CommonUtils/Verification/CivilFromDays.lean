-- SPDX-License-Identifier: Apache-2.0

module

public import CommonUtils.Extraction
public import CommonUtils.Verification.Gregorian
import Mathlib.Tactic.ClearExcept

open Aeneas Aeneas.Std Aeneas.Std.WP

namespace CommonUtils

private theorem div_nonneg_spec (x y : I64) (hx : 0 ≤ x.val) (hy : 0 < y.val) :
    x / y ⦃ (z : I64) => z.val = x.val / y.val ⦄ := by
  obtain ⟨z, hz, hval⟩ := IScalar.div_spec (x := x) (y := y) (by omega) (by omega)
  rw [hz, spec_ok]
  exact hval.trans (Int.tdiv_eq_ediv_of_nonneg hx)

private theorem select_spec (p : Prop) [Decidable p] (x y : I64) :
    (if p then RustM.ok x else RustM.ok y) ⦃ z => z.val = (if p then x.val else y.val) ⦄ := by
  by_cases h : p <;> simp [h, spec_ok]

set_option aeneas.step.grind false in
set_option aeneas.step.scalarTac true in
/-- The extracted Rust function succeeds and returns the corresponding proleptic Gregorian date.
The returned fields match a `Std.Time.PlainDate` that encodes back to the input epoch day.
The upper bound ensures the initial epoch shift fits in a signed 64-bit integer. -/
public theorem civil_from_days_correct (days : I64) (h : days.val ≤ I64.max - 719468) :
    sail_common.utils.datetime.civil_from_days days ⦃ result =>
      let (year, month, day) := result
      ∃ date : Std.Time.PlainDate,
        date.year.toInt = year.val ∧ date.month.val = month.val ∧ date.day.val = day.val ∧
          date.toEpochDay.val = days.val ⦄ := by
  unfold sail_common.utils.datetime.civil_from_days
  step as ⟨shiftedDays, hshiftedDays⟩
  step with CoreModels.core.num.I64.div_euclid_spec as ⟨era, hera⟩
  step as ⟨eraDays, heraDays⟩
  step as ⟨dayOfEra, hdayOfEra⟩
  -- Euclidean division gives a nonnegative day of era even for negative input.
  have hEra : 0 ≤ dayOfEra.val ∧ dayOfEra.val < 146097 := by omega
  rcases hEra with ⟨hEraLo, hEraHi⟩
  have hEpochDay : days.val + 719468 = 146097 * era.val + dayOfEra.val := by omega
  step with div_nonneg_spec as ⟨leapCycles, hleapCycles⟩
  step as ⟨withoutLeapCycles, hwithoutLeapCycles⟩
  step with div_nonneg_spec as ⟨centuries, hcenturies⟩
  step as ⟨withCenturies, hwithCenturies⟩
  step with div_nonneg_spec as ⟨lastDay, hlastDay⟩
  step as ⟨correctedDay, hcorrectedDay⟩
  step with div_nonneg_spec as ⟨yearOfEra, hyearOfEra⟩
  have hy : yearOfEra.val = eraYear dayOfEra.val := by
    rw [hyearOfEra, hcorrectedDay, hwithCenturies, hwithoutLeapCycles,
      hleapCycles, hcenturies, hlastDay, eraYear]
  obtain ⟨hyLo, hyHi, hstart, hnext⟩ := eraYear_bounds dayOfEra.val hEraLo hEraHi
  rw [← hy] at hyLo hyHi hstart hnext
  step as ⟨eraYears, heraYears⟩
  step as ⟨marchYear, hmarchYear⟩
  step as ⟨ordinaryDays, hordinaryDays⟩
  step with div_nonneg_spec as ⟨fourYears, hfourYears⟩
  step as ⟨withLeapDays, hwithLeapDays⟩
  step with div_nonneg_spec as ⟨hundredYears, hhundredYears⟩
  step as ⟨yearStart, hyearStart⟩
  step as ⟨dayOfYear, hdayOfYear⟩
  have hstartOfEraYear : yearStart.val = marchYearStart yearOfEra.val := by
    unfold marchYearStart
    omega
  have hMarchStart :
      marchYearStart marchYear.val = 146097 * era.val + marchYearStart yearOfEra.val := by
    rw [show marchYear.val = 400 * era.val + yearOfEra.val by omega, marchYearStart_era]
  have hMarchNext :
      marchYearStart (marchYear.val + 1) =
        146097 * era.val + marchYearStart (yearOfEra.val + 1) := by
    rw [show marchYear.val + 1 = 400 * era.val + (yearOfEra.val + 1) by omega, marchYearStart_era]
  have hDoyLo : 0 ≤ dayOfYear.val := by omega
  have hDoyHi : dayOfYear.val < marchYearStart (marchYear.val + 1) - marchYearStart marchYear.val := by
    omega
  have hMarchYear : marchYear.val < I64.max := by
    rw [I64.max_eq] at h ⊢
    omega
  have hMarchDay : marchYearStart marchYear.val + dayOfYear.val = days.val + 719468 := by omega
  clear * - days marchYear dayOfYear hDoyLo hDoyHi hMarchYear hMarchDay
  have hLeap := marchYearStart_step (marchYear.val + 1)
  rw [Int.add_sub_cancel] at hLeap
  have hDoyMax : dayOfYear.val < 366 := by split at hLeap <;> omega
  clear hLeap
  step as ⟨scaledDay, hscaledDay⟩
  step as ⟨monthNumerator, hmonthNumerator⟩
  step with div_nonneg_spec as ⟨shiftedMonth, hshiftedMonth⟩
  step as ⟨scaledMonth, hscaledMonth⟩
  step as ⟨monthNumerator', hmonthNumerator'⟩
  step with div_nonneg_spec as ⟨monthStart, hmonthStart⟩
  step as ⟨dayIndex, hdayIndex⟩
  step as ⟨day, hday⟩
  step with select_spec as ⟨monthOffset, hmonthOffset⟩
  have hMonthOffsetBounds : -9 ≤ monthOffset.val ∧ monthOffset.val ≤ 3 := by
    rw [hmonthOffset]
    split <;> decide
  step as ⟨month, hmonth⟩
  step with select_spec as ⟨yearOffset, hyearOffset⟩
  have hYearOffsetBounds : 0 ≤ yearOffset.val ∧ yearOffset.val ≤ 1 := by
    rw [hyearOffset]
    split <;> decide
  step as ⟨year, hyear⟩
  have hShiftedMonth : shiftedMonth.val = (5 * dayOfYear.val + 2) / 153 := by omega
  have hMonth : month.val = shiftedMonth.val + (if shiftedMonth.val < 10 then 3 else -9) := by
    simpa [hmonthOffset] using hmonth
  have hDay : day.val = dayOfYear.val - (153 * shiftedMonth.val + 2) / 5 + 1 := by omega
  have hYear : year.val = marchYear.val + (if month.val ≤ 2 then 1 else 0) := by
    simpa [hyearOffset] using hyear
  have hCalendar := plainDate_of_marchDay marchYear.val dayOfYear.val hDoyLo hDoyHi
  dsimp only at hCalendar
  rw [← hShiftedMonth, ← hMonth, ← hDay, ← hYear] at hCalendar
  obtain ⟨date, hDateYear, hDateMonth, hDateDay⟩ := hCalendar
  have hMonthBounds := date.month.property
  have hDayBounds := date.day.property
  rw [hDateMonth] at hMonthBounds
  rw [hDateDay] at hDayBounds
  step with IScalar.hcast_inBounds_spec as ⟨monthU32, hmonthU32⟩
  step with IScalar.hcast_inBounds_spec as ⟨dayU32, hdayU32⟩
  simp only [hmonthU32, hdayU32]
  refine ⟨date, hDateYear, hDateMonth, hDateDay, ?_⟩
  rw [toEpochDay_of_marchDate date marchYear.val shiftedMonth.val
    (by rw [hDateYear, hDateMonth, hYear]) (hDateMonth.trans hMonth) (by omega), hDateDay, hDay]
  omega

end CommonUtils
