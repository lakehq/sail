-- SPDX-License-Identifier: Apache-2.0

module

public import Lean
public import Std.Time.Date.PlainDate
import all Std.Time.Date.PlainDate
import all Std.Time.Date.Unit.Day
import all Std.Time.Date.Unit.Month
import all Std.Time.Date.Unit.Year
import all Std.Time.Internal.Bounded
import all Std.Time.Internal.UnitVal

@[expose] public section

namespace CommonUtils

open Std.Time

/-- Days before March 1 of `year`, counted from March 1 of year 0. -/
def marchYearStart (y : Int) : Int := 365 * y + y / 4 - y / 100 + y / 400

private def corrected (d : Int) : Int := d - d / 1460 + d / 36524

-- Divide the corrected day count by 365 to recover the year within a 400-year era.
def eraYear (d : Int) : Int := (d - d / 1460 + d / 36524 - d / 146096) / 365

private theorem corrected_mono (a b : Int) (h : a ≤ b) : corrected a ≤ corrected b := by
  have hcent : a / 36524 ≤ b / 36524 := Int.ediv_le_ediv (by decide) h
  by_cases he : a = b
  · simp [he]
  · unfold corrected
    omega

private theorem marchYearStart_in_century (y : Int) (h : y / 400 = 0) :
    marchYearStart y = 36524 * (y / 100) + 365 * (y % 100) + (y % 100) / 4 := by
  have : y / 4 = 25 * (y / 100) + (y % 100) / 4 := by omega
  unfold marchYearStart
  omega

private theorem corrected_start (y : Int) (h₀ : 0 ≤ y) (h₁ : y < 400) :
    corrected (marchYearStart y) = 365 * y := by
  have h400 : y / 400 = 0 := by omega
  have hstart := marchYearStart_in_century y h400
  have hq : marchYearStart y / 1460 = y / 4 := by
    unfold marchYearStart
    omega
  have hc : marchYearStart y / 36524 = y / 100 := by
    rw [hstart]
    omega
  unfold corrected
  rw [hq, hc]
  unfold marchYearStart
  omega

private theorem corrected_before_start (y : Int) (h₀ : 0 < y) (h₁ : y < 400) :
    corrected (marchYearStart y - 1) < 365 * y := by
  have h400 : y / 400 = 0 := by omega
  have hstart := marchYearStart_in_century y h400
  have hq : (marchYearStart y - 1) / 1460 = y / 4 := by
    unfold marchYearStart
    by_cases h : y < 4 <;> omega
  have hc : (marchYearStart y - 1) / 36524 ≤ y / 100 := by
    rw [hstart]
    omega
  unfold corrected
  rw [hq]
  unfold marchYearStart
  omega

theorem eraYear_bounds (d : Int) (hd₀ : 0 ≤ d) (hd₁ : d < 146097) :
    0 ≤ eraYear d ∧ eraYear d < 400 ∧
      marchYearStart (eraYear d) ≤ d ∧ d < marchYearStart (eraYear d + 1) := by
  have hy : 0 ≤ eraYear d ∧ eraYear d < 400 := by
    unfold eraYear
    omega
  refine ⟨hy.1, hy.2, ?_⟩
  -- The final leap day of the era needs the extra correction in `eraYear`.
  by_cases h : d = 146096
  · subst d
    decide
  have hd : d / 146096 = 0 := by omega
  have hquot : eraYear d = corrected d / 365 := by simp [eraYear, corrected, hd]
  constructor
  · by_cases hlt : marchYearStart (eraYear d) ≤ d
    · exact hlt
    by_cases hz : eraYear d = 0
    · simp [hz, marchYearStart] at hlt
      omega
    have ha := corrected_mono d (marchYearStart (eraYear d) - 1) (by omega)
    have hb := corrected_before_start (eraYear d) (by omega) hy.2
    omega
  · by_cases hge : d < marchYearStart (eraYear d + 1)
    · exact hge
    by_cases he : eraYear d + 1 = 400
    · simp [he, marchYearStart] at hge
      omega
    have ha := corrected_mono (marchYearStart (eraYear d + 1)) d (by omega)
    have hb := corrected_start (eraYear d + 1) (by omega) (by omega)
    omega

theorem marchYearStart_era (era year : Int) :
    marchYearStart (400 * era + year) = 146097 * era + marchYearStart year := by
  unfold marchYearStart
  omega

private theorem division_step (year divisor : Int)
    (h : divisor = 4 ∨ divisor = 100 ∨ divisor = 400) :
    year / divisor - (year - 1) / divisor = (if year % divisor = 0 then 1 else 0) := by
  rcases h with rfl | rfl | rfl <;> split <;> omega

theorem marchYearStart_step (year : Int) :
    marchYearStart year - marchYearStart (year - 1) =
      365 + (if (Year.Offset.ofInt year).isLeap then 1 else 0) := by
  have h4 := division_step year 4 (Or.inl rfl)
  have h100 := division_step year 100 (Or.inr (Or.inl rfl))
  have h400 := division_step year 400 (Or.inr (Or.inr rfl))
  have hmod (n : Int) : year.tmod n = 0 ↔ year % n = 0 :=
    Int.dvd_iff_tmod_eq_zero.symm.trans Int.dvd_iff_emod_eq_zero
  simp only [marchYearStart, Year.Offset.isLeap, Year.Offset.ofInt, Year.Offset.toInt,
    decide_eq_true_eq, hmod]
  split at h4 <;> split at h100 <;> split at h400 <;> simp_all <;> omega

/-- The month and day computed from the day of a March-based year form a valid date. -/
theorem plainDate_of_marchDay (year doy : Int) (hlo : 0 ≤ doy)
    (hhi : doy < marchYearStart (year + 1) - marchYearStart year) :
    let shifted := (5 * doy + 2) / 153
    let month := shifted + (if shifted < 10 then 3 else -9)
    let day := doy - (153 * shifted + 2) / 5 + 1
    ∃ date : PlainDate, date.year.toInt = year + (if month ≤ 2 then 1 else 0) ∧
      date.month.val = month ∧ date.day.val = day := by
  have hstep := marchYearStart_step (year + 1)
  rw [Int.add_sub_cancel] at hstep
  have hle : doy < 366 := by split at hstep <;> omega
  dsimp only
  generalize hshift : (5 * doy + 2) / 153 = shifted
  have hs : shifted = 0 ∨ shifted = 1 ∨ shifted = 2 ∨ shifted = 3 ∨ shifted = 4 ∨
      shifted = 5 ∨ shifted = 6 ∨ shifted = 7 ∨ shifted = 8 ∨ shifted = 9 ∨ shifted = 10 ∨
      shifted = 11 := by omega
  let m := shifted + (if shifted < 10 then 3 else -9)
  let d := doy - (153 * shifted + 2) / 5 + 1
  let month := Month.Ordinal.ofInt m (by dsimp [m]; split <;> omega)
  let day := Day.Ordinal.ofInt d (by dsimp [d]; omega)
  let civilYear := Year.Offset.ofInt (year + (if m ≤ 2 then 1 else 0))
  refine ⟨⟨civilYear, month, day, ?_⟩, rfl, rfl, rfl⟩
  change d ≤ (month.days civilYear.isLeap).val
  rcases hs with rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl | rfl <;>
    first | (change d ≤ 31; dsimp [d]; omega) | (change d ≤ 30; dsimp [d]; omega) | skip
  change d ≤ ((2 : Month.Ordinal).days (Year.Offset.ofInt (year + 1)).isLeap).val
  cases h : (Year.Offset.ofInt (year + 1)).isLeap <;>
    simp [h] at hstep <;> first | change d ≤ 28 | change d ≤ 29
  all_goals dsimp [d]; omega

/-- Rewrite the standard epoch-day encoding using a March-based year and month index. -/
theorem toEpochDay_of_marchDate (date : PlainDate) (year shifted : Int)
    (hyear : date.year.toInt = year + (if date.month.val ≤ 2 then 1 else 0))
    (hmonth : date.month.val = shifted + (if shifted < 10 then 3 else -9))
    (hshifted : 0 ≤ shifted ∧ shifted < 12) :
    date.toEpochDay.val =
      marchYearStart year + (153 * shifted + 2) / 5 + date.day.val - 1 - 719468 := by
  have hMarchYear : (if date.month.val > 2 then date.year.toInt else date.year.toInt - 1) = year := by
    by_cases h : 2 < date.month.val
    · simp [hyear, h, show ¬ date.month.val ≤ 2 by omega]
    · simp [hyear, h, show date.month.val ≤ 2 by omega]
  have hMarchMonth : date.month.val + (if date.month.val > 2 then -3 else 9) = shifted := by
    split at hmonth <;> split <;> omega
  have hEra : (if year ≥ 0 then year else year - 399).tdiv 400 = year / 400 := by
    split
    · exact Int.tdiv_eq_ediv_of_nonneg (by assumption)
    · simp only [Int.tdiv_eq_ediv, Int.dvd_iff_emod_eq_zero]
      change (year - 399) / 400 + (if 0 ≤ year - 399 ∨ (year - 399) % 400 = 0 then 0 else 1) = _
      split <;> omega
  have hYearOfEra : 0 ≤ year - year / 400 * 400 := by omega
  simp only [PlainDate.toEpochDay, Day.Offset.ofInt, Std.Time.Internal.Bounded.LE.toInt]
  erw [hMarchYear, hMarchMonth]
  rw [hEra]
  rw [Int.tdiv_eq_ediv_of_nonneg hYearOfEra, Int.tdiv_eq_ediv_of_nonneg hYearOfEra,
    Int.tdiv_eq_ediv_of_nonneg (a := 153 * shifted + 2) (by omega)]
  unfold marchYearStart
  omega

end CommonUtils
