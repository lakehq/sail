-- SPDX-License-Identifier: Apache-2.0

module

public import Aeneas
public import CoreModels

@[expose] public section

open Aeneas Aeneas.Std CoreModels RustM

namespace RustStd.String

def toAsciiLower (byte : U8) : U8 :=
  if h : 65 ≤ byte.val ∧ byte.val ≤ 90 then
    U8.ofNatCore (byte.val + 32) (by
      simp only [UScalarTy.U8_numBits_eq]
      omega)
  else
    byte

def stringToStr (value : _root_.String) : RustM Str :=
  let bytes := value.toByteArray.toList.map (fun b =>
    U8.ofNatCore b.toNat (by
      cases b
      simp only [UInt8.toNat_ofBitVec, UScalarTy.U8_numBits_eq]
      omega))
  if h : bytes.length ≤ Usize.max then
    ok (.from bytes h)
  else
    fail .panic

def strToString (value : Str) : RustM _root_.String :=
  let bytes := ByteArray.mk (value.val.toArray.map (fun b => UInt8.ofNat b.val))
  match _root_.String.fromUTF8? bytes with
  | some decoded => ok decoded
  | none => fail .panic

end RustStd.String

namespace CoreModels

def alloc.string.String.as_str (self : alloc.string.String) : RustM Str :=
  RustStd.String.stringToStr self

def alloc.string.String.push_str
    (self : alloc.string.String) (other : Str) : RustM alloc.string.String := do
  let suffix ← RustStd.String.strToString other
  let prefix_ : _root_.String := self
  ok (prefix_ ++ suffix)

def alloc.string.String.push
    (self : alloc.string.String) (ch : Char) : RustM alloc.string.String :=
  let prefix_ : _root_.String := self
  ok (prefix_.push ch)

def alloc.string.String.Insts.CoreConvertFromShared0Str.from
    (value : Str) : RustM alloc.string.String :=
  RustStd.String.strToString value

def alloc.Str.Insts.AllocBorrowToOwnedString.to_owned
    (value : Str) : RustM alloc.string.String :=
  RustStd.String.strToString value

def alloc.string.String.Insts.CoreCloneClone.clone
    (self : alloc.string.String) : RustM alloc.string.String :=
  ok self

def alloc.string.String.Insts.CoreCloneClone.clone_from
    (_self source : alloc.string.String) : RustM alloc.string.String :=
  ok source

@[reducible]
def alloc.string.String.Insts.CoreCloneClone :
    core.clone.Clone alloc.string.String := {
  clone := alloc.string.String.Insts.CoreCloneClone.clone
  clone_from := alloc.string.String.Insts.CoreCloneClone.clone_from
}

def alloc.string.String.Insts.CoreCmpPartialEqString.eq
    (lhs rhs : alloc.string.String) : RustM Bool :=
  let lhs : _root_.String := lhs
  let rhs : _root_.String := rhs
  ok (lhs == rhs)

def alloc.string.String.Insts.CoreCmpPartialEqString.ne
    (lhs rhs : alloc.string.String) : RustM Bool :=
  let lhs : _root_.String := lhs
  let rhs : _root_.String := rhs
  ok (lhs != rhs)

@[reducible]
def alloc.string.String.Insts.CoreCmpPartialEqString :
    core.cmp.PartialEq alloc.string.String alloc.string.String := {
  eq := alloc.string.String.Insts.CoreCmpPartialEqString.eq
  ne := alloc.string.String.Insts.CoreCmpPartialEqString.ne
}

def core.Str.Insts.CoreCmpPartialEqStr.eq (lhs rhs : Str) : RustM Bool :=
  ok (decide (lhs = rhs))

def core.Str.Insts.CoreCmpPartialEqStr.ne (lhs rhs : Str) : RustM Bool :=
  ok (decide (lhs ≠ rhs))

@[reducible]
def core.Str.Insts.CoreCmpPartialEqStr : core.cmp.PartialEq Str Str := {
  eq := core.Str.Insts.CoreCmpPartialEqStr.eq
  ne := core.Str.Insts.CoreCmpPartialEqStr.ne
}

def core.str.Str.eq_ignore_ascii_case (lhs rhs : Str) : RustM Bool :=
  ok (lhs.val.map RustStd.String.toAsciiLower == rhs.val.map RustStd.String.toAsciiLower)

end CoreModels
