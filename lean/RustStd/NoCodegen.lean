-- SPDX-License-Identifier: Apache-2.0

module

public meta import Lean.Elab.Declaration

public meta section

open Lean Parser Elab Command

/-- Marks `def` declarations as explicitly `noncomputable` during elaboration.
Lean skips IR and C code generation for explicitly `noncomputable` definitions,
which avoids compiling tens of thousands of extracted Rust functions to C while
preserving their kernel definitions for formal verification. -/
def elabForceNoncomputable : CommandElab := fun
  | `($[$doc?:docComment]? $(attrs?)? $(vis?)? $[noncomputable]? $(unsafe?)?
      $(recKind?)? def $id $sig:optDeclSig $val:declVal) => do
    elabDeclaration <| ← `($[$doc?:docComment]? $(attrs?)? $(vis?)? noncomputable $(unsafe?)?
      $(recKind?)? def $id $sig:optDeclSig $val:declVal)
  | _ => throwUnsupportedSyntax

attribute [command_elab Lean.Parser.Command.declaration] elabForceNoncomputable
