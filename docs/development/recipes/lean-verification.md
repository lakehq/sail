---
title: Lean Verification
rank: 70
---

# Lean Verification

We use [Lean](https://lean-lang.org/) and [hax](https://github.com/cryspen/hax) for formal verification of selected Rust code in Sail.

## Installing Toolchains and Tools

### Lean and Lake

We use [Elan](https://github.com/leanprover/elan) to manage the Lean toolchain (`lean` and `lake`).
The `lean-toolchain` file in the project root directory pins the Lean version for Elan.

On macOS, you can install Elan via Homebrew.

```bash
brew install elan-init
```

On Linux or macOS, you can also install Elan using the official installation script.

```bash
curl https://elan.lean-lang.org/elan-init.sh -sSf | sh
```

Follow the prompts and make sure `$HOME/.elan/bin` is on your `PATH`.
When you run `elan`, `lean`, or `lake` in the project root directory, Elan automatically installs the Lean version pinned in `lean-toolchain`.

### hax and Extraction Tools

Install `cargo-hax` using Cargo.

```bash
cargo install --locked cargo-hax
```

Run the following command in the project root directory to install the pinned `aeneas` and `charon` tools declared in `hax.toml`.

```bash
cargo hax tools install
```

::: info
`cargo hax extract` also downloads the pinned extraction tools on demand if they are not cached yet.
:::

## Configuration

All hax scenarios share the `Sail` Lake project defined in `lakefile.toml` at the project root directory.
Lake uses the `lean` directory for Lean sources and the `.lake` directory at the project root directory for dependencies and build outputs.
The workspace `hax.toml` file selects the Rust items to extract and pins the extraction tools.

## Extracting and Building

Before the first build, run the following command in the project root directory to download prebuilt Mathlib dependencies.

```bash
lake exe cache get
```

Run the following commands in the project root directory to regenerate the extracted Lean code for all scenarios and build the Lean targets.

```bash
env PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked
lake build
```

You can also pass a scenario name `$SCENARIO` to `cargo hax extract --locked` to regenerate a specific scenario.

```bash
env PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked "$SCENARIO"
```

::: info
The `PYO3_PYTHON` environment variable should point to the Python interpreter in the `default` Hatch environment.
:::

## Scenario Layout

The `lean/RustStd/` library provides shared Rust standard library models and specifications across scenarios.
Each scenario writes <code><SyntaxText raw="<module>'/Extraction.lean'" /></code> and <code><SyntaxText raw="<module>'/Extraction/'" /></code> under its configured output directory in `lean/scenarios/`.
Lake builds each scenario root module <code><SyntaxText raw="<module>'.lean'" /></code> and follows its imports to the extracted code, handwritten proofs, and any external assumptions that import from `RustStd`.

## Adding a Scenario

Follow the steps below to add a new verification scenario.

1. Add a scenario entry in `hax.toml` with a distinct `output-dir` under `lean/scenarios/`.
   Note that hax resolves `output-dir` relative to the target crate directory, such as <code><SyntaxText raw="'../../lean/scenarios/'<scenario>" /></code> for crates under `crates/`.
2. Register the library in `lakefile.toml` with `name` matching the PascalCase Lean module name derived from the scenario name, and set `srcDir` relative to `lean/`.
3. Create the scenario root module <code><SyntaxText raw="<module>'.lean'" /></code> under its output directory in `lean/scenarios/`, importing the extraction entry point and handwritten proofs.
4. Add the library to `defaultTargets` in `lakefile.toml` so that `lake build` includes it.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
