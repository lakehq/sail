# Lean verification

All hax scenarios share the `Sail` Lake project at the repository root. Lake
uses `lean/` for sources and the root `.lake/` for dependencies and build
outputs. The workspace `hax.toml` selects the Rust items and pins the
extraction tools, and `lean-toolchain` pins Lean for Elan. Use hax 0.5.0.

From the repository root, regenerate the extracted Lean code and check the proof:

```sh
PYO3_PYTHON="$PWD"/.venvs/default/bin/python cargo hax extract --locked common-utils
lake build
```

Run `lake exe cache get` before the first build to download prebuilt Mathlib
dependencies. Omit `common-utils` from the extraction command to regenerate all
scenarios.

Hax writes `CommonUtils/Extraction.lean` and `CommonUtils/Extraction/` under
`scenarios/common-utils/`. Lake builds `CommonUtils.lean` by default and
follows its imports to the extraction and handwritten proof. The `Assumptions/`
directory imports numeric models and their specifications from `RustStd.Num`
in the shared `RustStd/` library.

For a new scenario, configure a distinct output directory under
`lean/scenarios/` in `hax.toml`. Register the library in `lakefile.toml`, set
its `srcDir` relative to `lean/`, and create a root module that imports the
extraction entry point and handwritten proofs. Add the library to
`defaultTargets` to include it in `lake build`.

The theorem `CommonUtils.civil_from_days_correct` proves that every signed
64-bit epoch day at or below `i64::MAX - 719_468` returns the year, month, and day
of a `Std.Time.PlainDate` whose `toEpochDay` equals the input. The upper bound
allows the initial epoch shift to fit in a signed 64-bit integer.
