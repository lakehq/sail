---
title: Python
rank: 60
---

# Python

This page documents implicit Python coding conventions followed across the repository.

## Module Exports and Imports

- Keep subpackage `__init__.py` files minimal, often containing only the SPDX license header.
- Define `__all__` explicitly on public API entrypoints (such as `python/pysail/__init__.py`, `python/pysail/spark/__init__.py`, and `python/pysail/flight/__init__.py`) and on `conftest.py` files that re-export fixtures.
- Keep `__version__` in `python/pysail/__init__.py` synchronized with `pyproject.toml`.
- Keep `pysail._native` and any `pysail` module that loads it out of module-level runtime code, including in `conftest.py`.
  Import them inside functions, constructors, or fixtures at runtime, or under `if TYPE_CHECKING:` for type annotations, so test collection works without a built native extension and fixtures can configure <code><SyntaxText raw="'SAIL_'<name>" /></code> environment variables before the native module loads.
  See `python/pysail/spark/__init__.py` and `python/pysail/testing/spark/session.py` for examples.
- Import version-dependent PySpark APIs inside test functions or fixtures, or guard them with `try`/`except ImportError`, so test collection succeeds on every supported PySpark version before `pytest.mark.spark` evaluates skips.
- Wrap optional runtime imports such as `connectorx`, `confluent_kafka`, and `vortex` in `try`/`except ImportError` and raise an `ImportError` that tells the user which extra to install, such as <code><SyntaxText raw="'pip install pysail['<extra>']'" /></code>.
  See `python/pysail/spark/datasource/jdbc.py` for this pattern.

## Types and Data Modeling

- Annotate function parameters and return types (including `-> None`) across runtime library modules, embedded Python modules, scripts, and test helpers, while keeping annotations optional on straightforward test functions.
- Add `from __future__ import annotations` when using forward references or `TYPE_CHECKING`-only imports.
- Prefer `@dataclass(frozen=True)` for immutable options and value objects, adding `kw_only=True` when a class accepts several fields.
- Use `Enum` or `IntEnum` for closed sets of domain states, `NamedTuple` for lightweight hashable keys, and `Protocol`, `TypedDict`, or `TypeAlias` for structural interfaces and union aliases.
  See `python/pysail/spark/datasource/kafka/models.py` and `python/pysail/spark/datasource/kafka/options.py` for examples.

## Code Idioms

- Use `*` to make multi-option parameters keyword-only rather than reserving it only for boolean flags.
- Prefer `pathlib.Path` over `os.path` (and `tmp_path` over `tmpdir` in pytest), passing `encoding="utf-8"` explicitly on text reads and writes.
- Use `@contextlib.contextmanager` with `try`/`finally` cleanup to manage servers, sessions, containers, and temporary environment or configuration overrides, as in `python/pysail/testing/spark/session.py`.
- Name the local variable `msg` when constructing an error message before raising an exception.
- Return an integer exit code from `main() -> int` in standalone CLI scripts, writing error output to `sys.stderr` and exiting through `sys.exit(main())`.

## Testing

- Prefer BDD `.feature` files in Gherkin syntax for SQL semantics and user-facing query outcomes, and write Python unit tests for Spark DataFrame APIs, Python data sources, configuration, and interface checks.
- Configure pytest runtime behavior (such as custom markers, warning filters, the default snapshot extension, and plugin loading) via hooks in `conftest.py` and `python/pysail/testing/fixtures.py` rather than `pyproject.toml`, because `pyproject.toml` is not packaged in built wheels.

### BDD Feature Files

- Describe scenarios with `Given`, `When`, and `Then`, asserting user-facing results or plan snapshots rather than internal state.
- Group related scenarios under `Rule:` blocks and use `Background:` with `Given final statement` for cleanup.
  See `python/pysail/tests/_dev/spark/analyzer/features/values.feature` and `python/pysail/tests/_dev/spark/catalog/features/describe_table.feature` for examples.
- Keep feature loader modules named <code><SyntaxText raw="'test'['_'<topic>]'_features.py'" /></code> thin by delegating directly to `scenarios("features")`, and place reusable step implementations under `python/pysail/testing/_dev/spark/steps/`.
- Use tags such as <code><SyntaxText raw="'@spark-'<version>" /></code>, `@sail-only`, `@sail-bug` (strict `xfail` on Sail), <code><SyntaxText raw="'@function('<group>')'" /></code>, and `@skip-on-windows`, which are translated in `python/pysail/tests/_dev/spark/conftest.py`.

### Spark Compatibility and Session Hygiene

- Use `pytest.mark.spark` instead of `pytest.mark.skip`, `pytest.mark.skipif`, or `pytest.skip` for PySpark version requirements and JVM Spark exclusions, passing a PEP 440 specifier in `version`, `skip_if_jvm=True` to exclude JVM Spark, `cross_version=True` for matrix-wide coverage, and `reason` to explain the requirement or difference.
- Stack independent requirements as separate markers with separate reasons rather than concatenating reasons, using module-level `pytestmark` for shared module requirements and `pytest.param(..., marks=pytest.mark.spark(...))` for parameter-specific requirements.
  See `python/pysail/testing/spark/markers.py` for the marker contract.
- Continue using standard `pytest.mark.skipif` and `pytest.skip` for conditions unrelated to Spark compatibility, such as OS restrictions or missing optional dependencies.
- Restore mutated Spark session settings (`spark.conf.set(...)`) and drop temporary views in a `try`/`finally` block or a `yield` fixture when using a shared `spark` fixture.
- Enforce deterministic row ordering or use parity comparison helpers when asserting DataFrame results, and normalize plan text with `normalize_plan_text` before snapshot comparisons.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
