---
title: Licensing
rank: 20
---

# Licensing

This page documents SPDX license headers and upstream attribution conventions followed across source files in the repository.

## First-Party Source Files

- Start every first-party source file with `SPDX-License-Identifier: Apache-2.0` on its first line, using `//` in Rust files and `#` in Python and Gherkin `.feature` files.

## Upstream Attribution

- When an entire file is adapted from an upstream project such as Apache Spark, Apache DataFusion, `iceberg-rust`, or `delta-rs`, add file-level SPDX attribution tags including `SPDX-FileNotice`, `SPDX-FileComment`, and `SPDX-FileAttributionText`.
  When modifying a copyrighted upstream file, also record `SPDX-FileCopyrightText` and <code><SyntaxText raw="'SPDX-FileContributor: Modified by LakeSail, Inc. in '<year>" /></code>.
  See `crates/sail-iceberg/src/spec/schema/mod.rs` for an example.
- When only a portion of a first-party file is copied or adapted from upstream code, wrap that section with `SPDX-SnippetBegin`, `SPDX-License-Identifier`, `SPDX-SnippetComment`, and `SPDX-SnippetEnd`.
  See `crates/sail-common-datafusion/src/metadata.rs` and `python/pysail/spark/datasource/kafka/planning.py` for Rust and Python examples.
- Link upstream URLs in SPDX headers to a pinned commit hash or release tag rather than a mutable branch name.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
