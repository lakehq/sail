---
title: Licensing
rank: 20
---

# Licensing

This page documents SPDX license headers and upstream attribution conventions followed across source files in the repository.

## First-Party Source Files

- Start every first-party source file with `SPDX-License-Identifier: Apache-2.0`.
  Use `//` in Rust files and `#` in Python and Gherkin `.feature` files.

## Upstream Attribution

- When adapting an entire file from an upstream project such as Apache Spark, Apache DataFusion, `iceberg-rust`, or `delta-rs`, add file-level SPDX attribution tags including `SPDX-FileNotice`, `SPDX-FileComment`, and `SPDX-FileAttributionText`.
  When modifying a copyrighted upstream file, also record `SPDX-FileCopyrightText` and <code><SyntaxText raw="'SPDX-FileContributor: Modified by LakeSail, Inc. in '<year>" /></code>.
- When copying or adapting only part of a first-party file from upstream code, wrap that section with `SPDX-SnippetBegin`, `SPDX-License-Identifier`, `SPDX-SnippetComment` or `SPDX-SnippetAttributionText`, and `SPDX-SnippetEnd`.
- Point upstream URLs in SPDX headers to a pinned commit hash or release tag rather than a mutable branch name.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
