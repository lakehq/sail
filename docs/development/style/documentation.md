---
title: Documentation
rank: 40
---

# Documentation

This page documents authoring conventions for the VitePress documentation site and the Sphinx Python API reference.
Follow the general prose guidelines in [Writing Style](./writing).
For environment setup, formatting, and build commands, see the [Documentation](../documentation/) guide.

## Page Structure

- Keep section landing pages focused on a brief introduction and a `<PageList>` component.
- Use `##` headings for general topics and reserve `###` subheadings for domain-specific sections.
- Reference representative source files instead of duplicating code samples when suitable examples already exist in the repository.

## Syntax Notation

- Use `SyntaxText` wrapped in `<code>` for inline expressions and `SyntaxBlock` for multi-line grammar blocks instead of plain backticks.
- Import `SyntaxText` from `@theme/components/SyntaxText.vue` and `SyntaxBlock` from `@theme/components/SyntaxBlock.vue` in a `<script setup>` block at the bottom of the Markdown file.
  See `docs/guide/sql/identifiers.md` for an example.
- Pass a `raw` string to `SyntaxText` using `'text'` for terminal literals, `<name>` for non-terminals, `|` for alternatives, `[]` for optional parts, `()` for grouping, and `*` or `+` for repetition.
  Double `'` to escape a literal single quote.
  See `docs/.vitepress/theme/components/SyntaxText.vue` for the complete token rules.

## Sphinx

- Write docstrings for public Python classes, methods, and fixtures in Sphinx reST syntax because the API reference uses `autodoc` and `autosummary` without Napoleon.
  Use <code><SyntaxText raw="':param '<name>':'" /></code>, `:returns:`, `:yields:`, double backticks for literals such as `None`, and `:class:` or `:mod:` cross-references.
  See `python/pysail/spark/__init__.py` for an example.
- Keep internal helper docstrings concise.
  Focus on behavior and invariants instead of repeating parameter types already declared in annotations.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
