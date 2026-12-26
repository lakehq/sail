---
title: Documentation
rank: 40
---

# Documentation

This page documents authoring conventions for the VitePress documentation site and the Sphinx Python API reference.
Follow the general prose guidelines in [Writing Style](./writing).
For environment setup, formatting, and build commands, see [Documentation](../documentation/).

## Page Structure

- Keep section landing pages focused on a brief introduction and a `<PageList>` component, matching existing sections under `docs/development/`.
- Use `##` headings for general topics and reserve `###` subheadings for domain-specific sections.
- Focus documentation on conventions and intent that are not already enforced by linters or project configuration, and avoid duplicating project structure or commands covered in other guides.
- Reference representative source files in the repository instead of duplicating code samples when similar examples already exist in the codebase.

## Syntax Notation

- Use `SyntaxText` (wrapped in `<code>` for inline expressions) and `SyntaxBlock` (for multi-line grammar blocks) to render syntax placeholders rather than plain backticks.
- Import `SyntaxText` from `@theme/components/SyntaxText.vue` and `SyntaxBlock` from `@theme/components/SyntaxBlock.vue` in a `<script setup>` block at the bottom of the Markdown file.
  See `docs/guide/sql/identifiers.md` for an example.
- Pass a `raw` string to `SyntaxText` using `'text'` for terminal literals (doubling `'` to escape a literal single quote), `<name>` for non-terminals, `|` for alternatives, `[]` for optional parts, `()` for grouping, and `*` or `+` for repetition.
  See `docs/.vitepress/theme/components/SyntaxText.vue` for the complete token rules.

## Sphinx Python Docstrings

- Write docstrings for public Python classes, methods, and fixtures in Sphinx reST syntax using <code><SyntaxText raw="':param '<name>':'" /></code>, `:returns:`, `:yields:`, reST double backticks for literals such as `None`, and `:class:` or `:mod:` cross-references, since the Sphinx API reference uses `autodoc` and `autosummary` without Napoleon.
  See `python/pysail/spark/__init__.py` for an example.
- Keep internal helper docstrings concise, focusing on behavior and invariants without repeating parameter types already declared in annotations.

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
