---
title: Comments
rank: 30
---

# Comments

This page documents code comment conventions followed across the repository.
Follow the general prose guidelines in [Writing Style](./writing) when writing comments.

## General Conventions

- Comment on invariants, workarounds, and non-obvious rationale rather than restating what the code already expresses.
- Wrap code concepts (such as identifiers, types, literals, keywords, flags, and file paths) in backticks inside comments to distinguish them from surrounding prose.
- Write actionable <code><SyntaxText raw="'TODO: '<description>" /></code> comments with context rather than leaving bare placeholders.
- Link upstream URLs in `Reference:` comments to a pinned commit hash or release tag rather than a mutable branch name.

## Language-Specific Comments

### Rust

- Place a <code><SyntaxText raw="'// SAFETY: '<justification>" /></code> comment immediately above every `unsafe` block or `unsafe impl` explaining why the invariants hold.
  See `crates/sail-mimalloc/src/lib.rs` for an example.
- Include a `reason` argument on `#[expect(...)]` attributes whenever the justification for the suppression is not immediately obvious.

### Python

- Suppress only the narrowest specific rule code using <code><SyntaxText raw="'# noqa: '<code>" /></code> rather than a bare `# noqa` when an inline lint suppression is unavoidable.
- Group cohesive sections in longer Python runtime modules with lightweight banner comments when it aids navigation.
- Keep internal helper docstrings concise, focusing on behavior and invariants without repeating parameter types already declared in annotations.
  For public Python API docstrings rendered by Sphinx, see [Documentation](./documentation#sphinx-python-docstrings).

<script setup>
import SyntaxText from "@theme/components/SyntaxText.vue";
</script>
