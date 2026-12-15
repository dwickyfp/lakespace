# Rust skills

The Rust skills in this folder come from
[actionbook/rust-skills](https://github.com/actionbook/rust-skills) at
commit `5c40d3ad785193231b7d0dbfb8e1eb447e5edd94` (version 2.0.9), MIT
licensed. They are copied unchanged, in the skills-only layout.

| Skill | Covers |
| --- | --- |
| `coding-guidelines` | Naming, formatting, comments and clippy rules |
| `m01-ownership` to `m07-concurrency` | Ownership, resources, mutability, zero-cost abstractions, type-driven design, errors, concurrency |
| `m09-domain` to `m15-anti-pattern` | Domain modelling, performance, crate ecosystem, lifecycle, domain errors, mental models, anti-patterns |
| `unsafe-checker` | Review of `unsafe` code and FFI |
| `rust-router` | Picks the skill for a Rust question |
| `rust-refactor-helper`, `rust-call-graph`, `rust-code-navigator`, `rust-symbol-analyzer`, `rust-trait-explorer`, `rust-deps-visualizer` | Code navigation and refactoring |
| `meta-cognition-parallel` | Reasoning across the three layers the set uses |

Left out:

- `core-dynamic-skills` deletes and writes files under the user's home.
- `core-actionbook` and `core-agent-browser` need a browser MCP server that
  this repository does not configure.
- `rust-daily` and `rust-learner` fetch news and versions from the web.
- `core-fix-skill-docs` and `rust-skill-creator` edit skills, not code.
- The domain packs (`domain-*`) cover other domains: FinTech, IoT,
  embedded, web, CLI, cloud-native, ML.

`rust-router` still names `rust-learner` for version questions; check
versions with `cargo` and the pinned versions in `engine/Cargo.toml`
instead.

The engine's own rules in [engine/AGENTS.md](../../engine/AGENTS.md) win over
these skills where they differ: exact version pins, no forks of upstream
crates, one integration-test binary per crate, and the validation commands.

To update, copy the same folders from a newer commit and change the commit
above.
