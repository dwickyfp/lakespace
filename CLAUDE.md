# LakeSpace for Claude Code

The engineering contract for this repository is [AGENTS.md](AGENTS.md), and the
binding rules are in the rulebook, [docs/rules/](docs/rules/README.md). Both
are imported below so Claude Code reads the same rules as every other agent.
Scoped guides live beside the code they govern (`engine/AGENTS.md`,
`backend/AGENTS.md`, `frontend/AGENTS.md`, …), each with a `CLAUDE.md` that
imports it; the task router in AGENTS.md says which rule files and guides to
read for a change. Edit `AGENTS.md` or `docs/rules/`, never this file, when a
rule changes.

@AGENTS.md
@docs/rules/README.md
