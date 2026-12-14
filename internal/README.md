# internal/

Working notes kept in the repository for history. Nothing here is part of the shipped package.

- `agent-runs/`: run logs and handoff notes from the agent workflows that worked on this repo. Useful when tracing why a change landed. Not documentation for users.
- `plan-state/`: task-state files (`*.tasks.json`) from earlier implementation plans.
- `plans/`: the implementation plan documents those task-state files belong to, moved here from `docs/superpowers/plans/` so they stop shipping in the sdist. The `planPath` fields in `plan-state/` still name the old location.

These are excluded from the wheel and the sdist: `[tool.hatch.build.targets.sdist]` in `pyproject.toml` lists the paths that ship, and `internal/` is not one of them. Do not link to anything here from the README or from `docs/`.
