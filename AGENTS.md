# AGENTS.md

PgQueuer is an async-first PostgreSQL job queue for Python 3.11+. Use `uv`.

## Hard constraints

1. Follow the hexagonal architecture. Business logic depends on ports, not infrastructure.
   Keep dependency direction intact; do not weaken import contracts to make a change pass.
2. Exercise senior-engineer judgment. Choose the simplest correct solution that meets the
   request. Follow the [Zen of Python](https://peps.python.org/pep-0020/) (`python -m this`):
   explicit is better than implicit, simple is better than complex, readability counts,
   and practicality beats purity. Complexity needs a concrete reason.

## Architecture

Under `pgqueuer/`:
- `domain/`: domain models and types; no dependencies on other project layers.
- `ports/`: protocols; depends on domain.
- `core/`: business logic; depends on domain and ports. Inject repositories and drivers.
- `adapters/`: infrastructure. CLI and web may call core; driven adapters must not.
- `metrics/`: presentation; depends on domain and ports.
- Root modules are public compatibility shims. Internal code imports canonical modules.

`core/applications.py` is the composition root. The import-linter contracts in
`pyproject.toml` define the checked boundaries and existing exceptions.

## Working standards

Write prose in ASD-STE100 (Simplified Technical English), as defined in
[ADR-0031](docs/adr/ADR-0031-project-prose-uses-simplified-technical-english.md).
Prefer short paragraphs over bullet-only explanations. Use lists when they make the text
easier to read.

- Read the affected code and tests first. Reuse existing patterns; keep changes within scope.
  Avoid speculative abstractions, unrelated cleanup, and dependencies without a concrete need.
- A fix needs a user report, or a failure that you can reproduce under realistic load. For
  a rare case with a small effect, state the limit in `docs/` and add no code.
- Prefer clear names and straightforward control flow. Optimize only against measured needs.
  Follow [PEP 8](https://peps.python.org/pep-0008/) where project conventions do not override it.
- Annotate signatures. Keep types precise; use typed access and protocols instead of
  reflection to work around type errors. No `Any` in `pgqueuer/`, `tools/`, or `examples/`;
  no `type: ignore` in `pgqueuer/`. Both mypy and ty must pass.
- Use `from __future__ import annotations` and absolute internal imports. Keep imports at
  module level, except optional integrations that must remain usable without their extras.
  Re-export public names with `from x import Name as Name`, not `__all__`.
- Keep runtime state on instances and pass dependencies explicitly. Avoid mutable global
  state and import-time resource creation. Prefer context managers for cleanup.
- Core execution and entrypoints stay async. Do not block the event loop.
- Handle failures explicitly. Use the existing `PgqException` hierarchy and
  `logconfig.logger`; do not silently swallow unexpected errors.
- Comments explain non-obvious decisions or invariants. Docstrings describe contracts.
  Omit narration and signature restatements; put longer design rationale in `docs/adr/`.
- Add focused tests for changed behavior and regression tests for fixes. Cover affected
  adapters and existing data where relevant. Document user-facing changes in `docs/`.

## SQL and schema

- Keep query statements as fixed SQL with fixed `$n` parameters in
  `pgqueuer/adapters/persistence/qb.py`; use descriptive aliases. See
  [ADR-0027](docs/adr/ADR-0027-sql-statements-are-fixed-text.md).
- Declare schema changes in `pgqueuer/domain/schema/`. Install and upgrade derive from that
  declaration; do not add a separate migration list. Match PostgreSQL's catalog spelling.
- The schema planner must never emit `DROP TABLE` or `DROP COLUMN`. Put removed columns in
  `retired()`. See [ADR-0016](docs/adr/ADR-0016-schema-upgrades-are-computed-from-the-live-database.md).
- For schema changes, run `test/test_schema_inspect.py` and `test/test_schema_convergence.py`;
  they must pass on supported PostgreSQL versions (14 through 18).
- SQL snapshots live in `test/query_shapes/`. Regenerate affected snapshots with
  `PGQUEUER_UPDATE_SNAPSHOTS=1` and review the diff.

## Verification

`pyproject.toml` owns lint, formatting, type-checking, and test configuration.
Run focused tests while working, then the full checks for code changes:

```bash
uv sync --frozen
uv run ruff check .
uv run ruff format . --check
uv run lint-imports
uv run mypy . --no-incremental
uv run ty check
uv run pytest
```

Run one file with `uv run pytest test/test_queries.py`; add `-n 0` for serial execution.
Database tests start PostgreSQL through Testcontainers; Docker must be running, or set
`EXTERNAL_POSTGRES_DSN`. Use the fixtures in `test/conftest.py` and keep tests isolated
across xdist workers. Details: [development guide](docs/development/development.md).

For docs-only changes, check the diff, links, and referenced commands. Report what you
verified and any checks you could not run.

## Versioning

Preserve public signatures, dataclass field order, import paths, CLI behavior, and schema
compatibility. Patch releases fix bugs; minor releases add backward-compatible features;
breaking public changes require a major release. Persistence internals may change in a
minor release with release notes, within the scope of
[ADR-0028](docs/adr/ADR-0028-persistence-internals-may-change-in-a-minor-release.md).

## Commit conventions

Use Conventional Commits: `<type>[optional scope]: <description> (#{PR_ID})`.
Write a lowercase imperative description; explain why in the body. Mark breaking changes
with `!` or a `BREAKING CHANGE:` footer. Follow the issue/PR templates and
[contribution rules](CONTRIBUTING.md#agentic-contributions), including the `Agentic` label.

If you create a PR, keep its body short and concise. State what changed, why, and how it
was tested. Complete the template without repeating the diff or adding a work diary.

Keep this file short: retain durable project constraints and link to existing documentation.
Do not duplicate tool configuration or add tutorials.
