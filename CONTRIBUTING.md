# Contributing to PgQueuer

First off, thank you for considering contributing to PgQueuer.

## How to Contribute

There are many ways you can contribute to PgQueuer, from writing tutorials or blog posts, improving the documentation, submitting bug reports and feature requests, or writing code which can be incorporated into PgQueuer itself.

Below you will find a set of guidelines to follow when contributing. These are mostly guidelines, not rules, so use your best judgement and feel free to propose changes to this document.

### Reporting Bugs

Before submitting bug reports, please check the issue list to avoid duplicating issues. When you are creating a bug report, please include as many details as possible by filling out the provided template. The more details you provide, the easier it will be for others to resolve the issue.

### Feature Requests

Feature requests are welcome. But take a moment to find out whether your idea fits with the scope and aims of the project. It's up to you to make a strong case to convince the project's developers of the merits of this feature. Please provide as much detail and context as possible, which includes explaining why you're requesting the feature.

### Pull Requests

Keep PR bodies short. State what changed, why, and how it was tested.
Complete the template without repeating the diff or adding a work diary.

Please follow these steps to have your contribution considered by the maintainers:

1. Follow all instructions in the template.
2. Follow the [style guides](#style-guides) for Python.
3. After you submit your pull request, verify that all status checks are passing.
4. Ensure the following run successfully locally: `uv sync --frozen`, `uv run ruff check .`, `uv run ruff format . --check`, `uv run lint-imports`, `uv run mypy .`, `uv run ty check`, and `uv run pytest`.

While the prerequisites above must be satisfied prior to having your pull request reviewed, the reviewer(s) may ask you to complete additional design work, tests, or other changes before your pull request can be ultimately accepted.

### Agentic Contributions

Issues and pull requests written mainly by an AI agent or coding assistant are welcome. They **must** carry the `Agentic` label.

* Apply the `Agentic` label when you open the issue or pull request. If you don't have permission to set labels, write "Agentic" on the first line of the description and a maintainer will add the label.
* A human is responsible for every agentic contribution. Read what the agent produced, check that it is correct, and be ready to answer review comments yourself.
* Agentic pull requests follow the same rules as any other pull request, including the template, the style guides, and the local checks listed above.

Maintainers may close agentic issues or pull requests that are missing the label.

## Style Guides

Use ASD-STE100 (Simplified Technical English) for project prose. See
[ADR-0031](docs/adr/ADR-0031-project-prose-uses-simplified-technical-english.md)
for the scope and rationale.

### Git Commit Messages

This project uses [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/). See the full specification in [AGENTS.md](AGENTS.md#commit-conventions).

```
<type>[optional scope]: <description> (#{PR_ID})
```

* **type**: `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, etc.
* Use imperative mood, lowercase description, no trailing period.
* Append `!` after type/scope for breaking changes (e.g. `feat!:`).
* Reference the PR number at the end: `(#123)`.

### Python Styleguide

Adhere to the [PEP 8](https://pep8.org/) style guide, using `ruff` for automatic formatting. Ensure that your submissions are clean by running `ruff` before submitting a pull request. This will help maintain code consistency and readability across the project.

### Documentation Styleguide

* Use Markdown for formatting.
* Document new code based on existing documentation patterns.
* Update the README, if necessary, depending on the changes.

### Testing

Before opening a pull request run the full test suite locally by executing:
`uv sync --frozen && uv run ruff check . && uv run ruff format . --check && uv run lint-imports && uv run mypy . && uv run ty check && uv run pytest`

## Community

Discussions about PgQueuer take place on this repository's [Issues](https://github.com/janbjorge/pgqueuer/issues) and [Pull Requests](https://github.com/janbjorge/pgqueuer/pulls) sections. Anybody is welcome to join these conversations.
All participants are expected to follow our [Code of Conduct](CODE_OF_CONDUCT.md).
