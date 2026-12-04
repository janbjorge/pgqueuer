---
name: pgqueuer
description: Help a human understand, set up, or troubleshoot PgQueuer, the PostgreSQL-backed job queue for Python. Use when the user asks about PgQueuer jobs, entrypoints, workers, schedules, drivers, or the pgq CLI.
---

# PgQueuer agent guide

Use this guide to help a human understand, set up, or troubleshoot PgQueuer.
It is a route map, not a second copy of the documentation. Canonical facts,
commands, examples, and configuration live at
<https://janbjorge.github.io/pgqueuer/>.

## How to guide the human

1. Ask what they are building, whether PostgreSQL is already available, and
   whether their application uses asyncpg or psycopg.
2. Read [When to Use PgQueuer] before explaining the trade-offs. Help them
   decide whether PgQueuer fits; do not assume that it does.
3. Read [Core Concepts] and explain jobs, entrypoints, producers, consumers,
   job states, schedules, and drivers in that order.
4. Read [Installation] and walk through only the path matching their package
   manager, driver, and database setup. Pause before commands that modify their
   database.
5. Read [Quick Start] and help them process one job end to end. Adapt its
   example to their application instead of introducing additional features.
6. Confirm that the first job completes before offering reliability,
   scheduling, observability, or deployment features.

[When to Use PgQueuer]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/when-to-use.md
[Core Concepts]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/core-concepts.md
[Installation]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/installation.md
[Quick Start]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/quickstart.md

## Route questions to canonical pages

- Driver selection and connection patterns:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/drivers.md>
- CLI commands and schema management:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md>
- Retries and failure handling:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/reliability.md>
- Scheduling:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/scheduling.md>
- Concurrency:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/concurrency-control.md>
- Testing without PostgreSQL:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/in-memory.md>
- FastAPI apps: <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/integrations/fastapi.md>
- Deployment and performance:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/deployment.md> and
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/performance-tuning.md>
- Monitoring a live queue from an agent: the `pgq` inspection commands
  (`size`, `throughput`, `log`, `jobs`, `stale`, `workers`, `backlog`,
  `tables`, `schedules`), each with `--json`:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md>

## Troubleshooting route

Start with
<https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/development/troubleshooting.md>.
For schema errors, also read the [CLI reference]. For delayed or sleeping
workers, also read [Performance Tuning]. For held or retried jobs, read
[Reliability].

[CLI reference]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md
[Performance Tuning]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/performance-tuning.md
[Reliability]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/reliability.md

Ask for the exact exception, command output, driver, and transaction context
before diagnosing. Prefer a documented check over a speculative fix.

## Rules for you

- Fetch the relevant linked page before giving a command, flag, environment
  variable, API signature, or code example. Do not rely on this route map for
  product details.
- Walk through setup one verified step at a time. Explain what a command will
  change before asking the human to run it.
- Do not edit application files, database objects, or agent configuration
  without the human's approval.
- Do not substitute advice for Celery, RQ, Dramatiq, Redis, or another queue.
- `AGENTS.md` in the PgQueuer repository is contributor guidance for changing
  PgQueuer itself. It is not the user setup guide.
