"""Check that the kept tests catch the faults that the removed tests catch.

Issue #1256 removes redundant tests. Each removal PR runs this tool from the repo
root, for its removed tests and their covers::

    uv run python tools/fault_check.py --spec spec.json --base origin/main \
        --out report.json --md report.md [--head HEAD] [--jobs 4] [--max-mutants 25] \
        [--checks 1,2,3,4,5] [--keep-scratch]

--base is a git ref where the removed tests still exist. --head is the PR. In
test/, the diff from base to head may only delete files, whole statements and
class members, and change imports. Else the tool stops with exit code 2, since
the checks run the kept tests as the base has them. The spec::

    {
      "removed": [{"id": "test/test_queries.py::test_queries_put",
                   "covers": ["test/test_queries.py"]}],
      "race": ["test/test_x.py::test_concurrent_dequeue"],
      "sql_fault_deselect": ["test/test_statement_snapshots.py"],
      "faults": null
    }

A cover is a node id or a test file. Empty covers mean the kept tests in the file
of the removed test. "faults": null selects the built-in SQL and race faults. A
list of {"name", "file", "old", "new", "count"} replaces them. Items with the same
name form one fault. Each race id must name a test of the base.

The checks, from the issue section "Checks for each PR":

1. Coverage floor: lines and branches that a removed test runs and that no kept
   test of the run runs.
2. Differential mutation: mutants on the lines that a removed test runs. A
   survivor is a mutant that the removed test detects and no cover detects.
3. SQL and race faults, with the same rule. In checks 2 and 3, when one cover
   alone detects a fault, it runs once more under the fault and must fail again.
4. When only race covers detect a fault, they run 20 more times. They must fail
   each time.
5. Each kept race test runs 50 times on clean code. It must pass each time.

Each run uses a scratch copy that git archive makes, so the worktree stays as it
is. A test detects a fault when its outcome differs from the clean run. A test
that hangs for 30 s counts as failed, and the run goes on with the tests after
it. Exit code 0 means that each removed test passes, 1 that one fails, 2 a tool
error.
"""

from __future__ import annotations

import argparse
import ast
import concurrent.futures
import contextlib
import itertools
import json
import os
import queue
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import Counter
from collections.abc import Iterator, Sequence
from pathlib import Path
from types import TracebackType
from typing import Literal, NamedTuple, Self, cast

from coverage import CoverageData

SEED = 1256
RACE_REPEATS = 20
RACE_STABILITY_RUNS = 50
# pyproject caps a test body at 20 s; 30 s leaves room for fixture setup.
TEST_TIMEOUT_SECONDS = 30
RUN_TIMEOUT_SECONDS = 1800
ALL_CHECKS = frozenset({1, 2, 3, 4, 5})
PLUGIN_NAME = "pgq_fault_plugin"
DEQUEUE = "pgqueuer/adapters/persistence/dequeue.py"
QB = "pgqueuer/adapters/persistence/qb.py"
QUEUE_SCHEMA = "pgqueuer/domain/schema/queue.py"
SCOPE_NOTE = (
    "Check 1 uses only the test files of this run. "
    "Thus it can show too many lost lines, but not too few. "
    "Checks 1 and 2 use only the body of a removed test, not its setup or teardown. "
    "A session fixture runs in the setup of the first test."
)
HAND_NOTE = (
    "Mutants do not cover string constants (SQL text), dataclass flags or exception chaining; "
    "review those removals by hand."
)

# Loaded into each pytest run with -p. It records outcomes as JSON lines, checks
# that pgqueuer comes from the scratch copy, and drops the databases of the
# session from the shared server.
PLUGIN_SOURCE = """\
from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

import psycopg
import pytest
from psycopg import sql

OUT = Path(os.environ["PGQ_FAULT_OUT"])
ROOT = Path(os.environ["PGQ_FAULT_ROOT"]).resolve()
DESELECT = json.loads(os.environ["PGQ_FAULT_DESELECT"])
DATABASES = set()


def record(**fields):
    with OUT.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(fields) + "\\n")


def matches(nodeid, target):
    # Same rule as matches() in tools/fault_check.py. --deselect matches any prefix.
    return nodeid == target or nodeid.startswith((target + "::", target + "["))


def pytest_collection_modifyitems(config, items):
    keep, drop = [], []
    for item in items:
        (drop if any(matches(item.nodeid, t) for t in DESELECT) else keep).append(item)
    if drop:
        config.hook.pytest_deselected(items=drop)
        items[:] = keep


def pytest_collection_finish(session):
    module = sys.modules.get("pgqueuer")
    where = None if module is None else module.__file__
    record(pgqueuer=where)
    if where is not None and not Path(where).resolve().is_relative_to(ROOT):
        pytest.exit(f"fault_check: pgqueuer came from {where}, not from {ROOT}", returncode=3)


def pytest_collectreport(report):
    if report.failed:
        record(collect_error=report.nodeid)


def pytest_runtest_logstart(nodeid, location):
    record(start=nodeid)


def pytest_runtest_logreport(report):
    record(nodeid=report.nodeid, when=report.when, failed=report.failed)


def pytest_sessionfinish(session):
    record(finished=True)


def note_database(name):
    if name not in DATABASES:
        DATABASES.add(name)
        record(database=name)


@pytest.hookimpl(wrapper=True)
def pytest_fixture_setup(fixturedef, request):
    # Note each database that conftest makes. When migrated_db fails, its name is in
    # the local "template" of the fixture frame.
    try:
        result = yield
    except BaseException as exc:
        frame = exc.__traceback__
        while frame is not None:
            name = frame.tb_frame.f_locals.get("template")
            if isinstance(name, str) and name.startswith("parent_"):
                note_database(name)
            frame = frame.tb_next
        raise
    if fixturedef.argname in ("dsn", "migrated_db") and isinstance(result, str):
        note_database(urlparse(result).path.strip("/"))
    return result


def drop_databases(names):
    if not names:
        return
    url = urlparse(os.environ["EXTERNAL_POSTGRES_DSN"])._replace(path="/postgres").geturl()
    drop = sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)")
    try:
        with psycopg.connect(url, autocommit=True) as conn:
            for name in sorted(names):
                conn.execute(drop.format(sql.Identifier(name)))
    except psycopg.Error as exc:
        record(drop_error=str(exc))


def pytest_unconfigure(config):
    # conftest cleans up with pgqueuer code, which a fault can break. Drop all here.
    drop_databases(DATABASES)


if __name__ == "__main__":
    # fault_check.py runs this file when pytest ended early, as pytest-timeout does.
    for line in OUT.read_text(encoding="utf-8").splitlines() if OUT.exists() else []:
        try:
            DATABASES.add(json.loads(line)["database"])
        except (ValueError, KeyError):
            pass
    drop_databases(DATABASES)
"""


class ToolError(Exception):
    """A problem with the spec, the base or a run. It is not a test result."""


class Edit(NamedTuple):
    """Replace *old* with *new* in *file*. *old* must occur *copies* times."""

    file: str
    old: str
    new: str
    copies: int


class Fault(NamedTuple):
    name: str
    edits: tuple[Edit, ...]


class Removed(NamedTuple):
    id: str
    covers: tuple[str, ...]


class Spec(NamedTuple):
    removed: tuple[Removed, ...]
    race: tuple[str, ...]
    sql_fault_deselect: tuple[str, ...]
    faults: tuple[Fault, ...]


class Span(NamedTuple):
    """A text span on one line. The columns are UTF-8 byte offsets, as in ast."""

    line: int
    col: int
    end_col: int


class Mutant(NamedTuple):
    file: str
    line: int
    col: int
    end_col: int
    op: str
    old: str
    new: str

    @property
    def label(self) -> str:
        return f"{self.file}:{self.line} {self.op}: {self.old} -> {self.new}"


class Job(NamedTuple):
    """One pytest run. *patch* maps a path to the text it has during the run."""

    label: str
    targets: tuple[str, ...]
    patch: dict[str, str]
    deselect: tuple[str, ...] = ()
    coverage: bool = False


class Run(NamedTuple):
    failed: dict[str, bool]
    seconds: float
    returncode: int
    worker: Path
    complete: bool


class Part(NamedTuple):
    """What one pytest process recorded. *hung* is the test that pytest-timeout ended."""

    failed: dict[str, bool]
    returncode: int
    finished: bool
    hung: str | None


class Probe(NamedTuple):
    """A mutant or a SQL fault, and the removed tests that its run includes."""

    kind: Literal["mutant", "fault"]
    name: str
    removed: tuple[Removed, ...]
    job: Job
    mutant: Mutant | None = None
    fault: Fault | None = None


class Outcome(NamedTuple):
    probe: Probe
    ran: frozenset[str]
    detected: frozenset[str]


class CoverageFacts(NamedTuple):
    lines: dict[str, set[int]]
    cover_lines: dict[str, set[int]]
    lost_lines: dict[str, set[int]]
    lost_branches: dict[str, set[tuple[int, int]]]


class Repeat(NamedTuple):
    """Check 4: per race cover, the runs out of RACE_REPEATS that failed."""

    probe: str
    failures: dict[str, int]


class Row(NamedTuple):
    id: str
    covers: tuple[str, ...]
    lost_line_count: int
    lost_lines: list[str]
    lost_branches: list[str]
    mutants_run: int
    mutants_detected: int
    survivors: list[Mutant]
    faults_run: list[str]
    faults_detected: list[str]
    fault_survivors: list[str]
    unstable_race_covers: list[str]
    reasons: list[str]

    @property
    def result(self) -> str:
        return "FAIL" if self.reasons else "PASS"


class Report(NamedTuple):
    base: str
    commit: str
    checks: frozenset[int]
    max_mutants: int
    baseline_tests: int
    rows: list[Row]
    outcomes: list[Outcome]
    repeats: list[Repeat]
    race_tests: tuple[str, ...]
    race_runs: int
    unstable: dict[str, int]
    notes: list[str]
    seconds: float

    @property
    def passed(self) -> bool:
        return not self.unstable and not any(row.reasons for row in self.rows)


def default_faults() -> tuple[Fault, ...]:
    """The faults of issue #1256, check 3, as exact text edits on the base.

    A removed filter or check becomes `... OR TRUE` where the SQL must keep a
    bind parameter, because PostgreSQL rejects a parameter that no clause uses.
    """
    return (
        Fault(
            "dequeue_no_for_update_skip_locked",
            (
                Edit(DEQUEUE, "FOR UPDATE SKIP LOCKED\n", "\n", 3),
                Edit(DEQUEUE, "FOR UPDATE OF target SKIP LOCKED\n", "\n", 1),
            ),
        ),
        Fault("dequeue_no_skip_locked", (Edit(DEQUEUE, "SKIP LOCKED\n", "\n", 4),)),
        Fault("schedule_no_for_update_skip_locked", (Edit(QB, "FOR UPDATE SKIP LOCKED", "", 1),)),
        Fault(
            "aggregate_logs_no_advisory_lock",
            (
                Edit(
                    QB,
                    "f\"pg_try_advisory_xact_lock(hashtext('{stats}'))\" if advisory_lock else",
                    "",
                    1,
                ),
            ),
        ),
        Fault(
            "no_slot_unique_index",
            (
                Edit(
                    QUEUE_SCHEMA,
                    '(slot IS NOT NULL))",  # noqa: E501\n            unique=True,',
                    '(slot IS NOT NULL))",',
                    1,
                ),
            ),
        ),
        Fault(
            "no_dedupe_unique_index",
            (
                Edit(
                    QUEUE_SCHEMA,
                    '{dedupe_predicate(settings)}",\n            unique=True,',
                    '{dedupe_predicate(settings)}",',
                    1,
                ),
            ),
        ),
        Fault(
            "log_jobs_no_owner_check",
            (
                Edit(
                    QB,
                    "q.queue_manager_id = js.queue_manager_id\n                    OR",
                    "js.queue_manager_id IS NOT NULL\n                    OR",
                    1,
                ),
                Edit(QB, "OR q.queue_manager_id = js.queue_manager_id)", "OR TRUE)", 1),
            ),
        ),
        Fault(
            "retry_job_no_owner_check",
            (Edit(QB, "OR queue_manager_id = $4::uuid)", "OR TRUE)", 1),),
        ),
        Fault(
            "dequeue_no_stale_filter",
            (
                Edit(
                    DEQUEUE,
                    "AND stale.heartbeat < NOW() - $3::interval",
                    "AND (stale.heartbeat < NOW() - $3::interval OR TRUE)",
                    1,
                ),
            ),
        ),
        Fault("enqueue_no_on_conflict", (Edit(QB, "{on_conflict_clause}", "", 1),)),
        Fault(
            "aggregate_logs_no_on_conflict",
            (
                Edit(
                    QB,
                    "\n        ON CONFLICT ({unique_count_key()}) DO UPDATE SET\n"
                    "            count = {stats}.count + EXCLUDED.count",
                    "",
                    1,
                ),
            ),
        ),
        Fault(
            "schedule_no_on_conflict",
            (Edit(QB, "\n        ON CONFLICT (entrypoint, expression) DO NOTHING", "", 1),),
        ),
    )


# ---------------------------------------------------------------------------
# Spec
# ---------------------------------------------------------------------------


def strings(value: object, where: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ToolError(f"spec: {where} must be a list of strings")
    items = tuple(item for item in value if isinstance(item, str))
    if len(items) != len(value):
        raise ToolError(f"spec: {where} must be a list of strings")
    return items


def json_object(value: object, where: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ToolError(f"spec: {where} must be an object")
    return cast("dict[str, object]", value)  # JSON object keys are strings


def text_field(item: dict[str, object], key: str, where: str) -> str:
    value = item.get(key)
    if not isinstance(value, str):
        raise ToolError(f"spec: {where}.{key} must be a string")
    return value


def parse_faults(value: object) -> tuple[Fault, ...]:
    if value is None:
        return default_faults()
    if not isinstance(value, list):
        raise ToolError("spec: faults must be null or a list")
    edits: dict[str, list[Edit]] = {}
    for index, entry in enumerate(value):
        where = f"faults[{index}]"
        item = json_object(entry, where)
        count = item.get("count")
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            raise ToolError(f"spec: {where}.count must be a positive integer")
        name, file, old, new = (
            text_field(item, key, where) for key in ("name", "file", "old", "new")
        )
        edits.setdefault(name, []).append(Edit(file, old, new, count))
    return tuple(Fault(name, tuple(group)) for name, group in edits.items())


def load_spec(path: Path) -> Spec:
    try:
        raw: object = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ToolError(f"spec: cannot read {path}: {exc}") from exc
    spec = json_object(raw, "the top level")
    entries = spec.get("removed")
    if not isinstance(entries, list) or not entries:
        raise ToolError("spec: 'removed' must be a list with one or more tests")
    removed: list[Removed] = []
    for index, entry in enumerate(entries):
        where = f"removed[{index}]"
        item = json_object(entry, where)
        test_id = text_field(item, "id", where)
        if "::" not in test_id:
            raise ToolError(f"spec: {where}.id must be a node id, not {test_id!r}")
        covers = strings(item.get("covers", []), f"{where}.covers")
        removed.append(Removed(test_id, covers or (test_id.split("::")[0],)))
    return Spec(
        removed=tuple(removed),
        race=strings(spec.get("race", []), "race"),
        sql_fault_deselect=strings(spec.get("sql_fault_deselect", []), "sql_fault_deselect"),
        faults=parse_faults(spec.get("faults")),
    )


def fault_patch(fault: Fault, base: dict[str, str]) -> dict[str, str]:
    """Apply the edits of *fault* to the base texts. Stop when a count differs."""
    patch: dict[str, str] = {}
    for edit in fault.edits:
        if edit.file not in base:
            raise ToolError(f"fault {fault.name}: {edit.file} does not exist in the base")
        text = patch.get(edit.file, base[edit.file])
        found = text.count(edit.old)
        if found != edit.copies:
            raise ToolError(
                f"fault {fault.name}: {edit.file} has {found} copies of {edit.old!r}, "
                f"the spec expects {edit.copies}"
            )
        patch[edit.file] = text.replace(edit.old, edit.new)
    return patch


# ---------------------------------------------------------------------------
# Test selection
# ---------------------------------------------------------------------------


def matches(nodeid: str, target: str) -> bool:
    """Tell if *nodeid* is *target* or sits in it: a file, a class or a parametrized test."""
    return nodeid == target or nodeid.startswith((f"{target}::", f"{target}["))


def matches_any(nodeid: str, targets: Sequence[str]) -> bool:
    return any(matches(nodeid, target) for target in targets)


def context_pattern(targets: Sequence[str], phases: str = "setup|run|teardown") -> str:
    """Regex for the pytest-cov contexts ("nodeid|phase") of the tests in *targets*."""
    parts = [re.escape(t) + (r"(?:\[.*|::.*)?" if "::" in t else r"::.*") for t in targets]
    if not parts:
        return "(?!)"
    return "(?:" + "|".join(parts) + r")\|(?:" + phases + ")"


def unique(items: Iterator[str] | Sequence[str]) -> tuple[str, ...]:
    return tuple(dict.fromkeys(items))


# ---------------------------------------------------------------------------
# Mutants
# ---------------------------------------------------------------------------

FLIPPED: dict[type[ast.cmpop], tuple[str, str]] = {
    ast.Eq: ("==", "!="),
    ast.NotEq: ("!=", "=="),
    ast.Lt: ("<", ">="),
    ast.GtE: (">=", "<"),
    ast.LtE: ("<=", ">"),
    ast.Gt: (">", "<="),
    ast.Is: ("is", "is not"),
    ast.IsNot: ("is not", "is"),
    ast.In: ("in", "not in"),
    ast.NotIn: ("not in", "in"),
}
PASSABLE = (
    ast.Assign,
    ast.AugAssign,
    ast.AnnAssign,
    ast.Expr,
    ast.Return,
    ast.Raise,
    ast.Assert,
    ast.Delete,
    ast.Break,
    ast.Continue,
    ast.Import,
    ast.ImportFrom,
)


def span(node: ast.expr | ast.stmt) -> Span | None:
    """The span of *node* when it sits on one line."""
    if node.end_lineno != node.lineno or node.end_col_offset is None:
        return None
    return Span(node.lineno, node.col_offset, node.end_col_offset)


def text_at(lines: list[bytes], where: Span) -> str:
    return lines[where.line - 1][where.col : where.end_col].decode()


def operator_span(lines: list[bytes], left: ast.expr, right: ast.expr, word: str) -> Span | None:
    """The span of the operator *word* between two operands on one line."""
    if left.end_lineno != right.lineno or left.end_col_offset is None:
        return None
    gap = lines[right.lineno - 1][left.end_col_offset : right.col_offset]
    core = gap.strip(b" \t()")
    if b" ".join(core.split()) != word.encode():
        return None
    start = left.end_col_offset + gap.index(core)
    return Span(right.lineno, start, start + len(core))


def is_not(node: ast.expr) -> bool:
    return isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not)


def expression_candidates(node: ast.AST, lines: list[bytes]) -> Iterator[tuple[Span, str, str]]:
    if isinstance(node, ast.Compare):
        operands = [node.left, *node.comparators]
        for op, left, right in zip(node.ops, operands, operands[1:], strict=False):
            word, flipped = FLIPPED[type(op)]
            if where := operator_span(lines, left, right, word):
                yield where, "compare", flipped
    elif isinstance(node, ast.BoolOp):
        word, other = ("and", "or") if isinstance(node.op, ast.And) else ("or", "and")
        for left, right in itertools.pairwise(node.values):
            if where := operator_span(lines, left, right, word):
                yield where, "bool_op", other
    elif isinstance(node, ast.UnaryOp) and is_not(node) and (where := span(node)):
        yield where, "drop_not", text_at(lines, where).removeprefix("not").lstrip()
    elif isinstance(node, ast.Constant) and (where := span(node)):
        if isinstance(node.value, bool):
            yield where, "bool_flip", str(not node.value)
        elif isinstance(node.value, int):
            yield where, "int_plus_one", str(node.value + 1)


def statement_candidates(node: ast.AST, lines: list[bytes]) -> Iterator[tuple[Span, str, str]]:
    if (
        isinstance(node, ast.If | ast.While)
        and not is_not(node.test)
        and (where := span(node.test))
    ):
        yield where, "negate_test", f"not ({text_at(lines, where)})"
    if isinstance(node, ast.Return) and node.value is not None:
        is_none = isinstance(node.value, ast.Constant) and node.value.value is None
        if not is_none and (where := span(node.value)):
            yield where, "return_none", "None"
    inert = (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)) or (
        isinstance(node, ast.AnnAssign) and node.value is None
    )
    if isinstance(node, PASSABLE) and not inert and (where := span(node)):
        yield where, "stmt_pass", "pass"


def walk(tree: ast.AST) -> Iterator[ast.AST]:
    """Like ast.walk, but skip f-strings: their inner positions are wrong before 3.12."""
    stack = [tree]
    while stack:
        node = stack.pop()
        yield node
        stack.extend(c for c in ast.iter_child_nodes(node) if not isinstance(c, ast.JoinedStr))


def apply_mutant(source: str, mutant: Mutant) -> str:
    lines = source.split("\n")
    raw = lines[mutant.line - 1].encode()
    if raw[mutant.col : mutant.end_col].decode() != mutant.old:
        raise ToolError(f"{mutant.label}: the source text differs")
    lines[mutant.line - 1] = (
        raw[: mutant.col] + mutant.new.encode() + raw[mutant.end_col :]
    ).decode()
    return "\n".join(lines)


def parses(source: str) -> bool:
    try:
        ast.parse(source)
    except SyntaxError:
        return False
    return True


def generate_mutants(path: str, source: str) -> list[Mutant]:
    """Each one-line mutant of *source* that still parses, in line order."""
    lines = [line.encode() for line in source.split("\n")]
    found: dict[Mutant, None] = {}
    for node in walk(ast.parse(source)):
        for where, op, new in itertools.chain(
            expression_candidates(node, lines), statement_candidates(node, lines)
        ):
            mutant = Mutant(
                path, where.line, where.col, where.end_col, op, text_at(lines, where), new
            )
            if mutant.old != new and parses(apply_mutant(source, mutant)):
                found[mutant] = None
    return sorted(found, key=lambda m: (m.line, m.col, m.op, m.new))


# ---------------------------------------------------------------------------
# Runs
# ---------------------------------------------------------------------------


def git(*args: str) -> subprocess.CompletedProcess[bytes]:
    try:
        return subprocess.run(["git", *args], check=True, capture_output=True)  # noqa: S603, S607
    except subprocess.CalledProcessError as exc:
        raise ToolError(f"git {' '.join(args)}: {exc.stderr.decode().strip()}") from exc


def kept_statements(source: str) -> list[str]:
    """The statements of a test module, imports left out. A class counts by its members."""
    dumps: list[str] = []
    for node in ast.parse(source).body:
        if isinstance(node, ast.Import | ast.ImportFrom):
            continue
        if isinstance(node, ast.ClassDef):
            members, node.body = node.body, []
            dumps += [f"{node.name}: {ast.dump(member)}" for member in members]
        dumps.append(ast.dump(node))
    return dumps


def check_only_removals(base: str, head: str) -> None:
    """Stop unless each statement that *head* has in test/ is in *base* as it is.

    The checks run the kept tests as the base has them, so a changed kept test would
    go unchecked.
    """
    fork = git("merge-base", base, head).stdout.decode().strip()
    diff = git("diff", "--name-status", "--no-renames", fork, head, "--", "test")
    for line in diff.stdout.decode().splitlines():
        status, path = line.split("\t")
        if status == "D":
            continue
        if not path.endswith(".py"):
            raise ToolError(f"{path}: {head} adds or changes a file that is not Python")
        old = "" if status == "A" else git("show", f"{fork}:{path}").stdout.decode()
        new = git("show", f"{head}:{path}").stdout.decode()
        if Counter(kept_statements(new)) - Counter(kept_statements(old)):
            raise ToolError(f"{path}: {head} adds or changes code, not only tests and imports")


class Records(NamedTuple):
    failed: dict[str, bool]
    origin: str | None
    finished: bool
    hung: str | None


def read_records(path: Path) -> Records:
    """Read the JSON lines that the plugin wrote for one pytest process."""
    failed: dict[str, bool] = {}
    origin: str | None = None
    started: list[str] = []
    done: set[str] = set()
    finished = False
    lines = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    for line in lines:
        try:
            record: object = json.loads(line)
        except ValueError:  # the last line of a killed run
            continue
        if not isinstance(record, dict):
            continue
        nodeid, where, start = record.get("nodeid"), record.get("pgqueuer"), record.get("start")
        if isinstance(nodeid, str):
            failed[nodeid] = failed.get(nodeid, False) or record.get("failed") is True
            if record.get("when") == "teardown":
                done.add(nodeid)
        if isinstance(where, str):
            origin = where
        if isinstance(start, str):
            started.append(start)
        finished = finished or record.get("finished") is True
    hung = next((n for n in reversed(started) if n not in done), None)
    return Records(failed, origin, finished, hung)


def kill(process: subprocess.Popen[bytes]) -> None:
    """Kill pytest and the processes it started."""
    with contextlib.suppress(ProcessLookupError):
        os.killpg(process.pid, signal.SIGKILL)


def tail(path: Path, count: int = 40) -> str:
    return "\n".join(path.read_text(encoding="utf-8", errors="replace").splitlines()[-count:])


class Runner:
    """Run pytest jobs in parallel. Each worker has its own scratch copy of the base."""

    def __init__(self, commit: str, jobs: int, *, keep: bool) -> None:
        # shortcut: the fixed /tmp dir and os.killpg tie the tool to POSIX hosts.
        self.root = Path(tempfile.mkdtemp(prefix="pgq-fault.", dir="/tmp")).resolve()
        self.keep = keep
        self.logs = self.root / "runs"
        self.plugin = self.root / "plugin"
        self.counter = itertools.count()
        self.lock = threading.Lock()
        self.processes: set[subprocess.Popen[bytes]] = set()
        self.free = queue.Queue[Path]()
        self.pool = concurrent.futures.ThreadPoolExecutor(max_workers=jobs)
        self.logs.mkdir()
        self.plugin.mkdir()
        (self.plugin / f"{PLUGIN_NAME}.py").write_text(PLUGIN_SOURCE, encoding="utf-8")
        print(f"fault_check: scratch copies in {self.root}", file=sys.stderr)
        archive = git("archive", commit).stdout
        self.workers = [self.root / f"w{index}" for index in range(jobs)]
        for worker in self.workers:
            worker.mkdir()
            subprocess.run(["tar", "-x", "-C", str(worker)], input=archive, check=True)  # noqa: S603, S607
            self.free.put(worker)

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)
        with self.lock:
            for process in self.processes:
                kill(process)
        self.pool.shutdown(wait=True)
        if self.keep:
            print(f"fault_check: kept the scratch copies in {self.root}", file=sys.stderr)
        else:
            shutil.rmtree(self.root, ignore_errors=True)

    def base_texts(self) -> dict[str, str]:
        """Each Python file of the base, by repo path."""
        worker = self.workers[0]
        return {
            path.relative_to(worker).as_posix(): path.read_bytes().decode()
            for path in sorted(worker.rglob("*.py"))
        }

    def run(self, job: Job) -> Run:
        worker = self.free.get()
        try:
            originals = {rel: (worker / rel).read_bytes() for rel in job.patch}
            for rel, text in job.patch.items():
                (worker / rel).write_bytes(text.encode())
            try:
                return self.resume(worker, job)
            finally:
                for rel, data in originals.items():
                    (worker / rel).write_bytes(data)
        finally:
            self.free.put(worker)

    def resume(self, worker: Path, job: Job) -> Run:
        """Run *job*. When a test hangs, count it as failed and run the tests after it."""
        start = time.monotonic()
        failed: dict[str, bool] = {}
        deselect = job.deselect
        while True:
            budget = RUN_TIMEOUT_SECONDS - (time.monotonic() - start)
            part = self.pytest(worker, job._replace(deselect=deselect), max(budget, 1))
            for nodeid, value in part.failed.items():
                failed[nodeid] = failed.get(nodeid, False) or value
            if part.finished or part.hung is None or time.monotonic() - start > RUN_TIMEOUT_SECONDS:
                seconds = time.monotonic() - start
                return Run(failed, seconds, part.returncode, worker, complete=part.finished)
            failed[part.hung] = True
            deselect = (*job.deselect, *failed)

    def pytest(self, worker: Path, job: Job, budget: float) -> Part:
        number = next(self.counter)
        out, log = self.logs / f"{number}.jsonl", self.logs / f"{number}.log"
        command = [
            *(sys.executable, "-m", "pytest", *job.targets),
            *("-p", PLUGIN_NAME, "-p", "no:cacheprovider", "-n", "0", "-q"),
            f"--timeout={TEST_TIMEOUT_SECONDS}",
            # The signal method can raise in another asyncio task and leave the test
            # in a loop. The thread method ends pytest, and resume() runs the rest.
            *("--timeout-method=thread", "-o", "timeout_func_only=false"),
        ]
        env = {
            **os.environ,
            # No .pyc files: a mutant with the same size and mtime can load a stale one.
            "PYTHONDONTWRITEBYTECODE": "1",
            # The worker goes on PYTHONPATH too, so a test subprocess imports its pgqueuer.
            "PYTHONPATH": os.pathsep.join((str(self.plugin), str(worker))),
            "PGQ_FAULT_OUT": str(out),
            "PGQ_FAULT_ROOT": str(worker),
            "PGQ_FAULT_DESELECT": json.dumps(job.deselect),
        }
        if job.coverage:
            command += ["--cov=pgqueuer", "--cov-branch", "--cov-context=test", "--cov-report="]
            env["COVERAGE_FILE"] = str(self.root / "coverage.db")
            # The sysmon core of Python 3.12+ records a line only for the first test
            # that runs it, so per-test contexts need the trace core.
            env["COVERAGE_CORE"] = "ctrace"
        with log.open("wb") as handle:
            process = subprocess.Popen(  # noqa: S603 - argv list, no shell
                command,
                cwd=worker,
                env=env,
                stdout=handle,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
            with self.lock:
                self.processes.add(process)
            try:
                returncode = process.wait(timeout=budget)
            except subprocess.TimeoutExpired:
                kill(process)
                returncode = process.wait()
            with self.lock:
                self.processes.discard(process)
        records = read_records(out)
        if not records.finished:
            # pytest ended early, so the plugin did not drop the databases of the session.
            plugin = str(self.plugin / f"{PLUGIN_NAME}.py")
            subprocess.run([sys.executable, plugin], env=env, check=False, timeout=120)  # noqa: S603
        origin = records.origin
        if origin is not None and not Path(origin).resolve().is_relative_to(worker):
            raise ToolError(f"{job.label}: pgqueuer came from {origin}, not from {worker}")
        # Exit code 5: a resumed run with no test left.
        if not job.patch and (origin is None or returncode not in {0, 1, 5}):
            raise ToolError(
                f"{job.label}: pytest exited with {returncode} on clean code:\n{tail(log)}"
            )
        return Part(records.failed, returncode, records.finished, records.hung)

    def run_all(self, jobs: Sequence[Job]) -> list[Run]:
        futures = {self.pool.submit(self.run, job): job for job in jobs}
        try:
            for done, future in enumerate(concurrent.futures.as_completed(futures), 1):
                result = future.result()
                print(
                    f"[{done}/{len(jobs)}] {futures[future].label}: "
                    f"{sum(result.failed.values())} failed, {result.seconds:.0f} s",
                    file=sys.stderr,
                )
        except BaseException:
            for future in futures:
                future.cancel()
            raise
        return [future.result() for future in futures]


# ---------------------------------------------------------------------------
# Coverage: check 1, and the lines for check 2
# ---------------------------------------------------------------------------

Arcs = dict[str, set[tuple[int, int]]]


def query_arcs(data: CoverageData, files: dict[str, str], pattern: str) -> Arcs:
    data.set_query_contexts([pattern])
    return {rel: set(data.arcs(path) or ()) for path, rel in files.items()}


def lines_of(arcs: Arcs) -> dict[str, set[int]]:
    return {rel: {n for arc in pairs for n in arc if n > 0} for rel, pairs in arcs.items()}


def coverage_facts(data_file: Path, worker: Path, spec: Spec) -> dict[str, CoverageFacts]:
    data = CoverageData(basename=str(data_file))
    data.read()
    if not data.has_arcs() or not any(data.measured_contexts()):
        raise ToolError("the coverage run recorded no branch data or no test contexts")
    package = worker / "pgqueuer"
    files = {
        path: Path(path).resolve().relative_to(worker).as_posix()
        for path in data.measured_files()
        # Coverage also records the Jinja templates under pgqueuer/; only .py files mutate.
        if Path(path).resolve().is_relative_to(package) and path.endswith(".py")
    }
    # Only the test body counts for a removed test. A session fixture runs in the setup
    # of the first test, and it runs for another test when that one is gone.
    not_removed = f"^(?!{context_pattern([item.id for item in spec.removed], 'run')}$)"
    kept = query_arcs(data, files, not_removed)
    kept_lines = lines_of(kept)
    # Lines with the empty context ran at import time, before the first test.
    imported = lines_of(query_arcs(data, files, "^$"))
    facts: dict[str, CoverageFacts] = {}
    for item in spec.removed:
        own = query_arcs(data, files, f"^{context_pattern([item.id], 'run')}$")
        own_lines = lines_of(own)
        lost = {rel: own_lines[rel] - kept_lines[rel] for rel in own}
        branches = {
            rel: {
                (a, b)
                for a, b in own[rel] - kept[rel]
                if a > 0 and a not in lost[rel] and b not in lost[rel]
            }
            for rel in own
        }
        facts[item.id] = CoverageFacts(
            lines={rel: own_lines[rel] - imported[rel] for rel in own if own_lines[rel]},
            cover_lines=lines_of(
                query_arcs(data, files, not_removed + context_pattern(item.covers) + "$")
            ),
            lost_lines={rel: lines for rel, lines in lost.items() if lines},
            lost_branches={rel: pairs for rel, pairs in branches.items() if pairs},
        )
    return facts


def ranges(numbers: set[int]) -> str:
    """Write the set {1, 2, 3, 7} as "1-3, 7"."""
    parts = []
    for _, group in itertools.groupby(enumerate(sorted(numbers)), lambda pair: pair[1] - pair[0]):
        run = [n for _, n in group]
        parts.append(str(run[0]) if len(run) == 1 else f"{run[0]}-{run[-1]}")
    return ", ".join(parts)


# ---------------------------------------------------------------------------
# The checks
# ---------------------------------------------------------------------------


def detections(ran: frozenset[str], run: Run, removed: frozenset[str]) -> frozenset[str]:
    """The tests of *ran* whose outcome differs from the clean run.

    A test with no outcome broke at import and so detects the fault. After a stopped
    run, it counts as a detection for a removed test only, the safe side.
    """
    return frozenset(n for n in ran if run.failed.get(n, run.complete or n in removed))


class FaultCheck:
    def __init__(
        self, spec: Spec, runner: Runner, checks: frozenset[int], max_mutants: int
    ) -> None:
        self.spec = spec
        self.runner = runner
        self.checks = checks
        self.max_mutants = max_mutants
        self.removed_ids = tuple(item.id for item in spec.removed)
        self.all_targets = unique([*self.removed_ids, *(c for r in spec.removed for c in r.covers)])
        self.base = runner.base_texts()
        self.patches = {fault.name: fault_patch(fault, self.base) for fault in spec.faults}
        self.baseline: list[str] = []
        self.member_cache: dict[str, frozenset[str]] = {}
        self.facts: dict[str, CoverageFacts] = {}
        self.notes = [SCOPE_NOTE, HAND_NOTE]

    def is_cover(self, nodeid: str, item: Removed) -> bool:
        return matches_any(nodeid, item.covers) and not matches_any(nodeid, self.removed_ids)

    def members(self, *targets: str) -> frozenset[str]:
        """The baseline tests in *targets*."""
        for target in targets:
            if target not in self.member_cache:
                self.member_cache[target] = frozenset(
                    n for n in self.baseline if matches(n, target)
                )
        return frozenset[str]().union(*(self.member_cache[target] for target in targets))

    def cover_tests(self, item: Removed) -> frozenset[str]:
        return self.members(*item.covers) - self.members(*self.removed_ids)

    def expected(self, job: Job) -> frozenset[str]:
        """The baseline tests that *job* runs."""
        return self.members(*job.targets) - self.members(*job.deselect)

    def start(self) -> None:
        """Run the clean baseline and, for checks 1 and 2, the coverage run."""
        jobs = [Job("baseline", unique([*self.all_targets, *self.spec.race]), {})]
        if self.checks & {1, 2}:
            files = unique(target.split("::")[0] for target in self.all_targets)
            jobs.append(Job("coverage", files, {}, coverage=True))
        runs = self.runner.run_all(jobs)
        broken = sorted(nodeid for nodeid, failed in runs[0].failed.items() if failed)
        if broken:
            raise ToolError("these tests fail on clean code: " + ", ".join(broken))
        self.baseline = sorted(runs[0].failed)
        for item in self.spec.removed:
            if not self.members(item.id):
                raise ToolError(f"{item.id} does not exist in the base")
            for cover in item.covers:
                if not self.members(cover) - self.members(*self.removed_ids):
                    raise ToolError(f"cover {cover} of {item.id} has no kept test in the base")
        for race in self.spec.race:
            if not self.members(race):
                raise ToolError(f"race test {race} does not exist in the base")
        if len(runs) > 1:
            if runs[1].returncode != 0:
                self.notes.append("Some tests failed in the coverage run. Check 1 can be wrong.")
            self.facts = coverage_facts(self.runner.root / "coverage.db", runs[1].worker, self.spec)
            idle = [item.id for item in self.spec.removed if not self.facts[item.id].lines]
            self.notes += [f"{test} runs no pgqueuer line after import." for test in idle]

    def choose_mutants(self) -> list[Mutant]:
        """Up to max_mutants per removed test. Lines that no cover runs come first."""
        cache: dict[str, list[Mutant]] = {}
        chosen: dict[Mutant, None] = {}
        for item in self.spec.removed:
            fact = self.facts[item.id]
            alone: list[Mutant] = []
            shared: list[Mutant] = []
            for rel in sorted(fact.lines):
                if rel not in cache:
                    cache[rel] = generate_mutants(rel, self.base[rel])
                for mutant in cache[rel]:
                    if mutant.line in fact.lines[rel]:
                        covered = mutant.line in fact.cover_lines.get(rel, set())
                        (shared if covered else alone).append(mutant)
            rng = random.Random(f"{SEED}:{item.id}")  # noqa: S311 - a fixed seed, no secrets
            rng.shuffle(alone)
            rng.shuffle(shared)
            chosen.update(dict.fromkeys((alone + shared)[: self.max_mutants]))
        return list(chosen)

    def mutant_probes(self) -> list[Probe]:
        probes = []
        for mutant in self.choose_mutants():
            group = tuple(
                r
                for r in self.spec.removed
                if mutant.line in self.facts[r.id].lines.get(mutant.file, set())
            )
            targets = unique([*(r.id for r in group), *(c for r in group for c in r.covers)])
            patch = {mutant.file: apply_mutant(self.base[mutant.file], mutant)}
            probes.append(
                Probe(
                    "mutant", mutant.label, group, Job(mutant.label, targets, patch), mutant=mutant
                )
            )
        return probes

    def fault_probes(self) -> list[Probe]:
        return [
            Probe(
                "fault",
                fault.name,
                self.spec.removed,
                Job(
                    f"fault {fault.name}",
                    self.all_targets,
                    self.patches[fault.name],
                    self.spec.sql_fault_deselect,
                ),
                fault=fault,
            )
            for fault in self.spec.faults
        ]

    def stability_jobs(self) -> list[Job]:
        kept = tuple(r for r in self.spec.race if not matches_any(r, self.removed_ids))
        if 5 not in self.checks or not kept:
            return []
        return [
            Job(f"race stability {n + 1}", kept, {}, self.removed_ids)
            for n in range(RACE_STABILITY_RUNS)
        ]

    def race_hits(self, item: Removed, detected: frozenset[str]) -> frozenset[str]:
        """The covers of *item* that detect, when all of them are race tests."""
        hits = detected & self.cover_tests(item)
        return hits if all(matches_any(n, self.spec.race) for n in hits) else frozenset()

    def confirm_races(self, outcomes: list[Outcome]) -> tuple[dict[int, set[str]], list[Repeat]]:
        """Check 4: run the race covers RACE_REPEATS more times under each fault."""
        repeat: dict[int, set[str]] = {}
        for index, (probe, _, detected) in enumerate(outcomes):
            for item in probe.removed:
                if detected & self.members(item.id):
                    repeat.setdefault(index, set()).update(self.race_hits(item, detected))
        repeat = {index: tests for index, tests in repeat.items() if tests}
        jobs = [
            Job(
                f"race repeat {n + 1}: {outcomes[index].probe.name}",
                tuple(sorted(tests)),
                outcomes[index].probe.job.patch,
            )
            for index, tests in repeat.items()
            for n in range(RACE_REPEATS)
        ]
        runs = iter(self.runner.run_all(jobs))
        confirmed: dict[int, set[str]] = {}
        repeats: list[Repeat] = []
        for index, tests in repeat.items():
            batch = list(itertools.islice(runs, RACE_REPEATS))
            failures = {
                t: sum(run.failed.get(t, run.complete) for run in batch) for t in sorted(tests)
            }
            confirmed[index] = {t for t, count in failures.items() if count == RACE_REPEATS}
            repeats.append(Repeat(outcomes[index].probe.name, failures))
        return confirmed, repeats

    def lone_hits(self, item: Removed, detected: frozenset[str]) -> frozenset[str]:
        """The cover of *item* that detects, when it is the only one and check 4 skips it."""
        hits = detected & self.cover_tests(item)
        if len(hits) != 1 or (4 in self.checks and self.race_hits(item, detected)):
            return frozenset()
        return hits

    def confirm_lone(self, outcomes: list[Outcome]) -> dict[int, set[str]]:
        """Run each lone detecting cover once more under its fault. It must fail again."""
        rerun: dict[int, set[str]] = {}
        for index, (probe, _, detected) in enumerate(outcomes):
            for item in probe.removed:
                if detected & self.members(item.id):
                    rerun.setdefault(index, set()).update(self.lone_hits(item, detected))
        rerun = {index: tests for index, tests in rerun.items() if tests}
        jobs = [
            Job(
                f"rerun: {outcomes[index].probe.name}",
                tuple(sorted(tests)),
                outcomes[index].probe.job.patch,
            )
            for index, tests in rerun.items()
        ]
        runs = self.runner.run_all(jobs)
        confirmed = {
            index: {t for t in tests if run.failed.get(t, run.complete)}
            for (index, tests), run in zip(rerun.items(), runs, strict=True)
        }
        if rerun:
            again = sum(map(len, confirmed.values()))
            self.notes.append(
                f"{len(rerun)} lone cover hits ran once more; {again} of them failed again."
            )
        return confirmed

    def row(
        self,
        item: Removed,
        outcomes: list[Outcome],
        confirmed: dict[int, set[str]],
        unstable: dict[str, int],
        lone: dict[int, set[str]],
    ) -> Row:
        mutants_run = mutants_detected = 0
        survivors: list[Mutant] = []
        faults_run: list[str] = []
        faults_detected: list[str] = []
        fault_survivors: list[str] = []
        own = self.members(item.id)
        for index, (probe, ran, detected) in enumerate(outcomes):
            if item not in probe.removed or not own & ran:
                continue
            detects = bool(own & detected)
            hits = detected & self.cover_tests(item)
            if 4 in self.checks and self.race_hits(item, detected):
                hits &= confirmed.get(index, set())
            elif self.lone_hits(item, detected):
                hits &= lone.get(index, set())
            if probe.mutant is not None:
                mutants_run += 1
                mutants_detected += detects
                survivors += [probe.mutant] if detects and not hits else []
            else:
                faults_run.append(probe.name)
                faults_detected += [probe.name] if detects else []
                fault_survivors += [probe.name] if detects and not hits else []
        fact = self.facts.get(item.id) if 1 in self.checks else None
        lost_lines = (
            [f"{rel}:{ranges(lines)}" for rel, lines in sorted(fact.lost_lines.items())]
            if fact
            else []
        )
        lost_branches = [
            f"{rel}:{a}->{'exit' if b < 0 else b}"
            for rel, pairs in sorted(fact.lost_branches.items() if fact else [])
            for a, b in sorted(pairs)
        ]
        unstable_covers = sorted(n for n in unstable if self.is_cover(n, item))
        problems = {
            "lost lines": lost_lines,
            "lost branches": lost_branches,
            "mutant survivors": survivors,
            "SQL fault survivors": fault_survivors,
            "unstable race covers": unstable_covers,
        }
        return Row(
            id=item.id,
            covers=item.covers,
            lost_line_count=sum(map(len, fact.lost_lines.values())) if fact else 0,
            lost_lines=lost_lines,
            lost_branches=lost_branches,
            mutants_run=mutants_run,
            mutants_detected=mutants_detected,
            survivors=survivors,
            faults_run=faults_run,
            faults_detected=faults_detected,
            fault_survivors=fault_survivors,
            unstable_race_covers=unstable_covers,
            reasons=[reason for reason, found in problems.items() if found],
        )

    def run(self, base: str, commit: str, started: float) -> Report:
        self.start()
        probes = (self.mutant_probes() if 2 in self.checks else []) + (
            self.fault_probes() if 3 in self.checks else []
        )
        stability = self.stability_jobs()
        runs = self.runner.run_all([probe.job for probe in probes] + stability)
        outcomes = []
        removed = self.members(*self.removed_ids)
        for probe, run in zip(probes, runs, strict=False):
            ran = self.expected(probe.job)
            outcomes.append(Outcome(probe, ran, detections(ran, run, removed)))
            if not run.complete:
                self.notes.append(
                    f"The run for {probe.name} stopped after {RUN_TIMEOUT_SECONDS} s. "
                    "A test that did not run counts as a detection for a removed test only."
                )
        confirmed, repeats = self.confirm_races(outcomes) if 4 in self.checks else ({}, [])
        lone = self.confirm_lone(outcomes)
        stability_runs = runs[len(probes) :]
        seen = sorted({nodeid for run in stability_runs for nodeid in run.failed})
        failures = {n: sum(run.failed.get(n, True) for run in stability_runs) for n in seen}
        unstable = {nodeid: count for nodeid, count in failures.items() if count}
        return Report(
            base=base,
            commit=commit,
            checks=self.checks,
            max_mutants=self.max_mutants,
            baseline_tests=len(self.baseline),
            rows=[
                self.row(item, outcomes, confirmed, unstable, lone) for item in self.spec.removed
            ],
            outcomes=outcomes,
            repeats=repeats,
            race_tests=stability[0].targets if stability else (),
            race_runs=len(stability),
            unstable=unstable,
            notes=self.notes,
            seconds=time.monotonic() - started,
        )


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def to_json(report: Report) -> dict[str, object]:
    return {
        "result": "PASS" if report.passed else "FAIL",
        "base": report.base,
        "commit": report.commit,
        "checks": sorted(report.checks),
        "seed": SEED,
        "max_mutants": report.max_mutants,
        "baseline_tests": report.baseline_tests,
        "seconds": round(report.seconds, 1),
        "removed": [
            {
                **row._asdict(),
                "survivors": [mutant._asdict() for mutant in row.survivors],
                "result": row.result,
            }
            for row in report.rows
        ],
        "probes": [
            {
                "kind": probe.kind,
                "name": probe.name,
                "mutant": probe.mutant._asdict() if probe.mutant else None,
                "edits": [
                    {"file": e.file, "old": e.old, "new": e.new, "count": e.copies}
                    for e in probe.fault.edits
                ]
                if probe.fault
                else None,
                "removed_tests": [item.id for item in probe.removed],
                "deselect": list(probe.job.deselect),
                "detected_by": sorted(detected),
            }
            for probe, _, detected in report.outcomes
        ],
        "race_repeats": [repeat._asdict() for repeat in report.repeats],
        "race_stability": {
            "tests": list(report.race_tests),
            "runs": report.race_runs,
            "failures": report.unstable,
        },
        "notes": report.notes,
    }


def code(text: str) -> str:
    return "`" + text.replace("|", "\\|") + "`"


COLUMNS = (
    "Removed test",
    "Covers",
    "Lost lines",
    "Mutants detected",
    "Survivors",
    "SQL faults detected",
    "Result",
)


def table_line(cells: Sequence[str]) -> str:
    return "| " + " | ".join(cells) + " |"


def markdown(report: Report) -> str:
    checks = report.checks
    out = [
        "## Fault check",
        "",
        (
            f"The tool ran checks {', '.join(map(str, sorted(checks)))} on {code(report.base)} "
            f"({code(report.commit[:12])}). The result is {'PASS' if report.passed else 'FAIL'}."
        ),
        "",
        table_line(COLUMNS),
        table_line(["---"] * len(COLUMNS)),
    ]
    for row in report.rows:
        lost = str(row.lost_line_count) if 1 in checks else "-"
        mutants = f"{row.mutants_detected} of {row.mutants_run}" if 2 in checks else "-"
        faults = f"{len(row.faults_detected)} of {len(row.faults_run)}" if 3 in checks else "-"
        survivors = len(row.survivors) + len(row.fault_survivors)
        covers = "<br>".join(map(code, row.covers))
        out.append(
            table_line([code(row.id), covers, lost, mutants, str(survivors), faults, row.result])
        )
    out += [
        "",
        "### Survivors",
        "",
        "A survivor is a fault that the removed test detects and no cover detects.",
        "",
    ]
    survived = [f"- {code(row.id)}: {code(m.label)}" for row in report.rows for m in row.survivors]
    survived += [
        f"- {code(row.id)}: SQL fault {code(name)}"
        for row in report.rows
        for name in row.fault_survivors
    ]
    out += survived or ["No fault survived."]
    out += ["", "### Lost lines", ""]
    lost_items = [
        f"- {code(row.id)}: {code(entry)}" for row in report.rows for entry in row.lost_lines
    ]
    lost_items += [
        f"- {code(row.id)}: branch {code(entry)}"
        for row in report.rows
        for entry in row.lost_branches
    ]
    out += lost_items or ["No line or branch lost its last test."]
    fault_outcomes = [outcome for outcome in report.outcomes if outcome.probe.fault is not None]
    if fault_outcomes:
        out += [
            "",
            "### SQL and race faults",
            "",
            "| Fault | Tests that detect it |",
            "| --- | --- |",
        ]
        for probe, _, detected in fault_outcomes:
            names = [code(n) for n in sorted(detected)]
            more = [f"and {len(names) - 5} more"] if len(names) > 5 else []
            out.append(f"| {code(probe.name)} | {'<br>'.join(names[:5] + more) or 'No test'} |")
    if report.repeats:
        out += ["", "### Race repeats", ""]
        out += [
            f"- {code(repeat.probe)}: {code(test)} failed in {count} of {RACE_REPEATS} runs."
            for repeat in report.repeats
            for test, count in repeat.failures.items()
        ]
    if report.race_runs:
        out += ["", "### Race stability", ""]
        count = len(report.race_tests)
        out.append(f"The tool ran {count} race tests {report.race_runs} times on clean code.")
        out += [
            f"- {code(n)} failed in {count} of {report.race_runs} runs."
            for n, count in report.unstable.items()
        ]
        out += [] if report.unstable else ["All runs passed."]
    out += ["", "### Notes", "", *(f"- {note}" for note in report.notes), ""]
    return "\n".join(out)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Check that kept tests catch the faults of removed tests."
    )
    parser.add_argument("--spec", type=Path, required=True, help="JSON spec of the removed tests")
    parser.add_argument("--base", required=True, help="git ref where the removed tests still exist")
    parser.add_argument("--out", type=Path, required=True, help="JSON report path")
    parser.add_argument("--md", type=Path, required=True, help="Markdown report path")
    parser.add_argument("--head", default="HEAD", help="git ref of the PR that removes the tests")
    parser.add_argument("--jobs", type=int, default=4, help="parallel pytest runs")
    parser.add_argument("--max-mutants", type=int, default=25, help="mutants per removed test")
    parser.add_argument("--checks", default="1,2,3,4,5", help="checks to run, from 1 to 5")
    parser.add_argument("--keep-scratch", action="store_true", help="keep the scratch copies")
    return parser.parse_args(argv)


def parse_checks(text: str) -> frozenset[int]:
    try:
        checks = frozenset(int(part) for part in text.split(","))
    except ValueError as exc:
        raise ToolError(f"--checks: {text!r} is not a list of numbers") from exc
    if not checks or not checks <= ALL_CHECKS:
        raise ToolError(f"--checks: use numbers from 1 to 5, not {text!r}")
    return checks


def execute(args: argparse.Namespace) -> int:
    started = time.monotonic()
    checks = parse_checks(args.checks)
    if args.jobs < 1 or args.max_mutants < 0:
        raise ToolError("--jobs must be 1 or more and --max-mutants 0 or more")
    if not os.environ.get("EXTERNAL_POSTGRES_DSN"):
        raise ToolError(
            "set EXTERNAL_POSTGRES_DSN, or each pytest run starts its own Postgres container"
        )
    spec = load_spec(args.spec)
    check_only_removals(args.base, args.head)
    commit = git("rev-parse", "--verify", f"{args.base}^{{commit}}").stdout.decode().strip()
    with Runner(commit, args.jobs, keep=args.keep_scratch) as runner:
        report = FaultCheck(spec, runner, checks, args.max_mutants).run(args.base, commit, started)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.md.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(to_json(report), indent=2) + "\n", encoding="utf-8")
    args.md.write_text(markdown(report), encoding="utf-8")
    result = "PASS" if report.passed else "FAIL"
    print(f"fault_check: {result} in {report.seconds:.0f} s, see {args.md}", file=sys.stderr)
    return 0 if report.passed else 1


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        return execute(args)
    except ToolError as exc:
        print(f"fault_check: {exc}", file=sys.stderr)
        return 2
    except Exception:  # noqa: BLE001 - a crash is a tool error (2), not a failed test (1)
        traceback.print_exc()
        return 2


if __name__ == "__main__":
    sys.exit(main())
