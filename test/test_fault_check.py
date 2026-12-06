from __future__ import annotations

import ast
import importlib.util
from collections import Counter
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]

# Line 2 and 3 hold string constants. Line 11 has a non-ASCII character before
# the operator, so a column that counts characters instead of bytes breaks.
SAMPLE = '''\
def sample(items, flag):
    """Docstring with a < b and not c."""
    label = "x == 1 and not y"
    count = 0
    while count < 3 and flag:
        count += 1
    if not items or count >= 2:
        return label
    if items is None:
        flag = True
    same = "–" == items
    return same
'''


@pytest.fixture(scope="module")
def tool() -> ModuleType:
    spec = importlib.util.spec_from_file_location("fault_check", ROOT / "tools" / "fault_check.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def checked_mutants(tool: ModuleType, path: str, source: str) -> list[Any]:
    """Each mutant parses and changes its own line only."""
    mutants: list[Any] = tool.generate_mutants(path, source)
    original = source.split("\n")
    for mutant in mutants:
        mutated = tool.apply_mutant(source, mutant)
        ast.parse(mutated)
        pairs = zip(original, mutated.split("\n"), strict=True)
        assert [n for n, (a, b) in enumerate(pairs, 1) if a != b] == [mutant.line], mutant
    return mutants


def test_generate_mutants_sample(tool: ModuleType) -> None:
    mutants = checked_mutants(tool, "sample.py", SAMPLE)
    assert {m.op for m in mutants} == {
        "compare",
        "bool_op",
        "drop_not",
        "negate_test",
        "return_none",
        "int_plus_one",
        "bool_flip",
        "stmt_pass",
    }
    found = {(m.line, m.op, m.old, m.new) for m in mutants}
    assert {
        (4, "int_plus_one", "0", "1"),
        (5, "compare", "<", ">="),
        (5, "bool_op", "and", "or"),
        (5, "negate_test", "count < 3 and flag", "not (count < 3 and flag)"),
        (7, "drop_not", "not items", "items"),
        (7, "compare", ">=", "<"),
        (8, "return_none", "label", "None"),
        (9, "compare", "is", "is not"),
        (10, "bool_flip", "True", "False"),
        (11, "compare", "==", "!="),
        (12, "stmt_pass", "return same", "pass"),
    } <= found
    assert not [m for m in mutants if m.line == 2]
    assert {m.op for m in mutants if m.line == 3} == {"stmt_pass"}


def test_generate_mutants_real_module(tool: ModuleType) -> None:
    path = "pgqueuer/core/qm.py"
    assert len(checked_mutants(tool, path, (ROOT / path).read_text(encoding="utf-8"))) > 100


def test_matches(tool: ModuleType) -> None:
    assert tool.matches("test/a.py::t[1]", "test/a.py::t")
    assert tool.matches("test/a.py::C::t", "test/a.py")
    assert not tool.matches("test/a.py::t_more", "test/a.py::t")


REMOVED, A, B, RACE = "t.py::removed", "t.py::a", "t.py::b", "t.py::race"


class FakeRunner:
    """Stands in for Runner. run_all hands back *runs* and keeps the jobs."""

    def __init__(self, runs: list[Any]) -> None:
        self.runs = runs
        self.jobs: list[Any] = []

    def base_texts(self) -> dict[str, str]:
        return {}

    def run_all(self, jobs: list[Any]) -> list[Any]:
        self.jobs += jobs
        return self.runs[: len(jobs)]


def fake_check(tool: ModuleType, checks: set[int], runs: list[Any] | None = None) -> Any:
    item = tool.Removed(REMOVED, ("t.py",))
    spec = tool.Spec(removed=(item,), race=(RACE,), sql_fault_deselect=(), faults=())
    check = tool.FaultCheck(spec, FakeRunner(runs or []), frozenset(checks), 25)
    check.baseline = sorted([REMOVED, A, B, RACE])
    return check


def fake_outcome(tool: ModuleType, check: Any, detected: set[str]) -> Any:
    job = tool.Job("fault f", ("t.py",), {"pgqueuer/x.py": "broken"})
    probe = tool.Probe("fault", "f", check.spec.removed, job)
    return tool.Outcome(probe, frozenset(check.baseline), frozenset(detected))


def fake_run(tool: ModuleType, failed: dict[str, bool], *, complete: bool = True) -> Any:
    return tool.Run(failed, 1.0, 0, Path("worker"), complete)


@pytest.mark.parametrize(
    ("detected", "checks", "confirmed", "lone", "detects", "survives"),
    [
        (set(), {3}, {}, {}, False, False),
        ({REMOVED}, {3}, {}, {}, True, True),
        ({REMOVED, A, B}, {3}, {}, {}, True, False),
        ({REMOVED, A}, {3}, {}, {0: {A}}, True, False),
        ({REMOVED, A}, {3}, {}, {}, True, True),
        ({REMOVED, A}, {3}, {}, {0: set()}, True, True),
        ({REMOVED, RACE}, {3, 4}, {0: {RACE}}, {}, True, False),
        ({REMOVED, RACE}, {3, 4}, {}, {0: {RACE}}, True, True),
        ({REMOVED, RACE}, {3}, {}, {0: {RACE}}, True, False),
        ({A}, {3}, {}, {}, False, False),
    ],
)
def test_row_verdict(
    tool: ModuleType,
    detected: set[str],
    checks: set[int],
    confirmed: dict[int, set[str]],
    lone: dict[int, set[str]],
    detects: bool,
    survives: bool,
) -> None:
    check = fake_check(tool, checks)
    outcomes = [fake_outcome(tool, check, detected)]
    row = check.row(check.spec.removed[0], outcomes, confirmed, {}, lone)
    assert row.faults_run == ["f"]
    assert row.faults_detected == (["f"] if detects else [])
    assert row.fault_survivors == (["f"] if survives else [])
    assert row.result == ("FAIL" if survives else "PASS")


@pytest.mark.parametrize(
    ("detected", "rerun", "expected"),
    [
        ({REMOVED, A}, {A: True}, {0: {A}}),
        ({REMOVED, A}, {A: False}, {0: set()}),
        ({REMOVED, A}, {}, {0: {A}}),
        ({REMOVED, A, B}, None, {}),
        ({A}, None, {}),
        ({REMOVED}, None, {}),
    ],
)
def test_confirm_lone(
    tool: ModuleType,
    detected: set[str],
    rerun: dict[str, bool] | None,
    expected: dict[int, set[str]],
) -> None:
    runs = [] if rerun is None else [fake_run(tool, rerun)]
    check = fake_check(tool, {3}, runs)
    outcomes = [fake_outcome(tool, check, detected)]
    assert check.confirm_lone(outcomes) == expected
    jobs = check.runner.jobs
    assert [(j.targets, j.patch) for j in jobs] == [
        ((A,), {"pgqueuer/x.py": "broken"}) for _ in runs
    ]


@pytest.mark.parametrize(
    ("failed", "complete", "expected"),
    [
        ({REMOVED: True, A: False}, True, {REMOVED}),
        ({}, True, {REMOVED, A}),
        ({}, False, {REMOVED}),
        ({A: True}, False, {A, REMOVED}),
    ],
)
def test_detections(
    tool: ModuleType, failed: dict[str, bool], complete: bool, expected: set[str]
) -> None:
    run = fake_run(tool, failed, complete=complete)
    ran = frozenset({REMOVED, A})
    assert tool.detections(ran, run, frozenset({REMOVED})) == expected


BASE_MODULE = """\
import os


def helper():
    return 1


def test_a():
    assert helper() == 1


class TestB:
    def test_b(self):
        assert True

    def test_c(self):
        assert os
"""


@pytest.mark.parametrize(
    ("head", "allowed"),
    [
        (BASE_MODULE, True),
        (BASE_MODULE.replace("import os\n", "import os\nimport sys\n"), True),
        (BASE_MODULE.replace("def helper():\n    return 1\n", ""), True),
        (BASE_MODULE.replace("    def test_b(self):\n        assert True\n\n", ""), True),
        (BASE_MODULE.replace("assert helper() == 1", "assert helper()"), False),
        (BASE_MODULE.replace("assert True", "pass"), False),
        (BASE_MODULE + "\n\ndef test_new():\n    pass\n", False),
        (BASE_MODULE.replace("class TestB:", "class TestB(object):"), False),
    ],
)
def test_kept_statements(tool: ModuleType, head: str, allowed: bool) -> None:
    extra = Counter(tool.kept_statements(head)) - Counter(tool.kept_statements(BASE_MODULE))
    assert bool(extra) is not allowed
