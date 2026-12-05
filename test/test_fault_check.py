from __future__ import annotations

import ast
import importlib.util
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
