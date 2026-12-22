"""Python blocks in the docs and the agent skill parse, and their pgqueuer imports resolve."""

from __future__ import annotations

import ast
import importlib
import re
import textwrap
from pathlib import Path

import pytest


def resolves(module: str, name: str | None = None) -> bool:
    """Return True when the import works. The name can be an attribute or a submodule."""
    try:
        imported = importlib.import_module(module)
        return (
            name is None
            or hasattr(imported, name)
            or bool(importlib.import_module(f"{module}.{name}"))
        )
    except ImportError:
        return False


@pytest.mark.parametrize(
    "page",
    [
        "README.md",
        "pgqueuer/.agents/skills/pgqueuer/SKILL.md",
        *sorted(str(path) for path in Path("docs").rglob("*.md")),
    ],
)
def test_docs_python_blocks_parse_and_import(page: str) -> None:
    # Opt-out: the "Before" blocks in the upgrade guide show removed names on purpose.
    removed = {
        "docs/getting-started/upgrading.md": {
            "from pgqueuer.executors import RetryWithBackoffEntrypointExecutor",
            "from pgqueuer.executors import MaxRetriesExceeded",
            "from pgqueuer.executors import MaxTimeExceeded",
            "from pgqueuer.adapters.tracing import TRACER",
            "from pgqueuer.adapters.tracing import set_tracing_class",
        },
    }.get(page, set())
    text = Path(page).read_text(encoding="utf-8")
    missing = list[str]()
    # Blocks in "=== tab" sections have an indent. The close fence has the same indent.
    for block in re.finditer(r"^( *)```python[^\n]*\n(.*?)^\1```", text, re.MULTILINE | re.DOTALL):
        where = f"{page}:{text.count(chr(10), 0, block.start()) + 1}"
        for node in ast.walk(ast.parse(textwrap.dedent(block[2]), filename=where)):
            if isinstance(node, ast.ImportFrom) and node.module and not node.level:
                missing += [
                    f"{where}: from {node.module} import {alias.name}"
                    for alias in node.names
                    if node.module.split(".")[0] == "pgqueuer"
                    and f"from {node.module} import {alias.name}" not in removed
                    and not resolves(node.module, alias.name)
                ]
            if isinstance(node, ast.Import):
                missing += [
                    f"{where}: import {alias.name}"
                    for alias in node.names
                    if alias.name.split(".")[0] == "pgqueuer" and not resolves(alias.name)
                ]
    assert not missing, "\n".join(missing)
