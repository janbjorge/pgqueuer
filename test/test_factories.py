from __future__ import annotations

import os
import sys
from collections.abc import Generator
from contextlib import contextmanager
from functools import partial
from typing import Any
from unittest.mock import Mock

import pytest

from pgqueuer.factories import load_factory, validate_factory_result


def test_load_factory_sys_path_modified(monkeypatch: pytest.MonkeyPatch) -> None:
    mock_factory: Mock = Mock(return_value="factory_result")
    mock_module: Mock = Mock(spec_set=["test_factory"])
    mock_module.test_factory = mock_factory

    def mock_import_module(module_name: str) -> Any:
        if module_name == "test_module":
            return mock_module
        raise ImportError(f"No module named '{module_name}'")

    monkeypatch.setattr("importlib.import_module", mock_import_module)
    monkeypatch.setattr(os, "getcwd", lambda: "/fake/dir")

    original_sys_path: list[str] = list(sys.path)
    try:
        load_factory("test_module:test_factory")
        assert sys.path[0] == "/fake/dir"
    finally:
        sys.path = original_sys_path


def test_load_factory_with_callable() -> None:
    def factory_function(*args: object, arg: Any) -> Any:
        return arg

    factory_callable = partial(factory_function, arg=42)
    factory_function_ = load_factory(factory_callable)
    assert factory_function_() == 42


# ---------------------------------------------------------------------------
# validate_factory_result — accepts async CM, rejects everything else
# ---------------------------------------------------------------------------


async def test_validate_rejects_coroutine_with_migration_message() -> None:
    async def factory() -> str:
        return "value"

    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        validate_factory_result(factory())

    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg


def test_validate_rejects_sync_cm_with_migration_message() -> None:
    @contextmanager
    def factory() -> Generator[str, None, None]:
        yield "value"

    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        validate_factory_result(factory())

    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg


def test_validate_rejects_arbitrary_type_with_migration_message() -> None:
    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        validate_factory_result("not a manager")

    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg


def test_load_factory_rejects_non_callable_attribute(monkeypatch: pytest.MonkeyPatch) -> None:
    mock_module: Mock = Mock(spec_set=["not_callable"])
    mock_module.not_callable = 42

    def mock_import_module(module_name: str) -> Any:
        return mock_module

    monkeypatch.setattr("importlib.import_module", mock_import_module)

    with pytest.raises(TypeError, match="does not resolve to a callable, got int"):
        load_factory("test_module:not_callable")
    with pytest.raises(AttributeError, match="missing"):
        load_factory("test_module:missing")
