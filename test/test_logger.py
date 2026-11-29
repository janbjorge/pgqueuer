from __future__ import annotations

import logging

import pytest

from pgqueuer.domain.logger import get_logger


def test_get_logger_keeps_last_resort_silent(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A warning prints nothing to stderr when no handler takes it."""
    pgqueuer_logger = logging.getLogger("pgqueuer")
    monkeypatch.setattr(pgqueuer_logger, "handlers", [])
    monkeypatch.setattr(pgqueuer_logger, "propagate", False)
    assert pgqueuer_logger.isEnabledFor(logging.WARNING)
    get_logger().warning("no handler takes this record")
    assert capsys.readouterr().err == ""


def test_get_logger_adds_no_null_handler_next_to_another(monkeypatch: pytest.MonkeyPatch) -> None:
    """A logger that has a handler gets no NullHandler."""
    handler = logging.StreamHandler()
    monkeypatch.setattr(logging.getLogger("pgqueuer"), "handlers", [handler])
    assert get_logger().handlers == [handler]
