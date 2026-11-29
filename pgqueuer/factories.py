"""Backward-compatibility shim. Canonical: pgqueuer.adapters.cli.factories."""

from __future__ import annotations

from pgqueuer.adapters.cli.factories import (
    load_factory as load_factory,
    validate_factory_result as validate_factory_result,
)
