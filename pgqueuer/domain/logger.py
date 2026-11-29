"""Every layer, the drivers too, gets the ``pgqueuer`` logger from here."""

from __future__ import annotations

import logging


def get_logger() -> logging.Logger:
    """Return the ``pgqueuer`` logger."""
    logger = logging.getLogger("pgqueuer")
    # A NullHandler keeps logging.lastResort silent when the app configures no handler.
    if not logger.handlers:
        logger.addHandler(logging.NullHandler())
    return logger
