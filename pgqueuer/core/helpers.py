from __future__ import annotations

import warnings


def warn_schema_fallback(repository: object) -> None:
    """Warn that a repository without ``verify_schema`` gets the fixed-list schema check."""
    warnings.warn(
        f"{type(repository).__name__} has no verify_schema, so PgQueuer checks a fixed list "
        "of schema objects through qbe.settings and has_table. Add verify_schema (see "
        "pgqueuer.ports.repository.SchemaVerifier). The next major release removes this "
        "fallback.",
        DeprecationWarning,
        stacklevel=3,
    )
