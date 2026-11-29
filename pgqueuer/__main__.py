from __future__ import annotations

import contextlib

from pgqueuer.adapters.cli import cli


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        cli.create_app()(prog_name="pgqueuer")


if __name__ == "__main__":
    main()
