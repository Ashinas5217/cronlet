"""Module entry point for ``python -m cronlet``."""

from __future__ import annotations

import sys

from cronlet.cli import main

if __name__ == "__main__":
    sys.exit(main())
