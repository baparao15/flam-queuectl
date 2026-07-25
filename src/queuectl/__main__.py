"""Allows `python3 -m queuectl ...` as an entry point."""

import sys

from queuectl.cli import main

if __name__ == "__main__":
    sys.exit(main())
