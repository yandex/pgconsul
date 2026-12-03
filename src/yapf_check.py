#!/usr/bin/env python
"""
Run yapf on code and check that diff is empty
"""

# Invokes the local formatter.
import subprocess  # noqa: S404  # nosec B404
import sys

OUT = subprocess.check_output([sys.executable, '-m', 'yapf', sys.argv[1], '-rpd'])  # noqa: S603  # nosec B603

if len(OUT.decode('utf-8').splitlines()) > 1:
    print(OUT.decode('utf-8'))
    sys.exit(1)
