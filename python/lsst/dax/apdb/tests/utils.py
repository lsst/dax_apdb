# This file is part of dax_apdb.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (http://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from __future__ import annotations

__all__ = ["TestCaseMixin", "modified_environment", "setup_logging"]

import argparse
import contextlib
import functools
import os
import unittest
from collections.abc import Generator
from typing import TYPE_CHECKING

from ..cli.logging_cli import LoggingCli

if TYPE_CHECKING:

    class TestCaseMixin(unittest.TestCase):
        """Base class for mixin test classes that use TestCase methods."""

else:

    class TestCaseMixin:
        """Do-nothing definition of mixin base class for regular execution."""


@functools.cache
def setup_logging() -> None:
    """Enable debug logging if DAX_APDB_TESTS_LOG_LEVEL envvar is set."""
    # Reuse implementation of logging config from CLI.
    log_config = os.environ.get("DAX_APDB_TESTS_LOG_LEVEL")
    if log_config:
        logcli = LoggingCli(argparse.ArgumentParser())
        logcli.process_args(argparse.Namespace(log_level=log_config.split(",")))


# Stolen from daf_butler
@contextlib.contextmanager
def modified_environment(**environ: str) -> Generator[None]:
    """Temporarily set environment variables.

    Parameters
    ----------
    **environ : `dict`
        Key value pairs of environment variables to temporarily set.
    """
    old_environ = dict(os.environ)
    os.environ.update(environ)
    try:
        yield
    finally:
        os.environ.clear()
        os.environ.update(old_environ)
