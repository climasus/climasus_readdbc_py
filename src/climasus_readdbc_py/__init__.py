"""Canonical import path for the climasus_readdbc_py package.

The implementation still lives in ``climasus_readdbc`` for compatibility with
versions already published, but new code should import this package name.
"""

from __future__ import annotations

from climasus_readdbc import (
    BlastError,
    DBCError,
    DBFError,
    __version__,
    blast_decompress,
    dbc_to_dbf,
    read_dbc,
    read_dbf,
)

__all__ = [
    "__version__",
    "read_dbc",
    "read_dbf",
    "blast_decompress",
    "dbc_to_dbf",
    "BlastError",
    "DBFError",
    "DBCError",
]
