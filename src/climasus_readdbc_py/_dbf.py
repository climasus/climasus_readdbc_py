"""Compatibility wrapper for ``climasus_readdbc._dbf``."""

from __future__ import annotations

from climasus_readdbc import read_dbf
from climasus_readdbc._dbf import DBFError, is_dbf, read_dbf_columns, read_dbf_records

__all__ = ["DBFError", "is_dbf", "read_dbf", "read_dbf_columns", "read_dbf_records"]
