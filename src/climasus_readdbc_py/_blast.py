"""Compatibility wrapper for ``climasus_readdbc._blast``."""

from __future__ import annotations

from climasus_readdbc._blast import (
    _DISTLEN,  # noqa: F401
    _LENLEN,  # noqa: F401
    _LITLEN,  # noqa: F401
    BACKEND,
    BlastError,
    _construct,  # noqa: F401
    blast_decompress,
)

__all__ = [
    "BACKEND",
    "BlastError",
    "blast_decompress",
]
