"""Dispatcher de backend para ``blast_decompress``.

Tenta importar a extensao Cython (``_blast_native``). Se ela nao estiver
disponivel, cai automaticamente para a implementacao puro Python.
"""

from __future__ import annotations

try:
    from climasus_readdbc._blast_native import (  # type: ignore[import-not-found]
        _DISTLEN,  # noqa: F401
        _LENLEN,  # noqa: F401
        _LITLEN,  # noqa: F401
        BlastError,
        _construct,  # noqa: F401
        blast_decompress,
    )

    BACKEND = "native"
except ImportError:
    from climasus_readdbc._blast_pure import (
        _DISTLEN,  # noqa: F401
        _LENLEN,  # noqa: F401
        _LITLEN,  # noqa: F401
        BlastError,
        _construct,  # noqa: F401
        blast_decompress,
    )

    BACKEND = "pure"

__all__ = [
    "BACKEND",
    "BlastError",
    "blast_decompress",
]
