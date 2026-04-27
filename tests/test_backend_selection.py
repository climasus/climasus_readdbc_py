"""Valida o dispatcher de backend."""

from __future__ import annotations

import importlib

import pytest


def test_backend_is_one_of_known_values():
    from climasus_readdbc._blast import BACKEND

    assert BACKEND in ("native", "pure")


def test_pure_backend_canonical_vector():
    pure = importlib.import_module("climasus_readdbc._blast_pure")
    compressed = bytes.fromhex("0004822425 8f807f".replace(" ", ""))

    assert pure.blast_decompress(compressed) == b"AIAIAIAIAIAIA"


def test_native_backend_canonical_vector_when_available():
    try:
        native = importlib.import_module("climasus_readdbc._blast_native")
    except ImportError:
        pytest.skip("native backend nao compilado neste ambiente")

    compressed = bytes.fromhex("0004822425 8f807f".replace(" ", ""))
    assert native.blast_decompress(compressed) == b"AIAIAIAIAIAIA"
