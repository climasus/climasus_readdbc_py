"""Byte-parity regression tests for real cached DATASUS .dbc samples."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

from climasus_readdbc import dbc_to_dbf

ROOT = Path(__file__).resolve().parent.parent
HASHES = ROOT / "tests" / "regression_hashes.json"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_cached_dbc_samples_match_frozen_dbf_hashes():
    payload = json.loads(HASHES.read_text(encoding="utf-8"))

    for record in payload["records"]:
        path = ROOT / payload["samples_dir"] / record["file"]
        raw = path.read_bytes()
        dbf = dbc_to_dbf(raw)

        assert len(raw) == record["dbc_size"], record["file"]
        assert len(dbf) == record["dbf_size"], record["file"]
        assert _sha256(dbf) == record["dbf_sha256"], record["file"]
