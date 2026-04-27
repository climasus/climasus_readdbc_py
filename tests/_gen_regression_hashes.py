"""Generate byte-parity regression hashes for cached DATASUS samples."""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from climasus_readdbc import __version__, dbc_to_dbf  # noqa: E402

SAMPLES_DIR = ROOT / "dados" / "ftp_datasus_samples"
OUTPUT = ROOT / "tests" / "regression_hashes.json"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def main() -> int:
    samples = sorted(SAMPLES_DIR.glob("*.dbc"))
    if not samples:
        print(f"No .dbc samples found in {SAMPLES_DIR}", file=sys.stderr)
        return 2

    records = []
    for path in samples:
        raw = path.read_bytes()
        dbf = dbc_to_dbf(raw)
        records.append(
            {
                "file": path.name,
                "dbc_size": len(raw),
                "dbf_size": len(dbf),
                "dbf_sha256": _sha256(dbf),
            }
        )

    payload = {
        "generated_from_version": __version__,
        "samples_dir": "dados/ftp_datasus_samples",
        "records": records,
    }
    OUTPUT.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"Wrote {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
