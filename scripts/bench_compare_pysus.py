"""Benchmark opcional comparando climasus_readdbc_py com PySUS.

O PySUS nao e dependencia deste pacote. Este script tenta importa-lo em runtime
e pula a comparacao quando ele nao esta instalado ou quando sua cadeia
transitiva falha (por exemplo, pyreaddbc sem wheel no Windows).
"""

from __future__ import annotations

import argparse
import importlib.metadata
import json
import shutil
import statistics
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

_HERE = Path(__file__).resolve().parent.parent
_SRC = _HERE / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

import climasus_readdbc_py as readdbc  # noqa: E402
from climasus_readdbc._dbf import read_dbf_columns  # noqa: E402


def _now() -> float:
    return time.perf_counter()


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def _version(package: str) -> str | None:
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return None


def _load_pysus() -> tuple[Callable[[str], str] | None, type[Any] | None, str | None]:
    try:
        from pysus.data import dbc_to_dbf as pysus_dbc_to_dbf  # type: ignore[import-not-found]
        from pysus.data.local import Data as PySUSData  # type: ignore[import-not-found]
    except Exception as exc:  # noqa: BLE001 - reporta indisponibilidade opcional
        return None, None, f"{type(exc).__name__}: {exc}"
    return pysus_dbc_to_dbf, PySUSData, None


def _bench_climasus(path: Path, repeats: int) -> dict[str, Any]:
    raw = path.read_bytes()
    timings: dict[str, list[float]] = {
        "climasus_dbc_to_dbf_s": [],
        "climasus_read_dbc_s": [],
    }
    rows = cols = 0

    for _ in range(repeats):
        t0 = _now()
        dbf = readdbc.dbc_to_dbf(raw)
        timings["climasus_dbc_to_dbf_s"].append(_now() - t0)

        parsed = read_dbf_columns(dbf, encoding="latin1")
        rows = len(next(iter(parsed.values()))) if parsed else 0
        cols = len(parsed)

        t0 = _now()
        df = readdbc.read_dbc(raw, encoding="latin1")
        timings["climasus_read_dbc_s"].append(_now() - t0)
        rows, cols = df.shape

    return {
        "rows": rows,
        "cols": cols,
        "climasus_dbc_to_dbf_s": _median(timings["climasus_dbc_to_dbf_s"]),
        "climasus_read_dbc_s": _median(timings["climasus_read_dbc_s"]),
    }


def _bench_pysus(
    path: Path,
    repeats: int,
    pysus_dbc_to_dbf: Callable[[str], str] | None,
    PySUSData: type[Any] | None,
) -> dict[str, Any]:
    if pysus_dbc_to_dbf is None:
        return {
            "pysus_dbc_to_dbf_s": None,
            "pysus_to_dataframe_s": None,
        }

    dbc_to_dbf_times: list[float] = []
    dataframe_times: list[float] = []

    for _ in range(repeats):
        with tempfile.TemporaryDirectory(prefix="climasus-pysus-dbc2dbf-") as tmp:
            tmp_path = Path(tmp) / path.name
            shutil.copy2(path, tmp_path)
            t0 = _now()
            dbf_path = Path(pysus_dbc_to_dbf(str(tmp_path)))
            dbc_to_dbf_times.append(_now() - t0)
            if not dbf_path.exists():
                raise RuntimeError(f"PySUS nao gerou DBF esperado: {dbf_path}")

        if PySUSData is not None:
            with tempfile.TemporaryDirectory(prefix="climasus-pysus-data-") as tmp:
                tmp_path = Path(tmp) / path.name
                shutil.copy2(path, tmp_path)
                t0 = _now()
                dataset = PySUSData(str(tmp_path))
                dataset.to_dataframe()
                dataframe_times.append(_now() - t0)

    return {
        "pysus_dbc_to_dbf_s": _median(dbc_to_dbf_times),
        "pysus_to_dataframe_s": _median(dataframe_times),
    }


def _bench_file(
    path: Path,
    repeats: int,
    pysus_dbc_to_dbf: Callable[[str], str] | None,
    PySUSData: type[Any] | None,
) -> dict[str, Any]:
    record = {
        "file": path.name,
        "size_mb": round(path.stat().st_size / 1_048_576, 3),
    }
    record.update(_bench_climasus(path, repeats))
    record.update(_bench_pysus(path, repeats, pysus_dbc_to_dbf, PySUSData))

    pysus_time = record["pysus_dbc_to_dbf_s"]
    climasus_time = record["climasus_dbc_to_dbf_s"]
    if pysus_time and climasus_time:
        record["climasus_vs_pysus_dbc_to_dbf_x"] = climasus_time / pysus_time
    else:
        record["climasus_vs_pysus_dbc_to_dbf_x"] = None
    return record


def _fmt_seconds(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def _fmt_ratio(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def _print_markdown(records: list[dict[str, Any]], pysus_error: str | None) -> None:
    print(f"# Benchmark comparativo: climasus_readdbc_py v{readdbc.__version__} vs PySUS")
    print()
    print(f"- PySUS: {_version('pysus') or 'nao instalado'}")
    print(f"- pyreaddbc: {_version('pyreaddbc') or 'nao instalado'}")
    if pysus_error:
        print(f"- Status PySUS: indisponivel ({pysus_error})")
    else:
        print("- Status PySUS: disponivel")
    print()
    print("Mediana de N repeticoes por arquivo. Tempos em segundos.")
    print()
    cols = [
        "file",
        "size_mb",
        "rows",
        "cols",
        "climasus_dbc_to_dbf",
        "climasus_read_dbc",
        "pysus_dbc_to_dbf",
        "pysus_to_dataframe",
        "climasus/pysus_dbc_to_dbf_x",
    ]
    print("| " + " | ".join(cols) + " |")
    print("|" + "|".join(["---"] * len(cols)) + "|")
    for record in records:
        row = [
            record["file"],
            f"{record['size_mb']}",
            f"{record['rows']}",
            f"{record['cols']}",
            _fmt_seconds(record["climasus_dbc_to_dbf_s"]),
            _fmt_seconds(record["climasus_read_dbc_s"]),
            _fmt_seconds(record["pysus_dbc_to_dbf_s"]),
            _fmt_seconds(record["pysus_to_dataframe_s"]),
            _fmt_ratio(record["climasus_vs_pysus_dbc_to_dbf_x"]),
        ]
        print("| " + " | ".join(row) + " |")
    print()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--samples-dir",
        type=Path,
        default=_HERE / "dados" / "ftp_datasus_samples",
        help="Diretorio com arquivos .dbc",
    )
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()

    samples = sorted(args.samples_dir.glob("*.dbc"))
    if not samples:
        print(f"[erro] Nenhum .dbc encontrado em {args.samples_dir}", file=sys.stderr)
        return 2

    pysus_dbc_to_dbf, PySUSData, pysus_error = _load_pysus()

    records = []
    for path in samples:
        print(f"[bench] {path.name} (size={path.stat().st_size / 1_048_576:.2f} MB)",
              file=sys.stderr)
        records.append(_bench_file(path, args.repeats, pysus_dbc_to_dbf, PySUSData))

    if args.json:
        payload = {
            "climasus_version": readdbc.__version__,
            "pysus_version": _version("pysus"),
            "pyreaddbc_version": _version("pyreaddbc"),
            "pysus_error": pysus_error,
            "records": records,
        }
        print(json.dumps(payload, indent=2, default=str))
    else:
        _print_markdown(records, pysus_error)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
