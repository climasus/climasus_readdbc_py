"""Benchmark matrix for DATASUS DBC readers.

This script is intended to run inside the benchmark Docker image, but it also
works locally. Optional readers are imported lazily and reported as unavailable
instead of failing the whole run.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib
import importlib.metadata
import json
import shutil
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
if SRC.is_dir() and str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

import climasus_readdbc_py as climasus  # noqa: E402
from climasus_readdbc._dbf import read_dbf_columns  # noqa: E402


def _now() -> float:
    return time.perf_counter()


def _package_version(name: str) -> str | None:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _median(values: list[float]) -> float | None:
    return statistics.median(values) if values else None


def _format_seconds(value: float | None) -> str:
    return "-" if value is None else f"{value:.4f}"


def _format_bool(value: bool | None) -> str:
    if value is None:
        return "-"
    return "yes" if value else "no"


def _import_error(module: str) -> str | None:
    try:
        importlib.import_module(module)
    except Exception as exc:  # noqa: BLE001 - report optional-reader failures
        return f"{type(exc).__name__}: {exc}"
    return None


def _time_call(func: Callable[[], dict[str, Any]], repeats: int) -> dict[str, Any]:
    timings: list[float] = []
    last: dict[str, Any] = {}
    for _ in range(repeats):
        t0 = _now()
        last = func()
        timings.append(_now() - t0)
    last["seconds"] = _median(timings)
    return last


def _unavailable(
    *,
    reader: str,
    task: str,
    path: Path,
    error: str,
    version: str | None = None,
) -> dict[str, Any]:
    return {
        "reader": reader,
        "task": task,
        "package_version": version,
        "file": path.name,
        "size_mb": path.stat().st_size / 1_048_576,
        "available": False,
        "seconds": None,
        "rows": None,
        "cols": None,
        "dbf_sha256": None,
        "matches_climasus_dbf": None,
        "error": error,
    }


def _record(
    *,
    reader: str,
    task: str,
    path: Path,
    result: dict[str, Any],
    version: str | None,
    reference_sha: str | None,
) -> dict[str, Any]:
    dbf_sha = result.get("dbf_sha256")
    return {
        "reader": reader,
        "task": task,
        "package_version": version,
        "file": path.name,
        "size_mb": path.stat().st_size / 1_048_576,
        "available": True,
        "seconds": result.get("seconds"),
        "rows": result.get("rows"),
        "cols": result.get("cols"),
        "dbf_sha256": dbf_sha,
        "matches_climasus_dbf": (dbf_sha == reference_sha) if dbf_sha and reference_sha else None,
        "error": None,
    }


def _climasus_decode(path: Path, repeats: int, reference_sha: str | None) -> dict[str, Any]:
    raw = path.read_bytes()

    def run() -> dict[str, Any]:
        dbf = climasus.dbc_to_dbf(raw)
        return {"dbf_sha256": _sha256(dbf)}

    return _record(
        reader="climasus_readdbc_py",
        task="decode_dbc_to_dbf",
        path=path,
        result=_time_call(run, repeats),
        version=climasus.__version__,
        reference_sha=reference_sha,
    )


def _climasus_dataframe(path: Path, repeats: int) -> dict[str, Any]:
    raw = path.read_bytes()

    def run() -> dict[str, Any]:
        df = climasus.read_dbc(raw, encoding="latin1")
        rows, cols = df.shape
        return {"rows": rows, "cols": cols}

    return _record(
        reader="climasus_readdbc_py",
        task="read_dbc_dataframe",
        path=path,
        result=_time_call(run, repeats),
        version=climasus.__version__,
        reference_sha=None,
    )


def _climasus_dbf_parse(path: Path, repeats: int) -> dict[str, Any]:
    dbf = climasus.dbc_to_dbf(path.read_bytes())

    def run() -> dict[str, Any]:
        columns = read_dbf_columns(dbf, encoding="latin1")
        rows = len(next(iter(columns.values()))) if columns else 0
        return {"rows": rows, "cols": len(columns)}

    return _record(
        reader="climasus_readdbc_py",
        task="parse_dbf_columns",
        path=path,
        result=_time_call(run, repeats),
        version=climasus.__version__,
        reference_sha=None,
    )


def _datasus_dbc_decode(path: Path, repeats: int, reference_sha: str | None) -> dict[str, Any]:
    error = _import_error("datasus_dbc")
    version = _package_version("datasus-dbc")
    if error:
        return _unavailable(
            reader="datasus-dbc",
            task="decode_dbc_to_dbf",
            path=path,
            error=error,
            version=version,
        )

    import datasus_dbc  # type: ignore[import-not-found]

    raw = path.read_bytes()

    def run() -> dict[str, Any]:
        dbf = datasus_dbc.decompress_bytes(raw)
        return {"dbf_sha256": _sha256(dbf)}

    return _record(
        reader="datasus-dbc",
        task="decode_dbc_to_dbf",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=reference_sha,
    )


def _pyreaddbc_decode(path: Path, repeats: int, reference_sha: str | None) -> dict[str, Any]:
    error = _import_error("pyreaddbc")
    version = _package_version("pyreaddbc")
    if error:
        return _unavailable(
            reader="pyreaddbc",
            task="decode_dbc_to_dbf",
            path=path,
            error=error,
            version=version,
        )

    import pyreaddbc  # type: ignore[import-not-found]

    def run() -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="dbc-bench-pyreaddbc-") as tmp:
            tmp_path = Path(tmp) / path.name
            out_path = tmp_path.with_suffix(".dbf")
            shutil.copy2(path, tmp_path)
            pyreaddbc.dbc2dbf(str(tmp_path), str(out_path))
            return {"dbf_sha256": _sha256(out_path.read_bytes())}

    return _record(
        reader="pyreaddbc",
        task="decode_dbc_to_dbf",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=reference_sha,
    )


def _pyreaddbc_dataframe(path: Path, repeats: int) -> dict[str, Any]:
    error = _import_error("pyreaddbc")
    version = _package_version("pyreaddbc")
    if error:
        return _unavailable(
            reader="pyreaddbc",
            task="read_dbc_dataframe",
            path=path,
            error=error,
            version=version,
        )

    import pyreaddbc  # type: ignore[import-not-found]

    if not hasattr(pyreaddbc, "read_dbc"):
        return _unavailable(
            reader="pyreaddbc",
            task="read_dbc_dataframe",
            path=path,
            error="pyreaddbc exposes dbc2dbf only; no DataFrame reader API",
            version=version,
        )

    def run() -> dict[str, Any]:
        df = pyreaddbc.read_dbc(str(path), encoding="latin1")
        rows, cols = df.shape
        return {"rows": rows, "cols": cols}

    return _record(
        reader="pyreaddbc",
        task="read_dbc_dataframe",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=None,
    )


def _pysus_decode(path: Path, repeats: int, reference_sha: str | None) -> dict[str, Any]:
    error = _import_error("pysus.data")
    version = _package_version("pysus")
    if error:
        return _unavailable(
            reader="pysus",
            task="decode_dbc_to_dbf",
            path=path,
            error=error,
            version=version,
        )

    from pysus.data import dbc_to_dbf as pysus_dbc_to_dbf  # type: ignore[import-not-found]

    def run() -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="dbc-bench-pysus-") as tmp:
            tmp_path = Path(tmp) / path.name
            shutil.copy2(path, tmp_path)
            dbf_path = Path(pysus_dbc_to_dbf(str(tmp_path)))
            return {"dbf_sha256": _sha256(dbf_path.read_bytes())}

    return _record(
        reader="pysus",
        task="decode_dbc_to_dbf",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=reference_sha,
    )


def _pysus_dataframe(path: Path, repeats: int) -> dict[str, Any]:
    error = _import_error("pysus.data.local")
    version = _package_version("pysus")
    if error:
        return _unavailable(
            reader="pysus",
            task="read_dbc_dataframe",
            path=path,
            error=error,
            version=version,
        )

    from pysus.data.local import Data as PySUSData  # type: ignore[import-not-found]

    def run() -> dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="dbc-bench-pysus-data-") as tmp:
            tmp_path = Path(tmp) / path.name
            shutil.copy2(path, tmp_path)
            df = PySUSData(str(tmp_path)).to_dataframe()
            rows, cols = df.shape
            return {"rows": rows, "cols": cols}

    return _record(
        reader="pysus",
        task="read_dbc_dataframe",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=None,
    )


def _dbfread_parse(path: Path, repeats: int) -> dict[str, Any]:
    error = _import_error("dbfread")
    version = _package_version("dbfread")
    if error:
        return _unavailable(
            reader="dbfread",
            task="parse_dbf_records_after_climasus_decode",
            path=path,
            error=error,
            version=version,
        )

    from dbfread import DBF  # type: ignore[import-not-found]

    dbf = climasus.dbc_to_dbf(path.read_bytes())

    def run() -> dict[str, Any]:
        with tempfile.NamedTemporaryFile(suffix=".dbf", delete=False) as handle:
            handle.write(dbf)
            tmp_path = Path(handle.name)
        try:
            records = list(DBF(str(tmp_path), encoding="latin1", raw=True))
            rows = len(records)
            cols = len(records[0]) if records else 0
            return {"rows": rows, "cols": cols}
        finally:
            tmp_path.unlink(missing_ok=True)

    return _record(
        reader="dbfread",
        task="parse_dbf_records_after_climasus_decode",
        path=path,
        result=_time_call(run, repeats),
        version=version,
        reference_sha=None,
    )


def _reference_sha(path: Path) -> str:
    return _sha256(climasus.dbc_to_dbf(path.read_bytes()))


def _bench_path(path: Path, repeats: int) -> list[dict[str, Any]]:
    reference_sha = _reference_sha(path)
    return [
        _climasus_decode(path, repeats, reference_sha),
        _datasus_dbc_decode(path, repeats, reference_sha),
        _pyreaddbc_decode(path, repeats, reference_sha),
        _pysus_decode(path, repeats, reference_sha),
        _climasus_dataframe(path, repeats),
        _pyreaddbc_dataframe(path, repeats),
        _pysus_dataframe(path, repeats),
        _climasus_dbf_parse(path, repeats),
        _dbfread_parse(path, repeats),
    ]


def _write_csv(records: list[dict[str, Any]], path: Path) -> None:
    fieldnames = [
        "reader",
        "task",
        "package_version",
        "file",
        "size_mb",
        "available",
        "seconds",
        "rows",
        "cols",
        "dbf_sha256",
        "matches_climasus_dbf",
        "error",
    ]
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(records)


def _markdown(records: list[dict[str, Any]], repeats: int) -> str:
    versions = {
        "climasus_readdbc_py": climasus.__version__,
        "pysus": _package_version("pysus") or "not installed",
        "pyreaddbc": _package_version("pyreaddbc") or "not installed",
        "datasus-dbc": _package_version("datasus-dbc") or "not installed",
        "dbfread": _package_version("dbfread") or "not installed",
    }
    lines = [
        "# Benchmark de leitores DATASUS DBC",
        "",
        f"Mediana de {repeats} repeticoes por arquivo.",
        "",
        "## Versoes",
        "",
    ]
    for package, version in versions.items():
        lines.append(f"- `{package}`: {version}")
    lines.extend(
        [
            "",
            "## Resultados",
            "",
            "| reader | task | file | seconds | rows | cols | sha_ok | error |",
            "|---|---|---|---:|---:|---:|---|---|",
        ]
    )
    for row in records:
        error = (row.get("error") or "").replace("|", "\\|")
        lines.append(
            "| "
            + " | ".join(
                [
                    row["reader"],
                    row["task"],
                    row["file"],
                    _format_seconds(row["seconds"]),
                    "-" if row["rows"] is None else str(row["rows"]),
                    "-" if row["cols"] is None else str(row["cols"]),
                    _format_bool(row["matches_climasus_dbf"]),
                    error,
                ]
            )
            + " |"
        )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--samples-dir",
        type=Path,
        default=ROOT / "dados" / "ftp_datasus_samples",
        help="Diretorio com arquivos .dbc.",
    )
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=ROOT / "output" / "benchmarks" / "readers",
    )
    args = parser.parse_args()

    samples = sorted(args.samples_dir.glob("*.dbc"))
    if not samples:
        print(f"[erro] Nenhum .dbc encontrado em {args.samples_dir}", file=sys.stderr)
        return 2

    records: list[dict[str, Any]] = []
    for path in samples:
        print(f"[bench] {path.name} ({path.stat().st_size / 1_048_576:.2f} MB)",
              file=sys.stderr)
        records.extend(_bench_path(path, args.repeats))

    args.output_dir.mkdir(parents=True, exist_ok=True)
    json_path = args.output_dir / "readers-benchmark.json"
    csv_path = args.output_dir / "readers-benchmark.csv"
    md_path = args.output_dir / "readers-benchmark.md"

    json_path.write_text(json.dumps(records, indent=2, default=str) + "\n", encoding="utf-8")
    _write_csv(records, csv_path)
    md_path.write_text(_markdown(records, args.repeats), encoding="utf-8")
    print(_markdown(records, args.repeats))
    print(f"[ok] Escritos: {json_path}, {csv_path}, {md_path}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
