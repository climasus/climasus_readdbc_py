"""Benchmark do climasus_readdbc_py com arquivos .dbc reais.

Mede 3 fases separadamente e reporta mediana de N repetições:

  1. file_io       — open(path).read() (so I/O do disco)
  2. dbc_to_dbf    — dbc_to_dbf(bytes) (blast PKWare puro Python)
  3. dbf_parse     — read_dbf_columns(dbf_bytes) (parsing DBF puro Python)
  4. total         — soma das tres fases

Reporta MB/s (sobre o tamanho do .dbc) e linhas/s.

Uso basico:

    python scripts/bench_decode.py --samples-dir dados/ftp_datasus_samples

Comparacao opcional (baseline) com dbfread (parsing) e pyreaddbc (decode+parse C):

    pip install dbfread pyreaddbc
    python scripts/bench_decode.py --samples-dir dados/ftp_datasus_samples --baseline

Saida: tabela markdown em stdout. Codigo de retorno: 0.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from pathlib import Path

# Permite rodar sem `pip install -e .` — adiciona src/ no sys.path se preciso
_HERE = Path(__file__).resolve().parent.parent
_SRC = _HERE / "src"
if _SRC.is_dir() and str(_SRC) not in sys.path:
    sys.path.insert(0, str(_SRC))

import climasus_readdbc_py as readdbc  # noqa: E402
from climasus_readdbc._blast import BACKEND  # noqa: E402
from climasus_readdbc._dbf import read_dbf_columns  # noqa: E402


def _now() -> float:
    return time.perf_counter()


def _phase_timings(path: Path, repeats: int) -> dict[str, list[float]]:
    """Cronometra as 3 fases por N repeticoes. Caches dentro do laco."""
    timings: dict[str, list[float]] = {
        "file_io": [],
        "dbc_to_dbf": [],
        "dbf_parse": [],
        "total": [],
    }
    for _ in range(repeats):
        t0 = _now()
        raw = path.read_bytes()
        t1 = _now()
        dbf = readdbc.dbc_to_dbf(raw)
        t2 = _now()
        cols = read_dbf_columns(dbf, encoding="latin1")
        t3 = _now()

        timings["file_io"].append(t1 - t0)
        timings["dbc_to_dbf"].append(t2 - t1)
        timings["dbf_parse"].append(t3 - t2)
        timings["total"].append(t3 - t0)

        # so para evitar otimizacao do interpretador eliminar o trabalho:
        if not cols:
            raise RuntimeError(f"DBF vazio em {path}")
    return timings


def _baseline_dbfread(path: Path, repeats: int) -> dict[str, list[float]] | None:
    """Compara com dbfread (parsing puro Python, baseline DBF). Decode e nosso."""
    try:
        from dbfread import DBF  # type: ignore[import]
    except ImportError:
        return None

    import tempfile

    timings: dict[str, list[float]] = {"dbfread_parse": []}
    raw = path.read_bytes()
    dbf_bytes = readdbc.dbc_to_dbf(raw)
    with tempfile.NamedTemporaryFile(suffix=".dbf", delete=False) as f:
        f.write(dbf_bytes)
        tmp = Path(f.name)
    try:
        for _ in range(repeats):
            t0 = _now()
            list(DBF(str(tmp), encoding="latin1", lowernames=False))
            timings["dbfread_parse"].append(_now() - t0)
    finally:
        tmp.unlink(missing_ok=True)
    return timings


def _baseline_pyreaddbc(path: Path, repeats: int) -> dict[str, list[float]] | None:
    """Compara com pyreaddbc (decode+parse, C-backed baseline)."""
    try:
        import pyreaddbc  # type: ignore[import]
    except ImportError:
        return None

    timings: dict[str, list[float]] = {"pyreaddbc_total": []}
    for _ in range(repeats):
        t0 = _now()
        pyreaddbc.read_dbc(str(path), encoding="latin1")
        timings["pyreaddbc_total"].append(_now() - t0)
    return timings


def _summarize(timings: dict[str, list[float]]) -> dict[str, float]:
    return {phase: statistics.median(values) for phase, values in timings.items()}


def _bench_file(path: Path, repeats: int, baselines: bool) -> dict:
    raw_size = path.stat().st_size

    timings = _phase_timings(path, repeats)
    summary = _summarize(timings)

    # Le 1x para ter shape final
    raw = path.read_bytes()
    dbf = readdbc.dbc_to_dbf(raw)
    cols = read_dbf_columns(dbf, encoding="latin1")
    n_rows = len(next(iter(cols.values()))) if cols else 0
    n_cols = len(cols)

    total_s = summary["total"]
    record = {
        "file": path.name,
        "backend": BACKEND,
        "size_mb": round(raw_size / 1_048_576, 3),
        "rows": n_rows,
        "cols": n_cols,
        "median_seconds": {k: round(v, 3) for k, v in summary.items()},
        "throughput_mb_s": round(raw_size / 1_048_576 / total_s, 2) if total_s else 0,
        "rows_per_s": round(n_rows / total_s, 0) if total_s else 0,
        "share_blast_pct": round(100 * summary["dbc_to_dbf"] / total_s, 1) if total_s else 0,
        "share_dbf_pct": round(100 * summary["dbf_parse"] / total_s, 1) if total_s else 0,
    }

    if baselines:
        dbfread_t = _baseline_dbfread(path, repeats)
        if dbfread_t:
            record["dbfread_parse_median_s"] = round(
                statistics.median(dbfread_t["dbfread_parse"]), 3
            )
            record["dbf_parse_vs_dbfread_x"] = round(
                summary["dbf_parse"] / record["dbfread_parse_median_s"], 2
            )
        else:
            record["dbfread_parse_median_s"] = None

        pyreaddbc_t = _baseline_pyreaddbc(path, repeats)
        if pyreaddbc_t:
            record["pyreaddbc_total_median_s"] = round(
                statistics.median(pyreaddbc_t["pyreaddbc_total"]), 3
            )
            record["climasus_vs_pyreaddbc_x"] = round(
                total_s / record["pyreaddbc_total_median_s"], 2
            )
        else:
            record["pyreaddbc_total_median_s"] = None

    return record


def _print_markdown(records: list[dict], baselines: bool) -> None:
    print()
    print(f"# Benchmark climasus_readdbc_py v{readdbc.__version__}")
    print()
    print(f"Backend ativo: `{BACKEND}`.")
    print()
    print("Mediana de N repeticoes por arquivo. Tempos em segundos.")
    print()

    cols = [
        "file", "size_mb", "rows", "cols",
        "file_io", "dbc_to_dbf", "dbf_parse", "total",
        "MB/s", "rows/s", "blast%", "dbf%",
    ]
    if baselines:
        cols += ["dbfread_parse", "dbf/dbfread_x", "pyreaddbc_total", "climasus/pyreaddbc_x"]

    print("| " + " | ".join(cols) + " |")
    print("|" + "|".join(["---"] * len(cols)) + "|")
    for r in records:
        m = r["median_seconds"]
        row = [
            r["file"],
            f"{r['size_mb']}",
            f"{r['rows']}",
            f"{r['cols']}",
            f"{m['file_io']}",
            f"{m['dbc_to_dbf']}",
            f"{m['dbf_parse']}",
            f"{m['total']}",
            f"{r['throughput_mb_s']}",
            f"{r['rows_per_s']:.0f}",
            f"{r['share_blast_pct']}",
            f"{r['share_dbf_pct']}",
        ]
        if baselines:
            row += [
                f"{r.get('dbfread_parse_median_s', '-')}",
                f"{r.get('dbf_parse_vs_dbfread_x', '-')}",
                f"{r.get('pyreaddbc_total_median_s', '-')}",
                f"{r.get('climasus_vs_pyreaddbc_x', '-')}",
            ]
        print("| " + " | ".join(row) + " |")
    print()


def main() -> int:
    here = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--samples-dir",
        type=Path,
        default=here / "dados" / "ftp_datasus_samples",
        help="Diretorio com arquivos .dbc (default: dados/ftp_datasus_samples)",
    )
    parser.add_argument(
        "--repeats",
        type=int,
        default=3,
        help="Repeticoes por arquivo (default: 3, usa mediana)",
    )
    parser.add_argument(
        "--baseline",
        action="store_true",
        help="Inclui comparacao com dbfread e pyreaddbc, se instalados",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Imprime JSON em vez de tabela markdown",
    )
    args = parser.parse_args()

    samples = sorted(args.samples_dir.glob("*.dbc"))
    if not samples:
        print(f"[erro] Nenhum .dbc encontrado em {args.samples_dir}", file=sys.stderr)
        return 2

    records = []
    for path in samples:
        print(f"[bench] {path.name}  (size={path.stat().st_size/1_048_576:.2f} MB)",
              file=sys.stderr)
        records.append(_bench_file(path, args.repeats, args.baseline))

    if args.json:
        print(json.dumps(records, indent=2, default=str))
    else:
        _print_markdown(records, args.baseline)
    return 0


if __name__ == "__main__":
    sys.exit(main())
