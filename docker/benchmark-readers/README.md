# Benchmark Docker para leitores DATASUS DBC

Este ambiente compara `climasus_readdbc_py` com leitores externos em Linux
isolado. A imagem instala compiladores dentro do container porque `pyreaddbc`
e, por consequencia, `pysus`, podem precisar compilar extensao nativa.

Isso nao altera a promessa do pacote principal: o usuario final de
`climasus_readdbc_py` deve receber wheel pre-compilada e nao instalar
toolchain C.

## Build

Execute a partir da raiz do repositorio `climasus_readdbc_py`:

```bash
docker build -f docker/benchmark-readers/Dockerfile -t climasus-readdbc-readers-bench .
```

## Rodar Jupyter

Monte o repositorio em `/workspace` para usar as amostras locais em
`dados/ftp_datasus_samples` e gravar as saidas fora do container:

```bash
docker run --rm -it -p 8888:8888 \
  -v "$PWD":/workspace \
  climasus-readdbc-readers-bench
```

No Windows PowerShell:

```powershell
docker run --rm -it -p 8888:8888 `
  -v ${PWD}:/workspace `
  climasus-readdbc-readers-bench
```

Abra:

```text
http://localhost:8888/lab/tree/notebooks/benchmark_readers_docker.ipynb
```

O pacote e o script de benchmark ficam instalados em
`/opt/climasus_readdbc_py` dentro da imagem. Isso evita que o volume montado em
`/workspace` esconda a extensao nativa Linux compilada durante o build.

## Rodar headless

```bash
docker run --rm -it \
  -v "$PWD":/workspace \
  climasus-readdbc-readers-bench \
  python /opt/climasus_readdbc_py/scripts/bench_readers_matrix.py \
    --samples-dir /workspace/dados/ftp_datasus_samples \
    --repeats 3 \
    --output-dir /workspace/output/benchmarks/readers
```

Saidas:

- `output/benchmarks/readers/readers-benchmark.md`
- `output/benchmarks/readers/readers-benchmark.csv`
- `output/benchmarks/readers/readers-benchmark.json`

## Leitores comparados

- `climasus_readdbc_py`: decode DBC -> DBF, leitura para DataFrame e parser DBF.
- `datasus-dbc`: decode DBC -> DBF em Rust.
- `pyreaddbc`: decode DBC -> DBF e leitura para DataFrame, quando instalado.
- `pysus`: decode via `pysus.data.dbc_to_dbf` e leitura via `pysus.data.local.Data`.
- `dbfread`: parser DBF apos decode com `climasus_readdbc_py`.
