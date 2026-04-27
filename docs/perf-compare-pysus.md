# Benchmark comparativo: climasus_readdbc_py v1.0.0 vs PySUS

- PySUS: nao instalado
- pyreaddbc: nao instalado
- Status PySUS: indisponivel (ModuleNotFoundError: No module named 'pysus')

Nota local: `python -m pip install pysus` foi tentado neste Windows e falhou
ao compilar a dependencia transitiva `pyreaddbc==1.2.0` por erro C
`unistd.h: No such file or directory`. Portanto, a comparacao direta com
PySUS nao foi executavel neste ambiente sem toolchain/patch externo.

Mediana de N repeticoes por arquivo. Tempos em segundos.

| file | size_mb | rows | cols | climasus_dbc_to_dbf | climasus_read_dbc | pysus_dbc_to_dbf | pysus_to_dataframe | climasus/pysus_dbc_to_dbf_x |
|---|---|---|---|---|---|---|---|---|
| DNRR2022.dbc | 0.611 | 13091 | 61 | 0.229 | 0.557 | - | - | - |
| DORR2023.dbc | 0.275 | 3311 | 87 | 0.116 | 0.236 | - | - | - |
| RDRR2301.dbc | 0.333 | 4734 | 113 | 0.259 | 0.499 | - | - | - |

