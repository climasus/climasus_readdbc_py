# Profile apos Fase C

Ambiente local Windows, Python 3.11.9. Comando:

```console
python -m cProfile -o docs/perf-after-blast.prof scripts/bench_decode.py \
  --samples-dir dados/ftp_datasus_samples --repeats 1
```

Top hot spots por tempo acumulado:

| funcao | chamadas | cumtime |
|---|---:|---:|
| `_dbf.py:189(read_dbf_columns)` | 6 | 6.673s |
| `_dbf.py:93(_parse_value)` | 3,243,100 | 3.251s |
| `__init__.py:77(dbc_to_dbf)` | 6 | 1.348s |
| `bytes.decode` | 3,243,622 | 0.761s |
| `str.strip` | 3,249,009 | 0.514s |
| `list.append` | 3,265,401 | 0.497s |

Conclusao: apos o backend Cython para blast, o parser DBF virou o gargalo
dominante. A otimizacao aplicada em seguida remove a chamada `_parse_value()`
do hot loop de `read_dbf_columns()` e pre-resolve os `append()` por coluna.
