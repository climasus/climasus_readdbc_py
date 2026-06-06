
# Benchmark climasus_readdbc_py v0.2.1

Mediana de N repeticoes por arquivo. Tempos em segundos.

| file | size_mb | rows | cols | file_io | dbc_to_dbf | dbf_parse | total | MB/s | rows/s | blast% | dbf% | dbfread_parse | dbf/dbfread_x | pyreaddbc_total | climasus/pyreaddbc_x |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| DNRR2022.dbc | 0.611 | 13091 | 61 | 0.0 | 0.295 | 0.341 | 0.65 | 0.94 | 20130 | 45.4 | 52.4 | 0.664 | 0.51 | None | - |
| DORR2023.dbc | 0.275 | 3311 | 87 | 0.0 | 0.135 | 0.109 | 0.24 | 1.15 | 13823 | 56.2 | 45.4 | 0.236 | 0.46 | None | - |
| RDRR2301.dbc | 0.333 | 4734 | 113 | 0.0 | 0.268 | 0.201 | 0.468 | 0.71 | 10122 | 57.3 | 42.9 | 0.549 | 0.37 | None | - |


