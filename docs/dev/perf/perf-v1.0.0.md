
# Benchmark climasus_readdbc_py v1.0.0

Mediana de N repeticoes por arquivo. Tempos em segundos.

| file | size_mb | rows | cols | file_io | dbc_to_dbf | dbf_parse | total | MB/s | rows/s | blast% | dbf% | dbfread_parse | dbf/dbfread_x | pyreaddbc_total | climasus/pyreaddbc_x |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| DNRR2022.dbc | 0.611 | 13091 | 61 | 0.0 | 0.306 | 0.354 | 0.668 | 0.92 | 19602 | 45.8 | 53.0 | 0.846 | 0.42 | None | - |
| DORR2023.dbc | 0.275 | 3311 | 87 | 0.0 | 0.204 | 0.187 | 0.413 | 0.67 | 8015 | 49.4 | 45.2 | 0.255 | 0.73 | None | - |
| RDRR2301.dbc | 0.333 | 4734 | 113 | 0.0 | 0.268 | 0.205 | 0.474 | 0.7 | 9984 | 56.6 | 43.3 | 0.568 | 0.36 | None | - |


