
# Benchmark climasus_readdbc_py v0.2.1

Mediana de N repeticoes por arquivo. Tempos em segundos.

| file | size_mb | rows | cols | file_io | dbc_to_dbf | dbf_parse | total | MB/s | rows/s | blast% | dbf% | dbfread_parse | dbf/dbfread_x | pyreaddbc_total | climasus/pyreaddbc_x |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| DNRR2022.dbc | 0.611 | 13091 | 61 | 0.0 | 1.904 | 0.416 | 2.339 | 0.26 | 5596 | 81.4 | 17.8 | 0.849 | 0.49 | None | - |
| DORR2023.dbc | 0.275 | 3311 | 87 | 0.0 | 0.887 | 0.154 | 1.032 | 0.27 | 3209 | 85.9 | 14.9 | 0.256 | 0.6 | None | - |
| RDRR2301.dbc | 0.333 | 4734 | 113 | 0.0 | 1.3 | 0.284 | 1.584 | 0.21 | 2988 | 82.1 | 17.9 | 0.592 | 0.48 | None | - |


