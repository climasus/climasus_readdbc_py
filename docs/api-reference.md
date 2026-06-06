# API Reference

Referencia completa das funcoes publicas do pacote `climasus_readdbc_py`.

---

## Funcoes principais

::: climasus_readdbc_py
    options:
      members:
        - read_dbc
        - read_dbf
        - dbc_to_dbf
      show_source: true
      show_root_heading: false

## Exceptions

`climasus_readdbc_py.DBCError`

Raised when a `.dbc` file cannot be read or decompressed.

`climasus_readdbc_py.DBFError`

Raised when DBF headers, fields, records, or encodings are invalid.

`climasus_readdbc_py.BlastError`

Raised by the low-level PKWare blast decompressor.

## Low-level

`climasus_readdbc_py.blast_decompress(data, *, max_output_bytes=134217728)`

Decompresses a raw PKWare DCL Implode stream. Most users should call `read_dbc` instead.
