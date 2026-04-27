# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [1.0.0] - 2026-04-26

Primeira release com extensao Cython compilada e distribuivel via wheels.

### Performance

- Port de `_blast.py` para Cython (`_blast_native.pyx`) com backend automatico.
- Speedup observado no `dbc_to_dbf` sobre as tres amostras DATASUS locais,
  documentado em `docs/perf-v1.0.0.md`, mantendo byte-paridade com v0.2.1.
- Otimizacao do hot loop de `read_dbf_columns()` removendo chamada por campo
  para `_parse_value()` no caminho colunar.

### Distribuicao

- Configuracao de `cibuildwheel` para wheels Windows/macOS/Linux em
  `cp310`-`cp313`.
- Workflow GitHub Actions para build de wheels, sdist e smoke install com
  `BACKEND == "native"`.
- A extensao nativa e opcional no build: se um sdist for instalado sem
  toolchain C disponivel, o pacote pode cair no backend puro Python.

### Arquitetura

- Dispatcher automatico em `climasus_readdbc._blast` com `BACKEND` igual a
  `native` ou `pure`.
- Implementacao puro Python preservada em `_blast_pure.py` como fallback.
- Suite de regressao `tests/test_regression_byte_parity.py` congela hashes
  SHA-256 de tres amostras reais.

### Sem mudancas de API publica

- `read_dbc`, `read_dbf`, `dbc_to_dbf` e `blast_decompress` mantem assinatura.

## [0.2.1] - anterior

Ultima versao com decompressor blast exclusivamente em Python puro.
