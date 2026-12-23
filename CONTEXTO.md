# Contexto do projeto

> **Atualizado em:** 2026-12-23
> **Base adotada:** base-projetos 0.2.0

Este documento cobre a pilha, a estrutura, os comandos, os contratos e as armadilhas observadas do climasus_readdbc_py, leitor de arquivos .dbc do DATASUS. A finalidade e o público estão no [README](README.md).

## Stack e ambiente

| Componente | Escolha e versão | Fonte ou motivo |
|---|---|---|
| Linguagem | Python >=3.10; extensão nativa em Cython (`_blast_native.pyx`) com fallback em Python puro | pyproject.toml (requires-python); README, seção Performance |
| Nome e versão | climasus_readdbc_py 1.0.0, licença MIT, classificador Production/Stable | pyproject.toml; __version__ em src/climasus_readdbc/__init__.py |
| Build | setuptools>=68, Cython>=3.0, wheel; setup.py gera a extensão opcional `climasus_readdbc._blast_native` (desliga com CLIMASUS_NO_CYTHON=1) | pyproject.toml; setup.py |
| Wheels | cibuildwheel para cp310 a cp313; Linux x86_64 e aarch64, macOS x86_64 e arm64, Windows AMD64 | pyproject.toml ([tool.cibuildwheel]) |
| Dependência principal | pandas>=2.0 | pyproject.toml (dependencies) |
| Extra dev | pytest>=8, pytest-cov, ruff>=0.4, mypy>=1.9, coverage, Cython, mkdocs-material e plugins | pyproject.toml |
| Lint | ruff (line-length 100, py310; select E, F, I, UP) | pyproject.toml |
| Integração contínua | ci.yml: Python 3.10, 3.11 e 3.12; pip install ".[dev]"; pytest -v. publish.yml: wheels por cibuildwheel, sdist e publicação no PyPI | .github/workflows/ci.yml; publish.yml |
| Documentação | mkdocs com mkdocstrings; deploy por gh-deploy no docs.yml | mkdocs.yml; .github/workflows/docs.yml |

## Estrutura real

- `src/climasus_readdbc_py/`: `__init__.py`, `_blast.py` (escolhe o backend), `_dbf.py`. Nome novo recomendado pelo README.
- `src/climasus_readdbc/`: mesmo papel, nome legado mantido como alias de compatibilidade. Contém `_blast.py` (despachante), `_blast_native.pyx` e `.c`, `_blast_pure.py`, `_dbf.py`.
- `tests/`: test_blast.py, test_backend_selection.py, test_dbf.py, test_regression_byte_parity.py, regression_hashes.json e _gen_regression_hashes.py.
- `docs/`: index, installation, usage, api-reference, gen_ref_pages.py, assets, overrides e `docs/dev/perf/` (relatórios de desempenho).
- `dados/ftp_datasus_samples/`: amostras reais de .dbc para teste e benchmark.
- `scripts/`: bench_decode.py, bench_readers_matrix.py, bench_compare_pysus.py.
- `docker/benchmark-readers/`: Dockerfile e requirements para benchmark.
- `notebooks/`: benchmark_readers_docker.ipynb e teste_ftp_datasus_readdbc.ipynb.
- Artefatos gerados presentes: `build/`, `dist/` (wheel cp311 win_amd64 e sdist 1.0.0), `site/`, `output/benchmarks/`.

## Execução e verificações

| Finalidade | Comando e diretório | Pré-requisitos | Estado, data e resultado |
|---|---|---|---|
| Instalar com dev | `pip install ".[dev]"` na raiz | Python 3.10+; compilador C só se for compilar a extensão | não executado |
| Testes | `pytest -v` na raiz | dependências dev | não executado |
| Testes de wheel (usados pelo cibuildwheel) | `pytest tests/test_blast.py tests/test_backend_selection.py tests/test_regression_byte_parity.py -v` | pytest instalado | não executado |
| Lint | `ruff check src tests` na raiz | ruff | não executado |
| Documentação local | `pip install -r requirements-docs.txt` e `mkdocs build` na raiz | mkdocs | não executado; `mkdocs gh-deploy` publica e não deve ser rodado sem pedido |
| Build do sdist | `python -m build --sdist` na raiz | build | não executado |
| Benchmark de decodificação | `python scripts/bench_decode.py` na raiz | amostras em dados/ | não executado |

## Contratos e restrições

- API pública (README): `read_dbc(path)` devolve pandas.DataFrame; `read_dbf(path)`; `blast_decompress(bytes)`; `dbc_to_dbf(bytes)`; exceções `BlastError`, `DBFError` e `DBCError`.
- Import recomendado: `climasus_readdbc_py`. `climasus_readdbc` continua como alias legado.
- Backend: `BACKEND` vale "native" ou "pure". Com wheel instalada o backend é nativo; sem wheel, o pacote cai no Python puro e continua funcionando.
- Compatibilidade: saída em byte-paridade com a versão 0.2.1 (README e CHANGELOG), checada por tests/regression_hashes.json.
- Python: 3.10 a 3.13 (cibuildwheel e CI).

## Armadilhas verificadas

| Armadilha | Efeito observado | Como evitar | Evidência e data |
|---|---|---|---|
| Link de desempenho quebrado | README e CHANGELOG citam docs/perf-v1.0.0.md, que não existe; o arquivo está em docs/dev/perf/ | Usar docs/dev/perf/perf-v1.0.0.md | Conferido em 23/12/2026 (listagem de docs/); README; CHANGELOG.md |
| Import inconsistente no README | O texto manda usar climasus_readdbc_py, mas o exemplo de BACKEND importa de climasus_readdbc._blast | Não verificado se climasus_readdbc_py expõe BACKEND; conferir antes de usar | README, seções Uso rápido e Performance (sem data no texto) |
| Fallback para Python puro | Sem wheel, a leitura cai no backend puro e fica mais lenta (no benchmark, de centenas de milissegundos para segundos) | Checar BACKEND ao medir desempenho | README, seção Performance; CHANGELOG.md, seção 1.0.0 (26/04/2026) |
| Diagnóstico de maio anterior ao estado atual | DIAGNOSTICO_MULTI_AGENTE.md (08/05/2026) aponta que publish.yml não colhia as wheels; o publish.yml atual baixa os artefatos de build_wheels | Ler o arquivo atual antes de confiar no diagnóstico | .github/workflows/publish.yml (conferido em 23/12/2026); DIAGNOSTICO_MULTI_AGENTE.md, item B1 |

## Exceções às diretrizes

| Regra padrão | Exceção e motivo | Origem da decisão |
|---|---|---|
| Backend nativo sempre | Fallback Python puro quando não há wheel compatível, para plataformas sem wheel | README, seção Instalação; CHANGELOG.md, seção 1.0.0 |
| Nome de import novo apenas | `climasus_readdbc` segue como alias legado para compatibilidade | README, seção Uso rápido |

## Destinos dos registros

- Plano de implementação: `PLANO_IMPLEMENTACAO.md` na raiz.
- Diagnóstico: `DIAGNOSTICO_MULTI_AGENTE.md` na raiz (08/05/2026; não reconferido item a item).
- Histórico de versões: `CHANGELOG.md` na raiz.
- Relatórios de desempenho: `docs/dev/perf/`.
- Decisões e handoff: não definido; serão criados sob demanda.
