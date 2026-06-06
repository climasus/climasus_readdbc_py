# Diagnóstico Multi-Agente — `climasus_readdbc_py`

**Data:** 8 de maio de 2026  
**Versão analisada:** 1.0.0  
**Agentes consultados:** Project Analyst · Data Engineer · Data Scientist · Python Code Reviewer · Package Engineer · Documentation Reviewer  
**Modo:** Análise (nenhum arquivo foi alterado)

---

## Índice

1. [Resumo Executivo Consolidado](#1-resumo-executivo-consolidado)
2. [Mapa de Achados por Severidade](#2-mapa-de-achados-por-severidade)
3. [Diagnóstico — Project Analyst](#3-diagnóstico--project-analyst)
4. [Diagnóstico — Data Engineer](#4-diagnóstico--data-engineer)
5. [Diagnóstico — Data Scientist](#5-diagnóstico--data-scientist)
6. [Diagnóstico — Python Code Reviewer](#6-diagnóstico--python-code-reviewer)
7. [Diagnóstico — Package Engineer (PyPI)](#7-diagnóstico--package-engineer-pypi)
8. [Diagnóstico — Documentation Reviewer](#8-diagnóstico--documentation-reviewer)
9. [Plano de Ação Consolidado](#9-plano-de-ação-consolidado)
10. [Próximos Agentes Recomendados](#10-próximos-agentes-recomendados)

---

## 1. Resumo Executivo Consolidado

O pacote está em **maturidade funcional** (v1.0.0, lançado em 26/04/2026): o algoritmo blast é um port fiel de `blast.c`, o parser DBF é correto para os casos comuns, a arquitetura dual-backend (Cython nativo + fallback Python puro) é sólida e os testes de regressão por SHA-256 contra arquivos reais DATASUS são robustos.

Apesar disso, **6 agentes independentes convergiram em 4 problemas sistêmicos**:

| # | Problema sistêmico | Severidade | Agentes que detectaram |
|---|---|---|---|
| S1 | `publish.yml` não coleta as wheels multi-plataforma → PyPI recebe apenas sdist/Linux | 🔴 Bloqueador | Project Analyst, Package Engineer |
| S2 | `IndexError` em vez de `DBFError` para `header_size` > `len(data)` em arquivo corrompido | 🔴 Bug P1 | Data Engineer, Python Code Reviewer |
| S3 | Dualidade de namespaces (`climasus_readdbc` vs `climasus_readdbc_py`) cria confusão em toda a cadeia | 🟠 Risco estrutural | Project Analyst, Package Engineer, Docs, Code Reviewer |
| S4 | Documentação factualmente desatualizada (descreve "pure-Python" sendo que há Cython desde v1.0.0) + arquivos UTF-16 LE que quebram o build MkDocs | 🟠 Risco de credibilidade | Documentation Reviewer |

**Pontos fortes convergentes:** arquitetura de fallback elegante, testes de regressão byte-parity com dados reais, API mínima sem atrito, zero dependências além de pandas, docstrings exemplares no código.

---

## 2. Mapa de Achados por Severidade

### 🔴 Crítico / Bloqueador (P0–P1)

| ID | Achado | Arquivo(s) | Agente(s) |
|---|---|---|---|
| C1 | `publish.yml` não baixa os artefatos do `wheels.yml` → PyPI sem wheels Win/macOS | `.github/workflows/publish.yml` | Project Analyst, Package Engineer |
| C2 | `IndexError` (não `DBFError`) com `header_size` > `len(data)` | `src/climasus_readdbc/_dbf.py ~L73` | Data Engineer, Python Code Reviewer |
| C3 | Perda silenciosa de coluna com nomes duplicados + sufixo colidindo (ex: `VAL_1` + `VAL`, `VAL`) | `_dbf.py L230–245` | Data Engineer |
| C4 | Hashes de regressão em versão `0.2.1` enquanto o código é `1.0.0` | `tests/regression_hashes.json L3` | Python Code Reviewer |
| C5 | Arquivos `docs/perf-*.md` em UTF-16 LE → `UnicodeDecodeError` no `mkdocs build` | `docs/perf-v1.0.0.md` e outros 5–8 | Documentation Reviewer, Project Analyst |
| C6 | `docs/index.md` descreve o pacote como "pure-Python / sem dependências C" — factualmente falso desde v1.0.0 | `docs/index.md L3`, `mkdocs.yml L2` | Documentation Reviewer |

### 🟠 Risco (P1–P2)

| ID | Achado | Arquivo(s) | Agente(s) |
|---|---|---|---|
| R1 | Python 3.13 declarado como suportado mas não testado no CI | `ci.yml L13` | Project Analyst, Package Engineer |
| R2 | DOSP2023.dbc e RDSP2301.dbc sem hash congelado — regressão não detectada nesses arquivos | `regression_hashes.json` | Data Engineer, Project Analyst |
| R3 | `_blast_pure.py` sem limite de output → DoS por OOM em arquivo malicioso | `_blast_pure.py ~L198` | Python Code Reviewer |
| R4 | `_is_plain_dbf` usa tolerância de 512 bytes sem base documental | `__init__.py L62` | Data Engineer |
| R5 | `.pyd` compilado commitado no repositório (sem `*.pyd` no `.gitignore`) | `src/climasus_readdbc/_blast_native.cp311-win_amd64.pyd` | Project Analyst, Package Engineer |
| R6 | `dist/` contém artefatos de `readdbc-0.1.0` (nome antigo) — `twine check dist/*` pode publicá-los | `dist/` | Package Engineer |
| R7 | `LookupError` não capturado para encoding inválido passado pelo usuário | `__init__.py L155` (read_dbc) | Data Engineer |
| R8 | Truncamento silencioso de registros sem aviso ao usuário | `_dbf.py L163` | Data Engineer, Data Scientist |

### 🟡 Má Prática (P2–P3)

| ID | Achado | Arquivo(s) | Agente(s) |
|---|---|---|---|
| M1 | `[tool.ruff]` com sintaxe pré-0.2.0 — regras silenciosamente ignoradas | `pyproject.toml L56` | Project Analyst, Python Code Reviewer |
| M2 | Internals privados (`_construct`, `_LITLEN`, etc.) expostos em `__all__` de `_blast.py` | `_blast.py L33–40` | Python Code Reviewer, Data Scientist |
| M3 | `import *` sem `__all__` em `climasus_readdbc_py/_dbf.py` → namespace pollution | `climasus_readdbc_py/_dbf.py L5` | Project Analyst, Python Code Reviewer |
| M4 | `dev` extras insuficientes: faltam `ruff`, `mypy`, `coverage`, `Cython` | `pyproject.toml L40` | Project Analyst, Python Code Reviewer |
| M5 | `read_dbf_records` é código morto no caminho público; lógica de parsing duplicada | `_dbf.py L104` e `L230` | Data Engineer, Python Code Reviewer |
| M6 | Classifier `Development Status :: 4 - Beta` inconsistente com v1.0.0 | `pyproject.toml L27` | Package Engineer |
| M7 | `Homepage` e `Repository` com URL idêntica; falta `Documentation` URL | `pyproject.toml L39–40` | Package Engineer |
| M8 | `gen_ref_pages.py` itera toda `src/` → documenta `climasus_readdbc` interno como se fosse API pública | `docs/gen_ref_pages.py L16` | Package Engineer, Documentation Reviewer |
| M9 | `copyright: "© 2024 CLIMA-SUS"` — ano errado (pacote lançado em 2026) | `mkdocs.yml L106` | Documentation Reviewer |

### 🔵 Lacuna (P2–P4)

| ID | Achado | Agente(s) |
|---|---|---|
| L1 | Todos os valores chegam ao DataFrame como `str` — sem type inference para campos `N`, `D`, `L`, `F` | Data Scientist, Data Engineer |
| L2 | Sem `columns=` (seleção de colunas) na API | Data Scientist |
| L3 | Sem `dbc_info()` para inspecionar schema sem ler o arquivo todo | Data Scientist |
| L4 | Sem `na_values=` para tratar `"99"`, `"9999"`, `"IGNORADO"` como `NaN` | Data Scientist |
| L5 | Sem suporte a polars/pyarrow; exclusividade pandas | Data Scientist |
| L6 | Sem CLI (`python -m climasus_readdbc_py arquivo.dbc`) | Data Scientist |
| L7 | Sem suporte a URL/FTP nativamente | Data Scientist |
| L8 | Nenhum notebook epidemiológico real (SIM-DO, SINASC, SIA); notebooks existentes são de benchmark | Data Scientist, Documentation Reviewer |
| L9 | Sem teste para `header_size` inflado (bug C2) | Data Engineer, Python Code Reviewer |
| L10 | Sem teste para `dbc_to_dbf` passthrough com DBF puro | Python Code Reviewer |
| L11 | CHANGELOG sem data para `0.2.1`; sem histórico anterior a `0.2.1` | Project Analyst, Documentation Reviewer |
| L12 | `docs/api-reference.md` é página órfã — não está no nav do MkDocs | Documentation Reviewer |
| L13 | Documentação não orienta usuário sobre onde obter arquivos DBC do DATASUS | Documentation Reviewer |
| L14 | `docs/api-reference.md` não documenta `blast_decompress` e as exceções | Documentation Reviewer |

---

## 3. Diagnóstico — Project Analyst

### Contexto estrutural

```
src/
  climasus_readdbc/          ← implementação real (Cython + Python puro)
    __init__.py              ← API pública: read_dbc, read_dbf, dbc_to_dbf, blast_decompress
    _blast.py                ← dispatcher native/pure
    _blast_pure.py           ← Port Python de blast.c (Mark Adler)
    _blast_native.pyx        ← Port Cython
    _blast_native.c          ← C gerado (commitado)
    _blast_native.cp311-win_amd64.pyd  ← binário compilado (commitado!)
    _dbf.py                  ← parser dBASE III

  climasus_readdbc_py/       ← shim de compatibilidade
    __init__.py              ← from climasus_readdbc import *
    _blast.py                ← wrapper para climasus_readdbc._blast
    _dbf.py                  ← from climasus_readdbc._dbf import *

.github/workflows/
  ci.yml        ← pytest em ubuntu × py{3.10, 3.11, 3.12}
  wheels.yml    ← cibuildwheel × 5 plataformas (win, mac, linux)
  publish.yml   ← python -m build + PyPI OIDC  ← DESCONECTADO do wheels.yml!
  docs.yml      ← mkdocs gh-deploy
```

### Problemas principais
- **B1 (Bloqueador):** `publish.yml` executa `python -m build` local e publica apenas sdist + wheel Linux. As wheels multiplataforma do `wheels.yml` nunca chegam ao PyPI.
- **B2:** `docs/perf-v1.0.0.md` commitado em UTF-16 LE — ilegível e quebra builds MkDocs.
- **R1:** Python 3.13 declarado mas não testado no CI.
- **R2:** DOSP2023.dbc e RDSP2301.dbc não têm hash congelado.
- **R3:** `.pyd` binário no repositório sem proteção no `.gitignore`.
- **M1:** Configuração `[tool.ruff]` obsoleta (pré-0.2.0).
- **L1:** CHANGELOG incompleto — v0.2.1 sem data nem contexto.

---

## 4. Diagnóstico — Data Engineer

### Pipeline analisado

```
[arquivo .dbc] → dbc_to_dbf() → read_dbf_columns() → pd.DataFrame()
                     ↓                  ↓
                 _blast.py          _dbf.py
              (descompressão)    (parsing DBF)
```

### Bugs confirmados

**Bug #1 — `IndexError` para `header_size` inválido** (`_dbf.py ~L73`)  
`_parse_fields` não valida `header_size <= len(data)`. Com arquivo corrompido ou header adulterado, lança `IndexError` em vez de `DBFError`.

```python
# fix proposto:
def _parse_fields(data, header_size):
    if header_size > len(data):
        raise DBFError(f"header_size={header_size} exceeds data length {len(data)}")
```

**Bug #2 — Perda silenciosa de coluna com sufixo colidindo** (`_dbf.py L230–245`)  
Com campos `["VAL_1", "VAL", "VAL"]`, o segundo "VAL" recebe sufixo `_1` → `"VAL_1"`, colidindo com o campo original. O dict comprehension descarta silenciosamente a primeira coluna.

**Bug #3 — `LookupError` não capturado para encoding inválido**  
`read_dbc(source, encoding="utf-99")` lança `LookupError` não documentado, não capturado como `DBFError`.

### Riscos

- **R1 — Truncamento silencioso de registros:** quando `n_records` > registros disponíveis, retorna dados parciais sem `warnings.warn`.
- **R2 — Tolerância arbitrária de 512 bytes em `_is_plain_dbf`:** limiar sem documentação pode classificar arquivos errados.

### Má prática

- `read_dbf_records` é código morto no caminho público (nunca chamada por `__init__.py`); lógica de parsing duplicada com `read_dbf_columns`.

### Pontos fortes

- Algoritmo blast fiel ao `blast.c` de Mark Adler; `& 7` no bit-wrap é correto.
- `read_dbf_columns` com bound method caching é otimização Python legítima.
- `__slots__` em `_Field` e `_BitReader` reduz overhead de memória.
- `memoryview` aceito em toda a cadeia — evita cópias.
- Testes de regressão SHA-256 contra arquivos reais DATASUS.

---

## 5. Diagnóstico — Data Scientist

### Perspectiva do analista epidemiológico

O pacote resolve um problema de infraestrutura (leitura de DBC), mas **a entrega para o analista termina antes do necessário**. Todos os valores chegam como `str`, não há seleção de colunas, não há leitura parcial, e os notebooks existentes são de benchmark — não de análise epidemiológica.

### Lacunas críticas para o público-alvo

| Lacuna | Impacto |
|---|---|
| **Sem type inference** (campos `N`, `D`, `L`, `F` chegam como `str`) | `df["IDADE"]` retorna `"28"`, não `28`. O analista precisa converter manualmente em todo script. |
| **Sem `columns=`** | Arquivo SIA com 60+ colunas força leitura completa mesmo quando só 2 são necessárias. |
| **Sem `dbc_info()`** | Impossível inspecionar schema sem custo de leitura completa. |
| **Sem `na_values=`** | DATASUS usa `"99"`, `"999"`, `"9999"`, `"IGNORADO"` como missingness — não convertidos. |
| **Sem `nrows=`** | Impossível amostrar 1.000 linhas para explorar o dataset. |
| **Sem barra de progresso** | Para arquivos grandes, o analista não sabe se travou. |
| **Sem notebooks epidemiológicos** | Nenhum mostra análise de SIM-DO, SINASC, SIA, SIHSUS. |

### Priorização analítica

O maior gap entre o estado atual e o mínimo epidemiologicamente útil está em **type inference** (`MT1`): um DataFrame onde `DTNASC`, `DTOBITO` e `IDADE` chegam como string força conversões manuais repetidas em todo script — o tipo de atrito que faz pesquisadores abandonarem a ferramenta.

### Quick wins para analistas

1. `dbc_info(source) → dict` — lê apenas o cabeçalho DBF (sem descomprimir), retorna schema.
2. `columns: list[str] | None = None` em `read_dbc` / `read_dbf`.
3. `na_values: list[str] | None = None` em `read_dbc`.
4. Notebook `intro_sim_sinasc.ipynb` com exemplo real: carregar DOSP2023.dbc → top-10 CID-10.

---

## 6. Diagnóstico — Python Code Reviewer

### Revisão cirúrgica

**Bug B1 — `_dbf.py L~82`: `IndexError` em vez de `DBFError`**  
```python
ftype = chr(data[offset + 11])   # IndexError se header_size > len(data)
```

**Bug B2 — `regression_hashes.json L3`: versão `0.2.1` congelada, código em `1.0.0`**  
Falsa segurança nos testes de regressão.

**Risco R1 — `_blast_pure.py ~L198`: sem limite de output → potencial OOM**  
```python
output = bytearray()  # crescimento ilimitado
while True: output.append(b)  # termina somente com código 519
```
Fix proposto:
```python
def blast_decompress(data, *, max_output_bytes: int = 128 * 1024 * 1024) -> bytes:
    if len(output) > max_output_bytes:
        raise BlastError(f"output exceeded {max_output_bytes} bytes")
```

**Risco R2 — `climasus_readdbc_py/_dbf.py L5`: wildcard import sem `__all__`**  
Exporta `struct`, `Any`, `annotations` junto com os símbolos públicos.

**Má prática M1 — Internals privados em `__all__`:**
```python
# _blast.py — remover do __all__:
"_construct", "_LITLEN", "_LENLEN", "_DISTLEN"
```

**Má prática M2 — `[tool.ruff]` obsoleto** (deve ser `[tool.ruff.lint]`).

**Lacunas de teste:**
- Sem teste `header_size > len(data)` → deve levantar `DBFError`, não `IndexError`.
- Sem teste `dbc_to_dbf` com DBF puro (passthrough).
- `test_lenlen_expands_to_16` e `test_distlen_expands_to_64` — uso inconsistente de `sum(count)`.

### Pontos fortes do código

- Docstrings exemplares (Google style, Args/Returns/Raises/Example).
- `__slots__` em `_Field` e `_BitReader`.
- Hierarquia de exceções limpa (`DBCError`, `DBFError`, `BlastError`).
- `CLIMASUS_NO_CYTHON=1` como env var de override é boa ergonomia.
- Fallback Cython→Python testado explicitamente em `test_backend_selection.py`.

---

## 7. Diagnóstico — Package Engineer (PyPI)

### Bloqueador de publicação

**`publish.yml` desconectado de `wheels.yml`** — o maior risco operacional do pacote:

```yaml
# O que publish.yml faz atualmente (ERRADO):
- run: python -m build          # gera sdist + 1 wheel Linux local
- uses: pypa/gh-action-pypi-publish@release/v1   # publica apenas esses 2

# O que wheels.yml faz (SEM EFEITO no PyPI):
# Gera 10+ wheels via cibuildwheel e salva como artefatos GitHub Actions
# → esses artefatos nunca são baixados pelo publish.yml
```

**Fix recomendado:**
```yaml
# publish.yml corrigido:
jobs:
  publish:
    needs: [build_wheels, build_sdist]
    steps:
      - uses: actions/download-artifact@v4
        with:
          pattern: wheels-*
          path: dist
          merge-multiple: true
      - uses: actions/download-artifact@v4
        with: { name: sdist, path: dist }
      - uses: pypa/gh-action-pypi-publish@release/v1
```

### Outros problemas

| ID | Problema | Fix |
|---|---|---|
| P-02 | `dist/readdbc-0.1.0-py3-none-any.whl` stale no repo | `rm -rf dist/` antes do `python -m build` no CI |
| P-04 | `.pyd` commitado sem `.gitignore` para `*.pyd` | Adicionar `*.pyd` e `*.so` ao `.gitignore` |
| P-06 | `Development Status :: 4 - Beta` para v1.0.0 | Trocar para `5 - Production/Stable` |
| P-07 | URLs `Homepage` = `Repository` | Separar e adicionar `Documentation`, `Bug Tracker`, `Changelog` |
| P-09 | Python 3.13 declarado mas não testado | Adicionar `"3.13"` à matrix do `ci.yml` |
| P-10 | Sem `License :: OSI Approved :: MIT License` nos classifiers | Adicionar |
| P-13 | Sem `MANIFEST.in` explícito para `.pyx` e `.c` | Criar `MANIFEST.in` |

### Pontos fortes de empacotamento

- Trusted Publishing configurado corretamente (sem `PYPI_TOKEN` hardcoded).
- Layout `src/` adotado corretamente.
- Smoke install no `wheels.yml` antes de qualquer deploy.
- `requires-python = ">=3.10"` explícito.
- `setup.py` com `optional=True` — instalação nunca falha por falta de compilador.

---

## 8. Diagnóstico — Documentation Reviewer

### Problemas críticos de documentação

**Inconsistência factual:**  
`docs/index.md` e `mkdocs.yml` descrevem o pacote como "Leitor puro-Python / Sem dependências C". Desde a v1.0.0, existe backend Cython. Essa descrição é **factualmente falsa** para a versão corrente e engana usuários que tomam decisões de adoção com base nisso.

**Arquivos UTF-16 LE:**  
6 a 9 arquivos `docs/perf-*.md` foram salvos em UTF-16 LE. O MkDocs não lida com esse encoding por padrão — uma build `mkdocs build` pode lançar `UnicodeDecodeError`.

**Página de API órfã:**  
`docs/api-reference.md` existe mas não está referenciada no nav do `mkdocs.yml`. Um usuário nunca a encontrará via menus do site.

**Dois sistemas paralelos de referência de API:**  
`docs/api-reference.md` (manual) + `docs/gen_ref_pages.py` (automático via `mkdocstrings`). O gerador itera **toda** `src/`, expondo o pacote interno `climasus_readdbc` como se fosse API pública.

**Ausência de contexto para o público-alvo:**  
`docs/usage.md` pressupõe que o usuário já tem um arquivo `.dbc`. Não há orientação sobre onde obter arquivos do DATASUS, quais sistemas os geram (SIM, SINAN, SIH, SINASC, CNES), como integrar com `climasus4py`.

**Exemplo incorreto no README:**  
```python
# README.md L62–64 — import de módulo INTERNO:
from climasus_readdbc._blast import BACKEND
# Deveria ser:
from climasus_readdbc_py._blast import BACKEND
```

### Quick wins de documentação (< 1h cada)

1. Corrigir `docs/index.md`: substituir "Leitor puro-Python" pela descrição dual-backend.
2. Corrigir `mkdocs.yml`: `site_description`, `copyright 2024 → 2026`.
3. Converter arquivos `perf-*.md` de UTF-16 para UTF-8 (ou mover para `docs/dev/perf/`).
4. Corrigir exemplo `BACKEND` no `README.md`.
5. CHANGELOG: adicionar data à entrada `[0.2.1]`; corrigir acentuação.

---

## 9. Plano de Ação Consolidado

### Fase 1 — Bloqueadores imediatos (P0, < 1 dia)

| Ação | Arquivo | Responsável sugerido |
|---|---|---|
| Corrigir `publish.yml` para baixar e publicar todas as wheels do `wheels.yml` | `.github/workflows/publish.yml` | DevOps Engineer |
| Adicionar `*.pyd`, `*.so` ao `.gitignore` e remover o `.pyd` commitado | `.gitignore` | DevOps Engineer |
| Adicionar `rm -rf dist/` antes do `python -m build` no CI | `publish.yml` | DevOps Engineer |
| Corrigir `docs/index.md` e `mkdocs.yml site_description` (remoção do "pure-Python") | `docs/index.md`, `mkdocs.yml` | Documentation Reviewer |
| Converter `docs/perf-*.md` de UTF-16 LE para UTF-8 (ou mover para `docs/dev/`) | `docs/perf-*.md` | Documentation Reviewer |

### Fase 2 — Bugs e riscos críticos (P1, 1–3 dias)

| Ação | Arquivo | Responsável sugerido |
|---|---|---|
| Adicionar guarda `if header_size > len(data): raise DBFError(...)` em `_parse_fields` | `_dbf.py` | Python Code Reviewer |
| Adicionar `warnings.warn` no truncamento silencioso de registros | `_dbf.py L163` | Python Code Reviewer |
| Corrigir bug de sufixo colidindo em nomes duplicados de colunas | `_dbf.py L230–245` | Python Code Reviewer |
| Validar encoding no entry point (`read_dbc`): capturar `LookupError` como `DBFError` | `__init__.py` | Python Code Reviewer |
| Adicionar `max_output_bytes` ao `blast_decompress` para prevenir OOM | `_blast_pure.py`, `_blast_native.pyx` | Python Code Reviewer |
| Regenerar `regression_hashes.json` para versão `1.0.0` + incluir DOSP2023 e RDSP2301 | `tests/regression_hashes.json` | Test Engineer |
| Adicionar Python 3.13 à matrix do `ci.yml` | `.github/workflows/ci.yml` | DevOps Engineer |

### Fase 3 — Qualidade e ergonomia (P2, 1 semana)

| Ação | Arquivo | Responsável sugerido |
|---|---|---|
| Mover `select` para `[tool.ruff.lint]` em `pyproject.toml` | `pyproject.toml` | Python Code Reviewer |
| Adicionar `ruff>=0.4`, `mypy`, `coverage[toml]`, `Cython>=3.0` aos `dev` extras | `pyproject.toml` | Package Engineer |
| Adicionar `__all__` em `climasus_readdbc_py/_dbf.py` | `climasus_readdbc_py/_dbf.py` | Python Code Reviewer |
| Remover `_construct`, `_LITLEN`, `_LENLEN`, `_DISTLEN` do `__all__` de `_blast.py` | `_blast.py` | Python Code Reviewer |
| Corrigir `pyproject.toml`: classifiers (Beta → Stable, License), URLs (Documentation, Changelog) | `pyproject.toml` | Package Engineer |
| Corrigir `gen_ref_pages.py` para iterar apenas `climasus_readdbc_py`, não toda `src/` | `docs/gen_ref_pages.py` | Documentation Reviewer |
| Adicionar `blast_decompress`, `BlastError`, `DBFError`, `DBCError` ao `api-reference.md` | `docs/api-reference.md` | Documentation Reviewer |
| Adicionar `api-reference.md` ao nav do `mkdocs.yml` (ou remover conflito com gerador automático) | `mkdocs.yml` | Documentation Reviewer |
| Expandir `docs/usage.md` com contexto DATASUS: sistemas, onde baixar, encoding | `docs/usage.md` | Documentation Reviewer |
| Corrigir copyright `2024 → 2026` no `mkdocs.yml` | `mkdocs.yml` | Documentation Reviewer |
| Completar CHANGELOG com data da `0.2.1` e histórico anterior | `CHANGELOG.md` | Project Analyst |
| Criar `MANIFEST.in` para garantir inclusão de `.pyx` e `.c` no sdist | `MANIFEST.in` | Package Engineer |
| Adicionar testes para: `header_size` inflado, passthrough DBF puro, encoding inválido | `tests/test_dbf.py` | Test Engineer |

### Fase 4 — Ergonomia analítica e estrutural (P3, sprints)

| Ação | Valor | Responsável sugerido |
|---|---|---|
| Implementar type inference (`dtype="infer"`) para campos `N`, `D`, `L`, `F` | Alto para epidemiologistas | Data Engineer + Python Code Reviewer |
| Adicionar `dbc_info(source) → dict` para inspeção de schema | Alto | Python Code Reviewer |
| Adicionar `na_values=` e `columns=` ao `read_dbc` / `read_dbf` | Alto | Python Code Reviewer |
| Criar notebook epidemiológico real (SIM-DO ou SINASC com DOSP2023.dbc) | Alto | Data Scientist |
| Resolver dualidade de namespaces: renomear `src/climasus_readdbc/` → `src/climasus_readdbc_py/` | Estrutural | Software Architect |
| Adicionar `nrows=`, `chunksize=` para leitura parcial | Médio | Data Engineer |
| Integração com pyarrow/polars via parâmetro `backend=` | Médio | Data Engineer |
| CLI: `python -m climasus_readdbc_py arquivo.dbc` | Baixo-Médio | Backend Engineer |

---

## 10. Próximos Agentes Recomendados

| Agente | Tarefa prioritária |
|---|---|
| **DevOps Engineer** | Corrigir `publish.yml` (C1 — bloqueador de publicação); adicionar Python 3.13 ao CI; `.gitignore` para `.pyd` |
| **Python Code Reviewer (Modo Implementação)** | Corrigir bugs C2, C3, R3, R7; adicionar `__all__` em `_dbf.py`; mover `[tool.ruff.lint]` |
| **Test Engineer** | Regenerar `regression_hashes.json` para v1.0.0; adicionar DOSP2023/RDSP2301; testes para `header_size` inflado |
| **Documentation Reviewer (Modo Implementação)** | Corrigir `index.md`, `mkdocs.yml`, converter UTF-16 → UTF-8, filtrar `gen_ref_pages.py` |
| **Data Engineer** | Implementar type inference, `dbc_info()`, `na_values=`, `columns=` |
| **Software Architect** | Decisão estratégica sobre unificação de namespaces (`climasus_readdbc` vs `climasus_readdbc_py`) |
| **Security Engineer** | Avaliar se `.pyd` binário commitado introduz vetor de supply chain; revisar risco OOM em blast |

---

*Relatório gerado por: Project Analyst · Data Engineer · Data Scientist · Python Code Reviewer · Package Engineer · Documentation Reviewer*  
*Coordenação: GitHub Copilot (Claude Sonnet 4.6) — 8 de maio de 2026*
