# Plano de Implementação de Correções — `climasus_readdbc_py`

**Baseado em:** [`DIAGNOSTICO_MULTI_AGENTE.md`](DIAGNOSTICO_MULTI_AGENTE.md)  
**Versão atual:** 1.0.0  
**Data:** 8 de maio de 2026

> **Convenção de status:** `[ ]` = pendente · `[x]` = concluído · `[-]` = bloqueado/decidir

---

## Fase 1 — Bloqueadores (resolver antes de qualquer novo release)

Nenhuma dessas tarefas requer redesenho. São correções cirúrgicas.

---

### 1.1 · CI: Conectar `publish.yml` ao `wheels.yml`

**Arquivo:** `.github/workflows/publish.yml`  
**Problema (C1):** `publish.yml` executa `python -m build` localmente e publica apenas sdist + wheel Linux. As wheels multiplataforma geradas pelo `wheels.yml` (Windows, macOS Intel/ARM, manylinux) são artefatos GitHub Actions nunca baixados.

**O que mudar:**

```yaml
# Estrutura atual (ERRADA):
jobs:
  publish:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: python -m build          # ← gera só Linux
      - uses: pypa/gh-action-pypi-publish@release/v1

# Estrutura correta:
jobs:
  publish:
    needs: [build_wheels, build_sdist]   # ← depende dos jobs do wheels.yml
    runs-on: ubuntu-latest
    permissions:
      id-token: write
    steps:
      - uses: actions/download-artifact@v4
        with:
          pattern: wheels-*
          path: dist
          merge-multiple: true
      - uses: actions/download-artifact@v4
        with:
          name: sdist
          path: dist
      - uses: pypa/gh-action-pypi-publish@release/v1
```

**Validação:** `ls dist/` antes do publish deve listar ~10 wheels (cp310/cp311/cp312 × win_amd64, macosx_x86_64, macosx_arm64, manylinux_x86_64) + 1 sdist `.tar.gz`.

---

### 1.2 · Repo: Remover `.pyd` binário e proteger `.gitignore`

**Arquivo:** `.gitignore`, `src/climasus_readdbc/_blast_native.cp311-win_amd64.pyd`  
**Problema (R5):** binário compilado commitado; não está no `.gitignore`.

**O que mudar:**

1. Adicionar ao `.gitignore`:
   ```
   # Compiled Cython extensions
   *.pyd
   *.so
   src/**/*.c   # C gerado pelo Cython (opcional — ver nota abaixo)
   dist/
   *.egg-info/
   ```
   > **Nota sobre `.c` gerado:** o `_blast_native.c` está commitado intencionalmente para permitir build sem Cython. Se quiser manter isso, remova `src/**/*.c` do `.gitignore` e deixe apenas `*.pyd`/`*.so`.

2. Remover o `.pyd` do histórico:
   ```bash
   git rm --cached src/climasus_readdbc/_blast_native.cp311-win_amd64.pyd
   ```

3. Adicionar `rm -rf dist/` como primeiro step do `publish.yml` antes de qualquer download de artefato.

**Validação:** `git status` não deve mostrar `*.pyd` como rastreado; `git ls-files src/ | grep .pyd` deve retornar vazio.

---

### 1.3 · Docs: Corrigir descrição "pure-Python" factualmente errada

**Arquivos:** `docs/index.md`, `mkdocs.yml`  
**Problema (C6):** desde a v1.0.0 o backend Cython existe; o texto ainda diz "Leitor puro-Python / Sem dependências C".

**O que mudar em `docs/index.md`:**
```markdown
# Antes:
Leitor puro-Python de arquivos DBC do DATASUS. Sem dependências C, sem compilador.

# Depois:
Leitor de arquivos DBC do DATASUS. Usa backend Cython nativo quando disponível
(mais rápido) com fallback automático para Python puro (sem compilador necessário).
```

**O que mudar em `mkdocs.yml`:**
```yaml
# Antes:
site_description: "Pure-Python DBC reader for DATASUS files"
copyright: "© 2024 CLIMA-SUS"

# Depois:
site_description: "High-performance DBC reader for DATASUS files (Cython + Python pure fallback)"
copyright: "© 2026 CLIMA-SUS"
```

**Validação:** `mkdocs build --strict` deve completar sem warnings sobre o site_description.

---

### 1.4 · Docs: Converter arquivos `perf-*.md` de UTF-16 LE para UTF-8

**Arquivos:** `docs/perf-v1.0.0.md` e outros arquivos `perf-*.md`  
**Problema (C5):** salvos em UTF-16 LE, `mkdocs build` lança `UnicodeDecodeError`.

**Como converter (PowerShell):**
```powershell
Get-ChildItem docs\perf-*.md | ForEach-Object {
    $content = Get-Content $_.FullName -Encoding Unicode -Raw
    Set-Content $_.FullName -Value $content -Encoding UTF8
}
```

**Validação:** `file docs/perf-*.md` deve indicar UTF-8; `mkdocs build` deve completar sem erros de encoding.

---

## Fase 2 — Bugs de comportamento (P1)

---

### 2.1 · `_dbf.py`: `IndexError` → `DBFError` para `header_size` inválido

**Arquivo:** `src/climasus_readdbc/_dbf.py`  
**Problema (C2):** `_parse_fields` não valida `header_size <= len(data)`. Com arquivo corrompido, lança `IndexError` em vez de `DBFError`.

**O que mudar** (localizar a função `_parse_fields` e adicionar no início):
```python
def _parse_fields(data: memoryview | bytes | bytearray, header_size: int) -> list[_Field]:
    if header_size > len(data):
        raise DBFError(
            f"Corrupt DBF: header_size={header_size} exceeds file length {len(data)}."
        )
    # ... resto da função
```

**Teste a adicionar** em `tests/test_dbf.py`:
```python
def test_parse_fields_truncated_header_raises_dbferror():
    """header_size > len(data) should raise DBFError, not IndexError."""
    tiny = b"\x03" + b"\x00" * 31  # header válido mas dados insuficientes
    with pytest.raises(DBFError, match="Corrupt DBF"):
        read_dbf(io.BytesIO(tiny))
```

---

### 2.2 · `_dbf.py`: Coluna perdida silenciosamente com sufixo colidindo

**Arquivo:** `src/climasus_readdbc/_dbf.py L230–245`  
**Problema (C3):** com campos `["VAL_1", "VAL", "VAL"]`, o segundo `VAL` recebe sufixo `_1` → `VAL_1`, colide com o primeiro campo. O dict comprehension descarta silenciosamente uma coluna.

**O que mudar** (na lógica de deduplicação de nomes):
```python
# Lógica atual (insegura):
seen = {}
deduped = []
for name in raw_names:
    if name in seen:
        seen[name] += 1
        deduped.append(f"{name}_{seen[name]}")
    else:
        seen[name] = 0
        deduped.append(name)

# Lógica segura: verificar se o sufixo gerado já existe:
seen: dict[str, int] = {}
deduped: list[str] = []
for name in raw_names:
    if name not in seen:
        seen[name] = 0
        deduped.append(name)
    else:
        seen[name] += 1
        candidate = f"{name}_{seen[name]}"
        while candidate in seen:
            seen[name] += 1
            candidate = f"{name}_{seen[name]}"
        seen[candidate] = 0
        deduped.append(candidate)
```

**Teste a adicionar:**
```python
def test_duplicate_column_with_colliding_suffix():
    """VAL_1, VAL, VAL should produce VAL_1, VAL, VAL_2 (not lose a column)."""
    # construir DBF sintético com 3 campos: VAL_1, VAL, VAL
    ...
    assert list(df.columns) == ["VAL_1", "VAL", "VAL_2"]
    assert len(df.columns) == 3
```

---

### 2.3 · `_dbf.py`: `warnings.warn` no truncamento silencioso

**Arquivo:** `src/climasus_readdbc/_dbf.py ~L163`  
**Problema (R8):** quando `n_records` > registros legíveis, retorna dados parciais sem aviso.

**O que mudar:**
```python
# Após parsear os registros, antes do return:
if len(records) < n_records:
    import warnings
    warnings.warn(
        f"DBF header declares {n_records} records but only {len(records)} were readable. "
        "The file may be truncated or corrupt.",
        UserWarning,
        stacklevel=3,
    )
```

---

### 2.4 · `__init__.py`: Capturar `LookupError` de encoding inválido

**Arquivo:** `src/climasus_readdbc/__init__.py`  
**Problema (R7):** `read_dbc(source, encoding="utf-99")` lança `LookupError` não documentado.

**O que mudar** (no entry point `read_dbc`/`read_dbf`, onde o encoding é usado):
```python
try:
    "".encode(encoding)  # validação antecipada
except LookupError:
    raise DBFError(f"Unknown encoding: {encoding!r}. Use a valid Python codec name (e.g. 'latin1', 'utf-8').") from None
```

---

### 2.5 · `_blast_pure.py`: Limite de output para prevenir OOM

**Arquivo:** `src/climasus_readdbc/_blast_pure.py`  
**Problema (R3):** sem limite de output, arquivo malicioso pode causar OOM.

**O que mudar na assinatura e no loop:**
```python
_DEFAULT_MAX_OUTPUT = 128 * 1024 * 1024  # 128 MB

def blast_decompress(
    data: bytes | bytearray | memoryview,
    *,
    max_output_bytes: int = _DEFAULT_MAX_OUTPUT,
) -> bytes:
    output = bytearray()
    # ... no loop de append:
    output.append(b)
    if len(output) > max_output_bytes:
        raise BlastError(
            f"Decompressed output exceeded {max_output_bytes} bytes. "
            "File may be corrupt or malicious. Use max_output_bytes= to increase the limit."
        )
```

O mesmo parâmetro deve ser exposto no `_blast_native.pyx` e propagado pelo dispatcher `_blast.py`.

---

### 2.6 · `tests/regression_hashes.json`: Atualizar para v1.0.0

**Arquivo:** `tests/regression_hashes.json`  
**Problema (C4):** o JSON declara `"version": "0.2.1"` enquanto o código é `1.0.0`. Hashes calculados com uma versão diferente geram falsa segurança.

**O que fazer:**
1. Verificar se os hashes ainda batem rodando os testes atuais.
2. Atualizar o campo `"version"` para `"1.0.0"`.
3. Adicionar entradas para `DOSP2023.dbc` e `RDSP2301.dbc` que estão nos fixtures mas sem hash congelado.

```bash
# Gerar o hash de um arquivo:
python -c "
import hashlib, sys
data = open(sys.argv[1], 'rb').read()
print(hashlib.sha256(data).hexdigest())
" caminho/para/DOSP2023.dbc
```

---

## Fase 3 — Qualidade e ergonomia do pacote

---

### 3.1 · `pyproject.toml`: Consolidar configurações

**Arquivo:** `pyproject.toml`

**Mudanças:**
```toml
# 1. Classifier: Beta → Stable
"Development Status :: 5 - Production/Stable",

# 2. License classifier faltante — adicionar:
"License :: OSI Approved :: MIT License",

# 3. URLs corrigidas:
[project.urls]
Homepage      = "https://climasus.github.io/climasus_readdbc_py/"
Repository    = "https://github.com/climasus/climasus_readdbc_py"
Documentation = "https://climasus.github.io/climasus_readdbc_py/"
Changelog     = "https://github.com/climasus/climasus_readdbc_py/blob/main/CHANGELOG.md"
"Bug Tracker" = "https://github.com/climasus/climasus_readdbc_py/issues"

# 4. Extras dev completos:
[project.optional-dependencies]
dev = [
    "pytest>=8",
    "pytest-cov",
    "ruff>=0.4",
    "mypy>=1.9",
    "coverage[toml]",
    "Cython>=3.0",
    "mkdocs-material",
    "mkdocstrings[python]",
]

# 5. Ruff: migrar para sintaxe nova (pré-0.2.0 → pós-0.2.0):
[tool.ruff.lint]          # era [tool.ruff]
select = ["E", "F", "I", "UP"]
```

---

### 3.2 · `_blast.py`: Remover internals do `__all__`

**Arquivo:** `src/climasus_readdbc/_blast.py`  
**Problema (M2):** `_construct`, `_LITLEN`, `_LENLEN`, `_DISTLEN` são internos expostos publicamente.

**O que mudar:**
```python
# Antes:
__all__ = [
    "blast_decompress",
    "BACKEND",
    "_construct",
    "_LITLEN",
    "_LENLEN",
    "_DISTLEN",
]

# Depois:
__all__ = [
    "blast_decompress",
    "BACKEND",
]
```

---

### 3.3 · `climasus_readdbc_py/_dbf.py`: Adicionar `__all__`

**Arquivo:** `climasus_readdbc_py/_dbf.py`  
**Problema (M3):** `from climasus_readdbc._dbf import *` importa `struct`, `Any`, `annotations`.

**O que mudar** (adicionar logo após os imports):
```python
from climasus_readdbc._dbf import (
    DBFError,
    read_dbf,
    read_dbf_columns,
)

__all__ = ["DBFError", "read_dbf", "read_dbf_columns"]
```

---

### 3.4 · `docs/gen_ref_pages.py`: Restringir ao namespace público

**Arquivo:** `docs/gen_ref_pages.py`  
**Problema (M8):** itera toda `src/`, expondo `climasus_readdbc` interno como API pública.

**O que mudar:**
```python
# Antes:
for path in sorted(Path("src").rglob("*.py")):

# Depois — apenas o namespace público:
for path in sorted(Path("src/climasus_readdbc_py").rglob("*.py")):
    if path.stem.startswith("_"):
        continue  # não documentar módulos privados
```

---

### 3.5 · `docs/`: Corrigir página de API órfã e README

**Problema (L12):** `docs/api-reference.md` não está no nav do `mkdocs.yml`.

**Em `mkdocs.yml`**, adicionar ao `nav:`:
```yaml
nav:
  - Home: index.md
  - Getting Started: usage.md
  - API Reference: api-reference.md   # ← adicionar esta linha
  - Changelog: changelog.md
  - Performance: dev/perf/            # mover perf-*.md para cá
```

**Em `docs/api-reference.md`**, adicionar as exceções e `blast_decompress` que estão faltando:
```markdown
## Exceptions

::: climasus_readdbc_py.DBCError
::: climasus_readdbc_py.DBFError
::: climasus_readdbc_py.BlastError

## Low-level

::: climasus_readdbc_py.blast_decompress
```

---

### 3.6 · `docs/usage.md`: Contexto DATASUS para o público-alvo

**Problema (L13):** o usuário não sabe onde obter arquivos `.dbc` do DATASUS.

Adicionar seção no início de `docs/usage.md`:
```markdown
## De onde vêm os arquivos .dbc?

Arquivos `.dbc` são o formato comprimido usado pelo DATASUS para distribuir
microdados dos sistemas de informação em saúde. Você pode obtê-los em:

- **FTP DATASUS:** `ftp://ftp.datasus.gov.br/dissemin/publicos/`
  - SIM (óbitos): `SIM/CID10/DORES/`
  - SINASC (nascimentos): `SINASC/NOV/DNRES/`
  - SIH (internações): `SIHSUS/`
  - SINAN (doenças): `SINAN/DADOS/`
- **`climasus4py`** baixa e converte esses arquivos automaticamente.

Os arquivos têm nomes como `DOSP2023.dbc` (SIM/SP/2023) ou `RDSP2301.dbc` (SIH/SP/jan 2023).
```

---

## Fase 4 — Funcionalidades analíticas (próximo sprint)

Estas funcionalidades têm alto impacto para o público epidemiológico, mas exigem design de API mais cuidadoso. **Não misturar com as fases anteriores** para não atrasar as correções críticas.

### 4.1 · `dbc_info()` — inspeciona schema sem ler o arquivo todo

```python
def dbc_info(source: str | Path | IO[bytes]) -> dict:
    """Return schema metadata without reading all records.

    Returns dict with keys:
        n_records (int), n_fields (int),
        fields (list of {name, type, length, decimal})
    """
```

Implementação: descomprimir apenas o cabeçalho DBF (primeiros `header_size` bytes),
parar antes dos registros.

### 4.2 · `columns=` e `nrows=` em `read_dbc` / `read_dbf`

```python
def read_dbc(
    source,
    encoding="latin1",
    *,
    columns: list[str] | None = None,   # selecionar colunas
    nrows: int | None = None,           # limite de linhas
) -> pd.DataFrame:
```

### 4.3 · `dtype_inference=True` — type coercion automática

```python
def read_dbc(
    source,
    encoding="latin1",
    *,
    dtype_inference: bool = True,   # campo N → int/float, D → datetime, L → bool
) -> pd.DataFrame:
```

Mapeamento: `N` (numérico) → `pd.to_numeric`; `D` (data `YYYYMMDD`) → `pd.to_datetime`; `L` (lógico `T/F`) → `bool`.

### 4.4 · `na_values=` — sentinel values do DATASUS

```python
_DATASUS_NA = ["99", "999", "9999", "IGNORADO", "IGNORE", ""]

def read_dbc(
    source,
    encoding="latin1",
    *,
    na_values: list[str] | None = None,  # None = usar padrões DATASUS
) -> pd.DataFrame:
```

---

## Resumo: o que está em cada fase

| Fase | O que resolve | Estimativa |
|---|---|---|
| **1 — Bloqueadores** | CI sem wheels multiplataforma; docs factualmente erradas; UTF-16 no MkDocs | ~4 horas |
| **2 — Bugs de comportamento** | `IndexError` → `DBFError`; coluna perdida; truncamento silencioso; OOM; hashes desatualizados | ~1 dia |
| **3 — Qualidade do pacote** | classifiers, URLs, `__all__`, linting, docs de API órfã | ~1 dia |
| **4 — Funcionalidades analíticas** | `dbc_info`, `columns=`, `dtype_inference`, `na_values=` | sprint separado |

---

## Pré-condições e dependências entre tarefas

```
1.1 (publish.yml)
  └─ depende de: 1.2 (dist/ limpo) antes do primeiro uso

2.5 (max_output_bytes)
  └─ deve ser adicionado em _blast_pure.py, _blast_native.pyx E _blast.py (dispatcher)

2.6 (hashes)
  └─ deve ser feito DEPOIS de 2.1–2.4 (os bugs corrigidos podem alterar o output)

3.1 (pyproject.toml) e 3.3 (_dbf.__all__)
  └─ sem dependências, podem ser feitos em paralelo com a Fase 2
```

---

*Plano gerado por GitHub Copilot (Claude Sonnet 4.6) com base no `DIAGNOSTICO_MULTI_AGENTE.md`.*
