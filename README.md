# climasus_readdbc_py

[![PyPI version](https://img.shields.io/pypi/v/climasus_readdbc_py.svg)](https://pypi.org/project/climasus_readdbc_py/)
[![CI](https://github.com/climasus/climasus_readdbc_py/actions/workflows/ci.yml/badge.svg)](https://github.com/climasus/climasus_readdbc_py/actions/workflows/ci.yml)
[![Python Versions](https://img.shields.io/pypi/pyversions/climasus_readdbc_py.svg)](https://pypi.org/project/climasus_readdbc_py/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Leitor para arquivos `.dbc` do DATASUS: formato dBASE III com compressao
PKWARE blast. A instalacao padrao usa wheels pre-compiladas quando
disponiveis, sem exigir compilador do usuario final, e mantem fallback puro
Python para plataformas sem wheel.

---

## Instalação

```bash
pip install climasus_readdbc_py
```

**Requisitos:** Python >= 3.10, pandas >= 2.0

As wheels publicadas incluem o backend Cython nativo. Em plataformas exoticas
sem wheel compativel, o pacote continua importando com o backend puro Python.

---

## Uso rápido

```python
import climasus_readdbc_py

# Ler arquivo .dbc diretamente como DataFrame pandas
df = climasus_readdbc_py.read_dbc("DOSP2023.dbc")

# Ler arquivo .dbf comum
df = climasus_readdbc_py.read_dbf("dados.dbf")

# Converter bytes .dbc para .dbf
with open("DOSP2023.dbc", "rb") as f:
    raw = f.read()

raw_dbf_bytes = climasus_readdbc_py.dbc_to_dbf(raw)
```

`climasus_readdbc` continua disponível como alias legado para compatibilidade,
mas código novo deve usar `climasus_readdbc_py`.

---

## O formato DBC

Os arquivos `.dbc` são distribuídos pelo [DATASUS](https://datasus.saude.gov.br/) para transferência eficiente dos microdados do SUS (Sistema Único de Saúde). Internamente, são arquivos dBASE III (`.dbf`) cujo bloco de registros foi comprimido com o algoritmo **PKWARE DCL Implode** (também chamado de *blast*).

**Layout interno:**

```
[0 .. H)       Cabeçalho DBF não comprimido (H = uint16 LE nos bytes 8-9)
[H .. H+4)     4 bytes de CRC / padding (ignorados)
[H+4 .. EOF)   Dados comprimidos com PKWare blast
```

A descompressão produz: `cabeçalho_dbf + registros_descomprimidos = DBF completo`.

---

## Performance

A partir da v1.0.0, o pacote usa arquitetura dual-backend:

- `native`: extensao Cython `_blast_native`, usada automaticamente quando a
  wheel pre-compilada esta instalada;
- `pure`: implementacao Python em `_blast_pure`, usada como fallback.

O backend ativo pode ser inspecionado:

```python
from climasus_readdbc._blast import BACKEND

print(BACKEND)  # "native" ou "pure"
```

No benchmark local com tres amostras reais de `dados/ftp_datasus_samples`, o
backend nativo reduziu `dbc_to_dbf` de segundos para centenas de milissegundos.
Os numeros finais estao registrados em `docs/perf-v1.0.0.md`, com
byte-paridade absoluta contra v0.2.1.

---

## API de referência

| Função / Classe       | Descrição                                              |
|-----------------------|--------------------------------------------------------|
| `read_dbc(path)`      | Lê um `.dbc` e retorna `pd.DataFrame`                  |
| `read_dbf(path)`      | Lê um `.dbf` e retorna `pd.DataFrame`                  |
| `blast_decompress(b)` | Descomprime bytes brutos do formato blast              |
| `dbc_to_dbf(b)`       | Converte bytes `.dbc` para bytes `.dbf`                |
| `BlastError`          | Exceção para erros de descompressão                    |
| `DBFError`            | Exceção para erros de leitura DBF                      |
| `DBCError`            | Exceção para erros de leitura DBC                      |

---

## Projeto ClimaSUS

Este pacote faz parte do ecossistema **ClimaSUS** — plataforma de análise de dados climáticos e de saúde pública do SUS.

- Repositório principal: <https://github.com/climasus/climasus_readdbc_py>
- Organização: <https://github.com/climasus>
