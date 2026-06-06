# Uso

## De onde vem os arquivos `.dbc`?

Arquivos `.dbc` sao o formato comprimido usado pelo DATASUS para distribuir microdados dos sistemas de informacao em saude. Voce pode obte-los em:

- **FTP DATASUS:** `ftp://ftp.datasus.gov.br/dissemin/publicos/`
  - SIM (obitos): `SIM/CID10/DORES/`
  - SINASC (nascimentos): `SINASC/NOV/DNRES/`
  - SIH (internacoes): `SIHSUS/`
  - SINAN (doencas): `SINAN/DADOS/`
- **`climasus4py`** baixa e converte esses arquivos automaticamente.

Os arquivos tem nomes como `DOSP2023.dbc` (SIM/SP/2023) ou `RDSP2301.dbc` (SIH/SP/jan 2023).

## Ler arquivo `.dbc`

```python
import climasus_readdbc_py

df = climasus_readdbc_py.read_dbc("DOSP2023.dbc")
print(df.shape)
print(df.head())
```

## Ler arquivo `.dbf`

```python
df = climasus_readdbc_py.read_dbf("dados.dbf")
```

## Converter bytes `.dbc` para bytes `.dbf`

```python
from pathlib import Path

raw = Path("DOSP2023.dbc").read_bytes()
dbf_bytes = climasus_readdbc_py.dbc_to_dbf(raw)
```

## Encoding

Por padrao, strings sao decodificadas em `latin-1` (padrao DATASUS). Para sobrescrever:

```python
df = climasus_readdbc_py.read_dbc("arquivo.dbc", encoding="utf-8")
```
