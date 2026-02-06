# Polymarket Insider Tracker

Pipeline offline para descargar, decodificar y analizar todas las transacciones de Polymarket en Polygon. Detectá top traders, insiders sospechosos, y candidatos para copy-trading.

## Arquitectura

```
Hypersync (download) → Parquet → Python (decode) → DuckDB (analytics)
```

Un solo archivo `.db`. Sin Docker, sin servidores, sin infraestructura.

## Stack

- **Hypersync** (Envio): Descarga ultrarrápida de logs on-chain (gratis)
- **Python 3.11+**: Decode de eventos y pipeline
- **DuckDB**: Almacenamiento y queries analíticas (embebido, zero config)
- **Polymarket Gamma API**: Metadata de mercados (nombres, outcomes)

## Quick Start

```bash
pip install -r requirements.txt

# Paso 1: Descargar logs de Polymarket (~1-2 horas)
python 01_download.py

# Paso 2: Descargar metadata de mercados (~5 min)
python 02_fetch_markets.py

# Paso 3: Decodificar eventos y cargar a DuckDB (~30-60 min)
python 03_decode_and_load.py

# Paso 4: Analizar
python 04_analyze.py                          # Todos los análisis
python 04_analyze.py --query insider_score    # Query específica
python 04_analyze.py --wallet 0x1234...       # Deep dive de wallet
python 04_analyze.py --query copy_candidates --export csv
```

O simplemente: `make all`

## Queries disponibles

| Query | Descripción |
|---|---|
| `top_volume` | Top traders por volumen total |
| `top_pnl` | Top traders por PnL estimado |
| `win_rate` | Win rate por wallet en mercados resueltos |
| `suspicious_timing` | Wallets que compran fuerte antes de resoluciones |
| `insider_score` | Score compuesto 0-100 de probabilidad de insider |
| `copy_candidates` | Mejores wallets para copy-trading |

SQL standalone en `queries/` para exploración manual.

## Exploración manual con DuckDB CLI

```bash
# Instalar CLI (opcional)
pip install duckdb-cli

# Abrir la DB
duckdb data/polymarket.db

# O queries directo sobre Parquet sin importar nada
duckdb -c "SELECT count(*) FROM 'data/decoded/order_filled.parquet'"
```

## Contratos trackeados

| Contrato | Address |
|---|---|
| CTFExchange | `0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E` |
| NegRiskCTFExchange | `0xC5d563A36AE78145C45a50134d48A1215220f80a` |
| NegRiskAdapter | `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296` |
| ConditionalTokens | `0x4D97DCd97eC945f40cF65F87097ACe5EA0476045` |

## Estimaciones

- **Descarga**: 1-3 horas (Hypersync, gratis)
- **Decode + carga**: 30-60 minutos
- **Espacio en disco**: ~15-30 GB Parquet + ~5-10 GB DuckDB
- **RAM recomendada**: 8 GB+ (DuckDB spilla a disco si no alcanza)
