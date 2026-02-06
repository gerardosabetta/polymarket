.PHONY: setup download markets decode analyze all clean wallet sql

# ── Setup ────────────────────────────────────────────────────────────────────

setup:
	pip install -r requirements.txt

# ── Pipeline ─────────────────────────────────────────────────────────────────

download:
	python 01_download.py

download-progress:
	python 01_download.py --progress

markets:
	python 02_fetch_markets.py

decode:
	python 03_decode_and_load.py

decode-dry:
	python 03_decode_and_load.py --dry-run

# ── Analysis ─────────────────────────────────────────────────────────────────

analyze:
	python 04_analyze.py

stats:
	python 04_analyze.py --query stats

top-volume:
	python 04_analyze.py --query top_volume

top-pnl:
	python 04_analyze.py --query top_pnl

win-rate:
	python 04_analyze.py --query win_rate

suspicious:
	python 04_analyze.py --query suspicious_timing

insiders:
	python 04_analyze.py --query insider_score

copy:
	python 04_analyze.py --query copy_candidates

# Deep dive: make wallet ADDR=0x1234...
wallet:
	python 04_analyze.py --wallet $(ADDR)

# SQL libre: make sql Q="SELECT count(*) FROM order_filled"
sql:
	python 04_analyze.py --sql "$(Q)"

# Exportar
export:
	python 04_analyze.py --query insider_score --export csv
	python 04_analyze.py --query top_pnl --export csv
	python 04_analyze.py --query copy_candidates --export csv
	python 04_analyze.py --query suspicious_timing --export csv

# ── Full Pipeline ────────────────────────────────────────────────────────────

all: setup download markets decode analyze

# ── Cleanup ──────────────────────────────────────────────────────────────────

clean:
	rm -rf data/raw_parquet data/decoded data/exports

clean-all: clean
	rm -f data/polymarket.db

# ── Interactive DuckDB shell ─────────────────────────────────────────────────

shell:
	duckdb data/polymarket.db
