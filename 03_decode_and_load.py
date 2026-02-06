"""
Step 3: Decode raw event logs and load into DuckDB.

Lee los Parquet descargados, decodifica eventos, y carga todo a un archivo DuckDB.
Sin servidores, sin Docker. Un archivo .db y listo.

Usage:
    python 03_decode_and_load.py
    python 03_decode_and_load.py --dry-run   # solo decode a parquet, no carga a DB
"""

import argparse
import json
import os
from pathlib import Path

import polars as pl
import duckdb
from eth_abi import decode as abi_decode
from rich.console import Console
from rich.progress import track

from config import (
    EVENTS,
    CONTRACTS,
    RAW_DIR,
    DECODED_DIR,
    MARKETS_DIR,
    DB_PATH,
    USDC_DECIMALS,
    to_usdc,
)

console = Console()

ADDRESS_TO_NAME = {v.lower(): k for k, v in CONTRACTS.items()}
TOPIC0_TO_EVENT = {v["topic0"].lower(): k for k, v in EVENTS.items()}


# ═════════════════════════════════════════════════════════════════════════════
# ABI DECODING
# ═════════════════════════════════════════════════════════════════════════════

def decode_log_data(data_hex: str, event_name: str) -> dict | None:
    """Decodifica el campo 'data' de un log según el ABI del evento."""
    if not data_hex or data_hex == "0x":
        return None

    event_info = EVENTS.get(event_name)
    if not event_info:
        return None

    try:
        indexed_fields = set(event_info.get("indexed", []))
        non_indexed_types = []
        non_indexed_names = []

        for type_, name in zip(event_info["abi_types"], event_info["field_names"]):
            if name not in indexed_fields:
                non_indexed_types.append(type_)
                non_indexed_names.append(name)

        raw_bytes = bytes.fromhex(data_hex[2:] if data_hex.startswith("0x") else data_hex)
        decoded = abi_decode(non_indexed_types, raw_bytes)

        result = {}
        for name, value in zip(non_indexed_names, decoded):
            if isinstance(value, bytes):
                result[name] = "0x" + value.hex()
            elif isinstance(value, (list, tuple)):
                result[name] = [v if not isinstance(v, bytes) else "0x" + v.hex() for v in value]
            else:
                result[name] = value

        return result
    except Exception:
        return None


def decode_indexed_topics(topics: list[str | None], event_name: str) -> dict:
    """Extrae campos indexed de los topics."""
    event_info = EVENTS.get(event_name)
    if not event_info:
        return {}

    indexed_fields = event_info.get("indexed", [])
    result = {}

    for i, field_name in enumerate(indexed_fields):
        topic_value = topics[i + 1] if i + 1 < len(topics) and topics[i + 1] else None
        if topic_value:
            result[field_name] = topic_value

    return result


# ═════════════════════════════════════════════════════════════════════════════
# EVENT PROCESSORS
# ═════════════════════════════════════════════════════════════════════════════

def process_order_filled(log: dict, decoded_data: dict, decoded_topics: dict) -> dict:
    maker_amount = decoded_data.get("maker_amount_filled", 0)
    taker_amount = decoded_data.get("taker_amount_filled", 0)
    fee = decoded_data.get("fee", 0)

    return {
        "block_number": log["block_number"],
        "block_timestamp": log.get("block_timestamp"),
        "tx_hash": log["tx_hash"],
        "log_index": log["log_index"],
        "exchange": ADDRESS_TO_NAME.get(log["address"].lower(), "unknown"),
        "order_hash": decoded_topics.get("order_hash", decoded_data.get("order_hash", "")),
        "maker": decoded_data.get("maker", ""),
        "taker": decoded_data.get("taker", ""),
        "maker_asset_id": str(decoded_data.get("maker_asset_id", 0)),
        "taker_asset_id": str(decoded_data.get("taker_asset_id", 0)),
        "maker_amount_filled": maker_amount,
        "taker_amount_filled": taker_amount,
        "fee": fee,
        "maker_amount_usdc": to_usdc(maker_amount),
        "taker_amount_usdc": to_usdc(taker_amount),
        "fee_usdc": to_usdc(fee),
    }


def process_condition_resolution(log: dict, decoded_data: dict, decoded_topics: dict) -> dict:
    return {
        "block_number": log["block_number"],
        "block_timestamp": log.get("block_timestamp"),
        "tx_hash": log["tx_hash"],
        "condition_id": decoded_topics.get("condition_id", decoded_data.get("condition_id", "")),
        "oracle": decoded_data.get("oracle", ""),
        "question_id": decoded_data.get("question_id", ""),
        "outcome_slot_count": decoded_data.get("outcome_slot_count", 0),
        "payout_numerators": json.dumps(decoded_data.get("payout_numerators", [])),
    }


def process_payout_redemption(log: dict, decoded_data: dict, decoded_topics: dict) -> dict:
    payout = decoded_data.get("payout", 0)

    return {
        "block_number": log["block_number"],
        "block_timestamp": log.get("block_timestamp"),
        "tx_hash": log["tx_hash"],
        "log_index": log["log_index"],
        "redeemer": decoded_topics.get("redeemer", decoded_data.get("redeemer", "")),
        "condition_id": decoded_topics.get("condition_id", decoded_data.get("condition_id", "")),
        "payout_raw": payout,
        "payout_usdc": to_usdc(payout),
    }


# ═════════════════════════════════════════════════════════════════════════════
# MAIN DECODE PIPELINE
# ═════════════════════════════════════════════════════════════════════════════

def load_and_decode_parquet_files() -> dict[str, list[dict]]:
    """Lee todos los Parquet raw y decodifica eventos."""
    raw_path = Path(RAW_DIR)
    parquet_files = sorted(raw_path.rglob("*.parquet"))

    if not parquet_files:
        console.print(f"[red]No Parquet files found in {RAW_DIR}[/red]")
        console.print("Run first: python 01_download.py")
        return {}

    console.print(f"\n[bold cyan]🔧 Decoding {len(parquet_files)} Parquet files[/bold cyan]\n")

    results = {
        "order_filled": [],
        "condition_resolution": [],
        "payout_redemption": [],
    }

    total_logs = 0
    decoded_count = 0
    error_count = 0

    for pf in track(parquet_files, description="Decoding..."):
        try:
            df = pl.read_parquet(pf)
        except Exception as e:
            console.print(f"[yellow]Warning: Could not read {pf}: {e}[/yellow]")
            continue

        # Normalizar columns
        col_map = {}
        for col in df.columns:
            normalized = col.lower().replace(".", "_")
            if normalized != col:
                col_map[col] = normalized
        if col_map:
            df = df.rename(col_map)

        for row in df.iter_rows(named=True):
            total_logs += 1

            topic0 = (row.get("topic0") or "").lower()
            event_name = TOPIC0_TO_EVENT.get(topic0)
            if not event_name:
                continue

            log = {
                "block_number": row.get("block_number"),
                "block_timestamp": row.get("block_timestamp"),
                "tx_hash": row.get("tx_hash") or row.get("transaction_hash"),
                "log_index": row.get("log_index"),
                "address": row.get("address", ""),
            }

            topics = [row.get("topic0"), row.get("topic1"), row.get("topic2"), row.get("topic3")]
            decoded_topics = decode_indexed_topics(topics, event_name)

            data_hex = row.get("data", "0x")
            decoded_data = decode_log_data(data_hex, event_name)

            if decoded_data is None:
                error_count += 1
                continue

            decoded_data.update(decoded_topics)

            try:
                if event_name == "OrderFilled":
                    results["order_filled"].append(process_order_filled(log, decoded_data, decoded_topics))
                elif event_name == "ConditionResolution":
                    results["condition_resolution"].append(process_condition_resolution(log, decoded_data, decoded_topics))
                elif event_name == "PayoutRedemption":
                    results["payout_redemption"].append(process_payout_redemption(log, decoded_data, decoded_topics))
                decoded_count += 1
            except Exception:
                error_count += 1

    console.print(f"\n  Total logs scanned: {total_logs:,}")
    console.print(f"  Decoded: {decoded_count:,}")
    console.print(f"  Errors/skipped: {error_count:,}")

    for event_type, records in results.items():
        if records:
            console.print(f"  {event_type}: {len(records):,}")

    return results


def save_decoded_parquet(results: dict[str, list[dict]]):
    """Guarda eventos decodificados como Parquet (intermedio)."""
    os.makedirs(DECODED_DIR, exist_ok=True)

    for event_type, records in results.items():
        if not records:
            continue

        df = pl.DataFrame(records)
        outfile = Path(DECODED_DIR) / f"{event_type}.parquet"
        df.write_parquet(outfile)
        console.print(f"  Saved {outfile} ({len(records):,} rows)")


def load_to_duckdb(results: dict[str, list[dict]]):
    """
    Carga datos decodificados a DuckDB.
    Sin engines, sin particiones, sin index_granularity.
    CREATE TABLE AS SELECT y listo.
    """
    console.print(f"\n[bold cyan]🦆 Loading to DuckDB ({DB_PATH})[/bold cyan]\n")

    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    db = duckdb.connect(DB_PATH)

    # ── Order Filled ──
    if results.get("order_filled"):
        records = results["order_filled"]
        console.print(f"  Loading {len(records):,} order_filled events...")

        df = pl.DataFrame(records)
        db.execute("DROP TABLE IF EXISTS order_filled")
        db.execute("""
            CREATE TABLE order_filled AS
            SELECT
                block_number,
                block_timestamp,
                -- Timestamp legible
                to_timestamp(block_timestamp) AS event_time,
                tx_hash,
                log_index,
                exchange,
                order_hash,
                maker,
                taker,
                maker_asset_id,
                taker_asset_id,
                maker_amount_filled,
                taker_amount_filled,
                fee,
                maker_amount_usdc,
                taker_amount_usdc,
                fee_usdc
            FROM df
        """)
        console.print(f"  ✅ order_filled loaded")

    # ── Condition Resolution ──
    if results.get("condition_resolution"):
        records = results["condition_resolution"]
        console.print(f"  Loading {len(records):,} condition_resolution events...")

        df = pl.DataFrame(records)
        db.execute("DROP TABLE IF EXISTS condition_resolution")
        db.execute("""
            CREATE TABLE condition_resolution AS
            SELECT
                block_number,
                block_timestamp,
                to_timestamp(block_timestamp) AS event_time,
                tx_hash,
                condition_id,
                oracle,
                question_id,
                outcome_slot_count,
                payout_numerators
            FROM df
        """)
        console.print(f"  ✅ condition_resolution loaded")

    # ── Payout Redemption ──
    if results.get("payout_redemption"):
        records = results["payout_redemption"]
        console.print(f"  Loading {len(records):,} payout_redemption events...")

        df = pl.DataFrame(records)
        db.execute("DROP TABLE IF EXISTS payout_redemption")
        db.execute("""
            CREATE TABLE payout_redemption AS
            SELECT
                block_number,
                block_timestamp,
                to_timestamp(block_timestamp) AS event_time,
                tx_hash,
                log_index,
                redeemer,
                condition_id,
                payout_raw,
                payout_usdc
            FROM df
        """)
        console.print(f"  ✅ payout_redemption loaded")

    # ── Market Metadata ──
    token_map_file = Path(MARKETS_DIR) / "token_to_market.json"
    if token_map_file.exists():
        console.print(f"  Loading market metadata...")

        with open(token_map_file) as f:
            token_map = json.load(f)

        market_records = []
        for token_id, info in token_map.items():
            market_records.append({
                "token_id": info.get("token_id", token_id),
                "market_id": info.get("market_id", ""),
                "question": info.get("question", ""),
                "condition_id": info.get("condition_id", ""),
                "slug": info.get("slug", ""),
                "end_date": info.get("end_date", ""),
                "resolved": info.get("resolved", False),
                "outcome": info.get("outcome", ""),
                "event_slug": info.get("event_slug", ""),
                "outcome_index": info.get("outcome_index", 0),
                "outcome_label": info.get("outcome_label", ""),
            })

        df = pl.DataFrame(market_records)
        db.execute("DROP TABLE IF EXISTS markets")
        db.execute("CREATE TABLE markets AS SELECT * FROM df")
        console.print(f"  ✅ markets loaded ({len(market_records):,} tokens)")

    # ── Crear indices para queries frecuentes ──
    # En DuckDB los indices son opcionales y simples
    console.print(f"  Creating indexes...")
    db.execute("CREATE INDEX IF NOT EXISTS idx_of_maker ON order_filled(maker)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_of_taker ON order_filled(taker)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_of_maker_asset ON order_filled(maker_asset_id)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_pr_redeemer ON payout_redemption(redeemer)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_pr_condition ON payout_redemption(condition_id)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_cr_condition ON condition_resolution(condition_id)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_m_token ON markets(token_id)")
    db.execute("CREATE INDEX IF NOT EXISTS idx_m_condition ON markets(condition_id)")

    # Stats
    row_counts = {}
    for table in ["order_filled", "condition_resolution", "payout_redemption", "markets"]:
        try:
            count = db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            row_counts[table] = count
        except Exception:
            pass

    db.close()

    console.print(f"\n[bold green]✅ DuckDB ready at {DB_PATH}[/bold green]")
    console.print(f"  File size: {os.path.getsize(DB_PATH) / (1024*1024):.1f} MB")
    for table, count in row_counts.items():
        console.print(f"  {table}: {count:,} rows")

    console.print(f"\n  Para explorar manualmente:")
    console.print(f"  [dim]duckdb {DB_PATH}[/dim]")
    console.print(f"  [dim]SELECT * FROM order_filled LIMIT 10;[/dim]")


def main():
    parser = argparse.ArgumentParser(description="Decode and load Polymarket events")
    parser.add_argument("--dry-run", action="store_true", help="Decode only, save parquet, skip DB load")
    args = parser.parse_args()

    results = load_and_decode_parquet_files()
    if not results:
        return

    save_decoded_parquet(results)

    if args.dry_run:
        console.print("\n[yellow]Skipping DuckDB load (--dry-run)[/yellow]")
        return

    load_to_duckdb(results)


if __name__ == "__main__":
    main()
