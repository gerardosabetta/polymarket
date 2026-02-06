"""
Step 1: Download raw event logs from Polymarket contracts using Hypersync.

Hypersync (by Envio) es el método más rápido para bajar logs históricos.
Gratis, sin API key, ~100x más rápido que RPC.

Usage:
    python 01_download.py
    python 01_download.py --from-block 50000000
    python 01_download.py --progress
"""

import asyncio
import argparse
import os
import time
from pathlib import Path

import hypersync
from hypersync import (
    ClientConfig,
    HypersyncClient,
    Query,
    LogSelection,
    FieldSelection,
    LogField,
    TransactionField,
    BlockField,
    StreamConfig,
)
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn, TimeElapsedColumn

from config import (
    HYPERSYNC_URL,
    CONTRACTS,
    EVENTS,
    RAW_DIR,
    START_BLOCK,
    END_BLOCK,
    BATCH_SIZE,
)

console = Console()


def build_log_selections() -> list[LogSelection]:
    """Construye filtros de logs por contrato + event topics."""
    selections = []

    exchange_topics = [
        EVENTS["OrderFilled"]["topic0"],
        EVENTS["OrdersMatched"]["topic0"],
    ]
    for contract_name in ["ctf_exchange", "neg_risk_ctf_exchange"]:
        selections.append(
            LogSelection(
                address=[CONTRACTS[contract_name]],
                topics=[exchange_topics],
            )
        )

    ct_topics = [
        EVENTS["ConditionResolution"]["topic0"],
        EVENTS["PayoutRedemption"]["topic0"],
        EVENTS["TransferSingle"]["topic0"],
    ]
    selections.append(
        LogSelection(
            address=[CONTRACTS["conditional_tokens"]],
            topics=[ct_topics],
        )
    )

    return selections


async def download_logs(from_block: int | None = None):
    """Descarga todos los logs relevantes de Polymarket via Hypersync."""

    start_block = from_block or START_BLOCK

    console.print(f"\n[bold cyan]🔗 Polymarket Log Downloader (Hypersync)[/bold cyan]")
    console.print(f"  Chain: Polygon (137)")
    console.print(f"  From block: {start_block:,}")
    console.print(f"  To block: {'latest' if END_BLOCK is None else f'{END_BLOCK:,}'}")
    console.print(f"  Output: {RAW_DIR}/\n")

    os.makedirs(RAW_DIR, exist_ok=True)

    client = HypersyncClient(ClientConfig(url=HYPERSYNC_URL))
    height = await client.get_height()
    end_block = END_BLOCK or height

    console.print(f"  Chain height: {height:,}")
    console.print(f"  Blocks to scan: {end_block - start_block:,}\n")

    query = Query(
        from_block=start_block,
        to_block=end_block,
        logs=build_log_selections(),
        field_selection=FieldSelection(
            log=[
                LogField.BLOCK_NUMBER,
                LogField.TRANSACTION_HASH,
                LogField.TRANSACTION_INDEX,
                LogField.LOG_INDEX,
                LogField.ADDRESS,
                LogField.TOPIC0,
                LogField.TOPIC1,
                LogField.TOPIC2,
                LogField.TOPIC3,
                LogField.DATA,
            ],
            block=[
                BlockField.NUMBER,
                BlockField.TIMESTAMP,
            ],
            transaction=[
                TransactionField.HASH,
                TransactionField.FROM,
                TransactionField.TO,
                TransactionField.VALUE,
                TransactionField.GAS_USED,
            ],
        ),
    )

    config = StreamConfig(
        hex_output=hypersync.HexOutput.PREFIXED,
        batch_size=BATCH_SIZE,
    )

    console.print("[bold green]⬇️  Descargando logs...[/bold green]")
    start_time = time.time()

    parquet_path = Path(RAW_DIR) / "polymarket_logs"
    os.makedirs(parquet_path, exist_ok=True)

    await client.collect_parquet(
        path=str(parquet_path),
        query=query,
        config=config,
    )

    elapsed = time.time() - start_time
    parquet_files = list(parquet_path.rglob("*.parquet"))
    total_size_mb = sum(f.stat().st_size for f in parquet_files) / (1024 * 1024)

    console.print(f"\n[bold green]✅ Descarga completada![/bold green]")
    console.print(f"  Tiempo: {elapsed:.1f}s ({elapsed/60:.1f} min)")
    console.print(f"  Archivos: {len(parquet_files)}")
    console.print(f"  Tamaño total: {total_size_mb:.1f} MB")
    console.print(f"  Guardado en: {parquet_path}/")


async def download_with_progress(from_block: int | None = None):
    """Alternativa con progress bar usando batches manuales."""
    start_block = from_block or START_BLOCK

    client = HypersyncClient(ClientConfig(url=HYPERSYNC_URL))
    height = await client.get_height()
    end_block = END_BLOCK or height
    total_blocks = end_block - start_block

    os.makedirs(RAW_DIR, exist_ok=True)

    console.print(f"\n[bold cyan]🔗 Downloading with progress tracking[/bold cyan]")
    console.print(f"  Blocks {start_block:,} → {end_block:,} ({total_blocks:,} blocks)\n")

    log_selections = build_log_selections()
    current_block = start_block
    total_logs = 0
    batch_num = 0
    start_time = time.time()

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TimeElapsedColumn(),
        console=console,
    ) as progress:
        task = progress.add_task("Downloading...", total=total_blocks)

        while current_block < end_block:
            batch_end = min(current_block + BATCH_SIZE, end_block)

            query = Query(
                from_block=current_block,
                to_block=batch_end,
                logs=log_selections,
                field_selection=FieldSelection(
                    log=[
                        LogField.BLOCK_NUMBER,
                        LogField.TRANSACTION_HASH,
                        LogField.LOG_INDEX,
                        LogField.ADDRESS,
                        LogField.TOPIC0,
                        LogField.TOPIC1,
                        LogField.TOPIC2,
                        LogField.TOPIC3,
                        LogField.DATA,
                    ],
                    block=[
                        BlockField.NUMBER,
                        BlockField.TIMESTAMP,
                    ],
                ),
            )

            response = await client.send_req(query)
            num_logs = len(response.data.logs) if response.data.logs else 0
            total_logs += num_logs

            if num_logs > 0:
                import polars as pl

                logs_data = []
                for log in response.data.logs:
                    logs_data.append({
                        "block_number": log.block_number,
                        "tx_hash": log.transaction_hash,
                        "log_index": log.log_index,
                        "address": log.address,
                        "topic0": log.topics[0] if log.topics and len(log.topics) > 0 else None,
                        "topic1": log.topics[1] if log.topics and len(log.topics) > 1 else None,
                        "topic2": log.topics[2] if log.topics and len(log.topics) > 2 else None,
                        "topic3": log.topics[3] if log.topics and len(log.topics) > 3 else None,
                        "data": log.data,
                    })

                block_ts = {}
                if response.data.blocks:
                    for block in response.data.blocks:
                        block_ts[block.number] = block.timestamp

                df = pl.DataFrame(logs_data)
                df = df.with_columns(
                    pl.col("block_number").replace_strict(block_ts, default=None).alias("block_timestamp")
                )

                outfile = Path(RAW_DIR) / f"batch_{batch_num:06d}.parquet"
                df.write_parquet(outfile)
                batch_num += 1

            blocks_done = batch_end - current_block
            progress.update(task, advance=blocks_done, description=f"Downloading... ({total_logs:,} logs)")

            current_block = batch_end
            if response.next_block and response.next_block > current_block:
                skipped = response.next_block - current_block
                progress.update(task, advance=skipped)
                current_block = response.next_block

    elapsed = time.time() - start_time
    console.print(f"\n[bold green]✅ Done! {total_logs:,} logs in {elapsed:.1f}s[/bold green]")


def main():
    parser = argparse.ArgumentParser(description="Download Polymarket logs from Polygon")
    parser.add_argument("--from-block", type=int, default=None, help="Start block")
    parser.add_argument("--progress", action="store_true", help="Show progress bar (batch mode)")
    args = parser.parse_args()

    if args.progress:
        asyncio.run(download_with_progress(args.from_block))
    else:
        asyncio.run(download_logs(args.from_block))


if __name__ == "__main__":
    main()
