"""
Step 4: Analyze Polymarket data with DuckDB.

SQL estándar. Sin engines, sin dialectismos.

Usage:
    python 04_analyze.py                          # Todos los análisis
    python 04_analyze.py --query insider_score    # Query específica
    python 04_analyze.py --wallet 0x1234...       # Deep dive de wallet
    python 04_analyze.py --query top_pnl --export csv
    python 04_analyze.py --sql "SELECT count(*) FROM order_filled"  # SQL libre
"""

import argparse
import json
import os

import duckdb
from rich.console import Console
from rich.table import Table

from config import DB_PATH

console = Console()


def get_db():
    if not os.path.exists(DB_PATH):
        console.print(f"[red]Database not found at {DB_PATH}[/red]")
        console.print("Run first: python 03_decode_and_load.py")
        raise SystemExit(1)
    return duckdb.connect(DB_PATH, read_only=True)


def run_query(db, name: str, sql: str, limit: int = 50) -> list[dict]:
    """Ejecuta query y muestra resultados como tabla."""
    console.print(f"\n[bold cyan]📊 {name}[/bold cyan]\n")

    try:
        result = db.execute(sql).fetchdf()
    except Exception as e:
        console.print(f"[red]Query error: {e}[/red]")
        return []

    if result.empty:
        console.print("  [dim]No results[/dim]")
        return []

    # Truncar para display
    display_df = result.head(limit)
    records = result.to_dict(orient="records")

    # Rich table
    table = Table(show_header=True, header_style="bold magenta", show_lines=False)
    for col in display_df.columns:
        table.add_column(col, max_width=40)
    for _, row in display_df.iterrows():
        table.add_row(*[str(v)[:40] for v in row])

    console.print(table)
    console.print(f"  ({len(result)} results)")
    return records


# ═════════════════════════════════════════════════════════════════════════════
# QUERIES - SQL estándar, nada raro
# ═════════════════════════════════════════════════════════════════════════════

QUERIES = {}

# ── Top Volume ───────────────────────────────────────────────────────────────

QUERIES["top_volume"] = """
SELECT
    trader,
    count(*) AS trades,
    round(sum(volume_usdc), 2) AS total_volume_usdc,
    round(avg(volume_usdc), 2) AS avg_trade_usdc,
    min(event_time) AS first_trade,
    max(event_time) AS last_trade,
    date_diff('day', min(event_time), max(event_time)) AS active_days
FROM (
    SELECT maker AS trader, maker_amount_usdc AS volume_usdc, event_time FROM order_filled
    UNION ALL
    SELECT taker AS trader, taker_amount_usdc AS volume_usdc, event_time FROM order_filled
)
GROUP BY trader
HAVING total_volume_usdc > 1000
ORDER BY total_volume_usdc DESC
LIMIT 100
"""

# ── Top PnL ──────────────────────────────────────────────────────────────────

QUERIES["top_pnl"] = """
WITH
    spend AS (
        SELECT taker AS trader, sum(taker_amount_usdc) AS total_spent
        FROM order_filled
        GROUP BY taker
    ),
    redeemed AS (
        SELECT redeemer AS trader, sum(payout_usdc) AS total_redeemed
        FROM payout_redemption
        GROUP BY redeemer
    )
SELECT
    coalesce(s.trader, r.trader) AS trader,
    round(coalesce(r.total_redeemed, 0), 2) AS total_redeemed_usdc,
    round(coalesce(s.total_spent, 0), 2) AS total_spent_usdc,
    round(coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0), 2) AS estimated_pnl,
    CASE
        WHEN coalesce(s.total_spent, 0) > 0
        THEN round((coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0)) / s.total_spent * 100, 2)
        ELSE 0
    END AS roi_pct
FROM spend s
FULL OUTER JOIN redeemed r ON s.trader = r.trader
WHERE coalesce(s.total_spent, 0) > 100
ORDER BY estimated_pnl DESC
LIMIT 100
"""

# ── Win Rate ─────────────────────────────────────────────────────────────────

QUERIES["win_rate"] = """
WITH
    resolved AS (
        SELECT
            condition_id,
            payout_numerators,
            CASE WHEN payout_numerators LIKE '[1%' THEN 'YES' ELSE 'NO' END AS winning_outcome
        FROM condition_resolution
    ),
    trader_positions AS (
        SELECT
            of.maker AS trader,
            m.condition_id,
            m.outcome_label,
            m.question,
            round(sum(of.maker_amount_usdc), 2) AS position_usdc,
            count(*) AS trades
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        WHERE m.condition_id != ''
        GROUP BY of.maker, m.condition_id, m.outcome_label, m.question
        HAVING position_usdc > 10
    ),
    outcomes AS (
        SELECT
            tp.trader,
            tp.condition_id,
            tp.question,
            tp.outcome_label AS bet_on,
            r.winning_outcome,
            tp.position_usdc,
            CASE WHEN tp.outcome_label = r.winning_outcome THEN 1 ELSE 0 END AS won
        FROM trader_positions tp
        JOIN resolved r ON tp.condition_id = r.condition_id
    )
SELECT
    trader,
    count(*) AS markets_bet,
    sum(won) AS wins,
    count(*) - sum(won) AS losses,
    round(sum(won) * 100.0 / count(*), 2) AS win_rate_pct,
    round(sum(position_usdc), 2) AS total_wagered_usdc,
    round(sum(CASE WHEN won = 1 THEN position_usdc ELSE 0 END), 2) AS winning_volume_usdc,
    round(avg(position_usdc), 2) AS avg_position_usdc
FROM outcomes
GROUP BY trader
HAVING markets_bet >= 10
ORDER BY win_rate_pct DESC, total_wagered_usdc DESC
LIMIT 100
"""

# ── Suspicious Timing ────────────────────────────────────────────────────────

QUERIES["suspicious_timing"] = """
WITH
    resolutions AS (
        SELECT condition_id, block_timestamp AS resolution_ts
        FROM condition_resolution
    ),
    late_trades AS (
        SELECT
            of.maker AS trader,
            of.maker_amount_usdc AS amount_usdc,
            of.block_timestamp AS trade_ts,
            r.resolution_ts,
            r.condition_id,
            m.question,
            r.resolution_ts - of.block_timestamp AS seconds_before
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        JOIN resolutions r ON m.condition_id = r.condition_id
        WHERE of.block_timestamp < r.resolution_ts
            AND of.block_timestamp > r.resolution_ts - 86400
            AND of.maker_amount_usdc > 50
    )
SELECT
    trader,
    count(*) AS late_trades,
    round(sum(amount_usdc), 2) AS total_late_volume_usdc,
    round(avg(seconds_before / 3600.0), 2) AS avg_hours_before,
    round(min(seconds_before / 3600.0), 2) AS min_hours_before,
    list(DISTINCT question ORDER BY amount_usdc DESC)[:5] AS sample_markets
FROM late_trades
GROUP BY trader
HAVING late_trades >= 3
ORDER BY total_late_volume_usdc DESC
LIMIT 100
"""

# ── Insider Score ────────────────────────────────────────────────────────────

QUERIES["insider_score"] = """
WITH
    pnl AS (
        WITH
            spend AS (
                SELECT taker AS trader, sum(taker_amount_usdc) AS total_spent
                FROM order_filled GROUP BY taker
            ),
            redeemed AS (
                SELECT redeemer AS trader, sum(payout_usdc) AS total_redeemed
                FROM payout_redemption GROUP BY redeemer
            )
        SELECT
            coalesce(s.trader, r.trader) AS trader,
            coalesce(r.total_redeemed, 0) AS total_redeemed,
            coalesce(s.total_spent, 0) AS total_spent,
            coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0) AS estimated_pnl,
            CASE WHEN coalesce(s.total_spent, 0) > 0
                THEN (coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0)) / s.total_spent * 100
                ELSE 0
            END AS roi_pct
        FROM spend s
        FULL OUTER JOIN redeemed r ON s.trader = r.trader
        WHERE coalesce(s.total_spent, 0) > 500
    ),
    redemption_data AS (
        SELECT
            redeemer AS trader,
            count(*) AS total_redemptions,
            count(DISTINCT condition_id) AS markets_won
        FROM payout_redemption
        GROUP BY redeemer
    ),
    late_activity AS (
        SELECT
            of.maker AS trader,
            count(*) AS late_trades,
            sum(of.maker_amount_usdc) AS late_volume
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        JOIN condition_resolution cr ON m.condition_id = cr.condition_id
        WHERE of.block_timestamp < cr.block_timestamp
            AND of.block_timestamp > cr.block_timestamp - 86400
            AND of.maker_amount_usdc > 50
        GROUP BY of.maker
    ),
    very_late AS (
        SELECT
            of.maker AS trader,
            count(*) AS very_late_trades,
            sum(of.maker_amount_usdc) AS very_late_volume
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        JOIN condition_resolution cr ON m.condition_id = cr.condition_id
        WHERE of.block_timestamp < cr.block_timestamp
            AND of.block_timestamp > cr.block_timestamp - 7200
            AND of.maker_amount_usdc > 100
        GROUP BY of.maker
    )
SELECT
    p.trader,
    round(p.estimated_pnl, 2) AS pnl_usdc,
    round(p.roi_pct, 2) AS roi_pct,
    round(p.total_spent, 2) AS total_spent_usdc,
    coalesce(rd.markets_won, 0) AS markets_won,
    coalesce(la.late_trades, 0) AS late_trades_24h,
    round(coalesce(la.late_volume, 0), 2) AS late_volume_24h,
    coalesce(vl.very_late_trades, 0) AS very_late_trades_2h,
    round(coalesce(vl.very_late_volume, 0), 2) AS very_late_volume_2h,

    -- Score components
    round(least(greatest(p.roi_pct, 0) / 10, 30), 2) AS score_roi,
    round(least(coalesce(la.late_trades, 0) * 2 + coalesce(vl.very_late_trades, 0) * 5, 30), 2) AS score_timing,
    round(least(greatest(p.estimated_pnl, 0) / 10000, 20), 2) AS score_pnl,
    round(least(coalesce(rd.markets_won, 0) / 3.0, 20), 2) AS score_consistency,

    -- Total insider score (0-100)
    round(
        least(greatest(p.roi_pct, 0) / 10, 30) +
        least(coalesce(la.late_trades, 0) * 2 + coalesce(vl.very_late_trades, 0) * 5, 30) +
        least(greatest(p.estimated_pnl, 0) / 10000, 20) +
        least(coalesce(rd.markets_won, 0) / 3.0, 20)
    , 2) AS insider_score
FROM pnl p
LEFT JOIN redemption_data rd ON p.trader = rd.trader
LEFT JOIN late_activity la ON p.trader = la.trader
LEFT JOIN very_late vl ON p.trader = vl.trader
WHERE p.estimated_pnl > 0
ORDER BY insider_score DESC
LIMIT 100
"""

# ── Copy Candidates ──────────────────────────────────────────────────────────

QUERIES["copy_candidates"] = """
WITH
    recent_activity AS (
        SELECT
            maker AS trader,
            count(*) AS recent_trades,
            round(sum(maker_amount_usdc), 2) AS recent_volume
        FROM order_filled
        WHERE block_timestamp > (SELECT max(block_timestamp) - 2592000 FROM order_filled)
        GROUP BY maker
        HAVING recent_trades >= 5
    ),
    pnl AS (
        WITH
            spend AS (
                SELECT taker AS trader, sum(taker_amount_usdc) AS total_spent
                FROM order_filled GROUP BY taker
            ),
            redeemed AS (
                SELECT redeemer AS trader, sum(payout_usdc) AS total_redeemed
                FROM payout_redemption GROUP BY redeemer
            )
        SELECT
            coalesce(s.trader, r.trader) AS trader,
            coalesce(r.total_redeemed, 0) AS total_redeemed,
            coalesce(s.total_spent, 0) AS total_spent,
            coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0) AS pnl,
            CASE WHEN coalesce(s.total_spent, 0) > 0
                THEN (coalesce(r.total_redeemed, 0) - coalesce(s.total_spent, 0)) / s.total_spent * 100
                ELSE 0
            END AS roi_pct
        FROM spend s
        FULL OUTER JOIN redeemed r ON s.trader = r.trader
    ),
    wins AS (
        SELECT redeemer AS trader, count(DISTINCT condition_id) AS markets_won
        FROM payout_redemption
        GROUP BY redeemer
    ),
    participation AS (
        SELECT
            maker AS trader,
            count(DISTINCT m.condition_id) AS markets_entered,
            round(avg(maker_amount_usdc), 2) AS avg_position_size
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        WHERE m.condition_id != ''
        GROUP BY maker
    )
SELECT
    p.trader,
    round(p.pnl, 2) AS total_pnl_usdc,
    round(p.roi_pct, 2) AS roi_pct,
    coalesce(w.markets_won, 0) AS markets_won,
    coalesce(part.markets_entered, 0) AS markets_entered,
    CASE WHEN coalesce(part.markets_entered, 0) > 0
        THEN round(coalesce(w.markets_won, 0) * 100.0 / part.markets_entered, 2)
        ELSE 0
    END AS win_rate_pct,
    coalesce(ra.recent_trades, 0) AS recent_trades_30d,
    round(coalesce(ra.recent_volume, 0), 2) AS recent_volume_30d,
    round(coalesce(part.avg_position_size, 0), 2) AS avg_position_usdc,

    -- Copy score (0-100)
    round(
        least(coalesce(ra.recent_trades, 0) * 2.5, 25) +
        least(
            CASE WHEN coalesce(part.markets_entered, 0) > 0
                THEN coalesce(w.markets_won, 0) * 100.0 / part.markets_entered
                ELSE 0
            END * 0.5, 25
        ) +
        CASE
            WHEN p.roi_pct BETWEEN 20 AND 200 THEN 25
            WHEN p.roi_pct BETWEEN 10 AND 20 THEN 15
            WHEN p.roi_pct BETWEEN 200 AND 500 THEN 15
            WHEN p.roi_pct > 0 THEN 5
            ELSE 0
        END +
        least(coalesce(part.markets_entered, 0), 25)
    , 2) AS copy_score
FROM pnl p
JOIN recent_activity ra ON p.trader = ra.trader
LEFT JOIN wins w ON p.trader = w.trader
LEFT JOIN participation part ON p.trader = part.trader
WHERE p.pnl > 0
    AND p.total_spent > 200
    AND coalesce(part.markets_entered, 0) >= 5
ORDER BY copy_score DESC
LIMIT 50
"""

# ── DB Stats ─────────────────────────────────────────────────────────────────

QUERIES["stats"] = """
SELECT
    'order_filled' AS table_name,
    count(*) AS rows,
    min(event_time) AS earliest,
    max(event_time) AS latest
FROM order_filled
UNION ALL
SELECT
    'condition_resolution',
    count(*),
    min(event_time),
    max(event_time)
FROM condition_resolution
UNION ALL
SELECT
    'payout_redemption',
    count(*),
    min(event_time),
    max(event_time)
FROM payout_redemption
UNION ALL
SELECT
    'markets',
    count(*),
    NULL,
    NULL
FROM markets
"""


# ═════════════════════════════════════════════════════════════════════════════
# WALLET DEEP DIVE
# ═════════════════════════════════════════════════════════════════════════════

def wallet_deep_dive(db, wallet: str):
    """Análisis profundo de una wallet."""
    wallet = wallet.lower()

    console.print(f"\n[bold cyan]🔍 Wallet Deep Dive: {wallet}[/bold cyan]")

    run_query(db, "Trade Summary", f"""
        SELECT
            count(*) AS total_trades,
            round(sum(volume_usdc), 2) AS total_volume,
            round(avg(volume_usdc), 2) AS avg_trade,
            min(event_time) AS first_trade,
            max(event_time) AS last_trade
        FROM (
            SELECT maker_amount_usdc AS volume_usdc, event_time
            FROM order_filled WHERE lower(maker) = '{wallet}'
            UNION ALL
            SELECT taker_amount_usdc AS volume_usdc, event_time
            FROM order_filled WHERE lower(taker) = '{wallet}'
        )
    """)

    run_query(db, "PnL Estimate", f"""
        WITH
            spent AS (
                SELECT sum(taker_amount_usdc) AS total
                FROM order_filled WHERE lower(taker) = '{wallet}'
            ),
            earned AS (
                SELECT sum(payout_usdc) AS total
                FROM payout_redemption WHERE lower(redeemer) = '{wallet}'
            )
        SELECT
            round(coalesce(e.total, 0), 2) AS total_redeemed,
            round(coalesce(s.total, 0), 2) AS total_spent,
            round(coalesce(e.total, 0) - coalesce(s.total, 0), 2) AS estimated_pnl,
            CASE WHEN coalesce(s.total, 0) > 0
                THEN round((coalesce(e.total, 0) - coalesce(s.total, 0)) / s.total * 100, 2)
                ELSE 0
            END AS roi_pct
        FROM spent s, earned e
    """)

    run_query(db, "Top Markets by Volume", f"""
        SELECT
            m.question,
            m.outcome_label,
            round(sum(of.maker_amount_usdc), 2) AS volume_usdc,
            count(*) AS trades,
            min(of.event_time) AS first_trade,
            m.resolved,
            m.outcome
        FROM order_filled of
        LEFT JOIN markets m ON of.maker_asset_id = m.token_id
        WHERE lower(of.maker) = '{wallet}'
        GROUP BY m.question, m.outcome_label, m.resolved, m.outcome
        ORDER BY volume_usdc DESC
        LIMIT 20
    """)

    run_query(db, "Monthly Activity", f"""
        SELECT
            date_trunc('month', event_time) AS month,
            count(*) AS trades,
            round(sum(maker_amount_usdc), 2) AS volume_usdc
        FROM order_filled
        WHERE lower(maker) = '{wallet}'
        GROUP BY month
        ORDER BY month DESC
        LIMIT 24
    """)

    run_query(db, "Late Trades (24h before resolution)", f"""
        SELECT
            m.question,
            m.outcome_label,
            round(of.maker_amount_usdc, 2) AS amount_usdc,
            of.event_time AS trade_time,
            cr.event_time AS resolution_time,
            round((cr.block_timestamp - of.block_timestamp) / 3600.0, 2) AS hours_before
        FROM order_filled of
        JOIN markets m ON of.maker_asset_id = m.token_id
        JOIN condition_resolution cr ON m.condition_id = cr.condition_id
        WHERE lower(of.maker) = '{wallet}'
            AND of.block_timestamp < cr.block_timestamp
            AND of.block_timestamp > cr.block_timestamp - 86400
        ORDER BY hours_before ASC
        LIMIT 20
    """)


# ═════════════════════════════════════════════════════════════════════════════
# MAIN
# ═════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description="Analyze Polymarket data")
    parser.add_argument("--query", type=str, help="Run specific query")
    parser.add_argument("--wallet", type=str, help="Deep dive on wallet address")
    parser.add_argument("--sql", type=str, help="Run arbitrary SQL")
    parser.add_argument("--export", type=str, choices=["csv", "json", "parquet"], help="Export format")
    parser.add_argument("--limit", type=int, default=50, help="Result limit")
    args = parser.parse_args()

    db = get_db()

    # Arbitrary SQL
    if args.sql:
        run_query(db, "Custom Query", args.sql, args.limit)
        db.close()
        return

    # Wallet deep dive
    if args.wallet:
        wallet_deep_dive(db, args.wallet)
        db.close()
        return

    # Specific query
    if args.query:
        if args.query not in QUERIES:
            console.print(f"[red]Unknown query: {args.query}[/red]")
            console.print(f"Available: {', '.join(QUERIES.keys())}")
            db.close()
            return

        results = run_query(db, args.query, QUERIES[args.query], args.limit)

        if args.export and results:
            outdir = "./data/exports"
            os.makedirs(outdir, exist_ok=True)
            outfile = f"{outdir}/{args.query}.{args.export}"

            if args.export == "json":
                with open(outfile, "w") as f:
                    json.dump(results, f, indent=2, default=str)
            elif args.export == "csv":
                import csv
                with open(outfile, "w", newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=results[0].keys())
                    writer.writeheader()
                    writer.writerows(results)
            elif args.export == "parquet":
                import polars as pl
                pl.DataFrame(results).write_parquet(outfile)

            console.print(f"\n  Exported to {outfile}")

        db.close()
        return

    # Run all
    console.print("[bold]Running all analyses...[/bold]")
    for name in ["stats", "top_volume", "top_pnl", "win_rate", "suspicious_timing", "insider_score", "copy_candidates"]:
        run_query(db, name, QUERIES[name], args.limit)

    db.close()


if __name__ == "__main__":
    main()
