"""
Step 2: Fetch market metadata from Polymarket Gamma API.

Usage:
    python 02_fetch_markets.py
    python 02_fetch_markets.py --limit 1000
"""

import argparse
import json
import os
import time

import httpx
from rich.console import Console

from config import GAMMA_API_BASE, MARKETS_DIR

console = Console()


def fetch_all_markets(limit: int | None = None) -> list[dict]:
    """Descarga todos los mercados via Gamma API."""
    console.print("\n[bold cyan]📊 Fetching Polymarket market metadata[/bold cyan]")

    os.makedirs(MARKETS_DIR, exist_ok=True)

    all_markets = []
    offset = 0
    page_size = 100

    with httpx.Client(timeout=30) as client:
        while True:
            params = {"limit": page_size, "offset": offset, "order": "id", "ascending": "true"}

            try:
                resp = client.get(f"{GAMMA_API_BASE}/markets", params=params)
                resp.raise_for_status()
                markets = resp.json()
            except httpx.HTTPError as e:
                console.print(f"[red]Error at offset {offset}: {e}[/red]")
                break

            if not markets:
                break

            all_markets.extend(markets)

            if limit and len(all_markets) >= limit:
                all_markets = all_markets[:limit]
                break

            console.print(f"  Fetched {len(all_markets):,} markets...", end="\r")
            offset += page_size
            time.sleep(0.2)

    console.print(f"\n  Total markets fetched: {len(all_markets):,}")
    return all_markets


def fetch_all_events(limit: int | None = None) -> list[dict]:
    """Descarga eventos (agrupadores de mercados)."""
    console.print("\n[bold cyan]📅 Fetching Polymarket events[/bold cyan]")

    all_events = []
    offset = 0
    page_size = 100

    with httpx.Client(timeout=30) as client:
        while True:
            params = {"limit": page_size, "offset": offset, "order": "id", "ascending": "true"}

            try:
                resp = client.get(f"{GAMMA_API_BASE}/events", params=params)
                resp.raise_for_status()
                events = resp.json()
            except httpx.HTTPError as e:
                console.print(f"[red]Error at offset {offset}: {e}[/red]")
                break

            if not events:
                break

            all_events.extend(events)

            if limit and len(all_events) >= limit:
                all_events = all_events[:limit]
                break

            console.print(f"  Fetched {len(all_events):,} events...", end="\r")
            offset += page_size
            time.sleep(0.2)

    console.print(f"\n  Total events fetched: {len(all_events):,}")
    return all_events


def build_token_to_market_map(markets: list[dict]) -> dict:
    """Mapping de token_id → market info."""
    token_map = {}

    for market in markets:
        market_info = {
            "market_id": market.get("id"),
            "question": market.get("question", ""),
            "condition_id": market.get("conditionId", market.get("condition_id", "")),
            "slug": market.get("slug", ""),
            "end_date": market.get("endDate", market.get("end_date_iso", "")),
            "resolved": market.get("resolved", False),
            "outcome": market.get("outcome", ""),
            "event_slug": market.get("eventSlug", market.get("event_slug", "")),
        }

        tokens = market.get("clobTokenIds") or market.get("clob_token_ids")
        if tokens:
            if isinstance(tokens, str):
                try:
                    tokens = json.loads(tokens)
                except json.JSONDecodeError:
                    tokens = [tokens]

            for i, token_id in enumerate(tokens):
                token_map[str(token_id)] = {
                    **market_info,
                    "outcome_index": i,
                    "outcome_label": "YES" if i == 0 else "NO",
                    "token_id": str(token_id),
                }

    return token_map


def main():
    parser = argparse.ArgumentParser(description="Fetch Polymarket market metadata")
    parser.add_argument("--limit", type=int, default=None, help="Max markets to fetch")
    parser.add_argument("--skip-events", action="store_true", help="Skip fetching events")
    args = parser.parse_args()

    markets = fetch_all_markets(args.limit)

    markets_file = os.path.join(MARKETS_DIR, "markets.json")
    with open(markets_file, "w") as f:
        json.dump(markets, f, indent=2, default=str)
    console.print(f"  Saved to {markets_file}")

    token_map = build_token_to_market_map(markets)
    token_map_file = os.path.join(MARKETS_DIR, "token_to_market.json")
    with open(token_map_file, "w") as f:
        json.dump(token_map, f, indent=2)
    console.print(f"  Token map: {len(token_map):,} tokens → markets")
    console.print(f"  Saved to {token_map_file}")

    if not args.skip_events:
        events = fetch_all_events()
        events_file = os.path.join(MARKETS_DIR, "events.json")
        with open(events_file, "w") as f:
            json.dump(events, f, indent=2, default=str)
        console.print(f"  Saved to {events_file}")

    console.print("\n[bold green]✅ Market metadata downloaded![/bold green]")


if __name__ == "__main__":
    main()
