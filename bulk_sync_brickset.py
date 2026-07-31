#!/usr/bin/env python3
"""
Brickset FULL CATALOG bulk sync
---------------------------------
Pulls Brickset's *entire* set database (currently ~23,000 sets) into your
local SQLite cache, using getSets with pageSize=500. This is a ONE-TIME
(or occasional top-up) operation — after it completes, enrich_brickset.py
needs zero live API calls for any set already in the catalog, no matter
how many thousand eBay listings you run per day.

Math: ~23,000 sets / 500 per page = ~47 calls minimum. Even with per-year
pagination overhead, this comfortably finishes in 1-2 days on the free
100-calls/day tier, and in ONE run if you request a production cap
increase from Brickset (they grant this on request per their docs).

Resumable: progress is saved to sync_progress.json after every successful
page. If you hit the daily rate limit, just re-run this script tomorrow —
it picks up exactly where it left off. No wasted calls.

Setup:
    export BRICKSET_API_KEY_1="your_key"
    export BRICKSET_API_KEY_2="your_second_key"   # optional, for rotation
    pip install requests --break-system-packages

Usage:
    python3 bulk_sync_brickset.py
    # re-run daily (or whenever) until it prints "SYNC COMPLETE"

After this finishes, run enrich_brickset.py on your eBay CSVs as normal —
they'll draw from the local cache with zero API calls for anything already
synced.
"""

import os
import sys
import json
import time
import sqlite3
from pathlib import Path
from datetime import datetime

import requests

BRICKSET_API = "https://brickset.com/api/v3.asmx/getSets"
DB_PATH = Path(__file__).parent / "lego_upc_cache.sqlite"
PROGRESS_PATH = Path(__file__).parent / "sync_progress.json"

START_YEAR = 1949
END_YEAR = datetime.utcnow().year + 1  # include next year's previews
PAGE_SIZE = 500


def init_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS lego_sets (
            set_number TEXT PRIMARY KEY,
            found INTEGER NOT NULL,
            name TEXT,
            upc TEXT,
            ean TEXT,
            source TEXT,
            looked_up_at TEXT
        )
        """
    )
    conn.commit()
    return conn


def load_progress() -> dict:
    if PROGRESS_PATH.exists():
        return json.loads(PROGRESS_PATH.read_text())
    return {"completed_years": [], "current_year": START_YEAR, "current_page": 1}


def save_progress(progress: dict):
    PROGRESS_PATH.write_text(json.dumps(progress, indent=2))


class BricksetClient:
    def __init__(self, api_keys: list[str]):
        self.api_keys = api_keys
        self.key_index = 0

    def _rotate_key(self) -> bool:
        if self.key_index + 1 < len(self.api_keys):
            self.key_index += 1
            print(f"  -> rate limit hit, rotating to key #{self.key_index + 1}")
            return True
        return False

    def get_sets_page(self, year: int, page: int):
        """Returns (sets_list, rate_limited: bool)."""
        params = {
            "apiKey": self.api_keys[self.key_index],
            "userHash": "",
            "params": json.dumps({
                "year": str(year),
                "pageSize": PAGE_SIZE,
                "pageNumber": page,
                "orderBy": "Number",
            }),
        }
        resp = requests.get(BRICKSET_API, params=params, timeout=30)

        if resp.status_code == 403:
            return None, True

        data = resp.json()
        if data.get("status") == "error" and "limit" in data.get("message", "").lower():
            return None, True

        return data.get("sets", []), False


def upsert_set(conn: sqlite3.Connection, s: dict):
    number = s.get("number")
    if not number:
        return
    name = s.get("name")
    barcode = s.get("barcode") or {}
    upc = barcode.get("UPC")
    ean = barcode.get("EAN")
    conn.execute(
        """
        INSERT INTO lego_sets (set_number, found, name, upc, ean, source, looked_up_at)
        VALUES (?, 1, ?, ?, ?, 'brickset_bulk', ?)
        ON CONFLICT(set_number) DO UPDATE SET
            name=excluded.name, upc=excluded.upc, ean=excluded.ean,
            source=excluded.source, looked_up_at=excluded.looked_up_at
        """,
        (number, name, upc, ean, datetime.utcnow().isoformat()),
    )


def main():
    keys = [os.environ.get(f"BRICKSET_API_KEY_{i}") for i in range(1, 6)]
    keys = [k for k in keys if k]
    if not keys:
        print("ERROR: set at least BRICKSET_API_KEY_1 environment variable.")
        sys.exit(1)

    print(f"Using {len(keys)} Brickset API key(s).")
    client = BricksetClient(keys)
    conn = init_db()
    progress = load_progress()

    total_synced = 0
    calls_this_run = 0

    for year in range(progress["current_year"], END_YEAR + 1):
        if year in progress["completed_years"]:
            continue

        page = progress["current_page"] if year == progress["current_year"] else 1

        while True:
            print(f"Fetching year {year}, page {page}...")
            sets, rate_limited = client.get_sets_page(year, page)
            calls_this_run += 1

            if rate_limited:
                if client._rotate_key():
                    continue  # retry same page with new key
                print()
                print("=" * 60)
                print("Daily rate limit reached on all keys.")
                print(f"Progress saved: year {year}, page {page}.")
                print("Re-run this script tomorrow (or with fresh keys) to continue.")
                print("=" * 60)
                progress["current_year"] = year
                progress["current_page"] = page
                save_progress(progress)
                conn.commit()
                print_summary(conn, total_synced, calls_this_run)
                return

            for s in sets:
                upsert_set(conn, s)
                total_synced += 1
            conn.commit()

            progress["current_year"] = year
            progress["current_page"] = page
            save_progress(progress)

            if len(sets) < PAGE_SIZE:
                # last page for this year
                break
            page += 1
            time.sleep(0.3)

        progress["completed_years"].append(year)
        progress["current_page"] = 1
        save_progress(progress)

    print()
    print("=" * 60)
    print("SYNC COMPLETE — full Brickset catalog is now cached locally.")
    print("=" * 60)
    print_summary(conn, total_synced, calls_this_run)


def print_summary(conn, total_synced, calls_this_run):
    total_cached = conn.execute("SELECT COUNT(*) FROM lego_sets").fetchone()[0]
    with_upc = conn.execute("SELECT COUNT(*) FROM lego_sets WHERE upc IS NOT NULL AND upc != ''").fetchone()[0]
    print(f"This run: {total_synced} sets upserted, {calls_this_run} API calls used.")
    print(f"Total in local cache: {total_cached} sets ({with_upc} with a UPC on file).")


if __name__ == "__main__":
    main()
