#!/usr/bin/env python3
"""
LEGO UPC Enricher — Brickset edition (with caching + key rotation)
--------------------------------------------------------------------
Reads an eBay listings CSV, extracts LEGO set numbers from the `title`
column, looks each one up against the Brickset API, and writes an enriched
CSV with upc, ean, and brickset_name columns appended.

Solves Brickset's 100-calls/day limit two ways:
  1. Local SQLite cache — every set is only ever looked up once, ever.
  2. Optional key rotation — supply 2+ free Brickset API keys and the script
     cycles to the next one when one hits its daily limit.

Setup:
    export BRICKSET_API_KEY_1="your_first_key"
    export BRICKSET_API_KEY_2="your_second_key"   # optional, for rotation
    export BRICKSET_API_KEY_3="your_third_key"    # optional
    pip install requests --break-system-packages

Usage:
    python3 enrich_brickset.py input.csv
    # writes input_with_upcs.csv in the same directory
"""

import csv
import os
import re
import sys
import sqlite3
import time
import json
from pathlib import Path
from datetime import datetime

import requests

BRICKSET_API = "https://brickset.com/api/v3.asmx/getSets"
DB_PATH = Path(__file__).parent / "lego_upc_cache.sqlite"

# ---------------------------------------------------------------------------
# Set number extraction (same logic as before, verified against real titles)
# ---------------------------------------------------------------------------

def extract_set_number(title: str) -> str | None:
    if not title:
        return None
    paren_matches = re.findall(r"\((\d{4,6})\)", title)
    if paren_matches:
        return paren_matches[0]
    standalone_matches = re.findall(r"\b(\d{4,6})\b", title)
    if standalone_matches:
        return standalone_matches[0]
    return None


# ---------------------------------------------------------------------------
# Local cache (SQLite) — shared schema with the Walmart version, so you can
# mix data sources over time if you ever want to.
# ---------------------------------------------------------------------------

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
    # if upgrading from the walmart-only schema (which had gtin, not ean/source)
    cols = [r[1] for r in conn.execute("PRAGMA table_info(lego_sets)")]
    if "ean" not in cols:
        conn.execute("ALTER TABLE lego_sets ADD COLUMN ean TEXT")
    if "source" not in cols:
        conn.execute("ALTER TABLE lego_sets ADD COLUMN source TEXT")
    conn.commit()
    return conn


def cache_get(conn: sqlite3.Connection, set_number: str):
    row = conn.execute(
        "SELECT found, name, upc, ean FROM lego_sets WHERE set_number = ?",
        (set_number,),
    ).fetchone()
    if row is None:
        return None
    found, name, upc, ean = row
    return {"found": bool(found), "name": name, "upc": upc, "ean": ean}


def cache_set(conn: sqlite3.Connection, set_number: str, found: bool, name: str, upc: str, ean: str):
    conn.execute(
        """
        INSERT INTO lego_sets (set_number, found, name, upc, ean, source, looked_up_at)
        VALUES (?, ?, ?, ?, ?, 'brickset', ?)
        ON CONFLICT(set_number) DO UPDATE SET
            found=excluded.found, name=excluded.name, upc=excluded.upc,
            ean=excluded.ean, source=excluded.source, looked_up_at=excluded.looked_up_at
        """,
        (set_number, int(found), name, upc, ean, datetime.utcnow().isoformat()),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Brickset client with key rotation
# ---------------------------------------------------------------------------

class BricksetClient:
    def __init__(self, api_keys: list[str]):
        if not api_keys:
            raise ValueError("No Brickset API keys provided.")
        self.api_keys = api_keys
        self.key_index = 0

    def _current_key(self) -> str:
        return self.api_keys[self.key_index]

    def _rotate_key(self) -> bool:
        """Move to the next key. Returns False if we've run out of keys."""
        if self.key_index + 1 < len(self.api_keys):
            self.key_index += 1
            print(f"  -> rate limit hit, rotating to key #{self.key_index + 1}")
            return True
        return False

    def lookup(self, set_number: str) -> dict:
        """Try '<setNumber>-1' first (Brickset's standard variant format),
        then the bare set number as a fallback. Rotates keys on 403."""
        variants = [f"{set_number}-1", set_number]

        for variant in variants:
            result = self._lookup_variant(variant)
            if result.get("rate_limited"):
                # try rotating and retry this same variant once
                if self._rotate_key():
                    result = self._lookup_variant(variant)
                else:
                    return {"found": False, "name": None, "upc": None, "ean": None, "error": "all keys rate-limited"}
            if result.get("found"):
                return result

        return {"found": False, "name": None, "upc": None, "ean": None}

    def _lookup_variant(self, set_number_variant: str) -> dict:
        params = {
            "apiKey": self._current_key(),
            "userHash": "",
            "params": json.dumps({"setNumber": set_number_variant}),
        }
        try:
            resp = requests.get(BRICKSET_API, params=params, timeout=15)
        except requests.RequestException as e:
            return {"found": False, "name": None, "upc": None, "ean": None, "error": str(e)}

        if resp.status_code == 403:
            return {"rate_limited": True}

        try:
            data = resp.json()
        except ValueError:
            return {"found": False, "name": None, "upc": None, "ean": None, "error": "non-JSON response"}

        sets = data.get("sets") or []
        if not sets:
            return {"found": False, "name": None, "upc": None, "ean": None}

        s = sets[0]
        barcode = s.get("barcode") or {}
        return {
            "found": True,
            "name": s.get("name"),
            "upc": barcode.get("UPC"),
            "ean": barcode.get("EAN"),
        }


# ---------------------------------------------------------------------------
# CSV pipeline
# ---------------------------------------------------------------------------

def enrich_csv(input_path: str):
    keys = [
        os.environ.get(f"BRICKSET_API_KEY_{i}")
        for i in range(1, 6)
    ]
    keys = [k for k in keys if k]
    if not keys:
        print("ERROR: set at least BRICKSET_API_KEY_1 (and optionally _2, _3...) environment variable(s).")
        sys.exit(1)

    print(f"Using {len(keys)} Brickset API key(s) for rotation.")
    client = BricksetClient(keys)
    conn = init_db()

    in_path = Path(input_path)
    out_path = in_path.with_name(f"{in_path.stem}_with_upcs.csv")

    with open(in_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if "title" not in reader.fieldnames:
            print("ERROR: CSV must have a 'title' column.")
            sys.exit(1)
        rows = list(reader)
        fieldnames = list(reader.fieldnames) + ["matched_set_number", "upc", "ean", "brickset_name"]

    matched = 0
    not_found = 0
    api_calls = 0
    cache_hits = 0

    for i, row in enumerate(rows, 1):
        title = row.get("title", "")
        set_number = extract_set_number(title)

        if not set_number:
            row["matched_set_number"], row["upc"], row["ean"], row["brickset_name"] = "", "", "", ""
            not_found += 1
            print(f"[{i}/{len(rows)}] no set number found in: {title[:60]}")
            continue

        cached = cache_get(conn, set_number)
        if cached is not None:
            cache_hits += 1
            result = cached
        else:
            result = client.lookup(set_number)
            api_calls += 1
            cache_set(conn, set_number, result["found"], result.get("name"), result.get("upc"), result.get("ean"))
            time.sleep(0.3)

        row["matched_set_number"] = set_number

        if result["found"] and result.get("upc"):
            row["upc"] = result.get("upc") or ""
            row["ean"] = result.get("ean") or ""
            row["brickset_name"] = result.get("name") or ""
            matched += 1
            print(f"[{i}/{len(rows)}] {set_number} -> UPC {result.get('upc')} | {result.get('name')} ({'cache' if cached else 'api'})")
        else:
            row["upc"], row["ean"], row["brickset_name"] = "", "", ""
            not_found += 1
            print(f"[{i}/{len(rows)}] {set_number} -> not found ({'cache' if cached else 'api'})")

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print()
    print(f"Done. {matched} matched, {not_found} not found.")
    print(f"API calls made: {api_calls} | Cache hits: {cache_hits}")
    print(f"Output written to: {out_path}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 enrich_brickset.py <input.csv>")
        sys.exit(1)
    enrich_csv(sys.argv[1])
