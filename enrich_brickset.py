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

import upcitemdb_client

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
    # Tracks whether the upcitemdb fallback has already been attempted for a
    # set, so a failed fallback isn't retried every run (the trial tier only
    # allows ~40 searches/day).
    if "upcitemdb_tried" not in cols:
        conn.execute("ALTER TABLE lego_sets ADD COLUMN upcitemdb_tried INTEGER DEFAULT 0")
    conn.commit()
    return conn


def cache_get(conn: sqlite3.Connection, set_number: str):
    row = conn.execute(
        "SELECT found, name, upc, ean, source, upcitemdb_tried FROM lego_sets WHERE set_number = ?",
        (set_number,),
    ).fetchone()
    if row is None:
        return None
    found, name, upc, ean, source, upcitemdb_tried = row
    return {
        "found": bool(found), "name": name, "upc": upc, "ean": ean,
        "source": source, "upcitemdb_tried": bool(upcitemdb_tried),
    }


def cache_set(conn: sqlite3.Connection, set_number: str, found: bool, name: str,
              upc: str, ean: str, source: str = "brickset"):
    conn.execute(
        """
        INSERT INTO lego_sets (set_number, found, name, upc, ean, source, looked_up_at)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(set_number) DO UPDATE SET
            found=excluded.found, name=excluded.name, upc=excluded.upc,
            ean=excluded.ean, source=excluded.source, looked_up_at=excluded.looked_up_at
        """,
        (set_number, int(found), name, upc, ean, source, datetime.utcnow().isoformat()),
    )
    conn.commit()


def cache_update_upc(conn: sqlite3.Connection, set_number: str, name: str,
                     upc: str, ean: str, source: str):
    """Fill in a UPC found by a fallback source, without disturbing the
    original Brickset row's found/name if we already had them."""
    conn.execute(
        """
        UPDATE lego_sets SET
            found=1, upc=?, ean=?, source=?, upcitemdb_tried=1,
            name=COALESCE(NULLIF(name, ''), ?), looked_up_at=?
        WHERE set_number=?
        """,
        (upc, ean, source, name, datetime.utcnow().isoformat(), set_number),
    )
    conn.commit()


def cache_mark_upcitemdb_tried(conn: sqlite3.Connection, set_number: str):
    conn.execute(
        "UPDATE lego_sets SET upcitemdb_tried=1 WHERE set_number=?",
        (set_number,),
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

    # upcitemdb fallback: on by default, disable with UPCITEMDB_FALLBACK=0.
    fallback_enabled = os.environ.get("UPCITEMDB_FALLBACK", "1").strip() not in ("0", "false", "no", "")
    upc_client = upcitemdb_client.UpcItemDbClient() if fallback_enabled else None

    client = BricksetClient(keys) if keys else None
    if client:
        print(f"Using {len(keys)} Brickset API key(s) for rotation.")
    else:
        print("No Brickset API keys set — relying on cache" +
              (" and upcitemdb fallback." if upc_client else " only."))
    if upc_client:
        print(f"upcitemdb fallback enabled ({upc_client.tier}).")

    if not client and not upc_client:
        print("ERROR: nothing to enrich with. Set BRICKSET_API_KEY_1 or enable the upcitemdb fallback.")
        sys.exit(1)

    conn = init_db()

    in_path = Path(input_path)
    out_path = in_path.with_name(f"{in_path.stem}_with_upcs.csv")

    with open(in_path, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        if "title" not in reader.fieldnames:
            print("ERROR: CSV must have a 'title' column.")
            sys.exit(1)
        rows = list(reader)
        fieldnames = list(reader.fieldnames) + ["matched_set_number", "upc", "ean", "brickset_name", "upc_source"]

    matched = 0
    not_found = 0
    api_calls = 0
    cache_hits = 0
    upcitemdb_hits = 0
    upcitemdb_calls = 0

    for i, row in enumerate(rows, 1):
        title = row.get("title", "")
        set_number = extract_set_number(title)

        if not set_number:
            row["matched_set_number"] = ""
            row["upc"], row["ean"], row["brickset_name"], row["upc_source"] = "", "", "", ""
            not_found += 1
            print(f"[{i}/{len(rows)}] no set number found in: {title[:60]}")
            continue

        cached = cache_get(conn, set_number)
        if cached is not None:
            cache_hits += 1
            result = cached
        elif client:
            result = client.lookup(set_number)
            api_calls += 1
            cache_set(conn, set_number, result["found"], result.get("name"), result.get("upc"), result.get("ean"))
            time.sleep(0.3)
        else:
            # No cache entry and no Brickset client — nothing primary to try.
            result = {"found": False, "name": None, "upc": None, "ean": None,
                      "source": None, "upcitemdb_tried": False}

        row["matched_set_number"] = set_number
        source = result.get("source") or ("brickset" if result.get("upc") else "")
        origin = "cache" if cached else "api"  # where the primary result came from
        logged = False

        # --- upcitemdb fallback: only when we still have no UPC, and only
        #     once per set (unless the daily quota is already spent).
        if (not result.get("upc")) and upc_client and not upc_client.exhausted \
                and not result.get("upcitemdb_tried"):
            name_hint = result.get("name") or title
            fb = upc_client.find_upc(set_number, name_hint)
            upcitemdb_calls = upc_client.calls_made
            if fb["found"]:
                result = {**result, "found": True, "upc": fb["upc"], "ean": fb.get("ean"),
                          "name": result.get("name") or fb.get("name")}
                source = "upcitemdb"
                upcitemdb_hits += 1
                cache_update_upc(conn, set_number, result.get("name") or "",
                                 fb["upc"] or "", fb.get("ean") or "", "upcitemdb")
                print(f"[{i}/{len(rows)}] {set_number} -> UPC {fb['upc']} | {result.get('name')} (upcitemdb)")
                logged = True
            else:
                # Record the attempt so we don't burn quota retrying it.
                if cached is not None:
                    cache_mark_upcitemdb_tried(conn, set_number)
                if fb["reason"] == "quota exhausted":
                    print(f"[{i}/{len(rows)}] {set_number} -> not found (upcitemdb quota reached)")
                else:
                    print(f"[{i}/{len(rows)}] {set_number} -> not found (brickset + upcitemdb: {fb['reason']})")
                logged = True

        if result.get("upc"):
            row["upc"] = result.get("upc") or ""
            row["ean"] = result.get("ean") or ""
            row["brickset_name"] = result.get("name") or ""
            row["upc_source"] = source
            matched += 1
            if not logged:
                print(f"[{i}/{len(rows)}] {set_number} -> UPC {result.get('upc')} | {result.get('name')} ({source} {origin})")
        else:
            row["upc"], row["ean"], row["brickset_name"], row["upc_source"] = "", "", "", ""
            not_found += 1
            if not logged:
                print(f"[{i}/{len(rows)}] {set_number} -> not found ({origin})")

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print()
    print(f"Done. {matched} matched, {not_found} not found.")
    print(f"Brickset API calls: {api_calls} | Cache hits: {cache_hits}")
    if upc_client:
        print(f"upcitemdb fallback: {upcitemdb_hits} filled from {upcitemdb_calls} search call(s).")
        if upc_client.exhausted:
            print("upcitemdb daily quota was reached — re-run tomorrow to fill more (results are cached).")
    print(f"Output written to: {out_path}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 enrich_brickset.py <input.csv>")
        sys.exit(1)
    enrich_csv(sys.argv[1])
