#!/usr/bin/env python3
"""
LEGO eBay Scraper — official eBay Browse API edition (Step 1)
-----------------------------------------------------------------
Searches eBay's active listings for LEGO items using eBay's own Browse API
(free, official, no scraping/ToS risk) and writes a CSV in the same shape
your Apify exports used, ready to feed straight into enrich_brickset.py.

Covers active listings only (title, price, condition, images, etc.) — NOT
sold/completed listing history, since that requires eBay's gated
Marketplace Insights API. Per your call, active listings are enough.

Setup:
    export EBAY_CLIENT_ID="your_client_id"
    export EBAY_CLIENT_SECRET="your_client_secret"
    pip install requests --break-system-packages

Get credentials (free): developer.ebay.com -> sign up -> Application Keys
(use the Production keyset, not Sandbox, for real listings).

Usage:
    python3 scrape_ebay.py "LEGO Star Wars" --max 500
    # writes ebay_export_<timestamp>.csv

    python3 scrape_ebay.py "LEGO" --category 19006 --max 1000
    # category 19006 = "LEGO Complete Sets & Packs" on eBay
"""

import os
import sys
import csv
import json
import time
import base64
import argparse
from pathlib import Path
from datetime import datetime, timedelta

import requests

TOKEN_URL = "https://api.ebay.com/identity/v1/oauth2/token"
SEARCH_URL = "https://api.ebay.com/buy/browse/v1/item_summary/search"
MAX_PER_PAGE = 200  # eBay Browse API's per-request max


class EbayClient:
    def __init__(self, client_id: str, client_secret: str):
        self.client_id = client_id
        self.client_secret = client_secret
        self._token = None
        self._expires_at = datetime.min

    def _get_token(self) -> str:
        if self._token and datetime.utcnow() < self._expires_at:
            return self._token

        creds = base64.b64encode(f"{self.client_id}:{self.client_secret}".encode()).decode()
        resp = requests.post(
            TOKEN_URL,
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
                "Authorization": f"Basic {creds}",
            },
            data={
                "grant_type": "client_credentials",
                "scope": "https://api.ebay.com/oauth/api_scope",
            },
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
        self._token = data["access_token"]
        self._expires_at = datetime.utcnow() + timedelta(seconds=data.get("expires_in", 7200) - 60)
        return self._token

    def search(self, query: str, category_id: str | None, offset: int, limit: int,
               price_min: float | None = None, price_max: float | None = None) -> dict:
        token = self._get_token()
        params = {"q": query, "offset": offset, "limit": limit}
        if category_id:
            params["category_ids"] = category_id
        if price_min is not None or price_max is not None:
            lo = "" if price_min is None else f"{price_min:.2f}"
            hi = "" if price_max is None else f"{price_max:.2f}"
            params["filter"] = f"price:[{lo}..{hi}],priceCurrency:USD"

        resp = requests.get(
            SEARCH_URL,
            headers={
                "Authorization": f"Bearer {token}",
                "X-EBAY-C-MARKETPLACE-ID": "EBAY_US",
            },
            params=params,
            timeout=20,
        )
        resp.raise_for_status()
        return resp.json()


EBAY_HARD_CAP = 10000  # eBay Browse API's max result-set size per query


def item_to_row(item: dict) -> dict:
    price = item.get("price", {})
    shipping_options = item.get("shippingOptions", [{}])
    shipping_cost = shipping_options[0].get("shippingCost", {}).get("value") if shipping_options else None
    return {
        "buyingFormat": item.get("buyingOptions", [""])[0] if item.get("buyingOptions") else "",
        "condition": item.get("condition", ""),
        "currency": price.get("currency", ""),
        "imageUrl": (item.get("image") or {}).get("imageUrl", ""),
        "itemId": item.get("itemId", ""),
        "price": price.get("value", ""),
        "priceText": f"{price.get('currency', '')} {price.get('value', '')}".strip(),
        "shipping": shipping_cost or "Free",
        "title": item.get("title", ""),
        "url": item.get("itemWebUrl", ""),
    }


def fetch_band(client: "EbayClient", query: str, category_id: str | None,
                price_min: float | None, price_max: float | None,
                max_items: int, seen_ids: set, writer: csv.DictWriter,
                progress: dict, progress_path: Path, depth: int = 0) -> int:
    """Fetch all items in a given price band, writing each one to the CSV
    as it's found (not held in memory), and recording the band as complete
    in the progress file once done. If the band's total exceeds eBay's
    10,000-item cap, split the band in half and recurse -- this is what
    lets us get PAST the cap by pulling distinct, non-overlapping slices
    instead of the same top 10,000 every time.

    Returns the number of new rows written."""
    band_key = f"{price_min}-{price_max}"
    if band_key in progress["completed_bands"]:
        return 0
    if len(seen_ids) >= max_items:
        return 0

    indent = "  " * depth
    hi_label = "inf" if price_max is None else f"{price_max:.2f}"
    label = f"${price_min or 0:.2f}-${hi_label}"

    offset = 0
    band_total = None
    written = 0
    exhausted = False

    while len(seen_ids) < max_items:
        limit = min(MAX_PER_PAGE, max_items - len(seen_ids))
        data = client.search(query, category_id, offset, limit, price_min, price_max)
        band_total = data.get("total", 0)

        if offset == 0:
            print(f"{indent}Band {label}: {band_total} matching listings")

        if band_total > EBAY_HARD_CAP:
            lo = 0.0 if price_min is None else price_min
            hi = price_max if price_max is not None else lo + 1000
            mid = (lo + hi) / 2
            print(f"{indent}  -> exceeds {EBAY_HARD_CAP} cap, splitting at ${mid:.2f}")
            written += fetch_band(client, query, category_id, lo, mid, max_items, seen_ids, writer, progress, progress_path, depth + 1)
            written += fetch_band(client, query, category_id, mid, price_max, max_items, seen_ids, writer, progress, progress_path, depth + 1)
            # Note: this band is a "split" (routing) decision, not itself
            # marked complete -- so a resumed run always re-descends into
            # its children, and each child's own completed_bands entry
            # (only set when that child is truly exhausted) decides
            # whether it gets skipped or continued.
            return written

        items = data.get("itemSummaries", [])
        if not items:
            exhausted = True
            break

        for item in items:
            item_id = item.get("itemId")
            if item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            writer.writerow(item_to_row(item))
            written += 1
            if len(seen_ids) >= max_items:
                break

        offset += len(items)
        if offset >= band_total or offset >= EBAY_HARD_CAP:
            exhausted = True
            break
        time.sleep(0.15)

    if exhausted:
        progress["completed_bands"].append(band_key)
    progress["seen_count"] = len(seen_ids)
    save_progress(progress, progress_path)
    status = "band fully collected" if exhausted else "paused (hit --max for this run, band not yet finished)"
    print(f"{indent}  -> {status}: {written} new listings written ({len(seen_ids)}/{max_items} total so far)")
    return written


def load_progress(progress_path: Path) -> dict:
    if progress_path.exists():
        return json.loads(progress_path.read_text())
    return {"completed_bands": [], "seen_ids": [], "seen_count": 0}


def save_progress(progress: dict, progress_path: Path):
    progress_path.write_text(json.dumps(progress))


def scrape(query: str, category_id: str | None, max_items: int, out_path: str,
           price_min: float | None = None, price_max: float | None = None,
           resume: bool = True):
    client_id = os.environ.get("EBAY_CLIENT_ID")
    client_secret = os.environ.get("EBAY_CLIENT_SECRET")
    if not client_id or not client_secret:
        print("ERROR: set EBAY_CLIENT_ID and EBAY_CLIENT_SECRET environment variables first.")
        sys.exit(1)

    client = EbayClient(client_id, client_secret)

    fieldnames = [
        "buyingFormat", "condition", "currency", "imageUrl", "itemId",
        "price", "priceText", "shipping", "title", "url",
    ]

    if price_min is not None:
        print(f"Filtering to listings ${price_min:.2f} and up" + (f", up to ${price_max:.2f}" if price_max else "") + ".")

    progress_path = Path(out_path).with_suffix(".progress.json")
    file_exists = Path(out_path).exists()

    if resume and file_exists and progress_path.exists():
        progress = load_progress(progress_path)
        seen_ids = set(progress.get("seen_ids", []))
        print(f"Resuming: {len(seen_ids)} listings already collected, {len(progress['completed_bands'])} band(s) already done.")
        csv_mode = "a"
    else:
        progress = {"completed_bands": [], "seen_ids": [], "seen_count": 0}
        seen_ids = set()
        csv_mode = "w"

    with open(out_path, csv_mode, newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if csv_mode == "w":
            writer.writeheader()

        # wrap writer so every write also updates seen_ids list for resumability
        orig_writerow = writer.writerow
        def tracked_writerow(row):
            orig_writerow(row)
            f.flush()
        writer.writerow = tracked_writerow

        fetch_band(client, query, category_id, price_min, price_max, max_items, seen_ids, writer, progress, progress_path)
        progress["seen_ids"] = list(seen_ids)
        save_progress(progress, progress_path)

    print()
    print(f"Done. {len(seen_ids)} unique listings total in {out_path}")
    if len(seen_ids) < max_items:
        print("(Reached the end of available matching listings before hitting --max.)")
    else:
        print(f"Progress file: {progress_path} (delete this to start a fresh run instead of resuming)")
    print("Next step: python3 enrich_brickset.py " + out_path)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Scrape active LEGO listings from eBay via the official Browse API.")
    parser.add_argument("query", help='Search keywords, e.g. "LEGO Star Wars"')
    parser.add_argument("--category", default=None, help="eBay category ID to restrict search (e.g. 19006 for LEGO Complete Sets & Packs)")
    parser.add_argument("--max", type=int, default=500, help="Max number of listings to fetch (default 500). Run this small first (e.g. 100) to sanity-check results, then increase.")
    parser.add_argument("--out", default=None, help="Output CSV path (default: ebay_export_<timestamp>.csv)")
    parser.add_argument("--min-price", type=float, default=None, help="Only include listings at or above this price, e.g. 30 for $30+")
    parser.add_argument("--max-price", type=float, default=None, help="Only include listings at or below this price (optional)")
    parser.add_argument("--fresh", action="store_true", help="Ignore any existing progress file and start over instead of resuming")
    args = parser.parse_args()

    out_path = args.out or f"ebay_export_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"
    scrape(args.query, args.category, args.max, out_path, args.min_price, args.max_price, resume=not args.fresh)
