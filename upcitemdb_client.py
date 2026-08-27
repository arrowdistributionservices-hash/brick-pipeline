#!/usr/bin/env python3
"""
upcitemdb.com client — LEGO UPC fallback
-----------------------------------------
Used by enrich_brickset.py as a *fallback* for sets that Brickset had no UPC
for. upcitemdb has no set-number index, so we search by the set's name with a
brand=LEGO filter, then keep only the result whose title actually contains the
target set number. That title match is what stops the API's fuzzy search from
handing back unrelated products (a search for "Friendly Snails" otherwise
returns a snail-themed bath tub).

Tiers:
  * Free "trial" (default) — no key, IP-based, 100 requests/day of which only
    40 may be searches. Endpoint: /prod/trial/search
  * Paid ("dev"/"pro") — set UPCITEMDB_USER_KEY (and optionally
    UPCITEMDB_KEY_TYPE, default "3scale"). Endpoint: /prod/v1/search

The trial tier rate-limits aggressively (a few quick calls trigger TOO_FAST),
so this client paces itself and backs off, and gives up cleanly for the run
once the daily quota looks exhausted — callers can rely on lookup() never
raising for ordinary rate-limit conditions.
"""

import os
import re
import time

import requests

TRIAL_BASE = "https://api.upcitemdb.com/prod/trial"
PAID_BASE = "https://api.upcitemdb.com/prod/v1"

# Pacing for the free trial. Kept deliberately gentle — the trial's burst
# window is undocumented but a handful of rapid calls trip TOO_FAST.
TRIAL_MIN_INTERVAL = 7.0      # seconds between calls
TRIAL_BACKOFFS = [15, 30, 60]  # escalating sleeps on TOO_FAST before giving up


class UpcItemDbClient:
    def __init__(self, user_key: str | None = None, key_type: str | None = None):
        self.user_key = user_key or os.environ.get("UPCITEMDB_USER_KEY", "").strip()
        self.key_type = key_type or os.environ.get("UPCITEMDB_KEY_TYPE", "3scale").strip()
        self.paid = bool(self.user_key)
        self.base = PAID_BASE if self.paid else TRIAL_BASE
        self._last_call = 0.0
        # Once we're convinced the daily quota is gone, stop trying for the
        # rest of the run so we don't waste minutes sleeping on doomed calls.
        self.exhausted = False
        self.calls_made = 0

    @property
    def tier(self) -> str:
        return f"paid ({self.key_type})" if self.paid else "free trial"

    def _headers(self) -> dict:
        h = {"Content-Type": "application/json"}
        if self.paid:
            h["user_key"] = self.user_key
            h["key_type"] = self.key_type
        return h

    def _throttle(self):
        if self.paid:
            return
        wait = TRIAL_MIN_INTERVAL - (time.monotonic() - self._last_call)
        if wait > 0:
            time.sleep(wait)

    def _search_raw(self, query: str) -> dict:
        """One HTTP search call. Returns the parsed JSON, or a synthetic
        {'code': ...} dict on transport/quota problems."""
        self._throttle()
        params = {"s": query, "brand": "LEGO"}
        try:
            resp = requests.get(
                f"{self.base}/search", params=params,
                headers=self._headers(), timeout=20,
            )
        except requests.RequestException as e:
            return {"code": "TRANSPORT", "message": str(e)}
        finally:
            self._last_call = time.monotonic()

        if resp.status_code == 429:
            return {"code": "TOO_FAST", "message": "HTTP 429"}
        try:
            return resp.json()
        except ValueError:
            return {"code": "BAD_JSON", "message": resp.text[:120]}

    def _search_with_backoff(self, query: str) -> dict:
        """Search, absorbing TOO_FAST with escalating sleeps. Sets
        self.exhausted if we run out of patience (treated as daily quota
        gone)."""
        result = self._search_raw(query)
        self.calls_made += 1
        if result.get("code") != "TOO_FAST":
            return result

        for i, delay in enumerate(TRIAL_BACKOFFS, 1):
            print(f"    upcitemdb rate-limited, waiting {delay}s (retry {i}/{len(TRIAL_BACKOFFS)})")
            time.sleep(delay)
            result = self._search_raw(query)
            if result.get("code") != "TOO_FAST":
                return result

        # Still throttled after the longest backoff — assume the daily quota
        # is spent and stop hitting the API for the rest of this run.
        self.exhausted = True
        return {"code": "EXHAUSTED", "message": "daily quota likely exhausted"}

    def find_upc(self, set_number: str, name: str | None) -> dict:
        """Look up a UPC for a LEGO set by name, verified against the set
        number appearing in the result title.

        Returns {"found": bool, "upc": str|None, "ean": str|None,
                 "name": str|None, "reason": str}.
        `reason` is a short human-readable status for logging.
        """
        if self.exhausted:
            return {"found": False, "upc": None, "ean": None, "name": None,
                    "reason": "quota exhausted"}

        # Build the best query we can. A clean set name is far better than the
        # raw eBay title; fall back to the title if that's all we have.
        query = (name or "").strip()
        if not query:
            return {"found": False, "upc": None, "ean": None, "name": None,
                    "reason": "no name to search"}
        # Trim obvious noise so the search phrase stays tight.
        query = re.sub(r"\s+", " ", query)[:120]

        result = self._search_with_backoff(query)
        code = result.get("code")

        if code == "EXHAUSTED":
            return {"found": False, "upc": None, "ean": None, "name": None,
                    "reason": "quota exhausted"}
        if code == "NOT_FOUND":
            return {"found": False, "upc": None, "ean": None, "name": None,
                    "reason": "no results"}
        if code != "OK":
            return {"found": False, "upc": None, "ean": None, "name": None,
                    "reason": f"api {code}"}

        items = result.get("items") or []
        # Keep only results whose title contains the exact set number — the
        # guard against fuzzy mismatches.
        sn = str(set_number)
        for item in items:
            title = (item.get("title") or "")
            if re.search(rf"\b{re.escape(sn)}\b", title):
                upc = (item.get("upc") or "").strip()
                ean = (item.get("ean") or "").strip()
                if upc or ean:
                    return {"found": True, "upc": upc or None, "ean": ean or None,
                            "name": title, "reason": "matched by set number"}

        return {"found": False, "upc": None, "ean": None, "name": None,
                "reason": f"{len(items)} results, none matched set #"}
