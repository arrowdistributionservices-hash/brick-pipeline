#!/usr/bin/env python3
"""
Brick Pipeline — local web UI
--------------------------------
Wraps scrape_ebay.py, bulk_sync_brickset.py, and enrich_brickset.py behind
a browser interface. Run this once, then do everything else by clicking
buttons at http://localhost:5050 — no more typing Python commands.

Setup (one time):
    pip install flask requests --break-system-packages

Run:
    python3 app.py
    # then open http://localhost:5050 in your browser
"""

import os
import csv
import json
import threading
import contextlib
from pathlib import Path
from datetime import datetime

from flask import Flask, request, jsonify, send_file, Response

import scrape_ebay
import bulk_sync_brickset
import enrich_brickset

BASE_DIR = Path(__file__).parent
# DATA_DIR holds everything that must survive a redeploy: the SQLite cache,
# config.json, sync progress, and generated outputs. On Railway this points at
# a mounted volume (set DATA_DIR=/data); locally it defaults to BASE_DIR so the
# app still runs with no configuration.
DATA_DIR = Path(os.environ.get("DATA_DIR", BASE_DIR))
DATA_DIR.mkdir(parents=True, exist_ok=True)
CONFIG_PATH = DATA_DIR / "config.json"
DB_PATH = DATA_DIR / "lego_upc_cache.sqlite"
PROGRESS_PATH = DATA_DIR / "sync_progress.json"
OUTPUT_DIR = DATA_DIR / "outputs"
OUTPUT_DIR.mkdir(exist_ok=True)

app = Flask(__name__)

# ---------------------------------------------------------------------------
# Config (API keys) — stored locally only, never sent anywhere but the APIs
# themselves when a job runs.
# ---------------------------------------------------------------------------

def load_config() -> dict:
    if CONFIG_PATH.exists():
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    return {"ebay_client_id": "", "ebay_client_secret": "", "brickset_keys": []}


def save_config(cfg: dict):
    CONFIG_PATH.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


def apply_config_to_env():
    cfg = load_config()
    os.environ["EBAY_CLIENT_ID"] = cfg.get("ebay_client_id", "")
    os.environ["EBAY_CLIENT_SECRET"] = cfg.get("ebay_client_secret", "")
    for i, key in enumerate(cfg.get("brickset_keys", []), 1):
        os.environ[f"BRICKSET_API_KEY_{i}"] = key


# ---------------------------------------------------------------------------
# Background job runner (one job at a time, live log streaming via polling)
# ---------------------------------------------------------------------------

job_lock = threading.Lock()
job_state = {
    "running": False,
    "job_type": None,
    "logs": [],
    "result_file": None,
    "error": None,
    "done": False,
}


import builtins

_original_print = builtins.print


def tracked_print(*args, **kwargs):
    """Overrides the built-in print() so every print() call in our own code
    (scrape_ebay.py, bulk_sync_brickset.py, enrich_brickset.py) also lands
    in job_state['logs'] for the browser to poll. Deliberately does NOT
    touch sys.stdout — Flask/Werkzeug write their own startup banner and
    internal messages via click.echo(), which manages sys.stdout in ways
    that broke when a previous version of this code wrapped sys.stdout
    directly. Overriding print() instead avoids that collision entirely."""
    _original_print(*args, **kwargs)
    sep = kwargs.get("sep", " ")
    message = sep.join(str(a) for a in args)
    for line in message.split("\n"):
        job_state["logs"].append(line)


builtins.print = tracked_print


def run_job(job_type: str, target_fn, *args, **kwargs):
    if job_lock.locked():
        return False

    def _run():
        with job_lock:
            job_state.update({
                "running": True, "job_type": job_type, "logs": [],
                "result_file": None, "error": None, "done": False,
            })
            try:
                result = target_fn(*args, **kwargs)
                job_state["result_file"] = result
            except SystemExit:
                job_state["error"] = "Job stopped — check the log above for the reason (often missing/invalid API keys)."
            except Exception as e:
                job_state["error"] = str(e)
                job_state["logs"].append(f"ERROR: {e}")
            finally:
                job_state["running"] = False
                job_state["done"] = True

    threading.Thread(target=_run, daemon=True).start()
    return True


# ---------------------------------------------------------------------------
# Job wrapper functions (return the output filename for the UI to link to)
# ---------------------------------------------------------------------------

def job_scrape(query, category, min_price, max_price, max_items, out_name):
    apply_config_to_env()
    out_path = str(OUTPUT_DIR / out_name)
    scrape_ebay.scrape(query, category or None, max_items, out_path, min_price, max_price, resume=True)
    return out_name


def job_sync():
    apply_config_to_env()
    bulk_sync_brickset.DB_PATH = DB_PATH
    bulk_sync_brickset.PROGRESS_PATH = PROGRESS_PATH
    bulk_sync_brickset.main()
    return None


def job_enrich(in_name):
    apply_config_to_env()
    enrich_brickset.DB_PATH = DB_PATH
    in_path = OUTPUT_DIR / in_name
    enrich_brickset.enrich_csv(str(in_path))
    out_name = in_path.stem + "_with_upcs.csv"
    return out_name


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    if request.method == "POST":
        data = request.json
        cfg = {
            "ebay_client_id": data.get("ebay_client_id", "").strip(),
            "ebay_client_secret": data.get("ebay_client_secret", "").strip(),
            "brickset_keys": [k.strip() for k in data.get("brickset_keys", "").split(",") if k.strip()],
        }
        save_config(cfg)
        return jsonify({"ok": True})

    cfg = load_config()
    return jsonify({
        "ebay_client_id": cfg.get("ebay_client_id", ""),
        "ebay_client_secret_set": bool(cfg.get("ebay_client_secret")),
        "brickset_keys_count": len(cfg.get("brickset_keys", [])),
    })


@app.route("/api/scrape", methods=["POST"])
def api_scrape():
    data = request.json
    out_name = f"ebay_export_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv" if not data.get("resume_file") else data["resume_file"]
    started = run_job(
        "scrape", job_scrape,
        data["query"], data.get("category") or None,
        float(data["min_price"]) if data.get("min_price") else None,
        float(data["max_price"]) if data.get("max_price") else None,
        int(data["max_items"]), out_name,
    )
    if not started:
        return jsonify({"ok": False, "error": "A job is already running."}), 409
    return jsonify({"ok": True, "out_name": out_name})


@app.route("/api/sync", methods=["POST"])
def api_sync():
    started = run_job("sync", job_sync)
    if not started:
        return jsonify({"ok": False, "error": "A job is already running."}), 409
    return jsonify({"ok": True})


@app.route("/api/enrich", methods=["POST"])
def api_enrich():
    f = request.files.get("file")
    if not f:
        return jsonify({"ok": False, "error": "No file uploaded."}), 400
    in_name = f.filename
    f.save(OUTPUT_DIR / in_name)
    started = run_job("enrich", job_enrich, in_name)
    if not started:
        return jsonify({"ok": False, "error": "A job is already running."}), 409
    return jsonify({"ok": True})


@app.route("/api/status")
def api_status():
    return jsonify({
        "running": job_state["running"],
        "job_type": job_state["job_type"],
        "logs": job_state["logs"][-300:],
        "result_file": job_state["result_file"],
        "error": job_state["error"],
        "done": job_state["done"],
    })


@app.route("/api/download/<path:filename>")
def api_download(filename):
    path = OUTPUT_DIR / filename
    if not path.exists():
        return "Not found", 404
    return send_file(path, as_attachment=True)


@app.route("/api/cache-stats")
def api_cache_stats():
    import sqlite3
    db_path = DB_PATH
    if not db_path.exists():
        return jsonify({"total": 0, "with_upc": 0})
    conn = sqlite3.connect(db_path)
    total = conn.execute("SELECT COUNT(*) FROM lego_sets").fetchone()[0]
    with_upc = conn.execute("SELECT COUNT(*) FROM lego_sets WHERE upc IS NOT NULL AND upc != ''").fetchone()[0]
    return jsonify({"total": total, "with_upc": with_upc})


INDEX_HTML = (BASE_DIR / "index_template.html").read_text(encoding="utf-8") if (BASE_DIR / "index_template.html").exists() else "<h1>index_template.html missing</h1>"


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5050))
    print(f"Starting Brick Pipeline on port {port}")
    try:
        from waitress import serve
        serve(app, host="0.0.0.0", port=port)
    except ImportError:
        # Fallback for local dev if waitress isn't installed yet
        app.run(host="0.0.0.0", port=port, debug=False)
