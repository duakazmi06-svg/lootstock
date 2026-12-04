"""Ingestor: collect raw data, save it untouched, queue one message per batch.

Every run collects three sources, each on its own (one failing never stops the others):
  1. Skinport: the whole CS2 market, split into chunks of 500 items
  2. Steam: prices for the items in watchlist.txt
  3. CSV inbox: any new trade files dropped into staging/inbox/

It runs once and exits. In a later step a scheduler runs it every 5 minutes.
It never cleans data and never needs the database to do its job.

Run it:   docker compose run --rm ingestor
Options:  --from-file PATH    use a saved Skinport file instead of the API (offline demo)
          --steam-file PATH   use a saved Steam file instead of calling Steam
          --no-steam          skip Steam (it takes about 2 minutes)
"""
import argparse
import json
import os
import subprocess
import sys
import time
from urllib.parse import quote, urlencode
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests

from . import config, mq

WATCHLIST = Path(__file__).with_name("watchlist.txt")


def current_slot(now=None):
    """Round the time down to its 5-minute slot, e.g. 22:07 -> 22:05.
    Every price from this run is stored with this time, so a re-run of the
    same slot produces the same keys (that is what makes replays safe)."""
    now = now or datetime.now(timezone.utc)
    return now.replace(minute=now.minute - now.minute % 5, second=0, microsecond=0)


def save_raw(content, slot, name, extension=".json"):
    """Write data exactly as received into staging/raw/<date>/.
    It is written to a temporary file first and then renamed, so a worker
    can never open a half-written file."""
    folder = Path(config.STAGING_DIR) / "raw" / slot.strftime("%Y-%m-%d")
    folder.mkdir(parents=True, exist_ok=True)
    final_path = folder / f"{name}_{slot:%H%M}{extension}"
    tmp_path = final_path.with_name(final_path.name + ".tmp")
    tmp_path.write_bytes(content)
    os.replace(tmp_path, final_path)
    return final_path.relative_to(config.STAGING_DIR).as_posix()


def make_chunks(item_count, file_path, slot, source):
    """Split one big file into messages of CHUNK_SIZE items each, so several
    workers can process the same snapshot at the same time."""
    messages = []
    for index, start in enumerate(range(0, item_count, config.CHUNK_SIZE)):
        messages.append({
            "batch_id": f"{source}-{slot:%Y%m%d-%H%M}-c{index:03d}",
            "source": source,
            "file": file_path,
            "start": start,
            "end": min(start + config.CHUNK_SIZE, item_count),
            "captured_at": slot.isoformat(),
        })
    return messages


# ---------- 1. Skinport ----------

def fetch_skinport():
    """Download the whole CS2 market from Skinport. Skinport sends compressed
    (Brotli) data; the brotli package lets requests decompress it."""
    response = requests.get(
        config.SKINPORT_URL,
        params={"app_id": 730, "currency": "USD"},   # 730 = Counter-Strike 2
        headers={"Accept-Encoding": "br"},
        timeout=30,
    )
    response.raise_for_status()
    return response.content


def collect_skinport(slot, from_file=None):
    content = Path(from_file).read_bytes() if from_file else fetch_skinport()
    file_path = save_raw(content, slot, "skinport_items")
    item_count = len(json.loads(content))
    print(f"Skinport: saved {item_count} items to staging/{file_path}")
    return make_chunks(item_count, file_path, slot, "skinport")


# ---------- 2. Steam ----------

def load_watchlist():
    lines = WATCHLIST.read_text(encoding="utf-8").splitlines()
    return [line.strip() for line in lines if line.strip() and not line.startswith("#")]


def steam_get(name):
    """Ask Steam for one item's price using curl.
    Steam's bot protection answers Python's own HTTPS connections with
    429 (too many requests) but accepts curl's, so we call curl here.
    Returns (http_status, body_text)."""
    url = config.STEAM_URL + "?" + urlencode(
        {"appid": 730, "currency": 1, "market_hash_name": name},   # 730 = CS2, currency 1 = USD
        quote_via=quote,                                            # spaces as %20, like a browser
    )
    result = subprocess.run(
        ["curl", "-s", "--max-time", "15", "-w", "\n%{http_code}", url],
        capture_output=True, text=True, encoding="utf-8",
    )
    if result.returncode != 0:
        raise requests.RequestException(f"curl failed with code {result.returncode}")
    body, _, status = result.stdout.rpartition("\n")
    return int(status or 0), body


def fetch_steam(names):
    """Ask Steam for each item, one at a time, with a pause in between.
    Steam's limit is unofficial: if it answers 429 (too many requests) we stop
    and keep what we have. The answers are saved exactly as Steam sent them."""
    results, rate_limited = [], False
    for i, name in enumerate(names):
        if i:
            time.sleep(config.STEAM_DELAY_SECONDS)
        try:
            status, body = steam_get(name)
        except requests.RequestException as error:
            results.append({"market_hash_name": name, "http_status": None, "body": None, "error": str(error)})
            continue
        if status == 429:
            rate_limited = True
            print(f"Steam: rate limited after {i} items, keeping what we have")
            break
        results.append({"market_hash_name": name, "http_status": status, "body": body})
    return {"rate_limited": rate_limited, "requested": len(names), "results": results}


def collect_steam(slot, from_file=None):
    if from_file:
        content = Path(from_file).read_bytes()
    else:
        names = load_watchlist()
        print(f"Steam: asking for {len(names)} items (about {len(names) * config.STEAM_DELAY_SECONDS:.0f}s)")
        content = json.dumps(fetch_steam(names), ensure_ascii=False).encode("utf-8")
    data = json.loads(content)
    file_path = save_raw(content, slot, "steam_watchlist")
    print(f"Steam: saved {len(data['results'])} answers to staging/{file_path}"
          f"{' (partial: rate limited)' if data['rate_limited'] else ''}")
    if not data["results"]:
        return []
    return [{
        "batch_id": f"steam-{slot:%Y%m%d-%H%M}",
        "source": "steam",
        "file": file_path,
        "start": 0,
        "end": len(data["results"]),
        "captured_at": slot.isoformat(),
    }]


# ---------- 3. CSV inbox ----------

def collect_inbox(slot):
    """Pick up new CSV files from staging/inbox/. Each file is copied into raw/
    untouched and moved to inbox/processed/ so it is never picked up twice."""
    inbox = Path(config.STAGING_DIR) / "inbox"
    processed = inbox / "processed"
    processed.mkdir(parents=True, exist_ok=True)
    messages = []
    for csv_file in sorted(inbox.glob("*.csv")):
        content = csv_file.read_bytes()
        file_path = save_raw(content, slot, f"csv_{csv_file.stem}", ".csv")
        os.replace(csv_file, processed / csv_file.name)
        rows = max(len(content.decode("utf-8-sig", errors="replace").strip().splitlines()) - 1, 0)
        print(f"CSV inbox: {csv_file.name} ({rows} rows) saved to staging/{file_path}")
        messages.append({
            "batch_id": f"csv-{slot:%Y%m%d-%H%M}-{csv_file.stem}",
            "source": "csv",
            "file": file_path,
            "start": 0,
            "end": rows,
            "captured_at": slot.isoformat(),
        })
    if not messages:
        print("CSV inbox: no new files")
    return messages


def register_pending(messages):
    """Record each batch as 'pending' in the batches table. This is a bonus,
    not a requirement: if Postgres is down, ingestion carries on and the
    worker creates the row later."""
    try:
        with psycopg.connect(config.DATABASE_URL, connect_timeout=3) as conn:
            conn.cursor().executemany(
                """INSERT INTO batches (batch_id, source, file_path, status)
                   VALUES (%(batch_id)s, %(source)s, %(file)s, 'pending')
                   ON CONFLICT (batch_id) DO NOTHING""",
                messages,
            )
        return True
    except psycopg.OperationalError as error:
        print(f"Database unavailable, skipping batch log: {str(error).splitlines()[0]}")
        return False


def main(argv=None):
    parser = argparse.ArgumentParser(description="LootStock ingestor")
    parser.add_argument("--from-file", help="use a saved Skinport JSON file instead of calling the API")
    parser.add_argument("--steam-file", help="use a saved Steam file instead of calling Steam")
    parser.add_argument("--no-steam", action="store_true", help="skip Steam this run")
    args = parser.parse_args(argv)

    slot = current_slot()
    print(f"Run for slot {slot:%Y-%m-%d %H:%M} UTC")

    messages, failures = [], 0
    sources = [("Skinport", lambda: collect_skinport(slot, args.from_file))]
    if not args.no_steam:
        sources.append(("Steam", lambda: collect_steam(slot, args.steam_file)))
    sources.append(("CSV inbox", lambda: collect_inbox(slot)))

    for name, collect in sources:
        try:
            messages += collect()
        except (requests.RequestException, OSError, ValueError, KeyError) as error:
            failures += 1
            print(f"{name}: failed, skipping this source ({error})")

    if not messages:
        print("Nothing to queue")
        return 1 if failures else 0

    logged = register_pending(messages)
    mq.publish_batches(messages)
    print(f"Queued {len(messages)} batches"
          f"{'' if logged else ' (not logged in the database)'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
