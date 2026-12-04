"""Ingestor: collect raw data, save it untouched, queue one message per chunk.

It runs once and exits. In a later step a scheduler runs it every 5 minutes.
It never cleans data and never needs the database to do its job.

Run it:  docker compose run --rm ingestor
Offline: docker compose run --rm ingestor --from-file /staging/samples/skinport_items.json
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests

from . import config, mq


def current_slot(now=None):
    """Round the time down to its 5-minute slot, e.g. 22:07 -> 22:05.
    Every price from this run is stored with this time, so a re-run of the
    same slot produces the same keys (that is what makes replays safe)."""
    now = now or datetime.now(timezone.utc)
    return now.replace(minute=now.minute - now.minute % 5, second=0, microsecond=0)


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


def save_raw(content, slot, name):
    """Write the response exactly as received into staging/raw/<date>/.
    It is written to a temporary file first and then renamed, so a worker
    can never open a half-written file."""
    folder = Path(config.STAGING_DIR) / "raw" / slot.strftime("%Y-%m-%d")
    folder.mkdir(parents=True, exist_ok=True)
    final_path = folder / f"{name}_{slot:%H%M}.json"
    tmp_path = final_path.with_suffix(".tmp")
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


def register_pending(messages):
    """Record each chunk as 'pending' in the batches table. This is a bonus,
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
        print(f"Database unavailable, skipping batch log: {error}".splitlines()[0])
        return False


def main(argv=None):
    parser = argparse.ArgumentParser(description="LootStock ingestor")
    parser.add_argument("--from-file", help="use a saved Skinport JSON file instead of calling the API")
    args = parser.parse_args(argv)

    slot = current_slot()
    print(f"Run for slot {slot:%Y-%m-%d %H:%M} UTC")

    try:
        content = Path(args.from_file).read_bytes() if args.from_file else fetch_skinport()
    except (requests.RequestException, OSError) as error:
        print(f"Could not get Skinport data: {error}")
        return 1

    file_path = save_raw(content, slot, "skinport_items")
    items = json.loads(content)
    print(f"Saved {len(items)} items to staging/{file_path}")

    messages = make_chunks(len(items), file_path, slot, "skinport")
    logged = register_pending(messages)
    mq.publish_batches(messages)
    print(f"Queued {len(messages)} chunks of up to {config.CHUNK_SIZE} items"
          f"{'' if logged else ' (not logged in the database)'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
