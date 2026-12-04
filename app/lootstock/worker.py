"""Worker: take one chunk from the queue, clean it, save it, then ack.

Several identical workers can run at once; RabbitMQ gives each chunk to exactly one.

Rules:
- Ack only AFTER the database commit. If the worker dies before that,
  RabbitMQ hands the chunk to another worker, so nothing is lost.
- A chunk with bad data is retried up to 3 times, then sent to the dead-letter queue.
- If the database is down, that is not the chunk's fault: wait and try again
  without counting it as a failed attempt.

Run it:  docker compose up -d worker
"""
import json
import socket
import sys
import time
from functools import lru_cache
from pathlib import Path

import pika
import psycopg

from . import config, mq
from .transform import BadItem, SkipItem, clean_skinport_item

MAX_ATTEMPTS = 3
DB_RETRY_SECONDS = 5
WORKER_NAME = socket.gethostname()   # each container has its own name


class BadChunk(Exception):
    """The chunk itself can't be processed (missing file, broken JSON...)."""


@lru_cache(maxsize=2)
def load_file(relative_path):
    """Read a raw file from staging. Cached, because the ~76 chunks of one
    snapshot all point to the same file and it only needs reading once."""
    path = Path(config.STAGING_DIR) / relative_path
    try:
        return json.loads(path.read_bytes())
    except FileNotFoundError:
        raise BadChunk(f"raw file missing: {relative_path}")
    except json.JSONDecodeError as error:
        raise BadChunk(f"raw file is not valid JSON: {error}")


def load_fees(conn):
    return {market: float(fee) for market, fee in conn.execute("SELECT market, seller_fee FROM market_fees")}


def clean_chunk(msg, fees):
    """Clean every item in this chunk's slice of the raw file."""
    if msg.get("source") != "skinport":
        raise BadChunk(f"unknown source {msg.get('source')}")
    items = load_file(msg["file"])[msg["start"]:msg["end"]]

    rows, skipped, bad = {}, 0, 0
    for raw in items:
        try:
            row = clean_skinport_item(raw, fees["skinport"])
        except SkipItem:
            skipped += 1
            continue
        except (BadItem, ValueError, TypeError):
            bad += 1
            continue
        # Remove duplicates: the same item twice in one chunk is kept once.
        rows[(row["market_hash_name"], row["version"])] = row

    if items and bad == len(items):
        raise BadChunk("every item in the chunk was invalid")
    return list(rows.values()), skipped, bad


def mark_batch(conn, msg, status, rows_written=None, error=None, new_attempt=False):
    """Create or update this chunk's row in the batches table."""
    conn.execute(
        """INSERT INTO batches (batch_id, source, file_path, status, attempts, rows_written, error)
           VALUES (%(id)s, %(source)s, %(file)s, %(status)s, %(attempts)s, %(rows)s, %(error)s)
           ON CONFLICT (batch_id) DO UPDATE SET
               status = EXCLUDED.status,
               attempts = batches.attempts + %(add)s,
               rows_written = EXCLUDED.rows_written,
               error = EXCLUDED.error,
               updated_at = now()""",
        {"id": msg["batch_id"], "source": msg["source"], "file": msg["file"], "status": status,
         "attempts": 1 if new_attempt else 0, "add": 1 if new_attempt else 0,
         "rows": rows_written, "error": error},
    )


def save_rows(conn, rows, msg):
    """Upsert items and prices. ON CONFLICT means running the same chunk twice
    updates the same rows instead of adding duplicates (idempotency)."""
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO items (market_hash_name, version, weapon, skin, wear, stattrak)
               VALUES (%(market_hash_name)s, %(version)s, %(weapon)s, %(skin)s, %(wear)s, %(stattrak)s)
               ON CONFLICT (market_hash_name, version) DO NOTHING""",
            rows,
        )
        cur.execute(
            """SELECT i.item_id, i.market_hash_name, i.version
               FROM items i
               JOIN unnest(%s::text[], %s::text[]) AS k(name, version)
                 ON i.market_hash_name = k.name AND i.version = k.version""",
            ([r["market_hash_name"] for r in rows], [r["version"] for r in rows]),
        )
        ids = {(name, version): item_id for item_id, name, version in cur.fetchall()}

        for row in rows:
            row["item_id"] = ids[(row["market_hash_name"], row["version"])]
            row["captured_at"] = msg["captured_at"]
            row["batch_id"] = msg["batch_id"]
        cur.executemany(
            """INSERT INTO prices (item_id, market, captured_at, lowest_usd, median_usd, net_usd, listings, batch_id)
               VALUES (%(item_id)s, 'skinport', %(captured_at)s, %(lowest_usd)s, %(median_usd)s,
                       %(net_usd)s, %(listings)s, %(batch_id)s)
               ON CONFLICT (item_id, market, captured_at) DO UPDATE SET
                   lowest_usd = EXCLUDED.lowest_usd,
                   median_usd = EXCLUDED.median_usd,
                   net_usd = EXCLUDED.net_usd,
                   listings = EXCLUDED.listings,
                   batch_id = EXCLUDED.batch_id""",
            rows,
        )


def process(msg):
    """Clean and store one chunk. Everything is written in ONE transaction:
    either all rows and the 'done' status are saved, or none of them are."""
    with psycopg.connect(config.DATABASE_URL, connect_timeout=3) as conn:
        mark_batch(conn, msg, "processing", new_attempt=True)
        conn.commit()

        fees = load_fees(conn)
        rows, skipped, bad = clean_chunk(msg, fees)
        if rows:
            save_rows(conn, rows, msg)
        mark_batch(conn, msg, "done", rows_written=len(rows))
        conn.commit()   # <- only after this line is the chunk safely stored
    return len(rows), skipped, bad


def record_failure(msg, error, final):
    """Best effort: note the error in the batches table."""
    try:
        with psycopg.connect(config.DATABASE_URL, connect_timeout=3) as conn:
            mark_batch(conn, msg, "failed" if final else "pending", error=str(error)[:500])
    except psycopg.OperationalError:
        pass


def handle_message(channel, method, properties, body):
    """Called by pika for every message this worker receives."""
    started = time.monotonic()
    try:
        msg = json.loads(body)
    except json.JSONDecodeError:
        print(f"[{WORKER_NAME}] unreadable message, sending to dead-letter queue")
        mq.publish_raw(channel, config.QUEUE_DEAD, body, properties.headers)
        channel.basic_ack(method.delivery_tag)
        return

    try:
        rows, skipped, bad = process(msg)
    except psycopg.OperationalError as error:
        # Database is down: not this chunk's fault. Put it back and wait.
        print(f"[{WORKER_NAME}] database unavailable, will retry {msg['batch_id']}: "
              f"{str(error).splitlines()[0]}")
        time.sleep(DB_RETRY_SECONDS)
        channel.basic_nack(method.delivery_tag, requeue=True)
        return
    except (BadChunk, KeyError, psycopg.DataError) as error:
        attempts = int((properties.headers or {}).get("x-attempts", 0)) + 1
        final = attempts >= MAX_ATTEMPTS
        target = config.QUEUE_DEAD if final else config.QUEUE_RAW
        print(f"[{WORKER_NAME}] {msg.get('batch_id')} failed (attempt {attempts}/{MAX_ATTEMPTS}): {error}"
              f"{' -> dead-letter queue' if final else ' -> retrying'}")
        record_failure(msg, error, final)
        mq.publish_raw(channel, target, body, {"x-attempts": attempts, "x-error": str(error)[:200]})
        channel.basic_ack(method.delivery_tag)   # the copy we just published replaces this one
        return

    channel.basic_ack(method.delivery_tag)   # ack only after the commit succeeded
    print(f"[{WORKER_NAME}] {msg['batch_id']}: {rows} rows saved, {skipped} skipped, "
          f"{bad} invalid ({time.monotonic() - started:.2f}s)")


def main():
    connection = mq.connect(retries=30)
    channel = connection.channel()
    mq.declare_queues(channel)
    channel.basic_qos(prefetch_count=1)   # one chunk at a time, so work spreads evenly
    channel.basic_consume(queue=config.QUEUE_RAW, on_message_callback=handle_message)
    print(f"[{WORKER_NAME}] waiting for chunks on '{config.QUEUE_RAW}'")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
