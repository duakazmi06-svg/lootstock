"""Worker: take one batch from the queue, clean it, save it, then ack.

Several identical workers can run at once; RabbitMQ gives each batch to exactly one.

Rules:
- Ack only AFTER the database commit. If the worker dies before that,
  RabbitMQ hands the batch to another worker, so nothing is lost.
- A batch with bad data is retried up to 3 times, then sent to the dead-letter queue.
- If the database is down, that is not the batch's fault: wait and try again
  without counting it as a failed attempt.

Run it:  docker compose up -d worker
"""
import csv
import io
import json
import socket
import sys
import time
from functools import lru_cache
from pathlib import Path

import psycopg

from . import config, events, mq
from .transform import BadItem, SkipItem, clean_skinport_item, clean_steam_item, clean_trade, name_key

MAX_ATTEMPTS = 3
DB_RETRY_SECONDS = 5
WORKER_NAME = socket.gethostname()   # each container has its own name


class BadChunk(Exception):
    """The batch itself can't be processed (missing file, broken JSON...)."""


# ---------- reading raw files ----------

@lru_cache(maxsize=2)
def read_raw(relative_path):
    """Read a raw file from staging. Cached, because the ~76 chunks of one
    Skinport snapshot all point to the same file and it only needs reading once."""
    try:
        return (Path(config.STAGING_DIR) / relative_path).read_bytes()
    except FileNotFoundError:
        raise BadChunk(f"raw file missing: {relative_path}")


@lru_cache(maxsize=2)
def read_json(relative_path):
    try:
        return json.loads(read_raw(relative_path))
    except json.JSONDecodeError as error:
        raise BadChunk(f"raw file is not valid JSON: {error}")


def read_csv_rows(relative_path):
    text = read_raw(relative_path).decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or "trade_id" not in [f.strip().lower() for f in reader.fieldnames]:
        raise BadChunk("CSV has no trade_id column")
    return [{(k or "").strip().lower(): v for k, v in row.items()} for row in reader]


def load_table(conn, sql):
    return {key: float(value) for key, value in conn.execute(sql)}


# ---------- cleaning one batch ----------

def clean_items(raw_items, clean_one):
    """Clean every item; skipped and invalid items are counted, not stored."""
    rows, skipped, bad = {}, 0, 0
    for raw in raw_items:
        try:
            row = clean_one(raw)
        except SkipItem:
            skipped += 1
            continue
        except (BadItem, ValueError, TypeError, AttributeError):
            bad += 1
            continue
        rows[(row["market_hash_name"], row["version"])] = row   # duplicates kept once
    if raw_items and bad == len(raw_items):
        raise BadChunk("every item in the batch was invalid")
    return list(rows.values()), skipped, bad


def clean_market_batch(msg, fees):
    """Skinport chunk or Steam batch -> clean price rows for one market."""
    if msg["source"] == "skinport":
        items = read_json(msg["file"])[msg["start"]:msg["end"]]
        rows, skipped, bad = clean_items(items, lambda raw: clean_skinport_item(raw, fees["skinport"]))
    else:
        answers = read_json(msg["file"])["results"][msg["start"]:msg["end"]]

        def clean_answer(answer):
            if answer.get("http_status") != 200 or not answer.get("body"):
                raise BadItem(f"Steam answered {answer.get('http_status')}")
            return clean_steam_item(answer["market_hash_name"], json.loads(answer["body"]), fees["steam"])
        rows, skipped, bad = clean_items(answers, clean_answer)
    return rows, skipped, bad


# ---------- saving ----------

def mark_batch(conn, msg, status, rows_written=None, error=None, new_attempt=False):
    """Create or update this batch's row in the batches table."""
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


def save_prices(conn, rows, msg, market):
    """Upsert items and prices. ON CONFLICT means running the same batch twice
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
            row.update(item_id=ids[(row["market_hash_name"], row["version"])], market=market,
                       captured_at=msg["captured_at"], batch_id=msg["batch_id"])
            row.setdefault("volume_24h", None)
        cur.executemany(
            """INSERT INTO prices (item_id, market, captured_at, lowest_usd, median_usd, net_usd,
                                   listings, volume_24h, batch_id)
               VALUES (%(item_id)s, %(market)s, %(captured_at)s, %(lowest_usd)s, %(median_usd)s,
                       %(net_usd)s, %(listings)s, %(volume_24h)s, %(batch_id)s)
               ON CONFLICT (item_id, market, captured_at) DO UPDATE SET
                   lowest_usd = EXCLUDED.lowest_usd,
                   median_usd = EXCLUDED.median_usd,
                   net_usd = EXCLUDED.net_usd,
                   listings = EXCLUDED.listings,
                   volume_24h = EXCLUDED.volume_24h,
                   batch_id = EXCLUDED.batch_id""",
            rows,
        )
    return [row["item_id"] for row in rows]


# An item is "liquid" (worth alerting on) if Skinport has at least 5 listings
# or Steam sold at least 10 in the last 24 hours. One odd listing can fake a big gap.
LIQUID = """((%(p)s.market = 'skinport' AND %(p)s.listings >= 5)
          OR (%(p)s.market = 'steam' AND %(p)s.volume_24h >= 10))"""


def detect_alerts(conn, item_ids, captured_at):
    """Create alerts for the items in this batch. Runs after every batch, so
    whichever market's batch arrives second creates the gap alert.

    gap:   buy at the lowest price on one market, sell on the other; the profit
           after the seller fee is at least GAP_ALERT_PCT %.
    spike: the price moved at least SPIKE_ALERT_PCT % since about an hour ago.
    At most one alert per item, type and hour (the alerts table's key)."""
    params = {"ids": item_ids, "t": captured_at,
              "gap": config.GAP_ALERT_PCT, "spike": config.SPIKE_ALERT_PCT}
    gaps = conn.execute(
        f"""INSERT INTO alerts (item_id, type, value, window_start)
            SELECT buy.item_id, 'gap',
                   round((sell.net_usd - buy.lowest_usd) / buy.lowest_usd * 100, 2),
                   date_trunc('hour', buy.captured_at)
            FROM prices buy
            JOIN prices sell ON sell.item_id = buy.item_id
                            AND sell.captured_at = buy.captured_at
                            AND sell.market <> buy.market
            WHERE buy.item_id = ANY(%(ids)s) AND buy.captured_at = %(t)s
              AND (sell.net_usd - buy.lowest_usd) / buy.lowest_usd * 100 >= %(gap)s
              AND {LIQUID % {'p': 'buy'}} AND {LIQUID % {'p': 'sell'}}
            ON CONFLICT (item_id, type, window_start) DO UPDATE SET value = EXCLUDED.value""",
        params,
    ).rowcount
    spikes = conn.execute(
        f"""INSERT INTO alerts (item_id, type, value, window_start)
            SELECT now_p.item_id, 'spike',
                   round((now_p.lowest_usd - before.lowest_usd) / before.lowest_usd * 100, 2),
                   date_trunc('hour', now_p.captured_at)
            FROM prices now_p
            JOIN LATERAL (
                SELECT lowest_usd FROM prices old
                WHERE old.item_id = now_p.item_id AND old.market = now_p.market
                  AND old.captured_at BETWEEN now_p.captured_at - interval '65 minutes'
                                          AND now_p.captured_at - interval '55 minutes'
                ORDER BY old.captured_at DESC LIMIT 1
            ) before ON true
            WHERE now_p.item_id = ANY(%(ids)s) AND now_p.captured_at = %(t)s
              AND abs(now_p.lowest_usd - before.lowest_usd) / before.lowest_usd * 100 >= %(spike)s
              AND {LIQUID % {'p': 'now_p'}}
            ON CONFLICT (item_id, type, window_start) DO UPDATE SET value = EXCLUDED.value""",
        params,
    ).rowcount
    return gaps + spikes


def save_trades(conn, msg):
    """CSV batch -> trades. Typed item names are matched to known items loosely
    (case, ★, ™ and wear abbreviations ignored); unknown items are invalid rows."""
    fx_rates = load_table(conn, "SELECT currency, usd_per_unit FROM fx_rates")
    raw_rows = read_csv_rows(msg["file"])
    trades, bad = {}, 0
    for raw in raw_rows:
        try:
            trade = clean_trade(raw, fx_rates)
        except (BadItem, ValueError, TypeError):
            bad += 1
            continue
        trades[trade["trade_id"]] = trade          # same trade_id twice -> kept once

    known = {}
    if trades:
        rows = conn.execute("SELECT item_id, market_hash_name FROM items WHERE version = ''").fetchall()
        known = {name_key(name): item_id for item_id, name in rows}
    clean = []
    for trade in trades.values():
        if trade["key"] not in known:
            bad += 1
            continue
        clean.append({**trade, "item_id": known[trade["key"]], "batch_id": msg["batch_id"]})

    if raw_rows and not clean:
        raise BadChunk("no valid trades in the file")
    conn.cursor().executemany(
        """INSERT INTO trades (trade_id, item_id, side, price_usd, traded_at, batch_id)
           VALUES (%(trade_id)s, %(item_id)s, %(side)s, %(price_usd)s, %(traded_at)s, %(batch_id)s)
           ON CONFLICT (trade_id) DO UPDATE SET
               item_id = EXCLUDED.item_id, side = EXCLUDED.side, price_usd = EXCLUDED.price_usd,
               traded_at = EXCLUDED.traded_at, batch_id = EXCLUDED.batch_id""",
        clean,
    )
    return len(clean), len(raw_rows) - len(clean) - bad, bad


def process(msg):
    """Clean and store one batch. Everything is written in ONE transaction:
    either all rows and the 'done' status are saved, or none of them are."""
    if msg.get("source") not in ("skinport", "steam", "csv"):
        raise BadChunk(f"unknown source {msg.get('source')}")
    with psycopg.connect(config.DATABASE_URL, connect_timeout=3) as conn:
        mark_batch(conn, msg, "processing", new_attempt=True)
        conn.commit()

        alerts = 0
        if msg["source"] == "csv":
            saved, skipped, bad = save_trades(conn, msg)
        else:
            fees = load_table(conn, "SELECT market, seller_fee FROM market_fees")
            rows, skipped, bad = clean_market_batch(msg, fees)
            saved = len(rows)
            if rows:
                item_ids = save_prices(conn, rows, msg, msg["source"])
                alerts = detect_alerts(conn, item_ids, msg["captured_at"])
        mark_batch(conn, msg, "done", rows_written=saved)
        conn.commit()   # <- only after this line is the batch safely stored
    return saved, skipped, bad, alerts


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
        saved, skipped, bad, alerts = process(msg)
    except psycopg.OperationalError as error:
        # Database is down: not this batch's fault. Put it back and wait.
        print(f"[{WORKER_NAME}] database unavailable, will retry {msg.get('batch_id')}: "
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
    events.publish({"type": "batch_done", "batch_id": msg["batch_id"], "source": msg["source"],
                    "saved": saved, "alerts": alerts, "captured_at": msg["captured_at"],
                    "worker": WORKER_NAME, "seconds": round(time.monotonic() - started, 2)})
    print(f"[{WORKER_NAME}] {msg['batch_id']}: {saved} saved, {skipped} skipped, {bad} invalid"
          f"{f', {alerts} alerts' if alerts else ''} ({time.monotonic() - started:.2f}s)")


def main():
    connection = mq.connect(retries=30)
    channel = connection.channel()
    mq.declare_queues(channel)
    channel.basic_qos(prefetch_count=1)   # one batch at a time, so work spreads evenly
    channel.basic_consume(queue=config.QUEUE_RAW, on_message_callback=handle_message)
    print(f"[{WORKER_NAME}] waiting for batches on '{config.QUEUE_RAW}'")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        channel.stop_consuming()
    finally:
        connection.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
