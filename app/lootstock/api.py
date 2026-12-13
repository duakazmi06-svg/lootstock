"""API: serves data to the LootStock page and pushes live updates over a WebSocket.

REST (the page asks once when it opens, and again after each update):
  GET /api/summary   headline numbers: items tracked, last update, alerts...
  GET /api/gaps      latest Steam vs Skinport prices, biggest gap after fees first
  GET /api/alerts    most recent gap and spike alerts
  GET /api/health    is the API able to reach Postgres and Redis?
  GET /api/steam     ask Steam for one item's price right now (via curl)

WebSocket:
  /ws   each open browser tab keeps one WebSocket. A background task listens to
        the Redis channel and pushes every "batch done" event to all of them,
        so the page updates instantly instead of polling.

Run it:  docker compose up -d api
"""
import asyncio
import json
import threading
import time
from contextlib import asynccontextmanager

import psycopg
import redis.asyncio as aioredis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from psycopg.rows import dict_row

from . import config
from .ingestor import steam_get


# ---------------------------------------------------------------- live updates

class Broadcaster:
    """Keeps the set of open WebSockets and sends each event to all of them."""

    def __init__(self):
        self.clients = set()

    async def send_all(self, text):
        for ws in list(self.clients):
            try:
                await ws.send_text(text)
            except Exception:              # tab closed mid-send
                self.clients.discard(ws)


broadcaster = Broadcaster()


async def listen_to_redis():
    """Subscribe to the Redis channel once and forward every event to the browsers.
    If Redis restarts, wait and subscribe again instead of crashing."""
    while True:
        try:
            client = aioredis.from_url(config.REDIS_URL)
            pubsub = client.pubsub()
            await pubsub.subscribe(config.EVENTS_CHANNEL)
            print("API: listening for live updates on Redis")
            async for message in pubsub.listen():
                if message["type"] == "message":
                    await broadcaster.send_all(message["data"].decode())
        except Exception as error:
            print(f"API: Redis unavailable ({error}), retrying in 3s")
            await asyncio.sleep(3)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(listen_to_redis())
    yield
    task.cancel()


app = FastAPI(title="LootStock API", lifespan=lifespan)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    broadcaster.clients.add(websocket)
    await websocket.send_text(json.dumps({"type": "hello", "clients": len(broadcaster.clients)}))
    try:
        while True:                       # wait until the browser closes the connection
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        broadcaster.clients.discard(websocket)


# ---------------------------------------------------------------- data

def query(sql, params=()):
    with psycopg.connect(config.DATABASE_URL, connect_timeout=3, row_factory=dict_row) as conn:
        return conn.execute(sql, params).fetchall()


@app.get("/api/health")
def health():
    status = {"database": "ok", "redis": "ok"}
    try:
        query("SELECT 1")
    except psycopg.OperationalError:
        status["database"] = "down"
    try:
        import redis
        redis.Redis.from_url(config.REDIS_URL, socket_connect_timeout=1).ping()
    except Exception:
        status["redis"] = "down"
    return status


@app.get("/api/summary")
def summary():
    return query(
        """SELECT
             (SELECT max(captured_at) FROM prices) AS last_update,
             (SELECT count(*) FROM prices WHERE market = 'skinport'
                AND captured_at = (SELECT max(captured_at) FROM prices WHERE market = 'skinport')) AS skinport_items,
             (SELECT count(*) FROM prices WHERE market = 'steam'
                AND captured_at = (SELECT max(captured_at) FROM prices WHERE market = 'steam')) AS steam_items,
             (SELECT count(*) FROM alerts WHERE created_at > now() - interval '1 hour') AS alerts_last_hour,
             (SELECT count(*) FROM batches WHERE status = 'done'
                AND updated_at > now() - interval '1 hour') AS batches_last_hour,
             (SELECT count(*) FROM batches WHERE status = 'failed') AS failed_batches"""
    )[0]


@app.get("/api/gaps")
def gaps(limit: int = 25):
    """Each watchlist item at the latest Steam snapshot, with both markets' prices.
    buy_skinport_pct: buy on Skinport, sell on Steam, profit after Steam's fee.
    buy_steam_pct:    buy on Steam, sell on Skinport, profit after Skinport's fee."""
    return query(
        """SELECT * FROM (
             SELECT i.market_hash_name AS item,
                    sk.lowest_usd AS skinport_price, sk.listings AS skinport_listings,
                    st.lowest_usd AS steam_price, st.volume_24h AS steam_sold_24h,
                    round((st.net_usd - sk.lowest_usd) / sk.lowest_usd * 100, 1) AS buy_skinport_pct,
                    round((sk.net_usd - st.lowest_usd) / st.lowest_usd * 100, 1) AS buy_steam_pct,
                    st.captured_at
             FROM prices st
             JOIN prices sk ON sk.item_id = st.item_id AND sk.market = 'skinport'
                           AND sk.captured_at = st.captured_at
             JOIN items i ON i.item_id = st.item_id
             WHERE st.market = 'steam'
               AND st.captured_at = (SELECT max(captured_at) FROM prices WHERE market = 'steam')
           ) g
           ORDER BY greatest(buy_skinport_pct, buy_steam_pct) DESC
           LIMIT %s""",
        (min(limit, 100),),
    )


@app.get("/api/alerts")
def alerts(limit: int = 20):
    return query(
        """SELECT i.market_hash_name AS item, a.type, a.value, a.created_at
           FROM alerts a JOIN items i USING (item_id)
           ORDER BY a.created_at DESC, a.value DESC
           LIMIT %s""",
        (min(limit, 100),),
    )


# ---------------------------------------------------------------- Steam, live

STEAM_MIN_GAP_SECONDS = 3     # our own limit, so nobody can spam Steam through this API
_steam_lock = threading.Lock()
_last_steam_call = 0.0


@app.get("/api/steam")
def steam_price(item: str = "AK-47 | Redline (Field-Tested)"):
    """Ask Steam for one item's price right now.

    Steam's market API blocks scripts such as Python's requests and Postman
    (it answers 429). Our pipeline gets around this by calling Steam with
    curl, so this endpoint does the same: Postman asks our API, our API asks
    Steam through curl, and Steam's answer comes back unchanged."""
    global _last_steam_call
    with _steam_lock:
        wait = STEAM_MIN_GAP_SECONDS - (time.monotonic() - _last_steam_call)
        if wait > 0:
            return JSONResponse(status_code=429, content={
                "error": f"Slow down: one Steam call every {STEAM_MIN_GAP_SECONDS}s. Try again in {wait:.1f}s."})
        _last_steam_call = time.monotonic()
        try:
            status, body = steam_get(item)
        except Exception as error:
            return JSONResponse(status_code=502, content={"error": f"Could not reach Steam: {error}"})

    try:
        steam_answer = json.loads(body)
    except ValueError:
        steam_answer = body
    result = {"item": item, "fetched_with": "curl", "steam_status": status, "steam_response": steam_answer}
    return JSONResponse(status_code=200 if status == 200 else 502, content=result)
