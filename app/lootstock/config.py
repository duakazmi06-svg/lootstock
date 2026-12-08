"""All settings come from environment variables, set in docker-compose.yml."""
import os

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://lootstock:lootstock@localhost:5672/%2F")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://lootstock:lootstock@localhost:5432/lootstock")
STAGING_DIR = os.getenv("STAGING_DIR", "./staging")

SKINPORT_URL = "https://api.skinport.com/v1/items"
STEAM_URL = "https://steamcommunity.com/market/priceoverview/"
STEAM_DELAY_SECONDS = float(os.getenv("STEAM_DELAY_SECONDS", "3"))  # pause between Steam calls
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "500"))   # items per queue message

QUEUE_RAW = "prices.raw"     # chunks waiting for a worker
QUEUE_DEAD = "prices.dead"   # chunks that failed 3 times

GAP_ALERT_PCT = float(os.getenv("GAP_ALERT_PCT", "5"))      # profit after fees that counts as a gap
SPIKE_ALERT_PCT = float(os.getenv("SPIKE_ALERT_PCT", "15"))  # price change in about an hour
TRADE_UTC_OFFSET_HOURS = 5   # CSV times without a timezone are Pakistan time (UTC+5)

SCHEDULE_MINUTES = int(os.getenv("SCHEDULE_MINUTES", "5"))     # how often the ingestor runs
INGESTOR_ARGS = os.getenv("INGESTOR_ARGS", "")                  # e.g. "--no-steam"
RAW_KEEP_HOURS = float(os.getenv("RAW_KEEP_HOURS", "3"))        # raw files older than this are deleted
PRICES_KEEP_HOURS = float(os.getenv("PRICES_KEEP_HOURS", "6"))  # price rows older than this are deleted

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
EVENTS_CHANNEL = "lootstock:updates"   # Redis pub/sub channel for live updates
