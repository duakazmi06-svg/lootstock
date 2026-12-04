"""All settings come from environment variables, set in docker-compose.yml."""
import os

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://lootstock:lootstock@localhost:5672/%2F")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://lootstock:lootstock@localhost:5432/lootstock")
STAGING_DIR = os.getenv("STAGING_DIR", "./staging")

SKINPORT_URL = "https://api.skinport.com/v1/items"
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "500"))   # items per queue message

QUEUE_RAW = "prices.raw"     # chunks waiting for a worker
QUEUE_DEAD = "prices.dead"   # chunks that failed 3 times (used from step 5)
