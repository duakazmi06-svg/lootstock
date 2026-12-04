# LootStock

A live data pipeline that tracks Counter-Strike 2 skin prices on Skinport and Steam,
cleans them with a pool of workers, stores them in PostgreSQL and streams price gaps
to a dashboard.

## Run it

Requirements: Docker Desktop.

```
docker compose up -d
docker compose ps
docker compose run --rm ingestor
```

- RabbitMQ UI: http://localhost:15672 (lootstock / lootstock)
- Database: `docker compose exec postgres psql -U lootstock -d lootstock`

## Progress

- [x] Step 1: PostgreSQL + RabbitMQ with the database schema
- [x] Step 2: Ingestor (Skinport -> staging -> queue)
- [ ] Step 3: Worker (clean -> upsert -> ack)
- [ ] Step 4: Steam watchlist + CSV inbox
- [ ] Step 5: Scaling to 4 workers, retries, dead-letter queue
- [ ] Step 6: Redis + FastAPI WebSocket + dashboard
- [ ] Step 7: Prometheus + Grafana
- [ ] Step 8: Viva demo scripts
