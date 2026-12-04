# One image for every Python service (ingestor, worker, api).
# Docker downloads and builds it once, which saves disk space.
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

# curl is used for Steam: Steam's bot protection blocks Python's HTTPS
# connections but accepts curl's.
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY lootstock ./lootstock
