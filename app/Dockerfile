# One image for every Python service (ingestor, worker, api).
# Docker downloads and builds it once, which saves disk space.
FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY lootstock ./lootstock
