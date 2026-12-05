"""Scheduler: runs the ingestor every 5 minutes, like a cron job ("*/5 * * * *").

Each run starts the ingestor as a separate program that collects, queues and
exits, exactly as if cron had started it. The scheduler waits until the next
5-minute mark on the clock (10:00, 10:05, 10:10...), so every run lands in
its own slot.

After each run it applies the retention policy, so a laptop running this all
day doesn't fill up:
  - raw files in staging/raw older than RAW_KEEP_HOURS are deleted
  - price rows older than PRICES_KEEP_HOURS are deleted

Run it:  docker compose up -d scheduler
"""
import shlex
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg

from . import config


def seconds_until_next_run(now=None):
    """Seconds until the next multiple of SCHEDULE_MINUTES on the clock."""
    now = now or datetime.now(timezone.utc)
    step = config.SCHEDULE_MINUTES * 60
    elapsed = (now.minute * 60 + now.second + now.microsecond / 1e6) % step
    return step - elapsed


def run_ingestor():
    """Start the ingestor as its own process and wait for it to finish.
    It may take at most 4 minutes, so two runs can never overlap."""
    command = [sys.executable, "-m", "lootstock.ingestor", *shlex.split(config.INGESTOR_ARGS)]
    try:
        result = subprocess.run(command, timeout=config.SCHEDULE_MINUTES * 60 - 60)        result = subprocess.run(command, timeout=config.SCHEDULE_MINUTES * 60 - 20)
        return result.returncode
    except subprocess.TimeoutExpired:
        print("Scheduler: ingestor took too long and was stopped")
        return -1


def delete_old_raw_files(now=None):
    """Delete raw files older than RAW_KEEP_HOURS. Samples and the inbox are never touched."""
    cutoff = (now or datetime.now(timezone.utc)) - timedelta(hours=config.RAW_KEEP_HOURS)
    removed = 0
    for path in (Path(config.STAGING_DIR) / "raw").rglob("*"):
        if path.is_file() and datetime.fromtimestamp(path.stat().st_mtime, timezone.utc) < cutoff:
            path.unlink()
            removed += 1
    for folder in (Path(config.STAGING_DIR) / "raw").glob("*"):
        if folder.is_dir() and not any(folder.iterdir()):
            folder.rmdir()
    return removed


def delete_old_prices():
    """Delete price rows older than PRICES_KEEP_HOURS. Alerts and trades are kept."""
    try:
        with psycopg.connect(config.DATABASE_URL, connect_timeout=3) as conn:
            return conn.execute(
                "DELETE FROM prices WHERE captured_at < now() - make_interval(secs => %s)",
                (config.PRICES_KEEP_HOURS * 3600,),
            ).rowcount
    except psycopg.OperationalError:
        print("Scheduler: database unavailable, skipping price cleanup this time")
        return 0


def main():
    print(f"Scheduler: running the ingestor every {config.SCHEDULE_MINUTES} minutes"
          f"{f' with {config.INGESTOR_ARGS}' if config.INGESTOR_ARGS else ''}")
    while True:
        wait = seconds_until_next_run()
        next_run = datetime.now(timezone.utc) + timedelta(seconds=wait)
        print(f"Scheduler: next run at {next_run:%H:%M} UTC (in {wait:.0f}s)")
        time.sleep(wait + 1)   # +1s so the run lands safely inside the new slot

        started = time.monotonic()
        code = run_ingestor()
        files = delete_old_raw_files()
        rows = delete_old_prices()
        print(f"Scheduler: run finished with code {code} in {time.monotonic() - started:.0f}s; "
              f"cleanup removed {files} old raw files and {rows} old price rows")


if __name__ == "__main__":
    sys.exit(main())
