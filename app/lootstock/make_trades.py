"""Make a fake trade file in staging/inbox/ with deliberate mistakes, so the
cleaning step has something real to fix. Each run makes a new file.

Run it:  docker compose run --rm make-trades
"""
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

from . import config
from .ingestor import load_watchlist

WEAR_SHORT = {"Factory New": "FN", "Minimal Wear": "MW", "Field-Tested": "FT",
              "Well-Worn": "WW", "Battle-Scarred": "BS"}


def messy_name(name):
    """Write an item name the way a person might type it."""
    style = random.choice(["exact", "lower", "short wear", "no star", "spaces"])
    if style == "lower":
        return name.lower()
    if style == "short wear":
        for long, short in WEAR_SHORT.items():
            name = name.replace(f"({long})", f"({short})")
        return name
    if style == "no star":
        return name.replace("★ ", "")
    if style == "spaces":
        return "  " + name.replace(" | ", "  |  ") + " "
    return name


def messy_price(usd):
    """The same price written in different currencies and styles."""
    style = random.choice(["usd", "usd sign", "eur comma", "pkr"])
    if style == "usd":
        return f"{usd:.2f}", "USD"
    if style == "usd sign":
        return f"${usd:,.2f}", ""                       # currency only in the symbol
    if style == "eur comma":
        return f"€{usd / 1.08:.2f}".replace(".", ","), "EUR"
    return f"{usd / 0.0036:,.0f}", "PKR"


def messy_time(when):
    return random.choice([when.strftime("%Y-%m-%dT%H:%M"), when.strftime("%d/%m/%Y %H:%M"),
                          when.strftime("%Y-%m-%d %H:%M:%S")])


def main():
    names = load_watchlist()
    now = datetime.now()
    rows = []
    for n in range(1, 26):
        name = random.choice(names)
        price, currency = messy_price(round(random.uniform(1, 400), 2))
        rows.append({
            "trade_id": f"T-{now:%m%d%H%M}-{n:02d}",
            "item": messy_name(name),
            "side": random.choice(["BUY", "buy", "Sell", "s", "B"]),
            "price": price,
            "currency": currency,
            "traded_at": messy_time(now - timedelta(minutes=random.randint(5, 3000))),
        })

    # Deliberate problems the worker must catch:
    rows.append(dict(rows[0]))                                        # exact duplicate
    rows.append({**rows[1], "trade_id": f"T-{now:%m%d%H%M}-90", "price": ""})          # missing price
    rows.append({**rows[2], "trade_id": f"T-{now:%m%d%H%M}-91", "item": "AK-47 | Made Up Skin (FT)"})  # unknown item
    rows.append({**rows[3], "trade_id": f"T-{now:%m%d%H%M}-92", "traded_at": "yesterday"})  # bad date
    rows.append({**rows[4], "trade_id": f"T-{now:%m%d%H%M}-93", "price": "-5", "currency": "USD"})  # impossible
    random.shuffle(rows)

    inbox = Path(config.STAGING_DIR) / "inbox"
    inbox.mkdir(parents=True, exist_ok=True)
    path = inbox / f"trades_{now:%Y%m%d_%H%M%S}.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["trade_id", "item", "side", "price", "currency", "traded_at"])
        writer.writeheader()
        writer.writerows(rows)
    print(f"Wrote {len(rows)} rows (5 with deliberate problems) to staging/inbox/{path.name}")


if __name__ == "__main__":
    main()
