"""Cleaning rules for one item. Pure functions with no database or queue,
so each rule is easy to test and explain."""
import re

WEARS = ("Factory New", "Minimal Wear", "Field-Tested", "Well-Worn", "Battle-Scarred")
WEAR_AT_END = re.compile(r"\s*\((" + "|".join(WEARS) + r")\)$")

MAX_PRICE_USD = 100_000   # anything above this is treated as bad data


class SkipItem(Exception):
    """The item is valid data but not worth storing (e.g. nothing listed)."""


class BadItem(Exception):
    """The item breaks a rule, e.g. an impossible price."""


def clean_name(name):
    """Trim and collapse repeated spaces so the same item always has the same name."""
    if not isinstance(name, str) or not name.strip():
        raise BadItem("missing name")
    return " ".join(name.split())


def parse_name(name):
    """Split a market name into its parts.

    'StatTrak™ AK-47 | Redline (Field-Tested)'
        -> weapon 'AK-47', skin 'Redline', wear 'Field-Tested', stattrak True
    'Sticker | Ultra Fruity (Holo)'
        -> weapon 'Sticker', skin 'Ultra Fruity (Holo)', no wear
    'Stockholm 2021 Viewer Pass'
        -> no parts (cases, passes and packages have no ' | ')
    """
    stattrak = "StatTrak™" in name
    core = name.replace("★", "").replace("StatTrak™", "").replace("Souvenir ", "").strip()

    wear = None
    match = WEAR_AT_END.search(core)
    if match:
        wear = match.group(1)
        core = core[: match.start()]

    weapon = skin = None
    if " | " in core:
        weapon, skin = (part.strip() for part in core.split(" | ", 1))

    return {"weapon": weapon, "skin": skin, "wear": wear, "stattrak": stattrak}


def clean_price(value):
    """Turn a price into a number of US dollars.
    Accepts numbers (Skinport) and text like '$1,234.56' (Steam, from step 4)."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.replace("$", "").replace(",", "").strip()
        if not value:
            return None
    price = round(float(value), 2)
    if price <= 0 or price > MAX_PRICE_USD:
        raise BadItem(f"impossible price {price}")
    return price


def clean_skinport_item(raw, fee):
    """Turn one raw Skinport item into one clean row, or raise SkipItem / BadItem."""
    if raw.get("currency") != "USD":
        raise BadItem(f"unexpected currency {raw.get('currency')}")
    if not raw.get("quantity") or raw.get("min_price") is None:
        raise SkipItem("nothing listed")

    name = clean_name(raw.get("market_hash_name"))
    lowest = clean_price(raw.get("min_price"))
    return {
        "market_hash_name": name,
        "version": (raw.get("version") or "").strip(),
        **parse_name(name),
        "lowest_usd": lowest,
        "median_usd": clean_price(raw.get("median_price")),
        "net_usd": round(lowest * (1 - fee), 2),   # what a seller actually receives
        "listings": int(raw["quantity"]),
    }
