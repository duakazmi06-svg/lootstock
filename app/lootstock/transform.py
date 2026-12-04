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


def check_price(price):
    """Reject prices that can't be real."""
    price = round(float(price), 2)
    if price <= 0 or price > MAX_PRICE_USD:
        raise BadItem(f"impossible price {price}")
    return price


def clean_price(value):
    """Turn a price into a number of US dollars.
    Accepts numbers (Skinport) and text like '$1,234.56' (Steam)."""
    if value is None:
        return None
    if isinstance(value, str):
        value = value.replace("$", "").replace("USD", "").replace(",", "").strip()
        if not value:
            return None
    return check_price(value)


def parse_amount(text):
    """Read an amount written in any common style:
    '27.50', '27,50', '$1,234.56', '1.234,56', '€27,50', '12 USD' -> a float.
    Whichever of '.' or ',' comes last is the decimal point."""
    digits = re.sub(r"[^0-9.,-]", "", str(text))
    if not digits or digits in "-.,":
        raise BadItem(f"no amount in {text!r}")
    if "," in digits and "." in digits:
        if digits.rfind(",") > digits.rfind("."):          # 1.234,56
            digits = digits.replace(".", "").replace(",", ".")
        else:                                              # 1,234.56
            digits = digits.replace(",", "")
    elif "," in digits:
        if re.search(r",\d{1,2}$", digits):                # 27,50
            digits = digits.replace(",", ".")
        else:                                              # 1,234
            digits = digits.replace(",", "")
    return float(digits)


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


def clean_steam_item(name, body, fee):
    """Turn one Steam priceoverview answer into one clean row.
    Steam answers with text prices: {"success": true, "lowest_price": "$33.10",
    "volume": "1,284", "median_price": "$32.75"}."""
    if not body or not body.get("success"):
        raise BadItem("Steam did not return a price")
    lowest = clean_price(body.get("lowest_price"))
    if lowest is None:
        raise SkipItem("nothing listed on Steam")
    volume = body.get("volume")
    name = clean_name(name)
    return {
        "market_hash_name": name,
        "version": "",
        **parse_name(name),
        "lowest_usd": lowest,
        "median_usd": clean_price(body.get("median_price")),
        "net_usd": round(lowest * (1 - fee), 2),
        "listings": None,                     # Steam doesn't say how many are listed
        "volume_24h": int(str(volume).replace(",", "")) if volume else None,
    }


# ---------- CSV trades (deliberately messy files from the inbox) ----------

WEAR_SHORT = {"fn": "factory new", "mw": "minimal wear", "ft": "field-tested",
              "ww": "well-worn", "bs": "battle-scarred"}
CURRENCY_SIGNS = {"€": "EUR", "$": "USD", "£": "GBP", "RS": "PKR"}
DATE_FORMATS = ("%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S",
                "%d/%m/%Y %H:%M", "%d-%m-%Y %H:%M", "%d/%m/%Y")


def name_key(name):
    """A loose version of an item name used to match typed names to real items:
    lowercase, no ★ or ™, single spaces, wear abbreviations written out.
    'st ak-47 | redline (FT)' and 'StatTrak™ AK-47 | Redline (Field-Tested)'
    give the same key."""
    key = " ".join(str(name).replace("★", "").replace("™", "").lower().split())
    key = re.sub(r"^st ", "stattrak ", key)
    key = re.sub(r"\((fn|mw|ft|ww|bs)\)$", lambda m: f"({WEAR_SHORT[m.group(1)]})", key)
    return key


def clean_side(value):
    side = str(value or "").strip().lower()
    if side in ("buy", "b", "bought"):
        return "BUY"
    if side in ("sell", "s", "sold"):
        return "SELL"
    raise BadItem(f"unknown side {value!r}")


def clean_currency(currency, price_text):
    code = str(currency or "").strip().upper()
    if code:
        return code
    for sign, guessed in CURRENCY_SIGNS.items():      # no currency column? look at the price
        if sign in str(price_text).upper():
            return guessed
    raise BadItem("no currency")


def clean_time(text):
    """Read a date in any of the formats people type. Times without a timezone
    are taken as Pakistan time and converted to UTC."""
    from datetime import datetime, timedelta, timezone
    text = str(text or "").strip()
    for fmt in DATE_FORMATS:
        try:
            parsed = datetime.strptime(text, fmt)
            local = timezone(timedelta(hours=5))
            return parsed.replace(tzinfo=local).astimezone(timezone.utc)
        except ValueError:
            continue
    try:
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone(timedelta(hours=5)))
        return parsed.astimezone(timezone.utc)
    except ValueError:
        raise BadItem(f"unreadable date {text!r}")


def clean_trade(raw, fx_rates):
    """Turn one CSV row into a clean trade (item still matched later by name_key)."""
    trade_id = str(raw.get("trade_id") or "").strip().upper()
    if not trade_id:
        raise BadItem("missing trade_id")
    price_text = raw.get("price")
    currency = clean_currency(raw.get("currency"), price_text)
    if currency not in fx_rates:
        raise BadItem(f"unknown currency {currency}")
    price_usd = check_price(parse_amount(price_text) * fx_rates[currency])
    return {
        "trade_id": trade_id,
        "key": name_key(raw.get("item") or ""),
        "side": clean_side(raw.get("side")),
        "price_usd": price_usd,
        "traded_at": clean_time(raw.get("traded_at")),
    }
