#!/usr/bin/env python3
"""
Restaurant Intelligence Pipeline
=================================
Autonomous pipeline for restaurant lead enrichment and sales outreach generation.

Folder layout:
  ./
  ├── pipeline.py                ← this file
  ├── google_places_cache.json   ← Google API cache (auto-managed)
  ├── input/                     ← drop CSV files here
  └── output/                    ← XLSX results written here

Usage:
  python3 pipeline.py                      # picks latest CSV in input/
  python3 pipeline.py input/filename.csv   # explicit file

Input CSV columns required:  Restaurant Name  |  Phone  |  Address
  Address can be split across Street / State / Zip columns — auto-detected.
  Phone falls back to Google Places API if column is missing or blank.

Environment variables:
  GOOGLE_API_KEY          — Google Places API key (required)
  SCRAPE_CONCURRENCY      — parallel browser tabs (default: 2, max: 4)

Pipeline:
  1. Google Places lookup  (cached — zero API cost on repeat restaurants)
  2. Playwright scrape     (always fresh per run — headless Chromium, stealth mode)
  3. ICP scoring           (post-scrape override: steakhouse cleared if online ordering found)
  4. Email pitch           (rule-based, deterministic — zero LLM API calls)
  5. XLSX output           (blue header, alternating rows, freeze pane, clickable hyperlinks)
"""

import asyncio
import csv
import hashlib
import json
import os
import random
import re
import sys
import time
from datetime import datetime
from urllib.parse import urlparse, unquote

import httpx
import requests
from playwright.async_api import async_playwright, TimeoutError as PWTimeout

try:
    from playwright_stealth import stealth_async
    STEALTH_AVAILABLE = True
except ImportError:
    STEALTH_AVAILABLE = False
    print("⚠  playwright-stealth not installed — running without stealth")

# ── CONFIG ────────────────────────────────────────────────────────────────────
BASE_DIR          = os.path.dirname(os.path.abspath(__file__))
INPUT_DIR         = os.path.join(BASE_DIR, "input")
OUTPUT_DIR        = os.path.join(BASE_DIR, "output")
GOOGLE_CACHE_FILE = os.path.join(BASE_DIR, "google_places_cache.json")

API_KEY = (os.environ.get("GOOGLE_API_KEY") or "").strip()
GOOGLE_COST_PER_CALL = 0.017   # USD per new Google Places API call (Text Search, Advanced)

# Concurrency impacts stability and memory usage. Keep it configurable for safer multi-user operation.
try:
    CONCURRENCY = int(os.environ.get("SCRAPE_CONCURRENCY", "2") or "2")
except Exception:
    CONCURRENCY = 2
CONCURRENCY = max(1, min(4, CONCURRENCY))
NAV_TIMEOUT_MS    = 60_000
HOP_TIMEOUT_MS    = 25_000
SETTLE_MS         = 2_000
PAGE_SETTLE_MS    = 1_200
HOP_SETTLE_MS     = 1_500
MAX_SITE_PAGES    = 5
MAX_ORDER_HOPS    = 8
MAX_RETRIES       = 2
PRECHECK_TIMEOUT  = 8
API_DELAY         = 0.3   # seconds between Google API calls

DESKTOP_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
MOBILE_UA = (
    "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
    "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1"
)

# ── GOOGLE FIELD MASK ─────────────────────────────────────────────────────────
FIELD_MASK = ",".join([
    "places.businessStatus",
    "places.displayName",
    "places.googleMapsUri",
    "places.websiteUri",
    "places.nationalPhoneNumber",
    "places.formattedAddress",
    "places.primaryType",
    "places.types",
    "places.dineIn",
])

# ── OUTPUT COLUMNS (exact order, 21 cols) ─────────────────────────────────────
OUTPUT_COLS = [
    "Operational Status",   # 1
    "ICP Flag",             # 2
    "Restaurant Name",      # 3
    "Google Page",          # 4  ← hyperlink
    "Website",              # 5  ← hyperlink
    "Phone",                # 6
    "Order Button Found",   # 7
    "Ordering Mode",        # 8
    "Online Ordering",      # 9
    "Ordering Platform",    # 10
    "Outbound Ordering Links", # 11
    "Mentions Platforms",   # 12
    "POS Ordering",         # 13
    "Offers Catering",      # 14
    "Catering Method",      # 15
    "Email Pitch",          # 16
    "Address",              # 17
    "Cuisine",              # 18
    "Website_URL",          # 19  ← raw URL
    "Google_Page_URL",      # 20  ← raw URL
    "Dine-In",              # 21
]

# Feature flags (keep pipeline fast + deterministic)
SKIP_EMAIL_PITCH = (os.environ.get("CHOWNOW_PIPELINE_SKIP_EMAIL_PITCH", "0") or "0").strip() in {"1", "true", "yes", "on"}

# ── ICP FLAGS (from Google types) ─────────────────────────────────────────────
# meal_takeaway is intentionally EXCLUDED per spec (counter service = good prospect)
ICP_TYPES = {
    "fine_dining_restaurant":  "Fine Dining",
    "steak_house":             "Steakhouse",
    "lodging":                 "Hotel/Lodging",
    "hotel":                   "Hotel",
    "motel":                   "Motel",
    "resort_hotel":            "Resort Hotel",
    "buffet_restaurant":       "Buffet",
    "gas_station":             "Gas Station",
    "convenience_store":       "Convenience Store",
    "grocery_store":           "Grocery Store",
    "supermarket":             "Supermarket",
    "liquor_store":            "Liquor Store",
    "night_club":              "Night Club",
    "casino":                  "Casino",
    "bowling_alley":           "Bowling Alley",
    "event_venue":             "Event Venue",
    "performing_arts_theater": "Performing Arts",
    "concert_hall":            "Concert Hall",
    "convention_center":       "Convention Center",
    "meal_delivery":           "Ghost Kitchen / Delivery Only",
}

# ── SCRAPE ICP SIGNALS ────────────────────────────────────────────────────────
# Keywords that CONFIRM a Google ICP type from site text.
# If a type has entries here it can be cleared by the scrape; if absent, Google wins.
SCRAPE_ICP_SIGNALS = {
    "Night Club": [
        "nightclub", "night club", "bottle service", "vip table", "vip lounge",
        "dance floor", "nightlife", "dj set", "dj night", "club night",
        "cover charge", "club admission",
    ],
    "Fine Dining": [
        "prix fixe", "tasting menu", "jacket required", "dress code",
        "white tablecloth", "sommelier", "michelin", "fine dining", "formal attire",
    ],
    "Hotel/Lodging": [
        "check-in", "check-out", "room service", "hotel rooms", "suites",
        "accommodations", "overnight stay", "bed and breakfast",
    ],
    "Hotel": [
        "check-in", "check-out", "room service", "hotel rooms", "suites",
        "accommodations", "overnight stay",
    ],
    "Motel": [
        "motel", "check-in", "check-out", "rooms available", "overnight",
    ],
    "Resort Hotel": [
        "resort", "spa", "check-in", "check-out", "suites", "accommodations",
    ],
    "Buffet": [
        "buffet", "all you can eat", "all-you-can-eat", "unlimited plates",
    ],
    "Event Venue": [
        "event space rental", "venue rental", "banquet hall",
        "private event venue", "wedding venue", "event center", "conference room rental",
    ],
    "Casino": [
        "casino", "gaming floor", "slot machine", "poker room",
        "table games", "blackjack", "roulette",
    ],
    "Ghost Kitchen / Delivery Only": [
        "delivery only", "no dine-in", "ghost kitchen", "virtual kitchen", "cloud kitchen",
    ],
}

# Restaurant-confirming signals — site clearly functions as a restaurant.
# >= SCRAPE_RESTAURANT_MIN matches → treat as restaurant, override bad Google types.
SCRAPE_RESTAURANT_SIGNALS = [
    "our menu", "view menu", "food menu", "dinner menu", "lunch menu",
    "breakfast menu", "appetizers", "entrees", "desserts", "daily specials",
    "catering", "dine-in", "dine in", "takeout", "take out",
    "delivery", "online ordering", "order online", "order now",
    "restaurant", "cuisine", "our kitchen", "our chef",
]
SCRAPE_RESTAURANT_MIN = 3  # minimum hits to consider site "clearly a restaurant"

# ── CUISINE MAP ───────────────────────────────────────────────────────────────
CUISINE_MAP = {
    "american_restaurant":       "American",
    "italian_restaurant":        "Italian",
    "mexican_restaurant":        "Mexican",
    "chinese_restaurant":        "Chinese",
    "japanese_restaurant":       "Japanese",
    "thai_restaurant":           "Thai",
    "indian_restaurant":         "Indian",
    "greek_restaurant":          "Greek",
    "mediterranean_restaurant":  "Mediterranean",
    "middle_eastern_restaurant": "Middle Eastern",
    "korean_restaurant":         "Korean",
    "vietnamese_restaurant":     "Vietnamese",
    "pizza_restaurant":          "Pizza",
    "seafood_restaurant":        "Seafood",
    "barbecue_restaurant":       "BBQ",
    "hamburger_restaurant":      "Burgers",
    "sandwich_shop":             "Sandwiches",
    "sushi_restaurant":          "Sushi",
    "turkish_restaurant":        "Turkish",
    "lebanese_restaurant":       "Lebanese",
    "persian_restaurant":        "Persian",
    "steak_house":               "Steakhouse",
    "fine_dining_restaurant":    "Fine Dining",
    "buffet_restaurant":         "Buffet",
    "fast_food_restaurant":      "Fast Food",
    "cafe":                      "Cafe",
    "bakery":                    "Bakery",
    "ramen_restaurant":          "Ramen",
    "dim_sum_restaurant":        "Dim Sum",
    "tapas_restaurant":          "Tapas",
    "bar":                       "Bar & Grill",
    "pub":                       "Pub",
    "meal_delivery":             "Ghost Kitchen",
    "meal_takeaway":             "Takeout / Counter",
}

# ── PLATFORM REGISTRY ─────────────────────────────────────────────────────────
PLATFORMS = [
    # ChowNow
    ("ChowNow",           "chownow",  ["chownow.com", "cnow.in"]),
    # Direct ordering platforms
    ("Owner.com",         "ordering", ["owner.com", "ordersave.com", "powered by owner"]),
    ("Olo",               "ordering", ["olo.com"]),
    ("Bentobox",          "ordering", ["bentobox.com", "getbento.com"]),
    ("Flipdish",          "ordering", ["flipdish.com"]),
    ("Slice",             "ordering", ["slicelife.com"]),
    ("Menufy",            "ordering", ["menufy.com"]),
    ("Popmenu",           "ordering", ["popmenu.com"]),
    ("Lunchbox",          "ordering", ["lunchbox.io"]),
    ("Incentivio",        "ordering", ["incentivio.com"]),
    ("Tillster",          "ordering", ["tillster.com"]),
    ("Zuppler",           "ordering", ["zuppler.com"]),
    ("Thanx",             "ordering", ["thanx.com"]),
    ("DoorDash Direct",   "ordering", ["order.online"]),
    ("MealKeyway",        "ordering", ["mealkeyway.com"]),
    # POS-based ordering
    ("Toast",             "pos",      ["toasttab.com", "pos.toasttab"]),
    ("Square",            "pos",      ["square.site", "squareup.com/online"]),
    ("Clover",            "pos",      ["clover.com/online-ordering", "clover.com/order"]),
    ("SkyTab",            "pos",      ["skytab.com", "online.skytab.com"]),
    ("SpotOn",            "pos",      ["spoton.com"]),
    ("Lightspeed",        "pos",      ["ordering.lightspeed", "lightspeedrestaurant.com"]),
    ("Revel",             "pos",      ["revelup.com"]),
    ("Upserve",           "pos",      ["upserve.com"]),
    ("Heartland",         "pos",      ["heartland.us"]),
    ("Shift4",            "pos",      ["shift4.com"]),
    ("Aloha",             "pos",      ["alohaorderonline.com", "ncr.com/restaurants"]),
    ("TouchBistro",       "pos",      ["touchbistro.com"]),
    # Delivery marketplaces
    ("DoorDash",          "delivery", ["doordash.com"]),
    ("Uber Eats",         "delivery", ["ubereats.com"]),
    ("Grubhub",           "delivery", ["grubhub.com"]),
    ("Postmates",         "delivery", ["postmates.com"]),
    ("Seamless",          "delivery", ["seamless.com"]),
    ("Caviar",            "delivery", ["trycaviar.com"]),
    ("Instacart",         "delivery", ["instacart.com"]),
    # Catering platforms
    ("EzCater",           "catering", ["ezcater.com"]),
    ("Flip Cater",        "catering", ["flipcater.com"]),
    ("CaterZen",          "catering", ["caterzen.com"]),
    ("HoneyCart",         "catering", ["honeycart.com"]),
    ("Fooda",             "catering", ["fooda.com"]),
    ("CaterCow",          "catering", ["catercow.com"]),
    ("Tripleseat",        "catering", ["tripleseat.com"]),
]

PLATFORM_LOOKUP = [
    (frag, name, cat)
    for name, cat, frags in PLATFORMS
    for frag in frags
]

CHOWNOW_POS_INTEGRATIONS = {
    "Toast", "Square", "Clover", "SkyTab", "SpotOn", "Lightspeed",
    "Revel", "Upserve", "TouchBistro", "Heartland", "Shift4", "Aloha",
}

# ── REGEX PATTERNS ────────────────────────────────────────────────────────────
ORDER_BTN_RE = re.compile(
    r'\b(order(\s+online|\s+now|\s+here|\s+food)?'
    r'|start\s+(new\s+)?order|place\s+order'
    r'|online\s+order(ing)?|order\s+delivery'
    r'|get\s+(it\s+)?delivered|view\s+menu|see\s+menu|our\s+menu)\b',
    re.IGNORECASE,
)
MENU_ITEM_RE = re.compile(
    r'(\$[\d]+\.[\d]{2}'
    r'|^\s*skip\s+to'
    r'|\b(soup|salad|chicken|beef|pork|shrimp|fish|tofu|noodle|rice|dumpling'
    r'|roll|sauce|spicy|fried|grilled|steamed|dessert|drink|beverage|appetizer'
    r'|entree|combo|burger|pizza|pasta|sandwich|wrap|taco|burrito|wing|rib'
    r'|steak|chop|fillet|roast|smoked|braised|marinated'
    r'|all\s+day\s+menu|breakfast\s+menu|lunch\s+menu|dinner\s+menu'
    r'|happy\s+hour)\b)',
    re.IGNORECASE,
)
CATER_RE      = re.compile(r'\bcater(ing)?\b', re.IGNORECASE)
CATER_FORM_KW = re.compile(
    r'\b(headcount|head\s+count|number\s+of\s+guests?|event\s+date'
    r'|event\s+type|catering\s+request|request\s+catering'
    r'|catering\s+order|group\s+order|corporate\s+order|large\s+order'
    r'|set\s+up\s+time|delivery\s+date|catering\s+menu)\b',
    re.IGNORECASE,
)
PHONE_RE = re.compile(
    r'(\(?\d{3}\)?[\s\-\.]\d{3}[\s\-\.]\d{4}|tel:\+?\d[\d\-\.\s]{6,})',
    re.IGNORECASE,
)
SKIP_URL_RE = re.compile(
    r'(facebook\.com|instagram\.com|twitter\.com|tiktok\.com'
    r'|youtube\.com|yelp\.com|google\.com|maps\.google'
    r'|privacy|terms|login|signin|account|\.pdf'
    r'|\.jpg|\.png|\.svg|\.gif|tel:|mailto:)',
    re.IGNORECASE,
)
DELIVERY_KW = [
    "delivery", "deliver to", "we deliver", "delivered to you",
    "delivery address", "get it delivered", "delivery available",
    "home delivery", "delivery fee", "delivery radius", "delivery time",
]
PICKUP_KW = [
    "pickup", "pick up", "takeout", "take out", "curbside", "carry out",
    "pick-up", "in-store pickup", "ready for pickup", "pickup time",
    "dine-in", "to go", "for here", "drive-through",
]
ADDRESS_KW = [
    "enter address", "delivery address", "zip code", "zipcode",
    "enter your address", "what's your address", "deliver to", "street address",
]


# ════════════════════════════════════════════════════════════════════════════════
# TELEGRAM NOTIFICATIONS
# ════════════════════════════════════════════════════════════════════════════════

def tg_notify(msg: str):
    """Optional Telegram progress notification. Set TELEGRAM_TOKEN + TELEGRAM_CHAT_ID env vars to enable."""
    TELEGRAM_TOKEN = (os.environ.get("TELEGRAM_TOKEN") or "").strip()
    TELEGRAM_CHAT_ID = (os.environ.get("TELEGRAM_CHAT_ID") or "").strip()
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML"},
            timeout=5,
        )
    except Exception:
        pass  # Never block the pipeline on a notification failure


# ════════════════════════════════════════════════════════════════════════════════
# GOOGLE PLACES CACHE
# ════════════════════════════════════════════════════════════════════════════════

def _norm_cache_part(s: str) -> str:
    s = (s or "").lower().strip()
    # Make cache resilient to punctuation/spacing differences ("St." vs "St", commas, double-spaces, etc.)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _cache_key(name: str, address: str) -> str:
    return hashlib.md5(f"{_norm_cache_part(name)}|{_norm_cache_part(address)}".encode()).hexdigest()


def load_google_cache() -> dict:
    if not os.path.exists(GOOGLE_CACHE_FILE):
        return {}
    try:
        with open(GOOGLE_CACHE_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def save_google_cache(cache: dict):
    tmp = GOOGLE_CACHE_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(cache, f, indent=2, ensure_ascii=False)
    os.replace(tmp, GOOGLE_CACHE_FILE)


# ════════════════════════════════════════════════════════════════════════════════
# GOOGLE PLACES LOOKUP
# ════════════════════════════════════════════════════════════════════════════════

_google_cache: dict = {}
_api_calls     = 0
_cache_hits    = 0


def google_lookup(name: str, address: str) -> dict:
    """
    Look up a restaurant by name + address via Google Places Text Search API.
    Returns a dict with keys: operational_status, google_page_url, website_url,
    cuisine, types, dine_in, display_name.  Empty dict = not found.
    Caches to GOOGLE_CACHE_FILE — same restaurant never calls API twice.
    """
    global _api_calls, _cache_hits

    key = _cache_key(name, address)
    if key in _google_cache:
        # Legacy cache entries (from older versions) may be missing formatted_address.
        # Treat them as incomplete so we refresh once and permanently fix downstream
        # contact prefill.
        cached = _google_cache.get(key)
        try:
            if isinstance(cached, dict) and str(cached.get("formatted_address") or "").strip():
                _cache_hits += 1
                return cached
        except Exception:
            pass

    time.sleep(API_DELAY)
    query = f"{name} {address}".strip()

    try:
        _api_calls += 1
        r = requests.post(
            "https://places.googleapis.com/v1/places:searchText",
            headers={
                "Content-Type":   "application/json",
                "X-Goog-Api-Key": API_KEY,
                "X-Goog-FieldMask": FIELD_MASK,
            },
            json={"textQuery": query, "maxResultCount": 3},
            timeout=20,
        )
        r.raise_for_status()
    except Exception as e:
        print(f"  [Google API error] {name}: {e}")
        result = {}
        _google_cache[key] = result
        return result

    places = r.json().get("places", [])
    if not places:
        result = {}
        _google_cache[key] = result
        return result

    # Best match: exact name match first, else first result
    name_lower = name.lower().strip()
    place = next(
        (p for p in places
         if p.get("displayName", {}).get("text", "").lower().strip() == name_lower),
        places[0],
    )

    types_list  = place.get("types", [])
    primary     = place.get("primaryType", "")
    cuisine     = (CUISINE_MAP.get(primary)
                   or next((CUISINE_MAP[t] for t in types_list if t in CUISINE_MAP), ""))
    biz_status  = place.get("businessStatus", "OPERATIONAL")
    op_status   = {
        "OPERATIONAL":          "Operational",
        "CLOSED_TEMPORARILY":   "Temporarily Closed",
        "CLOSED_PERMANENTLY":   "Permanently Closed",
    }.get(biz_status, biz_status.replace("_", " ").title())

    result = {
        "operational_status": op_status,
        "google_page_url":    place.get("googleMapsUri", ""),
        "website_url":        place.get("websiteUri", ""),
        "phone":              place.get("nationalPhoneNumber", ""),
        # Canonical business address from Google (preferred over user-entered input).
        "formatted_address":  place.get("formattedAddress", "") or "",
        "display_name":       place.get("displayName", {}).get("text", name),
        "cuisine":            cuisine,
        "types":              types_list,
        "dine_in":            place.get("dineIn"),          # True / False / None
        "google_raw":         biz_status,
    }
    _google_cache[key] = result
    return result


# ════════════════════════════════════════════════════════════════════════════════
# ICP FLAG
# ════════════════════════════════════════════════════════════════════════════════

def compute_icp_flag(types_list: list, dine_in, online_ordering_found: bool,
                     catering_found: bool = False, is_chownow: bool = False,
                     scrape_text: str = "") -> str:
    """
    Compute ICP flag using Google types AND website scrape text.

    Logic:
      1. Google types give us initial ICP candidates.
      2. For types that have detectable site signals (SCRAPE_ICP_SIGNALS):
         - If site CONFIRMS the signal  → keep the flag.
         - If site is clearly a restaurant AND no ICP signals found → CLEAR the flag.
           (Handles Google misclassifying a restaurant as nightclub / hotel / etc.)
         - If scrape was skipped / inconclusive → trust Google.
      3. For types with no detectable signals (Gas Station, Grocery, etc.) → always trust Google.
      4. Add any ICP types the scrape detected that Google missed.
      5. Steakhouse + OLO → cleared.  Ghost Kitchen + confirmed dine-in → cleared.
      6. OLO + catering together → 🌟 Catering+OLO Opp (overrides remaining flags).

    Icons:
      🚫  Existing ChowNow customer — do not pitch
      🌟  Has both online ordering + catering — consolidation opportunity
      ⚠️  Genuine ICP concern (confirmed by scrape or not disprovable)
    """
    if is_chownow:
        return "🚫 Existing Customer"

    scrape_lower = scrape_text.lower() if scrape_text else ""

    # Which ICP labels does the site actively confirm?
    site_confirmed_icp: set = set()
    for label, keywords in SCRAPE_ICP_SIGNALS.items():
        if any(kw in scrape_lower for kw in keywords):
            site_confirmed_icp.add(label)

    # Does the site clearly function as a restaurant?
    restaurant_hits = sum(1 for s in SCRAPE_RESTAURANT_SIGNALS if s in scrape_lower)
    site_is_restaurant = restaurant_hits >= SCRAPE_RESTAURANT_MIN

    flags = []
    for t in types_list:
        label = ICP_TYPES.get(t)
        if not label or label in flags:
            continue
        if label in SCRAPE_ICP_SIGNALS:
            # Scrape can adjudicate this type
            if label in site_confirmed_icp:
                flags.append(label)          # site confirms the concern — keep
            elif site_is_restaurant:
                pass                         # site reads as restaurant, no ICP signals → clear
            else:
                flags.append(label)          # scrape inconclusive → trust Google
        else:
            # No scrape signal defined for this type (Gas Station, Grocery, etc.) → trust Google
            flags.append(label)

    # Add types the scrape found that Google didn't classify
    for label in site_confirmed_icp:
        if label not in flags:
            flags.append(label)

    # Post-scrape overrides
    if "Steakhouse" in flags and online_ordering_found:
        flags.remove("Steakhouse")                    # steakhouse + OLO = good prospect

    if "Ghost Kitchen / Delivery Only" in flags and dine_in is True:
        flags.remove("Ghost Kitchen / Delivery Only")  # confirmed dine-in

    # OLO + catering = consolidation opportunity (overrides any remaining flags)
    if online_ordering_found and catering_found:
        return "🌟 Catering+OLO Opp"

    if flags:
        return "⚠️ " + " | ".join(flags)
    return ""


# ════════════════════════════════════════════════════════════════════════════════
# EMAIL PITCH  (rule-based, 0 API calls)
# ════════════════════════════════════════════════════════════════════════════════

def generate_email_pitch(restaurant_name: str, is_chownow: bool,
                         direct: list, pos: list, delivery: list,
                         offers_catering: str, catering_method: str,
                         h1_missing: bool, imgs_no_alt: int) -> str:
    name           = restaurant_name
    delivery_names = [p["name"] for p in delivery]
    direct_names   = [p["name"] for p in direct]
    pos_names      = [p["name"] for p in pos]
    pos_integrated = [p for p in pos_names if p in CHOWNOW_POS_INTEGRATIONS]
    all_sys_count  = len(set(direct_names + pos_names + delivery_names))

    subject = f"SUBJECT: Quick Insights on {name} Online Ordering"

    # ── How You Handle Orders Now ─────────────────────────────────────────
    order_bullets = []

    if delivery_names and not direct_names:
        plat_str = ", ".join(delivery_names)
        order_bullets.append(
            f"The site links directly to {plat_str}. Every customer you send there "
            f"builds their database — not yours. It also signals to Google that your "
            f"site doesn't handle ordering, which can hurt your local search ranking."
        )
    elif delivery_names and direct_names:
        plat_str = ", ".join(delivery_names)
        order_bullets.append(
            f"The site links out to {plat_str}. Even with a direct ordering channel, "
            f"every marketplace order builds their customer relationship, not yours."
        )

    if not direct_names and not pos_names and not delivery_names:
        order_bullets.append(
            "No online ordering found on the site. Customers looking to order online "
            "have no direct path — they either call, leave, or find a marketplace on their own."
        )

    if offers_catering and catering_method:
        m = catering_method.lower()
        if any(x in m for x in ["phone", "contact form", "catering form", "form"]):
            order_bullets.append(
                "Catering is available but only bookable by phone or form. Customers "
                "who can't get an immediate confirmation usually don't follow through."
            )

    if all_sys_count >= 2:
        order_bullets.append(
            f"{all_sys_count} separate ordering systems are active — that's multiple "
            f"tablets, logins, and reconciliation processes running in parallel."
        )
    elif pos_names and not direct_names:
        order_bullets.append(
            f"{pos_names[0]} POS is in use but there's no direct online ordering "
            f"channel — customers can't place orders from the site itself."
        )

    # ── Website Issues ─────────────────────────────────────────────────────
    site_bullets = []
    if h1_missing:
        site_bullets.append(
            "Missing primary heading (H1) — the signal Google uses to surface "
            "restaurants in local search."
        )
    if imgs_no_alt and imgs_no_alt > 3:
        site_bullets.append(
            f"{imgs_no_alt} images have no alt text. Google can't index those — "
            f"the food photography isn't contributing to search visibility."
        )

    # ── ChowNow Benefits ───────────────────────────────────────────────────
    benefit_bullets = []

    if offers_catering:
        benefit_bullets.append(
            "Leverage ChowNow's Catering and Online Ordering into a single platform "
            "— one system, one login, lower cost per order."
        )
    else:
        benefit_bullets.append(
            "A direct online ordering channel on your own site — you own the "
            "customer relationship and the data, not a third-party marketplace."
        )

    benefit_bullets.append(
        "A free ChowNow website built to rank in local search — mobile-first, "
        "fully secured, with structured data and social previews handled automatically."
    )
    benefit_bullets.append(
        "A built-in loyalty and rewards program — customers who order once have a "
        "reason to come back directly, without going through a marketplace."
    )
    benefit_bullets.append(
        "A custom mobile app for direct ordering under your brand — your customers "
        "stay in your ecosystem, not a third party's."
    )
    benefit_bullets.append(
        "Automated marketing tools — keep your restaurant top of mind, separate "
        "from the noise of shared third-party apps, with campaigns, retention, "
        "and customer data all in one place."
    )
    if pos_integrated:
        benefit_bullets.append(
            f"Seamless integration into {pos_integrated[0]} — no more manual data "
            f"entry or mismatched inventories."
        )
    elif pos_names:
        benefit_bullets.append(
            f"Integration into most major POS systems including {pos_names[0]} — "
            f"no more manual data entry or mismatched inventories."
        )
    else:
        benefit_bullets.append(
            "Seamless integration into most major POS systems — no more manual "
            "data entry or mismatched inventories."
        )

    # ── Assemble ───────────────────────────────────────────────────────────
    if is_chownow:
        lines = [
            subject, "",
            "Hi [First Name],", "",
            f"I took a look at {name}'s online presence — you're already a ChowNow "
            f"customer, so let's make sure you're getting everything out of it.", "",
            "This Is What You Could Be Leveraging:",
        ]
        lines += [f"• {b}" for b in benefit_bullets]
        lines += [
            "",
            "ChowNow has helped 22,000+ restaurants over the last 15 years — not "
            "as an ordering tool, but as a growth platform.",
            "",
            "Reach out if you'd like a quick account review.",
            "",
            "Best,",
            "[Your Name]",
        ]
        return "\n".join(lines)

    lines = [
        subject, "",
        "Hi [First Name],", "",
        f"I took a look at {name}'s online presence — a few things stood out right away.",
    ]

    if order_bullets:
        lines += ["", "How You Handle Orders Now:"]
        lines += [f"• {b}" for b in order_bullets]

    if site_bullets:
        lines += ["", "Website Issues:"]
        lines += [f"• {b}" for b in site_bullets]

    lines += ["", "This Is What You Could Be Doing:"]
    lines += [f"• {b}" for b in benefit_bullets]
    lines += [
        "",
        "ChowNow has helped 22,000+ restaurants over the last 15 years — not as "
        "an ordering tool, but as a growth platform.",
        "",
        "This is what we found on a first look. If you'd like to know what else we "
        "uncovered, reach out — I'd like to offer you a free, no-obligation Online "
        "Strategy Review.",
        "",
        "Best,",
        "[Your Name]",
    ]
    return "\n".join(lines)


# ════════════════════════════════════════════════════════════════════════════════
# URL / SCRAPER HELPERS
# ════════════════════════════════════════════════════════════════════════════════

def normalize_url(raw: str) -> str:
    raw = raw.strip()
    if not raw or raw.lower() in ("nan", "none", "n/a", ""):
        return ""
    if not raw.startswith(("http://", "https://")):
        raw = "https://" + raw
    return raw


def unwrap_url(url: str) -> str:
    if "google.com/url" in url.lower():
        m = re.search(r'[?&]q=([^&]+)', url)
        if m:
            return unquote(unquote(m.group(1)))
    return url


def domain_of(url: str) -> str:
    try:
        return urlparse(url).netloc.lower().replace("www.", "")
    except Exception:
        return ""


def is_same_site(url: str, home: str) -> bool:
    d = domain_of(url)
    return d == home or d.endswith("." + home)


def is_crawlable(url: str, home: str) -> bool:
    if not is_same_site(url, home):
        return False
    if SKIP_URL_RE.search(url):
        return False
    return True


def is_order_button(text: str, href: str) -> bool:
    decoded = unwrap_url(href)
    # Many sites use a dedicated internal path with little/no visible text.
    # Treat these as ordering signals even if the anchor text is empty.
    if re.search(r"/(order|ordering)[-_]?(online|now)?/?", decoded, re.IGNORECASE):
        return True
    if not (ORDER_BTN_RE.search(text) or ORDER_BTN_RE.search(decoded)):
        return False
    if MENU_ITEM_RE.search(text):
        return False
    return True


def infer_mode(text: str) -> str:
    t = text.lower()
    has_del  = any(k in t for k in DELIVERY_KW)
    has_addr = any(k in t for k in ADDRESS_KW)
    has_pick = any(k in t for k in PICKUP_KW)
    if (has_del or has_addr) and has_pick:
        return "Delivery + Pickup"
    elif has_del or has_addr:
        return "Delivery"
    elif has_pick:
        return "Pickup Only"
    return "Unknown"


def match_platforms_in(sources: list) -> list:
    seen, hits = set(), []
    for src in sources:
        decoded = unwrap_url(src)
        for candidate in [src, decoded]:
            cl = candidate.lower()
            for frag, name, cat in PLATFORM_LOOKUP:
                if frag in cl and name not in seen:
                    seen.add(name)
                    hits.append({"name": name, "category": cat,
                                 "matched_url": (decoded if decoded != src else src)[:200]})
    return hits


# ════════════════════════════════════════════════════════════════════════════════
# PLAYWRIGHT HELPERS
# ════════════════════════════════════════════════════════════════════════════════

async def apply_stealth(page):
    if STEALTH_AVAILABLE:
        try:
            await stealth_async(page)
        except Exception:
            pass


async def harvest_page(page) -> tuple:
    """Returns (links, body_text, html)."""
    try:
        links = await page.evaluate("""() =>
            Array.from(document.querySelectorAll('a[href]')).map(a => ({
                href: a.href || '',
                text: (a.innerText || a.textContent || '').trim().slice(0, 120)
            }))
        """)
    except Exception:
        links = []
    try:
        body_text = await page.inner_text("body")
    except Exception:
        body_text = ""
    try:
        html = await page.content()
    except Exception:
        html = ""
    return links, body_text, html


async def scan_iframes(page) -> list:
    try:
        srcs = await page.evaluate("""() =>
            Array.from(document.querySelectorAll('iframe[src]'))
                .map(f => f.src).filter(s => s && !s.startsWith('about:'))
        """)
        return match_platforms_in(srcs)
    except Exception:
        return []


async def precheck(url: str) -> tuple:
    """Returns (reachable, final_url, note)."""
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=PRECHECK_TIMEOUT,
                                     headers={"User-Agent": DESKTOP_UA}) as client:
            r = await client.get(url)
            return True, str(r.url), f"HTTP {r.status_code}"
    except httpx.TimeoutException:
        return False, url, "Pre-check timeout"
    except httpx.TooManyRedirects:
        return False, url, "Too many redirects"
    except Exception as e:
        return False, url, f"Pre-check failed: {str(e)[:60]}"


async def header_platform_probe(url: str) -> list:
    """Check lightweight public headers for platform signals.

    Owner.com frequently keeps the restaurant's own domain on the homepage and
    may Cloudflare-challenge GET requests, while still exposing x-owner headers
    on robots.txt. This is a verified platform signal without scraping content.
    """
    hits: list = []
    try:
        parsed = urlparse(url if "://" in url else ("https://" + url))
        origin = f"{parsed.scheme}://{parsed.netloc}"
        targets = [origin + "/robots.txt", origin + "/sitemap.xml"]
        async with httpx.AsyncClient(follow_redirects=True, timeout=PRECHECK_TIMEOUT,
                                     headers={"User-Agent": DESKTOP_UA}) as client:
            for target in targets:
                try:
                    r = await client.get(target)
                except Exception:
                    continue
                header_blob = " ".join(f"{k}: {v}" for k, v in r.headers.items())
                sources = [str(r.url), header_blob, r.text[:4000]]
                found = match_platforms_in(sources)
                if any(k.lower().startswith("x-owner") for k in r.headers.keys()):
                    found.append({
                        "name": "Owner.com",
                        "category": "ordering",
                        "matched_url": target,
                    })
                for p in found:
                    if p["name"] not in {x["name"] for x in hits}:
                        hits.append(p)
    except Exception:
        pass
    return hits


async def follow_external(context, href: str, label: str,
                          use_mobile: bool = False) -> dict:
    real = unwrap_url(href)
    page = await context.new_page()
    out = {"label": label[:60], "start_url": real, "final_url": "",
           "redirected": False, "platforms": [], "mode": "Unknown",
           "page_title": "", "blocked": False}
    try:
        await apply_stealth(page)
        net: list = []
        page.on("request", lambda r: net.append(r.url))
        await page.goto(real, wait_until="domcontentloaded", timeout=HOP_TIMEOUT_MS)
        await page.wait_for_timeout(HOP_SETTLE_MS)

        landed    = page.url
        html      = await page.content()
        body_text = await page.inner_text("body")
        title     = await page.title()
        sub_hrefs = await page.evaluate(
            "() => Array.from(document.querySelectorAll('a[href]')).map(a=>a.href)"
        )
        iframe_hits = await scan_iframes(page)

        out["final_url"]  = landed
        out["redirected"] = landed.rstrip("/") != real.rstrip("/")
        out["page_title"] = title[:80]
        out["mode"]       = infer_mode(body_text)

        sources = [landed] + net + sub_hrefs + [html]
        out["platforms"] = match_platforms_in(sources)
        for p in iframe_hits:
            if p["name"] not in {x["name"] for x in out["platforms"]}:
                out["platforms"].append(p)

        block_signals = ["access denied", "captcha", "bot detected",
                         "403 forbidden", "are you a robot",
                         "just a moment", "enable javascript and cookies",
                         "cloudflare", "challenge-platform"]
        blocked_blob = (body_text + " " + html + " " + title).lower()
        if any(s in blocked_blob for s in block_signals):
            out["blocked"] = True

    except PWTimeout:
        out["final_url"] = "TIMEOUT"
    except Exception as e:
        out["final_url"] = f"ERROR: {str(e)[:60]}"
    finally:
        try:
            await page.close()
        except Exception:
            pass
    return out


# ════════════════════════════════════════════════════════════════════════════════
# CORE SCRAPER
# ════════════════════════════════════════════════════════════════════════════════

async def scrape_restaurant(context, mobile_context, name: str, url: str) -> dict:
    """
    Crawl up to MAX_SITE_PAGES of the restaurant's website.
    Returns scrape result dict (all scrape-related fields).
    """
    empty = {
        "Order Button Found":    "No",
        "Ordering Mode":         "",
        "Online Ordering":       "No",
        "Ordering Platform":     "None",
        "Outbound Ordering Links": "None",
        "Mentions Platforms":    "",
        "POS Ordering":          "None",
        "Offers Catering":       "",
        "Catering Method":       "",
        "_is_chownow":           False,
        "_direct":               [],
        "_pos":                  [],
        "_delivery":             [],
        "_scrape_text":          "",
        "_error":                "",
    }

    if not url:
        empty["_error"] = "No website URL"
        return empty

    reachable, resolved_url, note = await precheck(url)
    if not reachable:
        empty["_error"] = note
        return empty

    start_url = resolved_url if resolved_url else url
    home_domain = domain_of(start_url)

    all_platform_hits: list = []
    all_order_buttons: list = []
    all_modes:         list = []
    all_page_texts:    list = []   # accumulated body text from all crawled pages
    visited_urls:      set  = set()
    pages_crawled:     list = []
    catering_page_signals:  list  = []
    catering_form_found:    list  = [False]
    catering_contact_form:  list  = [False]
    catering_phone_found:   list  = [False]
    catering_ext_links:     list  = []
    scrape_blocked:         list  = [False]
    home_h1_missing:        list  = [False]
    home_imgs_no_alt:       list  = [0]

    def add_hits(hits: list):
        for p in hits:
            if p["name"] not in {x["name"] for x in all_platform_hits}:
                all_platform_hits.append(p)

    add_hits(await header_platform_probe(start_url))

    async def visit_page(page, visit_url: str, label: str) -> list:
        if visit_url in visited_urls:
            return []
        visited_urls.add(visit_url)
        try:
            await apply_stealth(page)
            net: list = []
            page.on("request", lambda r: net.append(r.url))
            await page.goto(visit_url, wait_until="domcontentloaded",
                            timeout=NAV_TIMEOUT_MS)
            await page.wait_for_timeout(SETTLE_MS if not pages_crawled else PAGE_SETTLE_MS)
        except (PWTimeout, Exception):
            return []

        visited_urls.add(page.url)
        pages_crawled.append(label)
        links, body_text, html = await harvest_page(page)
        iframe_hits = await scan_iframes(page)

        # Accumulate text for ICP scrape analysis (cap per page to avoid bloat)
        if body_text:
            all_page_texts.append(body_text[:10_000])

        # SEO checks — homepage only
        if label == "homepage":
            try:
                h1s = await page.evaluate("() => document.querySelectorAll('h1').length")
                home_h1_missing[0] = (h1s == 0)
            except Exception:
                pass
            try:
                no_alt = await page.evaluate(
                    "() => Array.from(document.querySelectorAll('img'))"
                    ".filter(i => !i.alt || i.alt.trim() === '').length"
                )
                home_imgs_no_alt[0] = no_alt
            except Exception:
                pass

        m = infer_mode(body_text)
        if m != "Unknown":
            all_modes.append(m)

        if CATER_RE.search(body_text):
            catering_page_signals.append(label)
            if not catering_phone_found[0] and PHONE_RE.search(body_text):
                catering_phone_found[0] = True
            if not catering_form_found[0]:
                try:
                    nforms = await page.evaluate(
                        "() => document.querySelectorAll('form').length"
                    )
                    if nforms > 0:
                        if CATER_FORM_KW.search(body_text):
                            catering_form_found[0] = True
                        else:
                            catering_contact_form[0] = True
                except Exception:
                    pass

        sources = ([page.url] + [lnk["href"] for lnk in links]
                   + net + [html] + [body_text])
        add_hits(match_platforms_in(sources))
        add_hits(iframe_hits)

        block_signals = ["access denied", "captcha", "bot detected",
                         "403 forbidden", "are you a robot",
                         "just a moment", "enable javascript and cookies",
                         "cloudflare", "challenge-platform"]
        blocked_blob = (body_text + " " + html).lower()
        if any(sig in blocked_blob for sig in block_signals):
            scrape_blocked[0] = True

        new_internal = []
        internal_btn_count = 0
        for lnk in links:
            h       = lnk["href"].strip()
            text    = lnk["text"].strip()
            decoded = unwrap_url(h)
            lnk_dom = domain_of(decoded)

            if not h or h.startswith(("javascript:", "mailto:", "tel:")):
                continue

            if is_order_button(text, h):
                is_ext = lnk_dom != home_domain and bool(lnk_dom)
                if is_ext:
                    btn = {"text": text or "(no text)", "found_on": label,
                           "href": h, "decoded": decoded, "external": True}
                    if decoded not in {b["decoded"] for b in all_order_buttons}:
                        all_order_buttons.append(btn)
                elif internal_btn_count < 3:
                    btn = {"text": text or "(no text)", "found_on": label,
                           "href": h, "decoded": decoded, "external": False}
                    if decoded not in {b["decoded"] for b in all_order_buttons}:
                        all_order_buttons.append(btn)
                        internal_btn_count += 1

            if CATER_RE.search(text) or CATER_RE.search(h):
                is_ext = lnk_dom != home_domain and bool(lnk_dom)
                if is_ext and decoded not in catering_ext_links:
                    already = any(frag in decoded.lower()
                                  for frag, _, cat in PLATFORM_LOOKUP if cat == "catering")
                    if not already:
                        catering_ext_links.append(decoded)

            if is_crawlable(h, home_domain) and h not in visited_urls:
                new_internal.append(h)

        return new_internal

    # ── CRAWL ─────────────────────────────────────────────────────────────
    page = await context.new_page()
    try:
        queue, seen_q = [], set()
        new_links = await visit_page(page, start_url, "homepage")
        queue.extend(new_links)
        seen_q.update(new_links)

        while queue and len(pages_crawled) < MAX_SITE_PAGES:
            next_url = queue.pop(0)
            if next_url in visited_urls:
                continue
            path_label = urlparse(next_url).path.rstrip("/") or next_url
            more = await visit_page(page, next_url, path_label)
            for u in more:
                if u not in seen_q and u not in visited_urls:
                    seen_q.add(u)
                    queue.append(u)
    finally:
        try:
            await page.close()
        except Exception:
            pass

    # ── FOLLOW EXTERNAL ORDER BUTTONS ─────────────────────────────────────
    hop_results: list = []
    seen_ext:    set  = set()
    for btn in [b for b in all_order_buttons if b["external"]][:MAX_ORDER_HOPS]:
        key = btn["decoded"]
        if key in seen_ext:
            continue
        seen_ext.add(key)
        hop = await follow_external(context, btn["href"], btn["text"])
        hop["found_on"] = btn["found_on"]
        if hop["blocked"] or "TIMEOUT" in hop["final_url"]:
            hop2 = await follow_external(mobile_context, btn["href"],
                                         btn["text"], use_mobile=True)
            if not hop2["blocked"] and "ERROR" not in hop2["final_url"] \
                    and "TIMEOUT" not in hop2["final_url"]:
                hop2["found_on"] = btn["found_on"]
                hop = hop2
        hop_results.append(hop)
        add_hits(hop["platforms"])
        if hop["mode"] != "Unknown":
            all_modes.append(hop["mode"])

    # ── FOLLOW EXTERNAL CATERING LINKS ────────────────────────────────────
    seen_cater: set = set()
    for cater_url in catering_ext_links[:3]:
        if cater_url in seen_cater:
            continue
        seen_cater.add(cater_url)
        try:
            hop = await follow_external(context, cater_url, "catering-link")
            add_hits(hop["platforms"])
        except Exception:
            pass

    # ── AGGREGATE ─────────────────────────────────────────────────────────
    is_chownow = any(p["category"] == "chownow" for p in all_platform_hits)
    direct     = [p for p in all_platform_hits if p["category"] == "ordering"]
    pos        = [p for p in all_platform_hits if p["category"] == "pos"]
    delivery   = [p for p in all_platform_hits if p["category"] == "delivery"]
    catering   = [p for p in all_platform_hits if p["category"] == "catering"]

    has_del  = any("Delivery" in m for m in all_modes)
    has_pick = any("Pickup"   in m for m in all_modes)
    if has_del and has_pick:
        ordering_mode = "Delivery + Pickup"
    elif has_del:
        ordering_mode = "Delivery"
    elif has_pick:
        ordering_mode = "Pickup Only"
    elif delivery:
        ordering_mode = "Delivery (via marketplace)"
    elif direct or pos:
        ordering_mode = "Pickup Only (assumed)"
    else:
        ordering_mode = "Unknown"

    all_ordering = direct + pos
    all_names    = [p["name"] for p in all_ordering]
    has_btn      = any(b["external"] for b in all_order_buttons)
    has_internal_btn = any((not b.get("external", False)) for b in all_order_buttons)

    if is_chownow:
        online_ordering   = "Yes"
        ordering_platform = "ChowNow"
    elif all_ordering and has_btn:
        online_ordering   = "Yes"
        ordering_platform = ", ".join(all_names)
    elif all_ordering and not has_btn:
        online_ordering   = "Needs Review"
        ordering_platform = ", ".join(all_names)
    elif has_internal_btn and not all_ordering and not delivery:
        # Direct ordering path on the restaurant's own site (no known third-party platform detected).
        online_ordering   = "Yes"
        ordering_platform = "Direct (site)"
    elif len(all_order_buttons) > 0 and hop_results:
        unknown_doms = list(dict.fromkeys(
            domain_of(h.get("final_url", "")) for h in hop_results
            if h.get("final_url", "").startswith("http")
        ))
        online_ordering   = "Yes"
        ordering_platform = f"Unknown ({', '.join(unknown_doms)})"
    elif delivery and not all_ordering:
        online_ordering   = "Marketplace Only"
        ordering_platform = "None"
    elif scrape_blocked[0]:
        online_ordering   = "Needs Review"
        ordering_platform = "Website blocked / needs manual review"
    else:
        online_ordering   = "No"
        ordering_platform = "None"

    # Delivery links = delivery marketplaces only
    delivery_names = list(dict.fromkeys(p["name"] for p in delivery))
    outbound_links = ", ".join(delivery_names) or "None"

    # Mentions Platforms = ALL detected (ordering + pos + delivery + catering)
    all_detected_names = list(dict.fromkeys(p["name"] for p in all_platform_hits))
    mentions_platforms = ", ".join(all_detected_names) if all_detected_names else ""

    # POS Ordering
    pos_str = ", ".join(p["name"] for p in pos) or "None"

    # Catering
    catering_platform_names = list(dict.fromkeys(p["name"] for p in catering))
    has_any_catering = bool(catering_platform_names or catering_ext_links or catering_page_signals)
    offers_catering  = "Yes" if has_any_catering else ""

    catering = [p for p in all_platform_hits if p["category"] == "catering"]
    catering_platform_names = list(dict.fromkeys(p["name"] for p in catering))
    catering_via_other = []
    resolved_cater_doms = {domain_of(u) for u in catering_ext_links}
    for p in all_platform_hits:
        if (p.get("matched_url") and domain_of(p["matched_url"]) in resolved_cater_doms
                and p["category"] in ("ordering", "pos")
                and p["name"] not in catering_platform_names):
            catering_via_other.append(p["name"])

    methods = list(catering_platform_names) + catering_via_other
    unresolved = [u for u in catering_ext_links
                  if not any(frag in u.lower() for frag, _, _ in PLATFORM_LOOKUP)]
    if unresolved:
        methods.append("Redirect")
    if catering_form_found[0]:
        methods.append("Catering Form")
    elif catering_contact_form[0]:
        methods.append("Contact Form")
    if catering_phone_found[0] and catering_page_signals:
        methods.append("Phone")
    catering_method = ", ".join(methods) if methods else ""

    return {
        "Order Button Found":      "Yes" if all_order_buttons else "No",
        "Ordering Mode":           ordering_mode,
        "Online Ordering":         online_ordering,
        "Ordering Platform":       ordering_platform,
        "Outbound Ordering Links": outbound_links,
        "Mentions Platforms":      mentions_platforms,
        "POS Ordering":            pos_str,
        "Offers Catering":         offers_catering,
        "Catering Method":         catering_method,
        "_is_chownow":             is_chownow,
        "_direct":                 direct,
        "_pos":                    pos,
        "_delivery":               delivery,
        "_h1_missing":             home_h1_missing[0],
        "_imgs_no_alt":            home_imgs_no_alt[0],
        "_scrape_text":            " ".join(all_page_texts),
        "_error":                  ("Website blocked / needs manual review" if scrape_blocked[0] else ""),
    }


# ── SCRAPE PROGRESS TRACKER ───────────────────────────────────────────────────
_scrape_done  = [0]   # completed restaurant count (shared across workers)
_scrape_lock  = asyncio.Lock()


# ── WORKER ────────────────────────────────────────────────────────────────────
async def worker(sem, browser, row: dict, idx: int, total: int) -> dict:
    """Process one restaurant: scrape only (Google lookup already done)."""
    async with sem:
        name    = row.get("Restaurant Name", f"Row {idx+1}")
        website = row.get("_website_url", "")
        url     = normalize_url(website)

        print(f"  [{idx+1}/{total}] {name}", end="", flush=True)

        op_status = row.get("Operational Status", "")
        if op_status in ("Temporarily Closed", "Permanently Closed"):
            print(f"  → {op_status}, skipping scrape")
            return row  # already populated from Google lookup

        if not url:
            print("  → No website URL")
            row["_error"] = "No website"
            return row

        for attempt in range(1, MAX_RETRIES + 1):
            context = await browser.new_context(
                user_agent=DESKTOP_UA, viewport={"width": 1280, "height": 800},
                java_script_enabled=True,
            )
            mobile_context = await browser.new_context(
                user_agent=MOBILE_UA, viewport={"width": 390, "height": 844},
                is_mobile=True, java_script_enabled=True,
            )
            try:
                scrape = await scrape_restaurant(context, mobile_context, name, url)
                if scrape.get("_error") and "No website" not in scrape["_error"] \
                        and attempt < MAX_RETRIES:
                    print(f"\n    ↻ retry {attempt}", end="", flush=True)
                    await context.close()
                    await mobile_context.close()
                    await asyncio.sleep(random.uniform(2, 4))
                    continue

                # If the website is blocked, keep the output honest but avoid losing
                # high-confidence Google business signals such as catering_service.
                # This prevents false blanks when Cloudflare blocks the page crawl.
                if str(scrape.get("_error") or "").lower().startswith("website blocked"):
                    types_l = {str(t or "").strip().lower() for t in (row.get("_types") or [])}
                    if "catering_service" in types_l and not str(scrape.get("Offers Catering") or "").strip():
                        scrape["Offers Catering"] = "Yes"
                        scrape["Catering Method"] = "Website blocked / Google category indicates catering"

                # Merge scrape results into row
                for k, v in scrape.items():
                    if not k.startswith("_"):
                        row[k] = v

                # ICP flag (Google types + scrape text + post-scrape overrides)
                online_found    = scrape["Online Ordering"] not in ("No", "Marketplace Only", "")
                catering_found  = bool(scrape.get("Offers Catering", ""))
                is_chownow_cust = scrape.get("_is_chownow", False)
                row["ICP Flag"] = compute_icp_flag(
                    row.get("_types", []),
                    row.get("_dine_in"),
                    online_found,
                    catering_found,
                    is_chownow_cust,
                    scrape_text=scrape.get("_scrape_text", ""),
                )

                # Email pitch
                if not SKIP_EMAIL_PITCH:
                    row["Email Pitch"] = generate_email_pitch(
                        restaurant_name = name,
                        is_chownow      = scrape["_is_chownow"],
                        direct          = scrape["_direct"],
                        pos             = scrape["_pos"],
                        delivery        = scrape["_delivery"],
                        offers_catering = scrape.get("Offers Catering", ""),
                        catering_method = scrape.get("Catering Method", ""),
                        h1_missing      = scrape.get("_h1_missing", False),
                        imgs_no_alt     = scrape.get("_imgs_no_alt", 0),
                    )
                else:
                    row["Email Pitch"] = ""

                print(f"  → {scrape['Online Ordering']} | {scrape['Ordering Platform']}")

                # Progress notification at 25 / 50 / 75 % milestones
                async with _scrape_lock:
                    _scrape_done[0] += 1
                    done = _scrape_done[0]
                milestones = {total // 4, total // 2, 3 * total // 4}
                if total >= 4 and done in milestones:
                    pct = int(done / total * 100)
                    tg_notify(f"🔍 <b>Pipeline scraping…</b> {done}/{total} done ({pct}%)")

                return row

            except Exception as e:
                if attempt < MAX_RETRIES:
                    await context.close()
                    await mobile_context.close()
                    await asyncio.sleep(random.uniform(2, 4))
                    continue
                row["_error"] = f"{type(e).__name__}: {str(e)[:100]}"
                print(f"  → Error: {row['_error']}")
                async with _scrape_lock:
                    _scrape_done[0] += 1
                return row
            finally:
                try:
                    await context.close()
                    await mobile_context.close()
                except Exception:
                    pass

        row["_error"] = f"Failed after {MAX_RETRIES} retries"
        return row


# ════════════════════════════════════════════════════════════════════════════════
# EXCEL WRITER  — 21 cols, blue header #4472C4, alt-grey #F2F2F2, freeze A2
# ════════════════════════════════════════════════════════════════════════════════

COL_WIDTHS = {
    "Operational Status":    18,
    "ICP Flag":              24,
    "Restaurant Name":       26,
    "Google Page":           14,
    "Website":               14,
    "Phone":                 14,
    "Order Button Found":    14,
    "Ordering Mode":         18,
    "Online Ordering":       22,
    "Ordering Platform":     22,
    "Outbound Ordering Links": 26,
    "Mentions Platforms":    30,
    "POS Ordering":          20,
    "Offers Catering":       14,
    "Catering Method":       22,
    "Email Pitch":           48,
    "Address":               30,
    "Cuisine":               16,
    "Website_URL":           30,
    "Google_Page_URL":       30,
    "Dine-In":               10,
}


def write_excel(records: list, output_path: str):
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter

    C_HEADER  = "4472C4"  # Excel standard blue
    C_ALT     = "F2F2F2"  # light grey alt rows
    C_LINK    = "1155CC"  # hyperlink blue

    thin   = Side(style="thin", color="D0D0D0")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)

    wb = Workbook()
    ws = wb.active
    ws.title = "ChowNow Leads"
    ws.freeze_panes = "A2"

    def fill(hex_color):
        return PatternFill("solid", fgColor=hex_color)

    def wrap(horizontal="left"):
        return Alignment(wrap_text=True, vertical="top", horizontal=horizontal)

    def hyperlink_cell(ws, row_i, col_i, display_text, url):
        if url and url.startswith("http"):
            safe_url  = url.replace('"', '%22')[:500]
            safe_text = str(display_text).replace('"', "'")[:100]
            c = ws.cell(row=row_i, column=col_i,
                        value=f'=HYPERLINK("{safe_url}","{safe_text}")')
            c.font      = Font(name="Arial", size=10, color=C_LINK, underline="single")
            c.alignment = wrap()
            c.border    = border
        else:
            c = ws.cell(row=row_i, column=col_i, value=display_text or "")
            c.font      = Font(name="Arial", size=10)
            c.alignment = wrap()
            c.border    = border

    # ── Header ────────────────────────────────────────────────────────────
    ws.row_dimensions[1].height = 30
    for col_i, col_name in enumerate(OUTPUT_COLS, 1):
        c = ws.cell(row=1, column=col_i, value=col_name)
        c.font      = Font(name="Arial", bold=True, color="FFFFFF", size=10)
        c.fill      = fill(C_HEADER)
        c.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        c.border    = border
        ws.column_dimensions[get_column_letter(col_i)].width = COL_WIDTHS.get(col_name, 18)

    # ── Data rows ─────────────────────────────────────────────────────────
    for row_i, rec in enumerate(records, 2):
        ws.row_dimensions[row_i].height = 15
        row_bg = C_ALT if row_i % 2 == 0 else "FFFFFF"

        for col_i, col_name in enumerate(OUTPUT_COLS, 1):
            # Hyperlink columns
            if col_name == "Google Page":
                hyperlink_cell(ws, row_i, col_i, "Google Page",
                               rec.get("Google_Page_URL", ""))
                continue
            if col_name == "Website":
                hyperlink_cell(ws, row_i, col_i, "Website",
                               rec.get("Website_URL", ""))
                continue

            value = rec.get(col_name, "") or ""

            # Visual decorations
            if col_name == "Operational Status":
                if value == "Permanently Closed":
                    value = "❌ Permanently Closed"
                elif value == "Temporarily Closed":
                    value = "🔴 Temporarily Closed"

            c = ws.cell(row=row_i, column=col_i, value=str(value))
            c.font      = Font(name="Arial", size=10)
            c.fill      = fill(row_bg)
            c.alignment = wrap()
            c.border    = border

    ws.auto_filter.ref = f"A1:{get_column_letter(len(OUTPUT_COLS))}1"
    wb.save(output_path)
    print(f"  Excel → {output_path}")


# ════════════════════════════════════════════════════════════════════════════════
# CSV READER
# ════════════════════════════════════════════════════════════════════════════════

NAME_CANDIDATES    = ["restaurant name", "restauarant name", "restuarant name", "restaraunt name", "restaurant_name",
                      "name", "business name", "account name", "restaurant", "business", "dba"]
PHONE_CANDIDATES   = ["phone", "phone number", "phone #", "tel", "telephone",
                      "contact number", "phone_number", "restaurant phone"]
ADDRESS_CANDIDATES = ["address", "street address", "full address", "location",
                      "street", "addr", "formatted address"]
# Split-address column candidates (combined when full address col not found)
STREET_CANDIDATES  = ["street", "street address", "addr", "address 1", "address1"]
STATE_CANDIDATES   = ["state", "st", "province"]
ZIP_CANDIDATES     = ["zip", "zip code", "zipcode", "postal code", "postal"]
CITY_CANDIDATES    = ["city", "town", "municipality"]



def read_input_csv(filepath: str) -> list:
    rows = []
    with open(filepath, "r", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        cols_lower = {c.strip().lower(): c for c in (reader.fieldnames or [])}

        name_col   = next((cols_lower[c] for c in NAME_CANDIDATES    if c in cols_lower), None)
        phone_col  = next((cols_lower[c] for c in PHONE_CANDIDATES   if c in cols_lower), None)
        addr_col   = next((cols_lower[c] for c in ADDRESS_CANDIDATES if c in cols_lower), None)
        street_col = next((cols_lower[c] for c in STREET_CANDIDATES  if c in cols_lower), None)
        state_col  = next((cols_lower[c] for c in STATE_CANDIDATES   if c in cols_lower), None)
        zip_col    = next((cols_lower[c] for c in ZIP_CANDIDATES      if c in cols_lower), None)
        city_col   = next((cols_lower[c] for c in CITY_CANDIDATES     if c in cols_lower), None)

        # Use split columns when no single address column found
        split_addr = (not addr_col) and (street_col or city_col or state_col or zip_col)

        if not name_col:
            print(f"  ❌ No name column found. Expected one of: {NAME_CANDIDATES}")
            print(f"     Found columns: {list(cols_lower.keys())}")
            sys.exit(1)
        if not addr_col and not split_addr:
            print(f"  ❌ No address column found. Expected one of: {ADDRESS_CANDIDATES}")
            print(f"     Found columns: {list(cols_lower.keys())}")
            sys.exit(1)

        addr_desc = (addr_col if addr_col
                     else " + ".join(filter(None, [street_col, city_col, state_col, zip_col])))
        print(f"  Name col:    '{name_col}'")
        print(f"  Phone col:   '{phone_col or '(none — phone will be blank)'}' ")
        print(f"  Address col: '{addr_desc}'")

        def build_addr(row):
            if addr_col:
                base = row.get(addr_col, "").strip()
                # If the CSV splits city/state/zip into separate columns, append them for a stronger match.
                c = row.get(city_col, "").strip() if city_col else ""
                st = row.get(state_col, "").strip() if state_col else ""
                z = row.get(zip_col, "").strip() if zip_col else ""
                tail = " ".join([x for x in [c, st, z] if x]).strip()
                if tail and tail.lower() not in base.lower():
                    return (base + (", " if base else "") + tail).strip()
                return base
            parts = [row.get(street_col, "").strip() if street_col else "",
                     row.get(city_col,   "").strip() if city_col   else "",
                     row.get(state_col,  "").strip() if state_col  else "",
                     row.get(zip_col,    "").strip() if zip_col    else ""]
            return ", ".join(p for p in parts if p)

        for row in reader:
            name  = row.get(name_col,  "").strip()
            phone = row.get(phone_col, "").strip() if phone_col else ""
            addr  = build_addr(row)
            if name and addr:
                rows.append({"_input_name": name, "_input_phone": phone,
                             "_input_addr": addr})
            elif name:
                rows.append({"_input_name": name, "_input_phone": phone,
                             "_input_addr": ""})

    return rows


# ════════════════════════════════════════════════════════════════════════════════
# MAIN
# ════════════════════════════════════════════════════════════════════════════════

async def main():
    global _google_cache

    os.makedirs(INPUT_DIR,  exist_ok=True)
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    estimate_only = "--estimate" in sys.argv
    clean_args    = [a for a in sys.argv[1:] if not a.startswith("--")]

    # Resolve input CSV
    if clean_args:
        arg = clean_args[0]
        input_csv = arg if os.path.isabs(arg) else os.path.join(BASE_DIR, arg)
    else:
        # Auto-pick the most recently modified CSV in input/
        csvs = sorted(
            [os.path.join(INPUT_DIR, f) for f in os.listdir(INPUT_DIR) if f.endswith(".csv")],
            key=os.path.getmtime, reverse=True,
        )
        if not csvs:
            print(f"  ❌ No CSV files found in {INPUT_DIR}")
            print(f"     Drop a CSV there and re-run.")
            sys.exit(1)
        input_csv = csvs[0]

    print("=" * 65)
    print("  ChowNow Restaurant Pipeline")
    print("=" * 65)

    if not os.path.exists(input_csv):
        print(f"  ❌ File not found: {input_csv}")
        print(f"     Place CSV files in {INPUT_DIR}")
        sys.exit(1)

    print(f"\n  Input:  {input_csv}")
    print(f"  Cache:  {GOOGLE_CACHE_FILE}\n")

    # ── Load rows ─────────────────────────────────────────────────────────
    rows = read_input_csv(input_csv)
    if not rows:
        print("  ❌ No rows loaded.")
        sys.exit(1)
    print(f"\n  Loaded {len(rows)} restaurants")

    # ── Google cache pre-check ─────────────────────────────────────────────
    _google_cache = load_google_cache()
    print(f"  Google cache: {len(_google_cache)} entries loaded\n")

    def _cache_complete(name: str, addr: str) -> bool:
        k = _cache_key(name, addr)
        v = _google_cache.get(k)
        if not isinstance(v, dict):
            return False
        # Legacy cache entries may be missing formatted_address; those require a one-time refresh.
        return bool(str(v.get("formatted_address") or "").strip())

    new_calls  = sum(
        1
        for r in rows
        if not _cache_complete(r["_input_name"], r["_input_addr"])
    )
    cached_ct  = len(rows) - new_calls
    est_cost   = new_calls * GOOGLE_COST_PER_CALL

    if estimate_only:
        print("=" * 65)
        print("  COST ESTIMATE (Google API)")
        print("=" * 65)
        print(f"  Total restaurants:  {len(rows)}")
        print(f"  Already cached:     {cached_ct}  (free)")
        print(f"  New API calls:      {new_calls}  @ ${GOOGLE_COST_PER_CALL}/call")
        print(f"  Estimated cost:     ${est_cost:.2f}")
        print("=" * 65)
        return

    tg_notify(
        f"🚀 <b>ChowNow Pipeline started</b>\n"
        f"{len(rows)} restaurants  |  {cached_ct} cached  |  "
        f"{new_calls} new API calls (~${est_cost:.2f})\n"
        f"Running Google lookups…"
    )

    print("  ── Step 1: Google Places lookup ─────────────────────────────")
    records = []
    for i, row in enumerate(rows, 1):
        name = row["_input_name"]
        addr = row["_input_addr"]
        cached = _cache_complete(name, addr)
        tag   = "[cache]" if cached else "[API]  "
        print(f"  {tag} [{i}/{len(rows)}] {name}")

        g = google_lookup(name, addr)

        op_status   = g.get("operational_status", "Not Found")
        google_url  = g.get("google_page_url",    "")
        website_url = g.get("website_url",        "")
        cuisine     = g.get("cuisine",            "")
        types_list  = g.get("types",              [])
        dine_in_raw = g.get("dine_in")
        dine_in     = "Yes" if dine_in_raw is True else ("No" if dine_in_raw is False else "")
        matched_name = g.get("display_name", name)

        # Initial ICP flag (pre-scrape; may be updated after scrape)
        icp_flag = compute_icp_flag(types_list, dine_in_raw, False)

        rec = {
            "Operational Status": op_status,
            "ICP Flag":           icp_flag,
            "Restaurant Name":    matched_name,
            "Phone":              g.get("phone", "") or row["_input_phone"],
            "Address":            (g.get("formatted_address", "") or "").strip() or row["_input_addr"],
            "Cuisine":            cuisine,
            "Website_URL":        website_url,
            "Google_Page_URL":    google_url,
            "Dine-In":            dine_in,
            # Scrape fields — populated in step 2
            "Order Button Found":      "",
            "Ordering Mode":           "",
            "Online Ordering":         "",
            "Ordering Platform":       "",
            "Outbound Ordering Links": "",
            "Mentions Platforms":      "",
            "POS Ordering":            "",
            "Offers Catering":         "",
            "Catering Method":         "",
            "Email Pitch":             "",
            "Google Page":             "",  # handled by hyperlink in Excel
            "Website":                 "",  # handled by hyperlink in Excel
            # Internal fields (stripped before output)
            "_website_url":    website_url,
            "_types":          types_list,
            "_dine_in":        dine_in_raw,
            "_error":          "" if g else "Not found in Google",
        }

        if (not g) and (not SKIP_EMAIL_PITCH):
            rec["Email Pitch"] = "Not found in Google Places — verify business address and try again."

        records.append(rec)

    # Save cache after all lookups
    save_google_cache(_google_cache)
    print(f"\n  Google: {_api_calls} API calls | {_cache_hits} cache hits")

    # ── Website scraping (async, Playwright) ──────────────────────────────
    operational = [r for r in records if r["Operational Status"] == "Operational"]
    skipped     = [r for r in records if r["Operational Status"] != "Operational"]

    cost_line = f"  |  ${_api_calls * GOOGLE_COST_PER_CALL:.2f} spent" if _api_calls else "  |  $0.00 (all cached)"
    tg_notify(
        f"✅ <b>Google lookups complete</b>\n"
        f"{_api_calls} new calls{cost_line}  |  {_cache_hits} from cache\n"
        f"Starting website scrape for {len(operational)} restaurants…"
    )

    print(f"\n  ── Step 2: Website scraping ({len(operational)} operational) ──────")
    if skipped:
        print(f"  Skipping {len(skipped)} closed/not-found restaurants")

    if operational:
        sem = asyncio.Semaphore(CONCURRENCY)
        async with async_playwright() as pw:
            browser = await pw.chromium.launch(headless=True)
            tasks = [
                worker(sem, browser, rec, i, len(operational))
                for i, rec in enumerate(operational)
            ]
            results = await asyncio.gather(*tasks)
            await browser.close()

        # Merge scraped results back into records list by identity
        for rec, scraped in zip(operational, results):
            rec.update(scraped)

    # ── Build final output rows ────────────────────────────────────────────
    final = []
    for rec in records:
        out_row = {col: rec.get(col, "") for col in OUTPUT_COLS}
        # Ensure None → ""
        for k in out_row:
            if out_row[k] is None:
                out_row[k] = ""
        final.append(out_row)

    # ── Write XLSX ─────────────────────────────────────────────────────────
    ts     = datetime.now().strftime("%Y%m%d_%H%M")
    fname  = f"ChowNow_Leads_{len(final)}_{ts}.xlsx"
    fpath  = os.path.join(OUTPUT_DIR, fname)
    print(f"\n  ── Step 3: Writing output ───────────────────────────────────")
    write_excel(final, fpath)

    # ── Summary ───────────────────────────────────────────────────────────
    operational_ct = sum(1 for r in final if r["Operational Status"] == "Operational")
    closed_ct      = sum(1 for r in final if "Closed" in r.get("Operational Status", ""))
    no_order_ct    = sum(1 for r in final if r["Online Ordering"] == "No")
    yes_order_ct   = sum(1 for r in final if r["Online Ordering"] == "Yes")
    icp_ct         = sum(1 for r in final if r["ICP Flag"])
    chownow_ct     = sum(1 for r in final if "ChowNow" in r.get("Ordering Platform", ""))

    print(f"\n{'═'*65}")
    print(f"  COMPLETE  —  {len(final)} restaurants")
    print(f"{'═'*65}")
    print(f"  Operational:         {operational_ct}")
    print(f"  Closed/Not found:    {closed_ct + (len(final) - operational_ct - closed_ct)}")
    print(f"  Has online ordering: {yes_order_ct}")
    print(f"  No online ordering:  {no_order_ct}")
    if icp_ct:
        print(f"  ICP concerns:        {icp_ct}")
    if chownow_ct:
        print(f"  ChowNow customers:   {chownow_ct}")
    print(f"\n  Output: {fpath}")
    print(f"  Cache:  {GOOGLE_CACHE_FILE}  ({len(_google_cache)} entries)")
    print(f"{'═'*65}\n")

    # Final Telegram summary
    summary_lines = [
        f"✅ <b>Pipeline complete — {len(final)} restaurants</b>",
        f"Operational: {operational_ct}  |  Closed/Not found: {len(final) - operational_ct}",
        f"Has ordering: {yes_order_ct}  |  No ordering: {no_order_ct}",
    ]
    if chownow_ct:
        summary_lines.append(f"Existing ChowNow customers: {chownow_ct}")
    if icp_ct:
        summary_lines.append(f"ICP concerns flagged: {icp_ct}")
    total_cost = _api_calls * GOOGLE_COST_PER_CALL
    summary_lines.append(f"API cost this run: ${total_cost:.2f}")
    summary_lines.append(f"Output ready.")
    tg_notify("\n".join(summary_lines))


if __name__ == "__main__":
    asyncio.run(main())
