import asyncio
import html
import json
import logging
import os
import re
import sqlite3
import time
from io import BytesIO

import httpx
from PIL import Image, ImageDraw, ImageFont

logging.basicConfig(
    format="%(asctime)s | %(levelname)s | %(message)s", level=logging.INFO
)
log = logging.getLogger("ape-scanner")
logging.getLogger("httpx").setLevel(logging.WARNING)

# ---------- CONFIG (all editable from Railway Variables) ----------
BOT_TOKEN = os.environ["BOT_TOKEN"]
_main = os.environ["MAIN_CHANNEL_ID"].strip()
MAIN_CHANNEL = int(_main) if _main.lstrip("-").isdigit() else _main

DATA_DIR = os.environ.get("DATA_DIR", ".")
CHAINS = {
    c.strip().upper()
    for c in os.environ.get("CHAINS", "BSC,ETH,ROBINHOOD,SOLANA").split(",")
    if c.strip()
}
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "60"))        # seconds
MIN_LIQUIDITY = float(os.environ.get("MIN_LIQUIDITY", "5000"))    # USD
MIN_VOLUME = float(os.environ.get("MIN_VOLUME", "5000"))          # USD, 24h
MIN_MCAP = float(os.environ.get("MIN_MCAP", "0"))                 # USD
MAX_AGE_HOURS = float(os.environ.get("MAX_AGE_HOURS", "24"))      # only "new" pairs
WATCH_HOURS = float(os.environ.get("WATCH_HOURS", "6"))           # keep re-checking a token this long
MAX_POSTS_PER_CYCLE = int(os.environ.get("MAX_POSTS_PER_CYCLE", "5"))

# Image on every alert: chart (DexScreener chart image) | card | banner | none
# "chart" falls back to card, then banner, then plain text.
IMAGE_MODE = os.environ.get("IMAGE_MODE", "chart").strip().lower()
FONT_FILE = os.environ.get("FONT_FILE", "font.ttf")  # optional bold .ttf in your repo
BANNER_FILE = os.environ.get("BANNER_FILE", "banner.jpg")
BANNER_URL = os.environ.get("BANNER_URL", "").strip()

# Link for the "Boost Token" button
BOOST_URL = os.environ.get("BOOST_URL", "https://t.me/ApePumpBot").strip()

os.makedirs(DATA_DIR, exist_ok=True)

FEEDS = [
    "https://api.dexscreener.com/token-profiles/latest/v1",
    "https://api.dexscreener.com/token-boosts/latest/v1",
]
TOKENS_URL = "https://api.dexscreener.com/tokens/v1/{chain}/{addrs}"
OG_URL = "https://cdn.dexscreener.com/token-images/og/{chain}/{pair}?timestamp={ts}"
TG_URL = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"
TG_PHOTO_URL = f"https://api.telegram.org/bot{BOT_TOKEN}/sendPhoto"
BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)

BASE58_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def chain_label(chain_id):
    """DexScreener chainId -> label, or None if not one of the wanted chains."""
    c = (chain_id or "").lower()
    label = None
    if c == "bsc":
        label = "BSC"
    elif c == "ethereum":
        label = "ETH"
    elif "robinhood" in c:
        label = "ROBINHOOD"
    elif c == "solana":
        label = "SOLANA"
    return label if label in CHAINS else None


def norm(addr):
    """EVM addresses are lowercased. Solana addresses are case-sensitive, so kept as is."""
    addr = (addr or "").strip()
    return addr.lower() if addr.startswith("0x") else addr


def valid_addr(addr, chain_id):
    if (chain_id or "").lower() == "solana":
        return bool(BASE58_RE.match(addr))
    return addr.startswith("0x") and len(addr) == 42


# ---------- DUPLICATE STORAGE ----------
db = sqlite3.connect(os.path.join(DATA_DIR, "seen.db"))
db.execute("CREATE TABLE IF NOT EXISTS seen (address TEXT PRIMARY KEY)")
db.commit()


def already_seen(addr):
    return db.execute("SELECT 1 FROM seen WHERE address=?", (addr,)).fetchone() is not None


def claim(addr):
    cur = db.execute("INSERT OR IGNORE INTO seen(address) VALUES (?)", (addr,))
    db.commit()
    return cur.rowcount == 1


def unclaim(addr):
    db.execute("DELETE FROM seen WHERE address=?", (addr,))
    db.commit()


# ---------- STATE ----------
pending = {}          # addr -> (chainId, first_seen_ts)
dropped = set()       # addrs we gave up on
known_chain_ids = set()
banner_file_id = None  # Telegram file_id of the fallback banner, cached after first upload


# ---------- HELPERS ----------
def fmt(n):
    if n is None:
        return "N/A"
    n = float(n)
    for div, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if n >= div:
            return f"${n / div:.1f}{suffix}"
    return f"${n:.0f}"


async def get_json(client, url):
    try:
        r = await client.get(url, timeout=20)
        if r.status_code == 429:
            log.warning("DexScreener rate limit, backing off")
            await asyncio.sleep(10)
            return []
        r.raise_for_status()
        data = r.json()
        if isinstance(data, list):
            return data
        return data.get("pairs") or []
    except Exception as e:
        log.warning("Request failed (%s): %s", url[:60], e)
        return []


def best_pairs(pairs):
    """Best (highest liquidity) pair per base-token address."""
    best = {}
    for p in pairs or []:
        if not chain_label(p.get("chainId")):
            continue
        addr = norm((p.get("baseToken") or {}).get("address"))
        if not addr:
            continue
        liq = (p.get("liquidity") or {}).get("usd") or 0
        cur = best.get(addr)
        if cur is None or liq > ((cur.get("liquidity") or {}).get("usd") or 0):
            best[addr] = p
    return best


def check(pair):
    """Returns 'ok', 'wait' (not good enough yet) or 'old' (give up)."""
    created = pair.get("pairCreatedAt")
    if created and (time.time() * 1000 - created) > MAX_AGE_HOURS * 3600 * 1000:
        return "old"
    liq = (pair.get("liquidity") or {}).get("usd") or 0
    vol = (pair.get("volume") or {}).get("h24") or 0
    mc = pair.get("marketCap") or pair.get("fdv") or 0
    if liq >= MIN_LIQUIDITY and vol >= MIN_VOLUME and mc >= MIN_MCAP:
        return "ok"
    return "wait"


def socials_line(pair):
    """Builds the '🔗 Socials: Website | Twitter | ...' line, or '' if none."""
    info = pair.get("info") or {}
    links, seen_urls = [], set()

    for w in info.get("websites") or []:
        url = (w.get("url") or "").strip()
        if url and url not in seen_urls:
            seen_urls.add(url)
            label = html.escape((w.get("label") or "Website").strip().title())
            links.append(f'<a href="{html.escape(url, quote=True)}">{label}</a>')

    for s in info.get("socials") or []:
        url = (s.get("url") or "").strip()
        if url and url not in seen_urls:
            seen_urls.add(url)
            label = html.escape((s.get("type") or "Link").strip().title())
            links.append(f'<a href="{html.escape(url, quote=True)}">{label}</a>')

    if not links:
        return ""
    return "\n\n🔗 Socials: " + " | ".join(links)


def build_message(pair, addr):
    token = pair.get("baseToken") or {}
    name = html.escape(token.get("name") or "Unknown")
    symbol = html.escape(token.get("symbol") or "???")
    chain = chain_label(pair.get("chainId"))
    mc = pair.get("marketCap") or pair.get("fdv")
    vol = (pair.get("volume") or {}).get("h24")
    return (
        f"<b>{name}</b> joined Ape Trending 🦧\n\n"
        f"⛓️ {chain}\n\n"
        f"${symbol}\n\n"
        f"<code>{addr}</code>\n\n"
        f"Mc: {fmt(mc)} | Vol: {fmt(vol)}"
        f"{socials_line(pair)}"
    )


def build_buttons(pair):
    """Two inline buttons under every alert: View Chart + Boost Token."""
    if not pair:
        return None
    url = (pair.get("url") or "").strip()
    if not url.startswith("https://"):
        url = f"https://dexscreener.com/{pair.get('chainId')}/{pair.get('pairAddress')}"
    return {
        "inline_keyboard": [[
            {"text": "📊 View Chart", "url": url},
            {"text": "⚡ Boost Token", "url": BOOST_URL},
        ]]
    }


# ---------- CARD IMAGE (fallback) ----------
CARD_W, CARD_H = 1280, 560
C_BG = (0, 0, 0)
C_BLUE = (30, 144, 255)
C_WHITE = (255, 255, 255)
C_GREY = (190, 190, 190)
C_RED = (232, 52, 74)
C_GREEN = (46, 204, 113)

CHAIN_NAMES = {"SOLANA": "Solana", "BSC": "BSC", "ETH": "Ethereum", "ROBINHOOD": "Robinhood Chain"}
CHAIN_COLORS = {
    "SOLANA": (130, 80, 230),
    "BSC": (240, 185, 11),
    "ETH": (98, 126, 234),
    "ROBINHOOD": (0, 200, 5),
}

FONT_PATHS = [
    FONT_FILE,
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/dejavu/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/TTF/DejaVuSans-Bold.ttf",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "DejaVuSans-Bold.ttf",
]
_fonts = {}


def get_font(size):
    if size in _fonts:
        return _fonts[size]
    font = None
    for path in FONT_PATHS:
        try:
            font = ImageFont.truetype(path, size)
            break
        except Exception:
            continue
    if font is None:
        font = ImageFont.load_default(size)  # built into Pillow 10.1+
    _fonts[size] = font
    return font


def fit_font(draw, text, max_w, start, min_size):
    size = start
    while size > min_size:
        f = get_font(size)
        if draw.textlength(text, font=f) <= max_w:
            return f
        size -= 4
    return get_font(min_size)


def signed_pct(v):
    try:
        v = float(v)
    except (TypeError, ValueError):
        return None, C_GREY
    return f"{v:+.2f}%", (C_RED if v < 0 else C_GREEN)


def age_text(pair):
    created = pair.get("pairCreatedAt")
    if not created:
        return None
    mins = max(0, (time.time() * 1000 - created) / 60000)
    if mins < 60:
        return f"Age: {int(mins)}m"
    if mins < 2880:
        return f"Age: {mins / 60:.0f}h"
    return f"Age: {mins / 1440:.0f}d"


def make_card(pair, icon_bytes=None):
    img = Image.new("RGB", (CARD_W, CARD_H), C_BG)
    d = ImageDraw.Draw(img)

    token = pair.get("baseToken") or {}
    symbol = (token.get("symbol") or "???").strip()
    name = (token.get("name") or "").strip()
    chain = chain_label(pair.get("chainId")) or ""

    # coin icon (or a colored circle with the first letter)
    size, ix, iy = 130, 50, 40
    placed = False
    if icon_bytes:
        try:
            ic = Image.open(BytesIO(icon_bytes)).convert("RGBA").resize((size, size))
            mask = Image.new("L", (size, size), 0)
            ImageDraw.Draw(mask).ellipse((0, 0, size - 1, size - 1), fill=255)
            img.paste(ic, (ix, iy), mask)
            placed = True
        except Exception:
            placed = False
    if not placed:
        d.ellipse((ix, iy, ix + size, iy + size), fill=CHAIN_COLORS.get(chain, (90, 90, 90)))
        d.text((ix + size / 2, iy + size / 2), symbol[:1].upper(),
               font=get_font(72), fill=C_WHITE, anchor="mm")

    # title + subtitle
    title = f"${symbol}"
    if name and name.lower() != symbol.lower():
        title += f"  ({name[:16]})"
    d.text((210, 82), title, font=fit_font(d, title, 860, 78, 36), fill=C_WHITE, anchor="lm")
    d.text((CARD_W - 50, 82), "24H", font=get_font(46), fill=C_WHITE, anchor="rm")
    d.text((210, 142), f"{CHAIN_NAMES.get(chain, chain)}  •  Live Market Snapshot",
           font=get_font(40), fill=C_WHITE, anchor="lm")

    # numbers
    mc = pair.get("marketCap") or pair.get("fdv")
    vol = (pair.get("volume") or {}).get("h24")
    liq = (pair.get("liquidity") or {}).get("usd")

    mc_sub, mc_color = signed_pct((pair.get("priceChange") or {}).get("h24"))
    t = (pair.get("txns") or {}).get("h24") or {}
    n_tx = (t.get("buys") or 0) + (t.get("sells") or 0)
    vol_sub = f"{n_tx:,} txns" if n_tx else None

    columns = [
        (50, "MCAP", fmt(mc), mc_sub, mc_color),
        (460, "24H VOL", fmt(vol), vol_sub, C_GREY),
        (870, "LIQUIDITY", fmt(liq), age_text(pair), C_GREY),
    ]
    for x, label, value, sub, color in columns:
        d.text((x + 8, 280), label, font=get_font(58), fill=C_BLUE, anchor="lm")
        d.text((x, 365), value, font=fit_font(d, value, 390, 112, 50), fill=C_WHITE, anchor="lm")
        if sub:
            d.text((x + 8, 470), sub, font=fit_font(d, sub, 390, 54, 30), fill=color, anchor="lm")

    buf = BytesIO()
    img.save(buf, "PNG")
    return buf.getvalue()


async def fetch_icon(client, pair):
    url = ((pair.get("info") or {}).get("imageUrl") or "").strip()
    if not url.startswith("https://"):
        return None
    try:
        r = await client.get(url, timeout=15, follow_redirects=True)
        if r.status_code == 200 and len(r.content) < 5_000_000:
            return r.content
    except Exception as e:
        log.warning("Icon fetch failed: %s", e)
    return None


async def build_card(client, pair):
    try:
        icon = await fetch_icon(client, pair)
        content = await asyncio.to_thread(make_card, pair, icon)
        return ("card.png", content, "image/png")
    except Exception:
        log.exception("Card generation failed")
        return None


# ---------- CHART IMAGE (DexScreener) ----------
async def fetch_chart_image(client, pair):
    chain = pair.get("chainId")
    pair_addr = pair.get("pairAddress")
    if not chain or not pair_addr:
        return None
    for attempt in range(2):
        url = OG_URL.format(chain=chain, pair=pair_addr, ts=int(time.time() * 1000))
        try:
            r = await client.get(
                url, timeout=25, follow_redirects=True, headers={"User-Agent": BROWSER_UA}
            )
            ctype = (r.headers.get("content-type") or "").split(";")[0].strip().lower()
            if r.status_code == 200 and ctype.startswith("image/") and len(r.content) > 2000:
                ext = "jpg" if "jpeg" in ctype or "jpg" in ctype else "png"
                return (f"chart.{ext}", r.content, ctype)
            log.warning(
                "Chart image not ready (%s, %s, %s bytes)",
                r.status_code, ctype, len(r.content),
            )
        except Exception as e:
            log.warning("Chart image fetch failed: %s", e)
        if attempt == 0:
            await asyncio.sleep(3)
    return None


async def build_image(client, pair):
    """Returns (filename, bytes, mime) or None."""
    if not pair or IMAGE_MODE == "none":
        return None
    if IMAGE_MODE == "banner":
        return None  # banner handled in send_with_image
    if IMAGE_MODE == "chart":
        img = await fetch_chart_image(client, pair)
        if img:
            return img
        log.info("Chart image unavailable, using card instead")
    return await build_card(client, pair)


# ---------- SENDING ----------
async def send_with_image(client, caption, image=None, markup=None):
    """Sends image + caption. True = sent, False = failed, None = no image available."""
    global banner_file_id
    data = {"chat_id": str(MAIN_CHANNEL), "caption": caption, "parse_mode": "HTML"}
    if markup:
        data["reply_markup"] = json.dumps(markup)
    files = None
    using_banner = False

    if image:
        fname, content, mime = image
        files = {"photo": (fname, content, mime)}
    elif IMAGE_MODE == "none":
        return None
    elif banner_file_id:
        data["photo"] = banner_file_id
        using_banner = True
    elif BANNER_URL:
        data["photo"] = BANNER_URL
        using_banner = True
    elif os.path.exists(BANNER_FILE):
        with open(BANNER_FILE, "rb") as f:
            files = {"photo": (os.path.basename(BANNER_FILE), f.read())}
        using_banner = True
    else:
        return None

    try:
        r = await client.post(TG_PHOTO_URL, data=data, files=files, timeout=40)
        if r.status_code != 200:
            log.error("Telegram photo error: %s", r.text[:200])
            return False
        if using_banner and not banner_file_id:
            photos = r.json().get("result", {}).get("photo") or []
            if photos:
                banner_file_id = photos[-1]["file_id"]
        return True
    except Exception as e:
        log.error("Telegram photo send failed: %s", e)
        return False


async def send(client, text, pair=None):
    markup = build_buttons(pair)

    # Try image + caption first. Captions max out at 1024 characters.
    if len(text) <= 1024:
        image = await build_image(client, pair)
        res = await send_with_image(client, text, image, markup)
        if res is True:
            return True
        # image missing or failed: fall back to the plain text message

    payload = {
        "chat_id": MAIN_CHANNEL,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if markup:
        payload["reply_markup"] = markup
    for _ in range(3):
        try:
            r = await client.post(TG_URL, json=payload, timeout=20)
            if r.status_code == 429:
                wait = r.json().get("parameters", {}).get("retry_after", 5)
                await asyncio.sleep(wait + 1)
                continue
            if r.status_code != 200:
                log.error("Telegram error: %s", r.text[:200])
                return False
            return True
        except Exception as e:
            log.error("Telegram send failed: %s", e)
            await asyncio.sleep(3)
    return False


# ---------- MAIN CYCLE ----------
async def cycle(client):
    # 1) discover candidates from DexScreener feeds
    for url in FEEDS:
        for item in await get_json(client, url):
            chain_id = item.get("chainId")
            if chain_id and chain_id not in known_chain_ids:
                known_chain_ids.add(chain_id)
                log.info("DexScreener chainId seen: %s", chain_id)
            if not chain_label(chain_id):
                continue
            addr = norm(item.get("tokenAddress"))
            if not valid_addr(addr, chain_id):
                continue
            if addr in pending or addr in dropped or already_seen(addr):
                continue
            pending[addr] = (chain_id, time.time())
            log.info("New candidate %s on %s", addr, chain_id)

    # 2) re-check pending candidates in batches of 30 per chain
    by_chain = {}
    now = time.time()
    for addr, (chain_id, first_seen) in list(pending.items()):
        if now - first_seen > WATCH_HOURS * 3600:
            pending.pop(addr, None)
            dropped.add(addr)
            continue
        by_chain.setdefault(chain_id, []).append(addr)

    posts = 0
    for chain_id, addrs in by_chain.items():
        for i in range(0, len(addrs), 30):
            batch = addrs[i:i + 30]
            pairs = await get_json(
                client, TOKENS_URL.format(chain=chain_id, addrs=",".join(batch))
            )
            best = best_pairs(pairs)
            for addr in batch:
                pair = best.get(addr)
                if not pair:
                    continue  # no pair yet, keep waiting
                verdict = check(pair)
                if verdict == "old":
                    pending.pop(addr, None)
                    dropped.add(addr)
                elif verdict == "ok":
                    if posts >= MAX_POSTS_PER_CYCLE:
                        continue  # stays pending, posted next cycle
                    if not claim(addr):
                        pending.pop(addr, None)
                        continue
                    if await send(client, build_message(pair, addr), pair):
                        log.info("Posted %s", addr)
                        posts += 1
                        await asyncio.sleep(1)
                    else:
                        unclaim(addr)
                        continue
                    pending.pop(addr, None)

    if len(dropped) > 5000:
        dropped.clear()


async def main():
    log.info(
        "Scanner started | chains=%s | liq>=%s vol>=%s age<=%sh | image=%s",
        ",".join(sorted(CHAINS)), MIN_LIQUIDITY, MIN_VOLUME, MAX_AGE_HOURS, IMAGE_MODE,
    )
    async with httpx.AsyncClient(headers={"User-Agent": "ape-scanner/1.0"}) as client:
        while True:
            try:
                await cycle(client)
            except Exception:
                log.exception("Cycle failed")
            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    asyncio.run(main())