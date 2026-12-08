import asyncio
import html
import logging
import os
import sqlite3
import time

import httpx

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
    for c in os.environ.get("CHAINS", "BSC,ETH,ROBINHOOD").split(",")
    if c.strip()
}
POLL_INTERVAL = int(os.environ.get("POLL_INTERVAL", "60"))        # seconds
MIN_LIQUIDITY = float(os.environ.get("MIN_LIQUIDITY", "5000"))    # USD
MIN_VOLUME = float(os.environ.get("MIN_VOLUME", "5000"))          # USD, 24h
MIN_MCAP = float(os.environ.get("MIN_MCAP", "0"))                 # USD
MAX_AGE_HOURS = float(os.environ.get("MAX_AGE_HOURS", "24"))      # only "new" pairs
WATCH_HOURS = float(os.environ.get("WATCH_HOURS", "6"))           # keep re-checking a token this long
MAX_POSTS_PER_CYCLE = int(os.environ.get("MAX_POSTS_PER_CYCLE", "5"))

os.makedirs(DATA_DIR, exist_ok=True)

FEEDS = [
    "https://api.dexscreener.com/token-profiles/latest/v1",
    "https://api.dexscreener.com/token-boosts/latest/v1",
]
TOKENS_URL = "https://api.dexscreener.com/tokens/v1/{chain}/{addrs}"
TG_URL = f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage"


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
    return label if label in CHAINS else None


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
        addr = ((p.get("baseToken") or {}).get("address") or "").lower()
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


async def send(client, text):
    payload = {
        "chat_id": MAIN_CHANNEL,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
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
            addr = (item.get("tokenAddress") or "").lower()
            if not (addr.startswith("0x") and len(addr) == 42):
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
                    if await send(client, build_message(pair, addr)):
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
        "Scanner started | chains=%s | liq>=%s vol>=%s age<=%sh",
        ",".join(sorted(CHAINS)), MIN_LIQUIDITY, MIN_VOLUME, MAX_AGE_HOURS,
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