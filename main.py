"""
main.py — FastAPI backend for the APEX Solana Memecoin Tracker & AutoTrader.

Optimizations:
  - Single shared keep-alive HTTP connection pool (`runtime.get_http_session()`).
  - Batched DexScreener token-profiles & boosts polling (30 mints per 1 HTTP call vs 40 individual calls).
  - Non-blocking SQLite offload (`run_db`) on ALL API routes, WebSocket boot, and DB writes.
  - Bounded in-memory `seen_mints` cache so long-running server memory stays flat.
  - Exposes live `sol_price_usd` & `wallet_health` inside `/api/stats`.
"""
import asyncio
from collections import OrderedDict
from contextlib import asynccontextmanager
import json
import os
import sys
import time
from typing import Dict, List, Set

import aiohttp
import sqlite3
import tempfile
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.background import BackgroundTask

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from runtime import (
    alerts_configured,
    close_http_session,
    get_http_session,
    get_logger,
    setup_logging,
)
from database import (
    get_biggest_winners,
    get_recent_coins,
    get_stats,
    init_db,
    run_db,
    save_coin,
)
from paper import (
    get_paper_stats,
    get_recent_paper_trades,
    init_paper_db,
)
from autotrader import (
    PAPER_MODE,
    SOLANA_RPC,
    SWAP_CFG,
    TRADE_AMOUNT_SOL,
    check_rug_risk,
    monitor_loop,
    on_new_coin,
)
from pumpportal import (
    IncubatedToken,
    get_cached_sol_price_usd,
    is_duplicate_copycat,
    match_meta_cluster,
    register_surfaced_leader,
    run_pumpportal_feed,
)
from scorer import score_coin
from tracker import run_outcome_update
from news import match_breaking_catalyst, refresh_trends, run_news_ws_loop
from creator_guard import init_creator_db
from whale_tracker import get_wallet_health_summary, monitor_whale

setup_logging()
log = get_logger("Main")

# ── Constants ─────────────────────────────────────────────────────────────────
SEARCH_QUERIES = [
    "https://api.dexscreener.com/latest/dex/search?q=pump%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=solana%20new",
    "https://api.dexscreener.com/latest/dex/search?q=pump.fun",
    "https://api.dexscreener.com/latest/dex/search?q=ai%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=meme%20solana",
    "https://api.dexscreener.com/latest/dex/search?q=cat%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=dog%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=sol%20token",
    "https://api.dexscreener.com/latest/dex/search?q=raydium%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=pepe%20sol",
    "https://api.dexscreener.com/latest/dex/search?q=inu%20solana",
    "https://api.dexscreener.com/latest/dex/search?q=coin%20sol",
]

DEXSCREENER_PROFILES  = "https://api.dexscreener.com/token-profiles/latest/v1"
DEXSCREENER_BOOSTS    = "https://api.dexscreener.com/token-boosts/latest/v1"
DEXSCREENER_PAIRS_URL = "https://api.dexscreener.com/latest/dex/tokens/{}"
DEX_BATCH_SIZE        = 30

MIN_SCORE        = 35
MIN_TRADE_SCORE  = 80
POLL_INTERVAL    = 5      # seconds between discovery polls
TRACK_INTERVAL   = 60     # seconds between due-only outcome checks
MAX_SEEN_MINTS   = 25_000 # bounded RAM footprint over months of uptime

# Only surface coins in this MC range (MC_MIN scales dynamically with SOL price too)
MC_MIN  = 10_000
MC_MAX  = 1_000_000
LIQ_MIN = 2_500

FRONTEND_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "frontend")


class BoundedMintSet(set):
    """Set-compatible bounded cache that evicts oldest entries past `max_size`."""

    def __init__(self, max_size: int = MAX_SEEN_MINTS):
        super().__init__()
        self._order: OrderedDict[str, None] = OrderedDict()
        self._max_size = max_size

    def add(self, mint: str) -> None:
        if mint in self._order:
            return
        super().add(mint)
        self._order[mint] = None
        while len(self._order) > self._max_size:
            oldest, _ = self._order.popitem(last=False)
            super().discard(oldest)


# ── State ─────────────────────────────────────────────────────────────────────
seen_mints: Set[str]       = BoundedMintSet(MAX_SEEN_MINTS)
ws_clients: Set[WebSocket] = set()
search_idx: int            = 0


# ── WebSocket broadcast ────────────────────────────────────────────────────────
async def broadcast(payload: dict):
    if not ws_clients:
        return
    dead = set()
    msg = json.dumps(payload)
    for ws in list(ws_clients):
        try:
            await ws.send_text(msg)
        except Exception:
            dead.add(ws)
    ws_clients.difference_update(dead)


# ── Normalize DexScreener pair into scorer-compatible shape ───────────────────
def pair_to_raw(pair: dict) -> dict:
    info     = pair.get("info") or {}
    socials  = {s.get("type", "").lower(): s.get("url", "") for s in (info.get("socials") or [])}
    websites = [w.get("url", "") for w in (info.get("websites") or [])]
    return {
        "mint":            (pair.get("baseToken") or {}).get("address", ""),
        "name":            (pair.get("baseToken") or {}).get("name", "Unknown"),
        "symbol":          (pair.get("baseToken") or {}).get("symbol", "???"),
        "image_uri":       info.get("imageUrl", ""),
        "description":     "",
        "twitter":         socials.get("twitter", ""),
        "telegram":        socials.get("telegram", ""),
        "website":         websites[0] if websites else "",
        "reply_count":     0,
        "usd_market_cap":  pair.get("marketCap") or pair.get("fdv") or 0,
        "is_currently_live":          False,
        "king_of_the_hill_timestamp": None,
        "created_timestamp":          pair.get("pairCreatedAt"),
    }


# ── Process a batch of DexScreener pairs ──────────────────────────────────────
async def process_pairs(pairs: List[dict], session: aiohttp.ClientSession) -> List[dict]:
    new_found = []
    sol_usd = get_cached_sol_price_usd()
    dyn_mc_min = min(MC_MIN, 130.0 * sol_usd)  # allows sub-$10k discovery if SOL drops <$76

    for pair in pairs:
        if pair.get("chainId") != "solana":
            continue

        mint = (pair.get("baseToken") or {}).get("address", "")
        if not mint or mint in seen_mints:
            continue

        mc = float(pair.get("marketCap") or pair.get("fdv") or 0)
        if mc < dyn_mc_min or mc > MC_MAX:
            continue

        is_pumpfun = pair.get("dexId") == "pumpfun" or mint.endswith("pump")
        if not is_pumpfun:
            liq = float((pair.get("liquidity") or {}).get("usd") or 0)
            if liq < LIQ_MIN:
                continue

        created_ms = pair.get("pairCreatedAt")
        if created_ms:
            age_h = (time.time() * 1000 - created_ms) / 3_600_000
            if age_h > 24:
                continue

        seen_mints.add(mint)
        raw = pair_to_raw(pair)
        score, breakdown = score_coin(raw, sol_usd=sol_usd)

        # Cheap local wash-trade check BEFORE calling Helius RPC
        vol = (pair.get("volume") or {}).get("h24", 0) or 0
        txns = (pair.get("txns") or {}).get("h24") or {}
        total_txns = int(txns.get("buys") or 0) + int(txns.get("sells") or 0)

        if score >= 70 and total_txns > 0:
            avg_trade = vol / total_txns
            if avg_trade > 1500:
                score -= 100
                breakdown["flags"].append(f"WASH TRADING / BUNDLE DETECTED: Avg trade ${avg_trade:.0f}")

        if score < MIN_SCORE:
            continue

        # Only call Helius check_rug_risk for high-scoring candidates that survived wash-trade filter
        if score >= 70:
            is_rug, rug_msg = await check_rug_risk(mint, expected_mc=mc, session=session)
            if is_rug:
                score = max(0, score - 50)
                breakdown["flags"].append(f"BUNDLE RISK BLOCKED (-50 pts): {rug_msg}")

        if score < MIN_SCORE:
            continue

        record = {
            "mint":         mint,
            "name":         raw["name"],
            "symbol":       raw["symbol"],
            "image_uri":    raw["image_uri"],
            "description":  raw["description"],
            "twitter_url":  raw["twitter"],
            "telegram_url": raw["telegram"],
            "website_url":  raw["website"],
            "has_twitter":  bool(raw["twitter"]),
            "has_telegram": bool(raw["telegram"]),
            "has_website":  bool(raw["website"]),
            "reply_count":  0,
            "created_at":   (created_ms / 1000) if created_ms else time.time(),
            "detected_at":  time.time(),
            "initial_mc":   mc,
            "score":        score,
            "score_breakdown": breakdown,
        }

        if await run_db(save_coin, record):
            new_found.append(record)
            if score >= MIN_TRADE_SCORE:
                b_cat = match_breaking_catalyst(raw["symbol"], raw["name"])
                m_cat = None if b_cat else match_meta_cluster(raw["symbol"], raw["name"])
                cat_term = b_cat["term"] if b_cat else (m_cat["term"] if m_cat else "")
                hype_reason = (
                    f"BREAKING ({b_cat['term']}): {b_cat['headline'][:70]}" if b_cat
                    else (f"VIRAL META ({m_cat['term']}: {m_cat['count']} launches in 10m)" if m_cat else "")
                )
                is_dup, dup_msg = is_duplicate_copycat(raw["name"], raw["symbol"], mint, cat_term)
                if is_dup:
                    log.info(f"[CopycatBlocked] {raw['name']} (${raw['symbol']}) | {dup_msg}")
                else:
                    register_surfaced_leader(raw["name"], raw["symbol"], mint, cat_term)
                    asyncio.create_task(on_new_coin(
                        session=session,
                        mint=mint,
                        name=raw["name"],
                        entry_mc=mc,
                        pair_created_at=(created_ms / 1000) if created_ms else None,
                        is_breaking_hype=bool(b_cat or m_cat),
                        hype_reason=hype_reason,
                        prefetched_dex_pair=pair,
                    ))

    return new_found


# ── Real-Time Source: PumpPortal WebSocket + On-Chain Bonding Curve ───────────
async def handle_pumpportal_candidate(tok: IncubatedToken, live_mc_usd: float):
    """Process a token caught live entering the SOL-scaled Golden Discovery Zone on-chain."""
    mint = tok.mint
    if not mint or mint in seen_mints:
        return
    seen_mints.add(mint)

    session = get_http_session()
    sol_usd = get_cached_sol_price_usd()

    raw = {
        "mint":                       mint,
        "name":                       tok.name,
        "symbol":                     tok.symbol,
        "image_uri":                  "",
        "description":                "",
        "twitter":                    "",
        "telegram":                   "",
        "website":                    "",
        "reply_count":                0,
        "usd_market_cap":             live_mc_usd,
        "is_currently_live":          False,
        "king_of_the_hill_timestamp": None,
        "created_timestamp":          tok.created_at * 1000,
    }
    vol = 0.0
    total_txns = 0
    best_pair = None

    try:
        async with session.get(
            DEXSCREENER_PAIRS_URL.format(mint),
            timeout=aiohttp.ClientTimeout(total=6),
        ) as resp:
            if resp.status == 200:
                pdata = await resp.json(content_type=None)
                pairs = [p for p in (pdata.get("pairs") or []) if p.get("chainId") == "solana"]
                if pairs:
                    best_pair = max(pairs, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)
                    dex_raw = pair_to_raw(best_pair)
                    dex_raw["usd_market_cap"] = live_mc_usd
                    if not dex_raw.get("created_timestamp"):
                        dex_raw["created_timestamp"] = tok.created_at * 1000
                    raw = dex_raw
                    vol = float((best_pair.get("volume") or {}).get("h24") or 0)
                    txns = (best_pair.get("txns") or {}).get("h24") or {}
                    total_txns = int(txns.get("buys") or 0) + int(txns.get("sells") or 0)
    except Exception:
        pass

    score, breakdown = score_coin(raw, sol_usd=sol_usd)

    if tok.is_breaking_hype and tok.hype_reason:
        if "trend_bonus" not in breakdown:
            score = min(100, score + 20)
            breakdown["trend_bonus"] = {"score": 20, "max": 25, "reasons": [tok.hype_reason]}
            breakdown["flags"].append(f"NEWS/HYPE MATCH: {tok.hype_reason}")

    if score >= 70 and total_txns > 0:
        avg_trade = vol / total_txns
        if avg_trade > 1500:
            score -= 100
            breakdown["flags"].append(f"WASH TRADING / BUNDLE DETECTED: Avg trade ${avg_trade:.0f}")

    if score < MIN_SCORE:
        return

    if score >= 70:
        is_rug, rug_msg = await check_rug_risk(mint, expected_mc=live_mc_usd, session=session)
        if is_rug:
            score = max(0, score - 50)
            breakdown["flags"].append(f"BUNDLE RISK BLOCKED (-50 pts): {rug_msg}")

    if score < MIN_SCORE:
        return

    created_ts = (raw["created_timestamp"] / 1000) if raw.get("created_timestamp") else tok.created_at
    record = {
        "mint":            mint,
        "name":            raw["name"],
        "symbol":          raw["symbol"],
        "image_uri":       raw["image_uri"],
        "description":     raw["description"],
        "twitter_url":     raw["twitter"],
        "telegram_url":    raw["telegram"],
        "website_url":     raw["website"],
        "has_twitter":     bool(raw["twitter"]),
        "has_telegram":    bool(raw["telegram"]),
        "has_website":     bool(raw["website"]),
        "reply_count":     0,
        "created_at":      created_ts,
        "detected_at":     time.time(),
        "initial_mc":      live_mc_usd,
        "score":           score,
        "score_breakdown": breakdown,
    }

    if await run_db(save_coin, record):
        age_s = time.time() - created_ts
        hype_tag = f" | [HYPE: {tok.hype_reason}]" if tok.is_breaking_hype else ""
        log.info(f"[PumpPortal] LIVE HIT | {raw['name']} (${raw['symbol']}) | MC ${live_mc_usd/1000:.1f}k | Age {age_s:.0f}s | Score {score}{hype_tag}")
        await broadcast({"type": "new_coin", "coin": record})
        if score >= MIN_TRADE_SCORE:
            is_dup, dup_msg = is_duplicate_copycat(raw["name"], raw["symbol"], mint, tok.catalyst_term)
            if is_dup:
                log.info(f"[CopycatBlocked] {raw['name']} (${raw['symbol']}) | {dup_msg}")
            else:
                register_surfaced_leader(raw["name"], raw["symbol"], mint, tok.catalyst_term)
                asyncio.create_task(on_new_coin(
                    session=session,
                    mint=mint,
                    name=raw["name"],
                    entry_mc=live_mc_usd,
                    pair_created_at=created_ts,
                    is_breaking_hype=tok.is_breaking_hype,
                    hype_reason=tok.hype_reason,
                    prefetched_dex_pair=best_pair,
                ))


# ── Source A: rotating keyword search ─────────────────────────────────────────
async def poll_search(session: aiohttp.ClientSession, url: str) -> List[dict]:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data  = await resp.json(content_type=None)
                pairs = data.get("pairs") or []
                return await process_pairs(pairs, session)
            elif resp.status == 429:
                log.warning("[Poll] DexScreener search 429 rate-limited -- waiting 20s")
                await asyncio.sleep(20)
            else:
                log.debug(f"[Poll] Search HTTP {resp.status}")
    except asyncio.CancelledError:
        raise
    except Exception as e:
        log.warning(f"[Poll] Search error: {e}")
    return []


# ── Source B: BATCHED token profiles & boosts (1-2 calls vs 40 calls!) ────────
async def poll_profiles(session: aiohttp.ClientSession) -> List[dict]:
    """Fetch profiles + boosts concurrently, deduplicate unseen mints, and batch-query 30 mints per call."""
    async def _fetch_list(endpoint: str) -> List[dict]:
        try:
            async with session.get(endpoint, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                if resp.status == 200:
                    items = await resp.json(content_type=None)
                    return items if isinstance(items, list) else []
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
        return []

    prof_items, boost_items = await asyncio.gather(
        _fetch_list(DEXSCREENER_PROFILES),
        _fetch_list(DEXSCREENER_BOOSTS),
    )

    unseen_addrs: List[str] = []
    seen_local: Set[str] = set()
    for src in (prof_items, boost_items):
        sol_count = 0
        for item in src:
            if item.get("chainId") != "solana":
                continue
            sol_count += 1
            if sol_count > 25:
                break
            addr = item.get("tokenAddress") or ""
            if addr and addr not in seen_mints and addr not in seen_local:
                seen_local.add(addr)
                unseen_addrs.append(addr)

    if not unseen_addrs:
        return []

    found: List[dict] = []
    for i in range(0, len(unseen_addrs), DEX_BATCH_SIZE):
        chunk = unseen_addrs[i : i + DEX_BATCH_SIZE]
        try:
            async with session.get(
                DEXSCREENER_PAIRS_URL.format(",".join(chunk)),
                timeout=aiohttp.ClientTimeout(total=10),
            ) as pr:
                if pr.status == 200:
                    pdata = await pr.json(content_type=None)
                    pairs = pdata.get("pairs") or []
                    # Deduplicate by mint picking highest-liquidity pair before processing
                    best_by_mint: Dict[str, dict] = {}
                    for p in pairs:
                        if p.get("chainId") != "solana":
                            continue
                        m = (p.get("baseToken") or {}).get("address") or ""
                        if not m:
                            continue
                        liq = float((p.get("liquidity") or {}).get("usd") or 0)
                        prev = best_by_mint.get(m)
                        if prev is None or liq > float((prev.get("liquidity") or {}).get("usd") or 0):
                            best_by_mint[m] = p
                    new = await process_pairs(list(best_by_mint.values()), session)
                    found.extend(new)
                elif pr.status == 429:
                    log.warning("[Poll] DexScreener profiles batch 429 -- pausing 10s")
                    await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass
    return found


# ── Main poll loop ─────────────────────────────────────────────────────────────
async def poll_loop():
    global search_idx
    session = get_http_session()
    poll_count = 0

    while True:
        found = []
        try:
            found = await poll_profiles(session)
            url = SEARCH_QUERIES[search_idx % len(SEARCH_QUERIES)]
            search_idx += 1
            keyword_found = await poll_search(session, url)
            found.extend(keyword_found)

            for coin in found:
                await broadcast({"type": "new_coin", "coin": coin})

            if found:
                log.info(f"[Poll] #{poll_count} -- {len(found)} saved | {len(seen_mints)} seen total")
            elif poll_count % 12 == 0:
                log.info(f"[Poll] #{poll_count} -- scanning... | {len(seen_mints)} seen")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error(f"[Poll] Unexpected error: {e}")

        poll_count += 1
        await asyncio.sleep(POLL_INTERVAL)


# ── Outcome tracking loop ──────────────────────────────────────────────────────
async def track_loop():
    await asyncio.sleep(5)
    while True:
        try:
            n = await run_outcome_update()
            if n:
                stats = await _build_full_stats()
                await broadcast({"type": "stats_update", "stats": stats})
                log.info(f"[Track] Updated {n} due MC snapshot(s) in batch")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error(f"[Track] Error: {e}")
        await asyncio.sleep(TRACK_INTERVAL)


async def news_loop():
    """Refresh trending coins and news keywords every 5 minutes."""
    while True:
        try:
            await refresh_trends()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error(f"[News] Error: {e}")
        await asyncio.sleep(5 * 60)


async def _build_full_stats() -> dict:
    """Non-blocking combined stats payload for `/api/stats` and WebSocket pushes."""
    stats, paper_stats = await asyncio.gather(
        run_db(get_stats),
        run_db(get_paper_stats),
    )
    stats["paper"] = paper_stats
    stats["sol_price_usd"] = round(get_cached_sol_price_usd(), 2)
    stats["wallet_health"] = get_wallet_health_summary()
    return stats


# ── Lifespan ──────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    await run_db(init_db)
    await run_db(init_paper_db)
    await run_db(init_creator_db)
    recent = await run_db(get_recent_coins, 5000, 0)
    for coin in recent:
        seen_mints.add(coin["mint"])
    log.info(f"[Boot] {len(seen_mints)} existing coins pre-loaded (indexed WAL SQLite)")

    # Warm shared HTTP pool & fetch trends on boot
    get_http_session()
    await refresh_trends()

    poll_task    = asyncio.create_task(poll_loop())
    pump_task    = asyncio.create_task(run_pumpportal_feed(SOLANA_RPC, seen_mints, handle_pumpportal_candidate))
    track_task   = asyncio.create_task(track_loop())
    news_task    = asyncio.create_task(news_loop())
    news_ws_task = asyncio.create_task(run_news_ws_loop())
    trader_task  = asyncio.create_task(monitor_loop())
    whale_task   = asyncio.create_task(monitor_whale())

    mode = "PAPER" if PAPER_MODE else "LIVE MAINNET"
    alert_txt = "ON" if alerts_configured() else "OFF (configure Discord/Telegram in .env)"
    if PAPER_MODE:
        log.info(f"[Boot] AutoTrader started in {mode} mode ({TRADE_AMOUNT_SOL} SOL/trade) | Live Swap Engine: STANDBY | Alerts: {alert_txt}")
    else:
        pk = SWAP_CFG.wallet_pubkey
        cap_txt = f" | SmokeCap={SWAP_CFG.live_smoke_max_trades}" if SWAP_CFG.live_smoke_max_trades > 0 else ""
        log.info(
            f"[Boot] AutoTrader started in {mode} mode ({TRADE_AMOUNT_SOL} SOL/trade | MaxOpen={SWAP_CFG.live_max_open_trades}{cap_txt} "
            f"| Wallet {pk[:6]}..{pk[-4:]} | Router={SWAP_CFG.router_mode} | Sender={SWAP_CFG.sender_region.upper()} | Alerts: {alert_txt})"
        )
    log.info("[Boot] PumpPortal WS + Helius Whale WS + Meta-Cluster Radar + TreeNews <1s WS + Shared HTTP Pool started")
    log.info("[Boot] Open http://localhost:8000 in your browser")

    yield

    for t in (poll_task, pump_task, track_task, news_task, news_ws_task, trader_task, whale_task):
        t.cancel()
    await asyncio.gather(
        poll_task, pump_task, track_task, news_task, news_ws_task, trader_task, whale_task,
        return_exceptions=True,
    )
    await close_http_session()


# ── FastAPI app ────────────────────────────────────────────────────────────────
app = FastAPI(title="APEX Memecoin Tracker", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=FRONTEND_DIR), name="static")


@app.get("/")
async def root():
    return FileResponse(os.path.join(FRONTEND_DIR, "index.html"))


@app.get("/api/coins")
async def api_coins(limit: int = 150, offset: int = 0):
    return JSONResponse(await run_db(get_recent_coins, limit, offset))


@app.get("/api/biggest_winners")
async def api_biggest_winners(limit: int = 50):
    return JSONResponse(await run_db(get_biggest_winners, limit))


@app.get("/api/stats")
async def api_stats():
    return JSONResponse(await _build_full_stats())


@app.get("/api/paper_trades")
async def api_paper_trades(limit: int = 50):
    return JSONResponse(await run_db(get_recent_paper_trades, limit))


def _create_clean_db_snapshot(src_path: str) -> str:
    """Create a 100% consistent online SQLite backup snapshot safe under WAL mode."""
    fd, tmp_path = tempfile.mkstemp(prefix="coins_export_", suffix=".db")
    os.close(fd)
    src = sqlite3.connect(src_path, timeout=30.0)
    dst = sqlite3.connect(tmp_path)
    try:
        src.backup(dst)
    finally:
        dst.close()
        src.close()
    return tmp_path


@app.get("/api/export_db")
async def api_export_db():
    db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "coins.db")
    if not os.path.exists(db_path):
        return JSONResponse({"error": "Database not found"}, status_code=404)
    snap_path = await run_db(_create_clean_db_snapshot, db_path)
    return FileResponse(
        snap_path,
        filename="coins.db",
        media_type="application/octet-stream",
        background=BackgroundTask(lambda p=snap_path: os.path.exists(p) and os.remove(p)),
    )


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    ws_clients.add(ws)
    try:
        coins, stats = await asyncio.gather(
            run_db(get_recent_coins, 50, 0),
            _build_full_stats(),
        )
        await ws.send_text(json.dumps({"type": "initial", "coins": coins, "stats": stats}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        ws_clients.discard(ws)


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info")
