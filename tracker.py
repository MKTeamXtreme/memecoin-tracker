"""
tracker.py — High-Efficiency Batched Outcome Snapshot Tracker.

Reduces DexScreener, Helius RPC, and SQLite load by ~90-95%:
  1. Queries ONLY coins actually DUE for their 1m / 5m / 15m / 1hr / 24hr snapshot (`due_only=True`).
  2. Batches up to 30 mints per SINGLE DexScreener HTTP request (`/latest/dex/tokens/m1,m2,...`).
  3. Batches all missing Pump.fun mints into 1 single Helius `getMultipleAccounts` RPC call.
  4. Skips `update_paper_trade` entirely unless a mint is actually an open legacy paper trade.
  5. Commits all snapshot updates in ONE single SQLite transaction via `asyncio.to_thread`.
"""
import asyncio
import time
from typing import Any, Dict, List, Optional

import aiohttp

from database import get_pending_tracking, run_db, update_coin_snapshots_batch
from paper import get_open_paper_mints, update_paper_trade
from pumpportal import fetch_batch_pump_curves_usd
from runtime import get_http_session, get_logger, get_rpc_url

log = get_logger("Tracker")

DEXSCREENER_BATCH_URL = "https://api.dexscreener.com/latest/dex/tokens/{}"
DEX_BATCH_SIZE = 30
STALE_EXPIRE_SECS = 26 * 3600  # Auto-complete dead/delisted tokens after 26h even if APIs return None


async def fetch_batch_dexscreener_mcs(
    session: aiohttp.ClientSession,
    mints: List[str],
) -> Dict[str, float]:
    """Fetch USD market caps for up to 30 mints per single DexScreener HTTP request."""
    mc_map: Dict[str, float] = {}
    if not mints:
        return mc_map

    for i in range(0, len(mints), DEX_BATCH_SIZE):
        chunk = mints[i : i + DEX_BATCH_SIZE]
        url = DEXSCREENER_BATCH_URL.format(",".join(chunk))
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=12)) as resp:
                if resp.status == 429:
                    log.warning("DexScreener batch 429 rate-limited — pausing 4s")
                    await asyncio.sleep(4)
                    continue
                if resp.status != 200:
                    continue
                data = await resp.json(content_type=None)
                pairs = data.get("pairs") or []
                # Pick highest-liquidity Solana pair per baseToken address
                best_liq: Dict[str, float] = {}
                for p in pairs:
                    if p.get("chainId") != "solana":
                        continue
                    addr = (p.get("baseToken") or {}).get("address") or ""
                    if not addr:
                        continue
                    mc = p.get("marketCap") or p.get("fdv")
                    if not mc:
                        continue
                    liq = float((p.get("liquidity") or {}).get("usd") or 0.0)
                    if addr not in mc_map or liq > best_liq.get(addr, -1.0):
                        mc_map[addr] = float(mc)
                        best_liq[addr] = liq
        except Exception as e:
            log.debug(f"DexScreener batch fetch error: {e}")

        if i + DEX_BATCH_SIZE < len(mints):
            await asyncio.sleep(0.25)

    return mc_map


async def fetch_mc(session: Optional[aiohttp.ClientSession], mint: str) -> Optional[float]:
    """Single-mint helper kept for backward compatibility."""
    sess = session or get_http_session()
    dex = await fetch_batch_dexscreener_mcs(sess, [mint])
    if mint in dex:
        return dex[mint]
    rpc = await fetch_batch_pump_curves_usd(sess, [mint], get_rpc_url())
    return rpc.get(mint)


async def run_outcome_update() -> int:
    """Batch-fetch and persist MC snapshots ONLY for coins currently due."""
    pending = await run_db(get_pending_tracking, True, 200)
    if not pending:
        return 0

    session = get_http_session()
    rpc_url = get_rpc_url()
    now = time.time()

    # Filter out any coins whose 24hr snapshot is already filled (just mark done)
    to_fetch: List[Dict[str, Any]] = []
    batch_updates: List[Dict[str, Any]] = []

    for coin in pending:
        elapsed = now - coin["detected_at"]
        if coin["mc_24hr"] is not None:
            batch_updates.append({"mint": coin["mint"], "mc": None, "fields": [], "mark_done": True})
            continue
        if elapsed < 55:
            continue
        to_fetch.append(coin)

    if to_fetch:
        mints = [c["mint"] for c in to_fetch]

        # 1. Batched DexScreener (30 mints per HTTP request!)
        mc_map = await fetch_batch_dexscreener_mcs(session, mints)

        # 2. Batched on-chain Pump.fun curve fallback (up to 100 mints in 1 Helius RPC call!)
        missing_pump = [m for m in mints if m not in mc_map and m.endswith("pump")]
        if missing_pump:
            curve_mcs = await fetch_batch_pump_curves_usd(session, missing_pump, rpc_url)
            for m, v in curve_mcs.items():
                if v is not None and v > 0:
                    mc_map[m] = v

        # 3. Only check legacy paper_trades for mints that actually have an OPEN non-APEX trade
        open_legacy = await run_db(get_open_paper_mints, True)

        for coin in to_fetch:
            mint = coin["mint"]
            elapsed = now - coin["detected_at"]
            mc = mc_map.get(mint)

            if mc is None:
                # Auto-retire dead/unlisted coins older than 26h so they don't loop forever
                if elapsed >= STALE_EXPIRE_SECS:
                    batch_updates.append({"mint": mint, "mc": None, "fields": [], "mark_done": True})
                continue

            due_fields: List[str] = []
            mark_done = False

            if elapsed >= 58 and coin["mc_1min"] is None:
                due_fields.append("mc_1min")
            if elapsed >= 5 * 60 and coin["mc_5min"] is None:
                due_fields.append("mc_5min")
            if elapsed >= 15 * 60 and coin["mc_15min"] is None:
                due_fields.append("mc_15min")
            if elapsed >= 60 * 60 and coin["mc_1hr"] is None:
                due_fields.append("mc_1hr")
            if elapsed >= 24 * 60 * 60 and coin["mc_24hr"] is None:
                due_fields.append("mc_24hr")
                mark_done = True

            if due_fields or mark_done:
                batch_updates.append({
                    "mint": mint,
                    "mc": mc,
                    "fields": due_fields,
                    "mark_done": mark_done,
                })

            if mint in open_legacy:
                await run_db(update_paper_trade, mint, mc, elapsed, False)

    if not batch_updates:
        return 0

    return await run_db(update_coin_snapshots_batch, batch_updates)
