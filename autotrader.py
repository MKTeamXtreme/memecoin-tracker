"""
autotrader.py — High-Speed APEX Automated Trading Engine.

Optimizations & Safeguards:
  - Direct JSON-RPC `check_rug_risk` on the shared keep-alive HTTP pool (replaces slow per-call AsyncClient).
  - Parallel pre-buy checks (`asyncio.gather` across rug, creator-guard, and buy-pressure -> ~0.8-1.8s faster entries).
  - Reuses prefetched DexScreener pair data across discovery/whale -> buy_coin (zero duplicate HTTP round-trips).
  - Self-calibrating SOL-scaled Pump.fun entry windows (works cleanly at $50, $72, $140, or $250 SOL).
  - Batched `monitor_loop` (1 `getMultipleAccounts` RPC call + 1 batched DexScreener fallback for all open trades)
    with non-blocking isolated per-mint exit tasks so one slow live sell never stalls other open positions.
  - Non-blocking SQLite via `run_db`, wallet auto-health feedback, and Discord/Telegram phone alerts.
"""

from __future__ import annotations

import asyncio
import re
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

import aiohttp

from creator_guard import check_creator_risk, record_rugged_coin
from database import get_connection, run_db
from paper import open_paper_trade, update_paper_trade
from pumpportal import (
    fetch_batch_pump_curves_usd,
    fetch_pump_curve_mc_usd,
    get_cached_sol_price_usd,
    get_sol_price_usd,
)
from runtime import fire_alert, get_http_session, get_logger, get_rpc_url
from swap_engine import (
    SOL_MINT,
    SwapConfig,
    SwapResult,
    buy_token_live,
    load_swap_config,
    sell_token_live,
)
from tracker import fetch_batch_dexscreener_mcs

# ── CONFIG ────────────────────────────────────────────────────────────────────
SWAP_CFG         = load_swap_config(default_rpc=get_rpc_url())
SOLANA_RPC       = SWAP_CFG.rpc_url
PAPER_MODE       = not SWAP_CFG.live_mode   # Stays True unless APEX_LIVE_MODE=true + valid WALLET_PRIVATE_KEY in .env
TRADE_AMOUNT_SOL = 0.02 if PAPER_MODE else SWAP_CFG.live_trade_sol
TIER1_SELL_AT    = 1.40          # Tier 1: Sell 50% at 1.40x (banks 0.70x principal & raises floor to 0.95x)
TIER2_SELL_AT    = 1.75          # Tier 2: Sell 35% at 1.75x (banks +0.6125x -> 1.3125x locked + 15% remaining)
TIER3_SELL_AT    = 2.50          # Tier 3: Sell 10% at 2.50x (banks +0.25x -> 1.5625x locked + 5% Moonbag!)
MIN_COIN_AGE_SECS = 110          # Min token age at discovery (filters slot-0 dumps)

# SOL-denominated curve bounds (self-calibrating at ANY SOL/USD price!)
# Reference at $72 SOL: 210 SOL = $15.1k, 325 SOL = $23.4k, 250 SOL = $18.0k, 400 SOL = $28.8k
DISCOVERY_MIN_SOL        = 210.0
DISCOVERY_MAX_SOL        = 325.0
FAST_TRACK_DISC_MIN_SOL  = 175.0
BUY_MIN_SOL              = 250.0
BUY_MAX_SOL              = 400.0
FAST_TRACK_BUY_MIN_SOL   = 200.0
SMART_MONEY_MIN_SOL      = 138.0
SMART_MONEY_SINGLE_MAX   = 195.0
SMART_MONEY_CONF_MAX     = 1180.0

# Legacy USD reference constants (kept for external imports/diagnostics)
MIN_DISCOVERY_MC = 15_000
MAX_ENTRY_MC     = 23_500
MIN_1MIN_MC      = 18_000
MAX_1MIN_MC      = 29_000
KOTH_TRAP_LOW    = 30_800
KOTH_TRAP_HIGH   = 33_800

STOP_LOSS_AT        = 0.58       # Structural stop loss at 0.58x
TRAILING_STOP_PCT   = 0.28       # Trailing stop loss for moonbag/remainder (28% drop from peak)
MOONBAG_EXIT_HRS    = 24         # Sell moonbag after 24 hours
MIN_1MIN_MULT       = 1.16       # Min 45s staircase mult from discovery (+16%)
MAX_1MIN_MULT       = 1.54       # Max 45s staircase mult from discovery (+54% blow-off cap)
MAX_OPEN_TRADES     = 4 if PAPER_MODE else SWAP_CFG.live_max_open_trades
POLL_SECS           = 3          # Price monitor tick interval (seconds)
MAX_LIVE_EXIT_FAILS = 6          # Close dead/illiquid live trade locally after N failed exit attempts

DEXSCREENER_URL = "https://api.dexscreener.com/latest/dex/tokens/{}"

log = get_logger("TRADER")


# ── TRADE STATE ───────────────────────────────────────────────────────────────
@dataclass
class Trade:
    mint:           str
    name:           str
    entry_mc:       float
    is_news_match:  bool = False
    entry_time:     float = field(default_factory=time.time)
    sol_invested:   float = TRADE_AMOUNT_SOL
    half_sold:      bool  = False
    tier2_sold:     bool  = False
    tier3_sold:     bool  = False
    sold_half_sol:  float = 0.0
    sold_tier2_sol: float = 0.0
    sold_tier3_sol: float = 0.0
    peak_mult:      float = 0.0
    sol_returned:   float = 0.0
    closed:         bool  = False
    close_reason:   str   = ""
    exit_fail_count: int  = 0
    buy_source:     str   = ""
    wallet_labels:  str   = ""

    @property
    def elapsed_hrs(self) -> float:
        return (time.time() - self.entry_time) / 3600

    @property
    def pnl(self) -> float:
        return self.sol_returned - self.sol_invested


open_trades: Dict[str, Trade] = {}
closed_trades: list = []
_in_flight_buys: Set[str] = set()       # Prevents async race where 2 signals fire before RPC buy finishes
_active_exit_mints: Set[str] = set()    # Per-mint lock for non-blocking concurrent trade exits
_live_session_buys: int = 0             # Counts confirmed live buys this session for LIVE_SMOKE_MAX_TRADES fuse


# ── PRICE FETCHERS (SINGLE + BATCHED) ─────────────────────────────────────────
async def fetch_current_mc(session: Optional[aiohttp.ClientSession], mint: str) -> Optional[float]:
    sess = session or get_http_session()
    onchain_mc = await fetch_pump_curve_mc_usd(sess, mint, SOLANA_RPC)
    if onchain_mc is not None and onchain_mc > 0:
        return onchain_mc

    try:
        async with sess.get(DEXSCREENER_URL.format(mint), timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json(content_type=None)
            pairs = data.get("pairs") or []
            if not pairs:
                return None
            best = max(pairs, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)
            mc = best.get("marketCap") or best.get("fdv")
            return float(mc) if mc else None
    except Exception:
        return None


async def fetch_batch_current_mcs(
    session: Optional[aiohttp.ClientSession],
    mints: List[str],
) -> Dict[str, float]:
    """
    Fetch live USD market caps for ALL open trades with minimal RPC/API calls:
      1. ONE batched `getMultipleAccounts` Helius RPC call for all active Pump.fun bonding curves.
      2. ONE batched DexScreener call (`/latest/dex/tokens/m1,m2,...`) for graduated/non-pump tokens.
    """
    if not mints:
        return {}
    sess = session or get_http_session()
    mc_map: Dict[str, float] = {}

    pump_mints = [m for m in mints if m.endswith("pump")]
    if pump_mints:
        curve_res = await fetch_batch_pump_curves_usd(sess, pump_mints, SOLANA_RPC)
        for m, v in curve_res.items():
            if v is not None and v > 0:
                mc_map[m] = v

    missing = [m for m in mints if m not in mc_map]
    if missing:
        dex_res = await fetch_batch_dexscreener_mcs(sess, missing)
        for m, v in dex_res.items():
            if v is not None and v > 0:
                mc_map[m] = v

    return mc_map


async def fetch_dex_pair(session: Optional[aiohttp.ClientSession], mint: str) -> Optional[dict]:
    """Fetch the highest-liquidity Solana pair from DexScreener once (reused for name + m5 orderflow)."""
    sess = session or get_http_session()
    try:
        async with sess.get(DEXSCREENER_URL.format(mint), timeout=aiohttp.ClientTimeout(total=6)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json(content_type=None)
            pairs = [p for p in (data.get("pairs") or []) if p.get("chainId") == "solana"]
            if not pairs:
                pairs = data.get("pairs") or []
            if not pairs:
                return None
            return max(pairs, key=lambda p: (p.get("liquidity") or {}).get("usd") or 0)
    except Exception:
        return None


async def check_buy_pressure(
    session: Optional[aiohttp.ClientSession],
    mint: str,
    prefetched_pair: Optional[dict] = None,
) -> Tuple[bool, str]:
    """Verify m5 buys outnumber sells on DexScreener (zero HTTP call if `prefetched_pair` is provided)."""
    try:
        best = prefetched_pair
        if best is None:
            best = await fetch_dex_pair(session, mint)
        if not best:
            return True, "OK"
        m5 = (best.get("txns") or {}).get("m5") or {}
        buys = int(m5.get("buys") or 0)
        sells = int(m5.get("sells") or 0)
        if buys > 0 and sells >= buys:
            return False, f"Sell pressure dominates (m5 buys={buys} <= sells={sells})"
        return True, f"Orderflow OK (m5 buys={buys}, sells={sells})"
    except Exception:
        return True, "OK"


# ── LIVE SWAP ENGINE HELPERS ──────────────────────────────────────────────────
def _active_swap_cfg(wallet_pubkey: str = "", private_key_b58: str = "") -> SwapConfig:
    """Return active SwapConfig, honoring explicit key overrides if supplied."""
    if not private_key_b58:
        return SWAP_CFG
    from swap_engine import derive_pubkey
    pub = wallet_pubkey or derive_pubkey(private_key_b58)
    return SwapConfig(
        live_mode=not PAPER_MODE,
        private_key_b58=private_key_b58,
        wallet_pubkey=pub,
        rpc_url=SWAP_CFG.rpc_url,
        jupiter_api_key=SWAP_CFG.jupiter_api_key,
        live_trade_sol=SWAP_CFG.live_trade_sol,
        live_max_open_trades=SWAP_CFG.live_max_open_trades,
        live_smoke_max_trades=SWAP_CFG.live_smoke_max_trades,
        min_wallet_reserve_sol=SWAP_CFG.min_wallet_reserve_sol,
        daily_max_loss_sol=SWAP_CFG.daily_max_loss_sol,
        buy_slippage_pct=SWAP_CFG.buy_slippage_pct,
        sell_slippage_pct=SWAP_CFG.sell_slippage_pct,
        emergency_slippage_pct=SWAP_CFG.emergency_slippage_pct,
        priority_fee_sol=SWAP_CFG.priority_fee_sol,
        emergency_priority_sol=SWAP_CFG.emergency_priority_sol,
        router_mode=SWAP_CFG.router_mode,
        sender_region=SWAP_CFG.sender_region,
    )


def _check_daily_loss_breaker_sync() -> Tuple[bool, str]:
    """Pause new LIVE buys if realized APEX losses in the last 24h exceed DAILY_MAX_LOSS_SOL."""
    if PAPER_MODE:
        return True, "OK"
    conn = None
    try:
        conn = get_connection()
        since = time.time() - 86400
        daily_pnl = conn.execute(
            "SELECT COALESCE(SUM(profit_sol), 0) FROM paper_trades "
            "WHERE strategy = 'APEX' AND status = 'CLOSED' AND buy_reason LIKE '%LIVE tx:%' AND created_at >= ?",
            (since,),
        ).fetchone()[0] or 0.0
        if daily_pnl <= -SWAP_CFG.daily_max_loss_sol:
            return False, f"24h realized loss {daily_pnl:+.4f} SOL hit daily breaker (-{SWAP_CFG.daily_max_loss_sol:.2f} SOL)"
    except Exception as e:
        log.warning(f"Could not check daily loss breaker: {e}")
    finally:
        if conn:
            conn.close()
    return True, "OK"


def _sync_live_trade_to_db(trade: Trade, current_mc: float, exit_sol_last: float = 0.0) -> None:
    """Persist actual confirmed LIVE fill state & realized SOL into paper_trades."""
    conn = None
    try:
        conn = get_connection()
        peak_mc = max(trade.entry_mc * trade.peak_mult, current_mc)
        mult = current_mc / trade.entry_mc if trade.entry_mc > 0 else 0.0
        rem_frac = 0.05 if trade.tier3_sold else (0.15 if trade.tier2_sold else (0.50 if trade.half_sold else 1.0))
        if trade.closed:
            profit = trade.sol_returned - trade.sol_invested
            conn.execute(
                """UPDATE paper_trades
                   SET sold_half = ?, sold_half_sol = ?,
                       sold_tier2 = ?, sold_tier2_sol = ?,
                       sold_tier3 = ?, sold_tier3_sol = ?,
                       peak_mc = MAX(COALESCE(peak_mc, 0), ?),
                       exit_mc = ?, exit_sol = ?, profit_sol = ?, status = 'CLOSED'
                   WHERE mint = ?""",
                (
                    1 if trade.half_sold else 0, trade.sold_half_sol,
                    1 if trade.tier2_sold else 0, trade.sold_tier2_sol,
                    1 if trade.tier3_sold else 0, trade.sold_tier3_sol,
                    peak_mc, current_mc, exit_sol_last, profit, trade.mint,
                ),
            )
        else:
            mtm_profit = trade.sol_returned + (trade.sol_invested * rem_frac * mult) - trade.sol_invested
            conn.execute(
                """UPDATE paper_trades
                   SET sold_half = ?, sold_half_sol = ?,
                       sold_tier2 = ?, sold_tier2_sol = ?,
                       sold_tier3 = ?, sold_tier3_sol = ?,
                       peak_mc = MAX(COALESCE(peak_mc, 0), ?),
                       profit_sol = ?
                   WHERE mint = ?""",
                (
                    1 if trade.half_sold else 0, trade.sold_half_sol,
                    1 if trade.tier2_sold else 0, trade.sold_tier2_sol,
                    1 if trade.tier3_sold else 0, trade.sold_tier3_sol,
                    peak_mc, mtm_profit, trade.mint,
                ),
            )
        conn.commit()
    except Exception as e:
        log.error(f"Could not sync live trade {trade.mint[:8]}.. to DB: {e}")
    finally:
        if conn:
            conn.close()


async def execute_swap(
    session: Optional[aiohttp.ClientSession],
    input_mint: str,
    output_mint: str,
    amount_sol: float,
    wallet_pubkey: str = "",
    private_key_b58: str = "",
) -> Optional[str]:
    """Legacy-compatible buy/sell wrapper backed by swap_engine."""
    if PAPER_MODE:
        log.info(f"[PAPER] Would swap {amount_sol:.4f} SOL: {input_mint[:8]}... -> {output_mint[:8]}...")
        return "PAPER_TX"
    sess = session or get_http_session()
    cfg = _active_swap_cfg(wallet_pubkey, private_key_b58)
    if input_mint == SOL_MINT:
        res = await buy_token_live(sess, cfg, output_mint, amount_sol)
        return res.signature if res.ok else None
    res = await sell_token_live(sess, cfg, input_mint, pct_of_remaining=1.0, is_final_exit=True)
    return res.signature if res.ok else None


# ── FAST DIRECT-RPC RUG / BUNDLE / SYBIL CHECKER ──────────────────────────────
async def check_rug_risk(
    mint: str,
    expected_mc: float = 0.0,
    session: Optional[aiohttp.ClientSession] = None,
) -> Tuple[bool, str]:
    """
    Check top holders via direct JSON-RPC `getTokenLargestAccounts` on the shared HTTP pool
    (eliminating slow per-call `solana.rpc.async_api.AsyncClient` creation & SSL handshakes).
    Detects sniper bundles, 500-wallet micro-shard Sybil bundlers, and stale DexScreener caches.
    """
    try:
        sess = session or get_http_session()
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenLargestAccounts",
            "params": [mint],
        }
        async with sess.post(SOLANA_RPC, json=payload, timeout=aiohttp.ClientTimeout(total=7)) as resp:
            if resp.status != 200:
                return False, "Could not fetch holders"
            data = await resp.json(content_type=None)

        vals = ((data.get("result") or {}).get("value")) or []
        if not vals:
            return False, "Could not fetch holders"

        amounts: List[float] = []
        for acc in vals:
            ui_amt = acc.get("uiAmount")
            if ui_amt is None and acc.get("uiAmountString"):
                try:
                    ui_amt = float(acc["uiAmountString"])
                except ValueError:
                    ui_amt = 0.0
            if ui_amt:
                amounts.append(float(ui_amt))

        amounts.sort(reverse=True)
        if len(amounts) < 2:
            return False, "Not enough holders to check"

        is_pump = mint.endswith("pump")
        if is_pump and amounts[0] > 1_000_000_000:
            return True, f"Counterfeit pump supply ({amounts[0]/1e6:.0f}M > 1B)"

        # SOL-scaled stale DexScreener cache blocker (~200 SOL MC -> ~$14.4k @ $72, ~$28k @ $140)
        stale_min_usd = 200.0 * get_cached_sol_price_usd()
        if is_pump and expected_mc >= stale_min_usd and amounts[0] > 780_000_000:
            return True, f"Already rugged on-chain / stale DexScreener cache (curve holds {amounts[0]/1e6:.1f}M)"

        holders = amounts[1:]

        top1 = holders[0] / 1_000_000_000 * 100 if len(holders) > 0 else 0.0
        if top1 > 4.5:
            return True, f"Single sniper holds {top1:.1f}% (>4.5%)"

        top2 = sum(holders[:2]) / 1_000_000_000 * 100 if len(holders) >= 2 else top1
        if top2 > 7.5:
            return True, f"Top 2 snipers hold {top2:.1f}% (>7.5% dev split risk)"

        top3 = sum(holders[:3]) / 1_000_000_000 * 100 if len(holders) >= 3 else top2
        if top3 > 10.5:
            return True, f"Top 3 snipers hold {top3:.1f}% (>10.5% bundle risk)"

        top5 = sum(holders[:5]) / 1_000_000_000 * 100 if len(holders) >= 5 else top3
        if top5 > 16.0:
            return True, f"Top 5 snipers hold {top5:.1f}% (>16.0% cluster risk)"

        top_all = sum(holders) / 1_000_000_000 * 100
        if top_all > 50.0:
            return True, f"Top wallets hold {top_all:.1f}% (>50.0% cabal risk)"

        circulating = max(1.0, 1_000_000_000 - amounts[0])
        if circulating >= 25_000_000:
            top5_circ = sum(holders[:5]) / circulating * 100
            top19_circ = sum(holders) / circulating * 100
            if top5_circ > 38.0:
                return True, f"Top 5 hold {top5_circ:.1f}% of circulating float (>38% Jito bundle risk)"
            if top19_circ > 75.0:
                return True, f"Top 19 hold {top19_circ:.1f}% of circulating float (>75% Jito bundle risk)"
            if is_pump and 200_000_000 <= amounts[0] <= 780_000_000 and circulating >= 200_000_000 and top19_circ < 15.0:
                return True, f"Micro-shard Sybil bundler: Top 19 hold only {top19_circ:.1f}% of {circulating/1e6:.0f}M float (<15%)"

        return False, f"Clean supply (Top1={top1:.1f}%, Top5={top5:.1f}%, Total={top_all:.1f}%)"
    except Exception as e:
        log.error(f"Rug check failed: {e}")
        return False, "Check failed"


def _fetch_db_open_apex_mints_sync() -> Optional[Set[str]]:
    conn = None
    try:
        conn = get_connection()
        rows = conn.execute(
            "SELECT mint FROM paper_trades WHERE status = 'OPEN' AND strategy IN ('V4', 'V5', 'APEX')"
        ).fetchall()
        return {r[0] for r in rows}
    except Exception as e:
        log.error(f"Could not sync open_trades with DB: {e}")
        return None
    finally:
        if conn:
            conn.close()


async def _prune_closed_open_trades() -> None:
    """Remove any in-memory open_trades that are already CLOSED in SQLite so MAX_OPEN_TRADES never deadlocks."""
    if not open_trades:
        return
    db_open = await run_db(_fetch_db_open_apex_mints_sync)
    if db_open is None:
        return
    for m in list(open_trades.keys()):
        if m not in db_open:
            closed_trades.append(open_trades.pop(m))


# ── PARALLELIZED BUY PIPELINE ─────────────────────────────────────────────────
async def buy_coin(
    session: Optional[aiohttp.ClientSession],
    mint: str,
    name: str,
    entry_mc: float,
    wallet_pubkey: str = "",
    private_key_b58: str = "",
    is_news_match: bool = False,
    buy_reason: str = "",
    buy_source: str = "STAIRCASE",
    prefetched_dex_pair: Optional[dict] = None,
    wallet_labels: str = "",
):
    global _live_session_buys
    sess = session or get_http_session()

    await _prune_closed_open_trades()
    if mint in open_trades or mint in _in_flight_buys:
        return

    if not PAPER_MODE and SWAP_CFG.live_smoke_max_trades > 0:
        if (_live_session_buys + len(_in_flight_buys)) >= SWAP_CFG.live_smoke_max_trades:
            log.info(
                f"SMOKE TEST CAP REACHED ({_live_session_buys}/{SWAP_CFG.live_smoke_max_trades} live trades) | "
                f"Skipping {name} — check Solscan fills, then set LIVE_SMOKE_MAX_TRADES=0 when ready."
            )
            return

    active_at_risk = [t for t in open_trades.values() if not t.half_sold and not t.closed]
    if (len(active_at_risk) + len(_in_flight_buys)) >= MAX_OPEN_TRADES:
        log.warning(f"MAX ACTIVE TRADES ({MAX_OPEN_TRADES}) REACHED | Skipping {name} to preserve cashflow.")
        return

    if not PAPER_MODE:
        breaker_ok, breaker_msg = await run_db(_check_daily_loss_breaker_sync)
        if not breaker_ok:
            log.warning(f"DAILY LOSS BREAKER | Skipping {name} | {breaker_msg}")
            fire_alert("Daily Loss Circuit Breaker Hit", breaker_msg, level="warn", is_paper=False)
            return

    _in_flight_buys.add(mint)
    try:
        # Run ALL 3 pre-buy safety checks CONCURRENTLY (~50-65% faster than serial!)
        (is_rug, rug_msg), (is_bad_creator, creator_msg), (bp_ok, bp_msg) = await asyncio.gather(
            check_rug_risk(mint, expected_mc=entry_mc, session=sess),
            check_creator_risk(sess, mint, SOLANA_RPC),
            check_buy_pressure(sess, mint, prefetched_pair=prefetched_dex_pair),
        )
        if is_rug:
            log.warning(f"RUG PREVENTED | {name} | {rug_msg} - Aborting buy.")
            return
        if is_bad_creator:
            log.warning(f"SERIAL RUGGER BLOCKED | {name} | {creator_msg} - Aborting buy.")
            return
        if not bp_ok:
            log.warning(f"SELL PRESSURE BLOCKED | {name} | {bp_msg} - Aborting buy.")
            return

        details = [p for p in [buy_reason, rug_msg, bp_msg if bp_msg != "OK" else ""] if p]
        full_reason = " | ".join(details)

        invest_amt = TRADE_AMOUNT_SOL
        news_tag = f" [{buy_source}]" if buy_source else ""
        log.info(f"BUY | {name} | MC ${entry_mc/1000:.1f}k | {invest_amt} SOL{news_tag} | Why: {full_reason} {'[PAPER]' if PAPER_MODE else '[LIVE]'}")

        actual_entry_mc = entry_mc
        live_sig = ""
        if not PAPER_MODE:
            cfg = _active_swap_cfg(wallet_pubkey, private_key_b58)
            swap_sol_sent = invest_amt
            res = await buy_token_live(sess, cfg, mint, invest_amt)
            if not res.ok:
                log.error(f"LIVE BUY FAILED | {name} | {res.error}")
                fire_alert(f"Live Buy Failed: {name}", res.error, level="warn", mint=mint, is_paper=False)
                return
            _live_session_buys += 1
            live_sig = res.signature or ""
            if res.sol_delta is not None and res.sol_delta < 0:
                invest_amt = round(abs(res.sol_delta), 6)

            # Exact on-chain fill cost-basis so a 2s post-buy dip can never trick Tier 1 into selling early
            computed_fill = False
            if mint.endswith("pump") and res.tokens_received_ui and res.tokens_received_ui > 0:
                sol_usd = await get_sol_price_usd(sess)
                exact_fill_mc = (swap_sol_sent / res.tokens_received_ui) * 1_000_000_000.0 * sol_usd
                if entry_mc * 0.35 <= exact_fill_mc <= entry_mc * 3.0:
                    actual_entry_mc = exact_fill_mc
                    computed_fill = True
                    log.info(
                        f"LIVE FILL COST-BASIS | {name} | Exact fill MC ${actual_entry_mc/1000:.2f}k "
                        f"({res.tokens_received_ui:,.0f} tokens for {swap_sol_sent:.4f} SOL @ ${sol_usd:.2f}/SOL)"
                    )
            if not computed_fill:
                post_mc = await fetch_current_mc(sess, mint)
                if post_mc and post_mc > 0:
                    actual_entry_mc = post_mc
            full_reason = f"{full_reason} | LIVE tx:{live_sig[:8]}.. ({res.router})"

        await run_db(
            open_paper_trade,
            mint, actual_entry_mc, invest_amt, "APEX", full_reason, buy_source,
        )

        open_trades[mint] = Trade(
            is_news_match=is_news_match,
            sol_invested=invest_amt,
            mint=mint,
            name=name,
            entry_mc=actual_entry_mc,
            buy_source=buy_source,
            wallet_labels=wallet_labels,
        )

        fire_alert(
            f"BUY {name} ({buy_source})",
            f"Entry MC: ${actual_entry_mc/1000:.1f}k | Size: {invest_amt:.4f} SOL\n{buy_reason}",
            level="buy",
            mint=mint,
            tx_sig=live_sig,
            is_paper=PAPER_MODE,
        )
    finally:
        _in_flight_buys.discard(mint)


# ── SELL ──────────────────────────────────────────────────────────────────────
async def sell_coin(
    session: Optional[aiohttp.ClientSession],
    trade: Trade,
    fraction: float,
    reason: str,
    wallet_pubkey: str = "",
    private_key_b58: str = "",
    pct_of_remaining: Optional[float] = None,
    is_final_exit: bool = False,
    is_emergency: bool = False,
) -> SwapResult:
    log.info(f"SELL {int(fraction*100)}% | {trade.name} | Reason: {reason} {'[PAPER]' if PAPER_MODE else '[LIVE]'}")

    if PAPER_MODE:
        return SwapResult(ok=True, signature="PAPER_TX", router="paper")

    sess = session or get_http_session()
    cfg = _active_swap_cfg(wallet_pubkey, private_key_b58)
    rem_pct = 1.0 if is_final_exit else (pct_of_remaining if pct_of_remaining is not None else fraction)
    return await sell_token_live(
        session=sess,
        cfg=cfg,
        mint=trade.mint,
        pct_of_remaining=rem_pct,
        is_final_exit=is_final_exit,
        is_emergency=is_emergency,
    )


def _extract_wallet_labels(buy_reason: str) -> str:
    """Recover smart-money wallet labels from stored buy_reason on server restart."""
    if not buy_reason:
        return ""
    m = re.search(r"Smart-Money (?:buy by |[\d]+-wallet confluence \()([^@)]+)", buy_reason)
    return m.group(1).strip() if m else ""


def _restore_open_v4_trades_sync():
    conn = None
    try:
        conn = get_connection()
        rows = conn.execute("""
            SELECT pt.mint, COALESCE(c.name, pt.mint) as name, pt.entry_mc, pt.invested_sol,
                   pt.sold_half, pt.sold_half_sol, COALESCE(pt.sold_tier2, 0) as sold_tier2,
                   COALESCE(pt.sold_tier2_sol, 0) as sold_tier2_sol, pt.peak_mc, pt.created_at,
                   COALESCE(pt.sold_tier3, 0) as sold_tier3, COALESCE(pt.sold_tier3_sol, 0) as sold_tier3_sol,
                   COALESCE(pt.buy_source, '') as buy_source, COALESCE(pt.buy_reason, '') as buy_reason
            FROM paper_trades pt
            LEFT JOIN coins c ON c.mint = pt.mint
            WHERE pt.status = 'OPEN' AND pt.strategy IN ('V4', 'V5', 'APEX')
        """).fetchall()
        for r in rows:
            mint = r[0]
            if mint not in open_trades:
                entry_mc = float(r[2] or 1.0)
                peak_mc = float(r[8] or entry_mc)
                b_src = str(r[12] or "")
                b_rsn = str(r[13] or "")
                open_trades[mint] = Trade(
                    mint=mint,
                    name=str(r[1]),
                    entry_mc=entry_mc,
                    entry_time=float(r[9] or time.time()),
                    sol_invested=float(r[3] or TRADE_AMOUNT_SOL),
                    half_sold=bool(r[4]),
                    tier2_sold=bool(r[6]),
                    tier3_sold=bool(r[10]),
                    sold_half_sol=float(r[5] or 0.0),
                    sold_tier2_sol=float(r[7] or 0.0),
                    sold_tier3_sol=float(r[11] or 0.0),
                    peak_mult=peak_mc / entry_mc if entry_mc > 0 else 1.0,
                    sol_returned=float(r[5] or 0.0) + float(r[7] or 0.0) + float(r[11] or 0.0),
                    buy_source=b_src,
                    wallet_labels=_extract_wallet_labels(b_rsn) if b_src == "SMART_MONEY" else "",
                )
        if rows:
            log.info(f"Restored {len(rows)} OPEN trade(s) from database into 3s monitor loop.")
    except Exception as e:
        log.error(f"Could not restore open trades: {e}")
    finally:
        if conn:
            conn.close()


def restore_open_v4_trades():
    """Reload any OPEN V4/V5/APEX trades from SQLite on startup."""
    _restore_open_v4_trades_sync()


def _notify_wallet_health_on_close(trade: Trade, current_mc: float, mult: float) -> None:
    if trade.buy_source != "SMART_MONEY" or not trade.wallet_labels:
        return
    try:
        from whale_tracker import record_wallet_trade_outcome
        is_rug = (current_mc <= 4_500) or (mult <= 0.25)
        record_wallet_trade_outcome(trade.wallet_labels, trade.pnl, is_instant_rug=is_rug)
    except Exception:
        pass


# ── NON-BLOCKING PER-MINT EXIT PROCESSOR ──────────────────────────────────────
async def _process_trade_tick(
    session: aiohttp.ClientSession,
    mint: str,
    trade: Trade,
    current_mc: float,
    wallet_pubkey: str,
    private_key_b58: str,
) -> None:
    """
    Evaluate & execute all stop/tier/trailing/24h exits for a SINGLE trade in isolation.
    Protected by `_active_exit_mints` so live swap retries on Trade A NEVER stall monitoring Trade B!
    """
    try:
        mult = current_mc / trade.entry_mc if trade.entry_mc > 0 else 0.0
        trade.peak_mult = max(trade.peak_mult, mult)
        elapsed_secs = time.time() - trade.entry_time

        if PAPER_MODE:
            await run_db(update_paper_trade, mint, current_mc, elapsed_secs, True)

        # ── INITIAL STOP LOSS (0.58x) OR 180s STAGNATION TIME-STOP ──
        is_failed_breakout = (not trade.half_sold and elapsed_secs >= 180 and mult <= 0.95 and trade.peak_mult < 1.18)
        if (mult <= STOP_LOSS_AT or is_failed_breakout) and not trade.half_sold:
            reason_str = "180s stagnation time-stop" if is_failed_breakout else "stop loss"
            res = await sell_coin(
                session, trade, 1.0, reason_str, wallet_pubkey, private_key_b58,
                pct_of_remaining=1.0, is_final_exit=True, is_emergency=(not is_failed_breakout),
            )
            if not PAPER_MODE and not res.ok:
                trade.exit_fail_count += 1
                log.error(f"LIVE STOP SELL FAILED ({trade.exit_fail_count}/{MAX_LIVE_EXIT_FAILS}) | {trade.name} | {res.error}")
                if trade.exit_fail_count < MAX_LIVE_EXIT_FAILS:
                    return
                log.error(f"Giving up on illiquid/dead live exit for {trade.name} after {MAX_LIVE_EXIT_FAILS} tries.")

            sol_back = (res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else (trade.sol_invested * mult))
            trade.sol_returned += max(0.0, sol_back)
            trade.closed = True
            trade.close_reason = f"{reason_str} at {mult:.2f}x"
            log.info(f"STOP ({reason_str.upper()}) | {trade.name} | {mult:.2f}x | PnL: {trade.pnl:+.4f} SOL")
            if not PAPER_MODE:
                await run_db(_sync_live_trade_to_db, trade, current_mc, max(0.0, sol_back))
            _finalize_closed_trade(mint, trade, current_mc, mult, tx_sig=res.signature or "")
            if current_mc <= 4_500 or mult <= 0.25:
                asyncio.create_task(record_rugged_coin(mint, SOLANA_RPC, session=session))
            return

        tier_triggered = False

        # ── TIER 1: SELL 50% AT 1.40x ──
        if not trade.half_sold and mult >= TIER1_SELL_AT:
            res = await sell_coin(
                session, trade, 0.50, f"Tier 1 (50% at {TIER1_SELL_AT}x)", wallet_pubkey, private_key_b58,
                pct_of_remaining=0.50, is_final_exit=False,
            )
            if res.ok:
                sol_back = max(0.0, res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else ((trade.sol_invested * 0.50) * TIER1_SELL_AT))
                trade.sold_half_sol = sol_back
                trade.sol_returned += sol_back
                trade.half_sold = True
                tier_triggered = True
                log.info(f"TIER 1 SELL (50%) | {trade.name} | {mult:.2f}x | Banked {sol_back:.4f} SOL")
                fire_alert(
                    f"Tier 1 Hit: {trade.name} ({mult:.2f}x)",
                    f"Sold 50% -> banked +{sol_back:.4f} SOL | Floor raised to 0.95x",
                    level="win", mint=mint, tx_sig=res.signature or "", is_paper=PAPER_MODE,
                )
            else:
                log.error(f"LIVE TIER 1 SELL FAILED | {trade.name} | {res.error}")

        # ── TIER 2: SELL 35% AT 1.75x ──
        if trade.half_sold and not trade.tier2_sold and mult >= TIER2_SELL_AT:
            res = await sell_coin(
                session, trade, 0.35, f"Tier 2 (35% at {TIER2_SELL_AT}x)", wallet_pubkey, private_key_b58,
                pct_of_remaining=0.70, is_final_exit=False,
            )
            if res.ok:
                sol_back = max(0.0, res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else ((trade.sol_invested * 0.35) * TIER2_SELL_AT))
                trade.sold_tier2_sol = sol_back
                trade.sol_returned += sol_back
                trade.tier2_sold = True
                tier_triggered = True
                log.info(f"TIER 2 SELL (35%) | {trade.name} | {mult:.2f}x | Banked {sol_back:.4f} SOL (Total Returned: {trade.sol_returned:.4f} SOL)")
                fire_alert(
                    f"Tier 2 Hit: {trade.name} ({mult:.2f}x)",
                    f"Sold 35% -> banked +{sol_back:.4f} SOL (Total returned: {trade.sol_returned:.4f} SOL)",
                    level="win", mint=mint, tx_sig=res.signature or "", is_paper=PAPER_MODE,
                )
            else:
                log.error(f"LIVE TIER 2 SELL FAILED | {trade.name} | {res.error}")

        # ── TIER 3: SELL 10% AT 2.50x ──
        if trade.tier2_sold and not trade.tier3_sold and mult >= TIER3_SELL_AT:
            res = await sell_coin(
                session, trade, 0.10, f"Tier 3 (10% at {TIER3_SELL_AT}x)", wallet_pubkey, private_key_b58,
                pct_of_remaining=(2.0 / 3.0), is_final_exit=False,
            )
            if res.ok:
                sol_back = max(0.0, res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else ((trade.sol_invested * 0.10) * TIER3_SELL_AT))
                trade.sold_tier3_sol = sol_back
                trade.sol_returned += sol_back
                trade.tier3_sold = True
                tier_triggered = True
                log.info(f"TIER 3 SELL (10%) | {trade.name} | {mult:.2f}x | Banked {sol_back:.4f} SOL (Total Returned: {trade.sol_returned:.4f} SOL)")
                fire_alert(
                    f"Tier 3 Hit: {trade.name} ({mult:.2f}x)",
                    f"Sold 10% -> banked +{sol_back:.4f} SOL (Total returned: {trade.sol_returned:.4f} SOL | 5% Moonbag active!)",
                    level="win", mint=mint, tx_sig=res.signature or "", is_paper=PAPER_MODE,
                )
            else:
                log.error(f"LIVE TIER 3 SELL FAILED | {trade.name} | {res.error}")

        # ── TRAILING STOP LOSS ──
        if trade.half_sold and mult <= max(0.95, trade.peak_mult * (1.0 - TRAILING_STOP_PCT)):
            rem_fraction = 0.05 if trade.tier3_sold else (0.15 if trade.tier2_sold else 0.50)
            res = await sell_coin(
                session, trade, rem_fraction, "trailing stop exit", wallet_pubkey, private_key_b58,
                pct_of_remaining=1.0, is_final_exit=True, is_emergency=(mult < 0.70),
            )
            if not PAPER_MODE and not res.ok:
                trade.exit_fail_count += 1
                log.error(f"LIVE TRAILING EXIT FAILED ({trade.exit_fail_count}/{MAX_LIVE_EXIT_FAILS}) | {trade.name} | {res.error}")
                if trade.exit_fail_count < MAX_LIVE_EXIT_FAILS:
                    return

            sol_back = (res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else ((trade.sol_invested * rem_fraction) * mult))
            trade.sol_returned += max(0.0, sol_back)
            trade.closed = True
            trade.close_reason = f"Trailing stop at {mult:.2f}x (Peak: {trade.peak_mult:.2f}x)"
            log.info(f"TRAILING STOP ({rem_fraction*100:.1f}%) | {trade.name} | {mult:.2f}x | Final PnL: {trade.pnl:+.4f} SOL")
            if not PAPER_MODE:
                await run_db(_sync_live_trade_to_db, trade, current_mc, max(0.0, sol_back))
            _finalize_closed_trade(mint, trade, current_mc, mult, tx_sig=res.signature or "")
            return

        # ── 24HR MOONBAG EXIT ──
        if trade.elapsed_hrs >= MOONBAG_EXIT_HRS:
            rem_fraction = 0.05 if trade.tier3_sold else (0.15 if trade.tier2_sold else (0.50 if trade.half_sold else 1.0))
            res = await sell_coin(
                session, trade, rem_fraction, "24hr moonbag", wallet_pubkey, private_key_b58,
                pct_of_remaining=1.0, is_final_exit=True,
            )
            if not PAPER_MODE and not res.ok:
                trade.exit_fail_count += 1
                log.error(f"LIVE 24HR EXIT FAILED ({trade.exit_fail_count}/{MAX_LIVE_EXIT_FAILS}) | {trade.name} | {res.error}")
                if trade.exit_fail_count < MAX_LIVE_EXIT_FAILS:
                    return

            sol_back = (res.sol_delta if (not PAPER_MODE and res.sol_delta is not None) else ((trade.sol_invested * rem_fraction) * mult))
            trade.sol_returned += max(0.0, sol_back)
            trade.closed = True
            trade.close_reason = f"24hr exit at {mult:.2f}x"
            log.info(f"24HR EXIT | {trade.name} | {mult:.2f}x | Final PnL: {trade.pnl:+.4f} SOL")
            if not PAPER_MODE:
                await run_db(_sync_live_trade_to_db, trade, current_mc, max(0.0, sol_back))
            _finalize_closed_trade(mint, trade, current_mc, mult, tx_sig=res.signature or "")
            return

        if not PAPER_MODE:
            await run_db(_sync_live_trade_to_db, trade, current_mc, 0.0)
        if not tier_triggered:
            log.info(f"WATCHING  | {trade.name} | {mult:.2f}x | {trade.elapsed_hrs:.1f}hr elapsed")
    except Exception as e:
        log.error(f"Trade tick error for {trade.name}: {e}")
    finally:
        _active_exit_mints.discard(mint)


def _finalize_closed_trade(mint: str, trade: Trade, current_mc: float, mult: float, tx_sig: str = "") -> None:
    if mint in open_trades:
        closed_trades.append(open_trades.pop(mint))
    _notify_wallet_health_on_close(trade, current_mc, mult)
    lvl = "win" if trade.pnl >= 0 else "loss"
    fire_alert(
        f"CLOSED {trade.name}: {trade.pnl:+.4f} SOL",
        f"Reason: {trade.close_reason} | Peak: {trade.peak_mult:.2f}x | Returned: {trade.sol_returned:.4f} / {trade.sol_invested:.4f} SOL",
        level=lvl,
        mint=mint,
        tx_sig=tx_sig,
        is_paper=PAPER_MODE,
    )
    if closed_trades:
        total_pnl = sum(t.pnl for t in closed_trades)
        log.info(f"=== PnL Summary: {len(closed_trades)} closed | {total_pnl:+.4f} SOL total ===")


def _needs_exit_action(trade: Trade, mult: float, elapsed_secs: float) -> bool:
    """Fast pure-CPU check: True if this tick triggers a sell/exit that should run in an isolated async task."""
    if not trade.half_sold:
        if mult <= STOP_LOSS_AT:
            return True
        if elapsed_secs >= 180 and mult <= 0.95 and trade.peak_mult < 1.18:
            return True
        if mult >= TIER1_SELL_AT:
            return True
    else:
        if not trade.tier2_sold and mult >= TIER2_SELL_AT:
            return True
        if trade.tier2_sold and not trade.tier3_sold and mult >= TIER3_SELL_AT:
            return True
        if mult <= max(0.95, trade.peak_mult * (1.0 - TRAILING_STOP_PCT)):
            return True
    return trade.elapsed_hrs >= MOONBAG_EXIT_HRS


# ── BATCHED NON-BLOCKING TRADE MONITOR LOOP ───────────────────────────────────
async def monitor_loop(wallet_pubkey: str = "", private_key_b58: str = ""):
    """Fast 3s monitor loop: 1 batched RPC/DexScreener fetch + isolated non-blocking exit tasks."""
    await run_db(_restore_open_v4_trades_sync)
    session = get_http_session()

    while True:
        try:
            active_items = [
                (m, t) for m, t in list(open_trades.items())
                if not t.closed and m not in _active_exit_mints
            ]

            # Clean up any already-closed trades
            for m, t in list(open_trades.items()):
                if t.closed:
                    closed_trades.append(open_trades.pop(m))

            if active_items:
                mints = [m for m, _ in active_items]
                mc_map = await fetch_batch_current_mcs(session, mints)

                for mint, trade in active_items:
                    current_mc = mc_map.get(mint)
                    if current_mc is None or current_mc <= 0:
                        continue
                    if mint in _active_exit_mints or trade.closed:
                        continue

                    mult = current_mc / trade.entry_mc if trade.entry_mc > 0 else 0.0
                    trade.peak_mult = max(trade.peak_mult, mult)
                    elapsed_secs = time.time() - trade.entry_time

                    if _needs_exit_action(trade, mult, elapsed_secs):
                        # Spawn isolated per-mint exit task so slow live sells NEVER stall other trades!
                        _active_exit_mints.add(mint)
                        asyncio.create_task(_process_trade_tick(
                            session, mint, trade, current_mc, wallet_pubkey, private_key_b58
                        ))
                    else:
                        if PAPER_MODE:
                            await run_db(update_paper_trade, mint, current_mc, elapsed_secs, True)
                        else:
                            await run_db(_sync_live_trade_to_db, trade, current_mc, 0.0)
                        log.info(f"WATCHING  | {trade.name} | {mult:.2f}x | {trade.elapsed_hrs:.1f}hr elapsed")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error(f"monitor_loop recovered from error: {e}")

        await asyncio.sleep(POLL_SECS)


# ── CALLED BY MAIN BOT WHEN A NEW HIGH-SCORE COIN IS FOUND ───────────────────
async def on_new_coin(
    session: Optional[aiohttp.ClientSession],
    mint: str,
    name: str,
    entry_mc: float,
    mc_1min: Optional[float] = None,
    wallet_pubkey: str = "",
    private_key_b58: str = "",
    pair_created_at: Optional[float] = None,
    is_breaking_hype: bool = False,
    hype_reason: str = "",
    prefetched_dex_pair: Optional[dict] = None,
):
    """
    SOL-scaled two-mode breakout confirmation:
      - Normal Staircase: >=110s age, 210–325 SOL discovery, 0s->20s->45s staircase, 250–400 SOL buy window.
      - Breaking News / Live Meta-Cluster Leaders: >=35s age, 175–325 SOL discovery, 0s->12s->25s staircase, 200–400 SOL buy.
    """
    sess = session or get_http_session()
    sol_usd = await get_sol_price_usd(sess)

    min_age    = 35 if is_breaking_hype else MIN_COIN_AGE_SECS
    min_disc   = (FAST_TRACK_DISC_MIN_SOL if is_breaking_hype else DISCOVERY_MIN_SOL) * sol_usd
    max_disc   = DISCOVERY_MAX_SOL * sol_usd
    s1_secs    = 12 if is_breaking_hype else 20
    s2_secs    = 13 if is_breaking_hype else 25
    s1_mult    = 1.08 if is_breaking_hype else 1.10
    min_mult   = 1.12 if is_breaking_hype else MIN_1MIN_MULT
    max_mult   = 1.75 if is_breaking_hype else MAX_1MIN_MULT
    min_buy_mc = (FAST_TRACK_BUY_MIN_SOL if is_breaking_hype else BUY_MIN_SOL) * sol_usd
    max_buy_mc = BUY_MAX_SOL * sol_usd

    if pair_created_at is not None:
        coin_age = time.time() - pair_created_at
        if 0 <= coin_age < min_age:
            log.info(f"SKIP (Coin age {coin_age:.0f}s < {min_age}s launch-dump filter) | {name}")
            return

    if entry_mc < min_disc or entry_mc > max_disc:
        log.info(f"SKIP (Discovery MC ${entry_mc/1000:.1f}k outside ${min_disc/1000:.1f}k-${max_disc/1000:.1f}k SOL-scaled zone) | {name}")
        return

    if mc_1min is None:
        mode_lbl = f"FAST-TRACK HYPE (0s->{s1_secs}s->{s1_secs+s2_secs}s | {hype_reason})" if is_breaking_hype else "3-STAGE STAIRCASE (0s->20s->45s)"
        log.info(f"WATCHING {mode_lbl} | {name} | Discovery MC ${entry_mc/1000:.1f}k")
        await asyncio.sleep(s1_secs)
        mc_s1 = await fetch_current_mc(sess, mint)
        if mc_s1 is None or mc_s1 < entry_mc * s1_mult:
            log.info(f"SKIP ({s1_secs}s MC ${mc_s1/1000 if mc_s1 else 0:.1f}k < {s1_mult:.2f}x discovery) | {name}")
            return

        await asyncio.sleep(s2_secs)
        mc_s2 = await fetch_current_mc(sess, mint)
        if mc_s2 is None or mc_s2 <= mc_s1 * 1.02:
            log.info(f"SKIP (stalled/rolled over between {s1_secs}s ${mc_s1/1000:.1f}k and {s1_secs+s2_secs}s ${mc_s2/1000 if mc_s2 else 0:.1f}k) | {name}")
            return

        mc_1min = mc_s2

    if mc_1min is None:
        log.info(f"SKIP (did not pass confirmation staircase) | {name}")
        return

    mult_1min = mc_1min / entry_mc if entry_mc > 0 else 0
    if mult_1min < min_mult:
        log.info(f"SKIP (staircase mult {mult_1min:.2f}x < {min_mult:.2f}x floor) | {name}")
        return
    if mult_1min > max_mult:
        log.info(f"SKIP (already pumped {mult_1min:.2f}x > {max_mult:.2f}x cap — avoiding blow-off top) | {name}")
        return

    actual_entry = mc_1min
    if actual_entry < min_buy_mc:
        log.info(f"SKIP (Buy MC ${actual_entry/1000:.1f}k < ${min_buy_mc/1000:.1f}k floor) | {name}")
        return
    if actual_entry > max_buy_mc:
        log.info(f"SKIP (Buy MC ${actual_entry/1000:.1f}k > ${max_buy_mc/1000:.1f}k cap) | {name}")
        return

    pct_up = int((mult_1min - 1.0) * 100)
    if is_breaking_hype and hype_reason:
        b_src = "BREAKING_NEWS" if hype_reason.startswith("BREAKING") else "VIRAL_META"
        b_rsn = f"{hype_reason} (+{pct_up}% in {s1_secs+s2_secs}s: ${entry_mc/1000:.1f}k->${actual_entry/1000:.1f}k)"
    else:
        b_src = "STAIRCASE"
        b_rsn = f"V5 Staircase (+{pct_up}% in 45s: ${entry_mc/1000:.1f}k->${actual_entry/1000:.1f}k)"

    # Note: after a 25-45s staircase wait, pass prefetched_dex_pair=None so buy_pressure reads FRESH m5 orderflow
    await buy_coin(
        sess, mint, name, actual_entry, wallet_pubkey, private_key_b58,
        is_news_match=is_breaking_hype, buy_reason=b_rsn, buy_source=b_src,
        prefetched_dex_pair=None,
    )


# ── SMART-MONEY / WHALE CONFLUENCE ENTRY ─────────────────────────────────────
async def on_whale_buy(
    session: Optional[aiohttp.ClientSession],
    mint: str,
    wallet_pubkey: str = "",
    private_key_b58: str = "",
    buyer_count: int = 1,
    wallet_labels: str = "",
):
    """
    Triggered by whale_tracker.py (<1s Helius WS).
    Fetches live MC & DexScreener metadata IN PARALLEL, then reuses that exact DexScreener pair
    inside `buy_coin` (zero duplicate HTTP fetch!) and runs rug/creator/orderflow checks concurrently.
    """
    sess = session or get_http_session()

    # Fetch live on-chain MC, SOL price, and DexScreener pair concurrently!
    current_mc, sol_usd, dex_pair = await asyncio.gather(
        fetch_current_mc(sess, mint),
        get_sol_price_usd(sess),
        fetch_dex_pair(sess, mint),
    )

    if not current_mc or current_mc <= 0:
        if dex_pair:
            mc_raw = dex_pair.get("marketCap") or dex_pair.get("fdv")
            current_mc = float(mc_raw) if mc_raw else None
    if not current_mc or current_mc <= 0:
        log.info(f"SKIP SMART-MONEY (could not read live MC) | {mint[:10]}..")
        return

    min_mc = SMART_MONEY_MIN_SOL * sol_usd
    max_mc = (SMART_MONEY_CONF_MAX if buyer_count >= 2 else SMART_MONEY_SINGLE_MAX) * sol_usd
    if current_mc < min_mc or current_mc > max_mc:
        log.info(f"SKIP SMART-MONEY (MC ${current_mc/1000:.1f}k outside ${min_mc/1000:.1f}k-${max_mc/1000:.1f}k SOL-scaled window) | {mint[:10]}..")
        return

    coin_name = f"SmartMoney-{mint[:6]}"
    if dex_pair:
        bt = dex_pair.get("baseToken") or {}
        coin_name = bt.get("name") or bt.get("symbol") or coin_name

    tag = f"{buyer_count}-WALLET CONFLUENCE" if buyer_count >= 2 else "SMART-MONEY BUY"
    sm_reason = (
        f"Smart-Money {buyer_count}-wallet confluence ({wallet_labels}) @ ${current_mc/1000:.1f}k"
        if buyer_count >= 2
        else f"Smart-Money buy by {wallet_labels} @ ${current_mc/1000:.1f}k"
    )
    log.info(f"{tag} ({wallet_labels}) | {coin_name} ({mint[:8]}..) | MC ${current_mc/1000:.1f}k")
    await buy_coin(
        sess, mint, coin_name, current_mc, wallet_pubkey, private_key_b58,
        is_news_match=True, buy_reason=sm_reason, buy_source="SMART_MONEY",
        prefetched_dex_pair=dex_pair,
        wallet_labels=wallet_labels,
    )


if __name__ == "__main__":
    log.info(f"AutoTrader starting in {'PAPER' if PAPER_MODE else 'LIVE'} mode")
    log.info(f"Trade size: {TRADE_AMOUNT_SOL} SOL | Stop loss: {STOP_LOSS_AT*100:.0f}% | T1: {TIER1_SELL_AT}x | T2: {TIER2_SELL_AT}x | T3: {TIER3_SELL_AT}x | Exit: {MOONBAG_EXIT_HRS}hr")
    asyncio.run(monitor_loop())
