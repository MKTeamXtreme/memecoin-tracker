"""
whale_tracker.py — Real-Time Smart-Money WebSocket & Confluence Tracker with Auto-Health Guard.

Monitors vetted Solana trench wallets from `data/smart_wallets.json`:
  - Detects BOTH Native SOL AND Wrapped SOL (WSOL) buys (critical for Axiom / BullX / Trojan / Jupiter).
  - Subscribes via Helius WebSocket `logsSubscribe` (<1s detection latency, near-zero RPC burn),
    backed by a lightweight resilient fallback poller so dropped WS frames never miss a buy.
  - Auto-Health Guard: automatically mutes any tracked wallet that enters a high-error tx loop
    (>60% failed txs, e.g. Custom: 100) or suffers a bad rug/loss streak, and auto-resumes when healthy.
  - Routes all triggers through `autotrader.on_whale_buy` -> parallel rug/creator/orderflow checks.
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass, field
import json
import os
import time
from typing import Deque, Dict, List, Optional, Set, Tuple

import aiohttp

from runtime import fire_alert, get_http_session, get_logger, get_rpc_url, get_ws_rpc_url

log = get_logger("WHALE")

RPC_URL = get_rpc_url()
WS_RPC_URL = get_ws_rpc_url(RPC_URL)
WALLETS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "smart_wallets.json")

WSOL_MINT = "So11111111111111111111111111111111111111112"

# Ignore non-memecoin mints as buy targets
STABLE_AND_BASE_MINTS: Set[str] = {
    WSOL_MINT,                                      # WSOL
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",  # USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",  # USDT
    "mSoLzYCxHdYgdzU16g5QSh3i5K3z3KZK7ytfqcJm7So",   # mSOL
    "J1toso1uCk3RLmjorhTtrVwY9HJ7X8V9yYac6Y7kGCPn",  # jitoSOL
    "bSo13r4TkiE4KumL71LsHTPpL2euBYLFx6h9HP3piy1",   # bSOL
}

MIN_SOL_SPENT          = 0.15    # Require >= 0.15 SOL (native + WSOL net) to filter dust / spam
CONFLUENCE_WINDOW_SEC  = 300     # 5-minute window to detect 2+ smart wallets entering the same coin
REQUIRE_CONFLUENCE     = False   # False: 1 wallet buys clean early Pump.fun coins; True: 2+ confluence only
FALLBACK_POLL_WS_OK    = 15.0    # Quiet backup poll interval while Helius WS is connected
FALLBACK_POLL_WS_DOWN  = 3.0     # Fast fallback poll interval if Helius WS disconnects

# Wallet Auto-Health Guard tuning
TX_ERR_WINDOW          = 20      # Rolling window of on-chain txs observed per wallet
TX_ERR_MIN_SAMPLES     = 10      # Require at least 10 observed txs before muting for error loop
TX_ERR_MUTE_RATIO      = 0.60    # >60% failed txs -> auto-mute for 30 minutes
TX_ERR_MUTE_SECS       = 30 * 60
STREAK_LOSS_LIMIT      = 3       # 3 consecutive closed losing trades -> auto-mute for 6 hours
RUG_WINDOW_SECS        = 4 * 3600
RUG_COUNT_LIMIT        = 2       # >=2 instant rugs within 4 hours -> auto-mute for 6 hours
COLD_STREAK_MUTE_SECS  = 6 * 3600


@dataclass
class WalletHealth:
    wallet: str
    label: str
    tx_outcomes: Deque[Tuple[float, bool]] = field(default_factory=lambda: deque(maxlen=TX_ERR_WINDOW))
    consecutive_losses: int = 0
    recent_rugs: Deque[float] = field(default_factory=lambda: deque(maxlen=10))
    trades_closed: int = 0
    trades_won: int = 0
    muted_until: float = 0.0
    mute_reason: str = ""

    def is_muted(self, now: Optional[float] = None) -> bool:
        now = now or time.time()
        if self.muted_until > now:
            return True
        if self.muted_until > 0:
            # Cooldown expired — auto-resume
            self.muted_until = 0.0
            self.mute_reason = ""
            self.consecutive_losses = 0
            log.info(f"HEALTH RESUME | {self.label} cooldown expired — re-enabled for tracking")
        return False

    def error_rate(self) -> float:
        if not self.tx_outcomes:
            return 0.0
        errs = sum(1 for _, ok in self.tx_outcomes if not ok)
        return errs / len(self.tx_outcomes)


# Module state
_last_sig_by_wallet: Dict[str, Optional[str]] = {}
_seen_sigs: Dict[str, float] = {}                   # sig -> ts (dedup across WS + fallback poll)
_recent_buys: Dict[str, Dict[str, float]] = {}      # mint -> {wallet: ts}
_triggered_mints: Dict[str, int] = {}               # mint -> highest buyer_count already triggered
_wallet_health: Dict[str, WalletHealth] = {}        # wallet -> WalletHealth
_label_to_wallet: Dict[str, str] = {}               # label -> wallet
_ws_connected: bool = False


def load_smart_wallets() -> List[dict]:
    """Load vetted smart-money wallets from `data/smart_wallets.json`."""
    if not os.path.exists(WALLETS_FILE):
        return []
    try:
        with open(WALLETS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return [w for w in data if isinstance(w, dict) and w.get("wallet") and len(w["wallet"]) >= 32]
    except Exception as e:
        log.error(f"Could not read {WALLETS_FILE}: {e}")
    return []


def _ensure_health(wallet: str, label: str = "") -> WalletHealth:
    if wallet not in _wallet_health:
        lbl = label or wallet[:6]
        _wallet_health[wallet] = WalletHealth(wallet=wallet, label=lbl)
        _label_to_wallet[lbl] = wallet
    return _wallet_health[wallet]


def record_wallet_tx_status(wallet: str, ok: bool, label: str = "") -> None:
    """Record on-chain tx success/failure and auto-mute wallets stuck in error loops (e.g. Custom: 100)."""
    now = time.time()
    h = _ensure_health(wallet, label)
    h.tx_outcomes.append((now, ok))

    if len(h.tx_outcomes) >= TX_ERR_MIN_SAMPLES:
        err_rate = h.error_rate()
        if err_rate > TX_ERR_MUTE_RATIO and not h.is_muted(now):
            h.muted_until = now + TX_ERR_MUTE_SECS
            h.mute_reason = f"High on-chain error loop ({err_rate*100:.0f}% failed of last {len(h.tx_outcomes)} txs)"
            log.warning(f"HEALTH MUTE | {h.label} auto-muted for {TX_ERR_MUTE_SECS//60}m: {h.mute_reason}")
            fire_alert(
                f"Smart Wallet Auto-Muted: {h.label}",
                f"{h.mute_reason}\nPaused for {TX_ERR_MUTE_SECS//60} minutes until tx health recovers.",
                level="warn",
            )


def record_wallet_trade_outcome(wallet_labels: str, pnl_sol: float, is_instant_rug: bool = False) -> None:
    """Called by autotrader.py when a SMART_MONEY trade closes so cold/rug-prone wallets auto-mute."""
    if not wallet_labels:
        return
    now = time.time()
    for raw_lbl in wallet_labels.split(","):
        lbl = raw_lbl.strip()
        w = _label_to_wallet.get(lbl)
        if not w or w not in _wallet_health:
            continue
        h = _wallet_health[w]
        h.trades_closed += 1
        if pnl_sol > 0:
            h.trades_won += 1
            h.consecutive_losses = 0
        else:
            h.consecutive_losses += 1
            if is_instant_rug:
                h.recent_rugs.append(now)
                while h.recent_rugs and (now - h.recent_rugs[0]) > RUG_WINDOW_SECS:
                    h.recent_rugs.popleft()

        if len(h.recent_rugs) >= RUG_COUNT_LIMIT and not h.is_muted(now):
            h.muted_until = now + COLD_STREAK_MUTE_SECS
            h.mute_reason = f"{len(h.recent_rugs)} instant rugs within {RUG_WINDOW_SECS//3600}h"
            log.warning(f"HEALTH MUTE | {h.label} auto-muted for {COLD_STREAK_MUTE_SECS//3600}h: {h.mute_reason}")
            fire_alert(
                f"Smart Wallet Auto-Muted: {h.label}",
                f"{h.mute_reason}\nPaused for {COLD_STREAK_MUTE_SECS//3600} hours to protect capital.",
                level="warn",
            )
        elif h.consecutive_losses >= STREAK_LOSS_LIMIT and not h.is_muted(now):
            h.muted_until = now + COLD_STREAK_MUTE_SECS
            h.mute_reason = f"{h.consecutive_losses} consecutive losing trades"
            log.warning(f"HEALTH MUTE | {h.label} auto-muted for {COLD_STREAK_MUTE_SECS//3600}h: {h.mute_reason}")
            fire_alert(
                f"Smart Wallet Auto-Muted: {h.label}",
                f"{h.mute_reason}\nPaused for {COLD_STREAK_MUTE_SECS//3600} hours to protect capital.",
                level="warn",
            )


def get_wallet_health_summary() -> List[dict]:
    """Return live wallet health metrics for `/api/stats` & diagnostics."""
    now = time.time()
    out = []
    for h in _wallet_health.values():
        muted = h.is_muted(now)
        out.append({
            "wallet": h.wallet,
            "label": h.label,
            "muted": muted,
            "mute_reason": h.mute_reason if muted else "",
            "mute_remaining_min": round(max(0.0, h.muted_until - now) / 60.0, 1) if muted else 0.0,
            "tx_samples": len(h.tx_outcomes),
            "tx_error_pct": round(h.error_rate() * 100.0, 1),
            "trades_closed": h.trades_closed,
            "trades_won": h.trades_won,
            "ws_connected": _ws_connected,
        })
    return out


# ── RPC HELPERS ───────────────────────────────────────────────────────────────
async def get_latest_signatures(session: aiohttp.ClientSession, wallet: str, limit: int = 5) -> List[dict]:
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getSignaturesForAddress",
        "params": [wallet, {"limit": limit, "commitment": "confirmed"}],
    }
    try:
        async with session.post(RPC_URL, json=payload, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status != 200:
                return []
            data = await resp.json(content_type=None)
            return data.get("result") or []
    except Exception:
        return []


async def get_transaction(session: aiohttp.ClientSession, signature: str, retries: int = 2) -> Optional[dict]:
    payload = {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [
            signature,
            {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0, "commitment": "confirmed"},
        ],
    }
    for attempt in range(retries):
        try:
            async with session.post(RPC_URL, json=payload, timeout=aiohttp.ClientTimeout(total=8)) as resp:
                if resp.status == 200:
                    data = await resp.json(content_type=None)
                    res = data.get("result")
                    if res:
                        return res
        except Exception:
            pass
        if attempt + 1 < retries:
            await asyncio.sleep(0.35)
    return None


# ── EXACT NATIVE SOL + WSOL BUY PARSER ────────────────────────────────────────
def parse_buy_from_tx(tx: dict, wallet: str) -> Optional[str]:
    """
    Detect a genuine memecoin BUY by `wallet`:
      - Transaction succeeded (`err is None`)
      - Combined Native SOL + WSOL net outflow (`-(native_delta + wsol_delta)`) >= MIN_SOL_SPENT
        * Correctly catches pure WSOL ATA swaps (Axiom / BullX / Trojan / Jupiter)
        * Correctly catches pure native SOL swaps (Pump.fun direct)
        * Correctly ignores pure SOL<->WSOL wrapping (net outflow ~0.001 SOL) and token sells (outflow < 0)
      - Wallet's token balance for a non-stable/non-WSOL mint strictly increased
    """
    try:
        meta = tx.get("meta")
        if not meta or meta.get("err") is not None:
            return None

        # 1. Native SOL delta (post - pre; negative means SOL left wallet)
        acct_keys = ((tx.get("transaction") or {}).get("message") or {}).get("accountKeys") or []
        wallet_idx = None
        for idx, k in enumerate(acct_keys):
            pk = k["pubkey"] if isinstance(k, dict) else k
            if pk == wallet:
                wallet_idx = idx
                break
        if wallet_idx is None:
            return None

        pre_bals = meta.get("preBalances") or []
        post_bals = meta.get("postBalances") or []
        if wallet_idx >= len(pre_bals) or wallet_idx >= len(post_bals):
            return None
        native_delta = (post_bals[wallet_idx] - pre_bals[wallet_idx]) / 1e9

        # 2. Build pre & post token balance maps for `wallet` (summing across multiple ATAs if any)
        pre_map: Dict[str, float] = {}
        for b in (meta.get("preTokenBalances") or []):
            if b.get("owner") == wallet:
                m = b.get("mint") or ""
                if m:
                    amt = float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0.0)
                    pre_map[m] = pre_map.get(m, 0.0) + amt

        post_map: Dict[str, float] = {}
        for b in (meta.get("postTokenBalances") or []):
            if b.get("owner") == wallet:
                m = b.get("mint") or ""
                if m:
                    amt = float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0.0)
                    post_map[m] = post_map.get(m, 0.0) + amt

        # 3. Combined Native SOL + WSOL net spend
        wsol_delta = post_map.get(WSOL_MINT, 0.0) - pre_map.get(WSOL_MINT, 0.0)
        total_sol_spent = -(native_delta + wsol_delta)
        if total_sol_spent < MIN_SOL_SPENT:
            return None

        # 4. Identify acquired memecoin (largest positive token delta among non-base mints)
        best_mint: Optional[str] = None
        best_delta = 0.0
        for mint, post_amt in post_map.items():
            if mint in STABLE_AND_BASE_MINTS:
                continue
            pre_amt = pre_map.get(mint, 0.0)
            delta = post_amt - pre_amt
            min_tok = 1_000.0 if mint.endswith("pump") else 1e-6
            if delta >= min_tok and delta > best_delta:
                best_delta = delta
                best_mint = mint

        return best_mint
    except Exception:
        return None


def _mark_sig_seen(sig: str) -> bool:
    """Return True if `sig` is NEW (not yet processed), False if duplicate."""
    now = time.time()
    if sig in _seen_sigs:
        return False
    _seen_sigs[sig] = now
    if len(_seen_sigs) > 5000:
        cutoff = now - 3600
        for k in list(_seen_sigs.keys())[:2000]:
            if _seen_sigs.get(k, 0) < cutoff:
                _seen_sigs.pop(k, None)
    return True


def _prune_confluence(now: float) -> None:
    for m in list(_recent_buys.keys()):
        _recent_buys[m] = {w: ts for w, ts in _recent_buys[m].items() if (now - ts) <= CONFLUENCE_WINDOW_SEC}
        if not _recent_buys[m]:
            _recent_buys.pop(m, None)


async def _process_signature(
    wallet: str,
    signature: str,
    label_map: Dict[str, str],
    wallet_pubkey: str,
    private_key_b58: str,
    source_tag: str = "WS",
) -> None:
    """Fetch a newly confirmed wallet tx, parse Native/WSOL buy, and trigger autotrader if valid."""
    if not _mark_sig_seen(signature):
        return

    lbl = label_map.get(wallet, wallet[:6])
    h = _ensure_health(wallet, lbl)
    if h.is_muted():
        return

    session = get_http_session()
    tx = await get_transaction(session, signature, retries=2)
    if not tx:
        return

    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        record_wallet_tx_status(wallet, ok=False, label=lbl)
        return
    record_wallet_tx_status(wallet, ok=True, label=lbl)

    mint = parse_buy_from_tx(tx, wallet)
    if not mint:
        return

    now = time.time()
    _prune_confluence(now)
    buyers = _recent_buys.setdefault(mint, {})
    buyers[wallet] = now
    buyer_cnt = len(buyers)
    buyer_labels = ", ".join(label_map.get(bw, bw[:6]) for bw in buyers.keys())
    log.info(f"SMART BUY [{source_tag}] | {lbl} bought {mint[:10]}.. ({buyer_cnt} wallet(s) in 5m)")

    should_trigger = (buyer_cnt >= 2) or (not REQUIRE_CONFLUENCE and mint.endswith("pump"))
    prev_trig = _triggered_mints.get(mint, 0)
    if should_trigger and buyer_cnt > prev_trig:
        _triggered_mints[mint] = buyer_cnt
        from autotrader import on_whale_buy
        asyncio.create_task(on_whale_buy(
            session=session,
            mint=mint,
            wallet_pubkey=wallet_pubkey,
            private_key_b58=private_key_b58,
            buyer_count=buyer_cnt,
            wallet_labels=buyer_labels,
        ))


async def _ws_wallet_listener(
    wallet_addrs: List[str],
    label_map: Dict[str, str],
    wallet_pubkey: str,
    private_key_b58: str,
) -> None:
    """Real-time Helius WebSocket `logsSubscribe` listener (<1s smart-money detection)."""
    global _ws_connected
    session = get_http_session()

    while True:
        _ws_connected = False
        try:
            async with session.ws_connect(
                WS_RPC_URL,
                heartbeat=25,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as ws:
                req_id_to_wallet: Dict[int, str] = {}
                sub_id_to_wallet: Dict[int, str] = {}

                for idx, w in enumerate(wallet_addrs, start=1):
                    req_id_to_wallet[idx] = w
                    await ws.send_json({
                        "jsonrpc": "2.0",
                        "id": idx,
                        "method": "logsSubscribe",
                        "params": [{"mentions": [w]}, {"commitment": "confirmed"}],
                    })

                _ws_connected = True
                log.info(f"Helius WebSocket live (<1s `logsSubscribe`) for {len(wallet_addrs)} wallet(s)")

                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        continue
                    try:
                        data = json.loads(msg.data)
                    except Exception:
                        continue

                    # Map subscription acknowledgement id -> wallet
                    if "id" in data and "result" in data and isinstance(data["result"], int):
                        w = req_id_to_wallet.get(data["id"])
                        if w:
                            sub_id_to_wallet[data["result"]] = w
                        continue

                    if data.get("method") != "logsNotification":
                        continue

                    params = data.get("params") or {}
                    sub_id = params.get("subscription")
                    wallet = sub_id_to_wallet.get(sub_id)
                    if not wallet:
                        continue

                    val = (params.get("result") or {}).get("value") or {}
                    sig = val.get("signature")
                    if not sig:
                        continue

                    if val.get("err") is not None:
                        _mark_sig_seen(sig)
                        record_wallet_tx_status(wallet, ok=False, label=label_map.get(wallet, wallet[:6]))
                        continue

                    asyncio.create_task(_process_signature(
                        wallet, sig, label_map, wallet_pubkey, private_key_b58, source_tag="WS"
                    ))
        except asyncio.CancelledError:
            _ws_connected = False
            raise
        except Exception as e:
            _ws_connected = False
            log.warning(f"Helius WS reconnecting after error: {e}")
            await asyncio.sleep(5)


async def _fallback_poll_loop(
    wallet_addrs: List[str],
    label_map: Dict[str, str],
    wallet_pubkey: str,
    private_key_b58: str,
) -> None:
    """
    Lightweight parallel fallback poller:
      - Quiet 15s safety net while Helius WS is healthy (catches any missed notification).
      - Automatically speeds up to 3s if Helius WS disconnects.
    """
    session = get_http_session()

    # Seed latest signature per wallet on boot so we never replay old historical buys
    seed_results = await asyncio.gather(
        *(get_latest_signatures(session, w, limit=1) for w in wallet_addrs),
        return_exceptions=True,
    )
    for w, sigs in zip(wallet_addrs, seed_results):
        if isinstance(sigs, list) and sigs:
            _last_sig_by_wallet[w] = sigs[0]["signature"]
            _mark_sig_seen(sigs[0]["signature"])
        else:
            _last_sig_by_wallet[w] = None

    while True:
        sleep_s = FALLBACK_POLL_WS_OK if _ws_connected else FALLBACK_POLL_WS_DOWN
        await asyncio.sleep(sleep_s)
        try:
            _prune_confluence(time.time())
            batch = await asyncio.gather(
                *(get_latest_signatures(session, w, limit=5) for w in wallet_addrs),
                return_exceptions=True,
            )
            for w, sigs in zip(wallet_addrs, batch):
                if not isinstance(sigs, list) or not sigs:
                    continue
                last_seen = _last_sig_by_wallet.get(w)
                new_infos = []
                for s_info in sigs:
                    sg = s_info["signature"]
                    if sg == last_seen:
                        break
                    new_infos.append(s_info)

                if not new_infos:
                    continue
                _last_sig_by_wallet[w] = sigs[0]["signature"]

                lbl = label_map.get(w, w[:6])
                for s_info in reversed(new_infos):
                    sg = s_info["signature"]
                    if s_info.get("err") is not None:
                        if _mark_sig_seen(sg):
                            record_wallet_tx_status(w, ok=False, label=lbl)
                        continue
                    asyncio.create_task(_process_signature(
                        w, sg, label_map, wallet_pubkey, private_key_b58, source_tag="POLL"
                    ))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error(f"fallback_poll recovered from error: {e}")
            await asyncio.sleep(5)


async def monitor_whale(wallet_pubkey: str = "", private_key_b58: str = ""):
    """Main async entry monitoring all vetted smart-money wallets via Helius WS + resilient fallback."""
    wallets = load_smart_wallets()
    if not wallets:
        log.info("No smart wallets configured in data/smart_wallets.json. Run 'python3 mine_wallets.py' to auto-mine winners.")
        return

    wallet_addrs = [w["wallet"] for w in wallets]
    label_map = {w["wallet"]: w.get("label") or w["wallet"][:6] for w in wallets}
    for w in wallet_addrs:
        _ensure_health(w, label_map[w])

    log.info(
        f"Starting Smart-Money Tracker for {len(wallet_addrs)} vetted wallet(s) "
        f"(WS+Fallback | Native+WSOL | Confluence-only={REQUIRE_CONFLUENCE}, Min buy={MIN_SOL_SPENT} SOL)"
    )

    await asyncio.gather(
        _ws_wallet_listener(wallet_addrs, label_map, wallet_pubkey, private_key_b58),
        _fallback_poll_loop(wallet_addrs, label_map, wallet_pubkey, private_key_b58),
    )
