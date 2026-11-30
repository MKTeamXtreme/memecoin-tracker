"""
mine_wallets.py — Strict Smart-Money Wallet Miner & On-Chain Win-Rate Auditor.

How it works:
  1. Queries `data/coins.db` for recent sustained 3x+ Pump.fun winners (last 14–21 days).
  2. Scans early bonding-curve buyers (skipping slot-0 dev/snipers) via Helius RPC.
  3. Audits every repeat-winner candidate directly on-chain (Native SOL + WSOL):
       - Live balance >= 2.0 SOL, active within 4 days, human pace <= 15 txs/hr
       - Low tx error rate (< 25% — filters broken Custom: 100 bots)
       - Realized round-trip Win Rate >= 55% AND positive net SOL PnL
       - Median entry MC in the early curve zone ($5k–$22k)
  4. Saves the top vetted wallets to `data/smart_wallets.json` for `whale_tracker.py`.

Usage on server:
  python3 mine_wallets.py
"""
import asyncio
from collections import defaultdict
import json
import os
import sqlite3
import statistics
import time

import aiohttp
from solders.pubkey import Pubkey

from runtime import close_http_session, get_http_session, get_rpc_url
from pumpportal import get_sol_price_usd
from whale_tracker import STABLE_AND_BASE_MINTS, WSOL_MINT

SOLANA_RPC   = get_rpc_url()
BASE_DIR     = os.path.dirname(os.path.abspath(__file__))
DB_PATH      = os.path.join(BASE_DIR, "data", "coins.db")
WALLETS_PATH = os.path.join(BASE_DIR, "data", "smart_wallets.json")

PUMPFUN_PROGRAM = Pubkey.from_string("6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P")

IGNORE_ADDRS = {
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
    "Ce6TQqeHC9p8KetsN6JsjHK7UTZk7nasjjnr7XxXp9F1",
    "CebN5WGQ4jvEPvsVU4EoHEpgzq1VV7AbicfhtW4xC9iM",
    "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM",
    "11111111111111111111111111111111",
    "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
    "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
    "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL",
    "ComputeBudget111111111111111111111111111111",
    "5Q544fKrFoe6tsEbD7S8EmxGTJYAKtTVhAW5Q5pge4j1",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
    # Proven unprofitable/rug-prone wallets permanently excluded
    "DuCHeSSQMT8psckL2Rqm6GkvJkL5F4zV9HZAi4oeKVfv",
}


async def _rpc_post(session: aiohttp.ClientSession, payload):
    for attempt in range(4):
        try:
            async with session.post(SOLANA_RPC, json=payload, timeout=aiohttp.ClientTimeout(total=18)) as resp:
                if resp.status == 429:
                    await asyncio.sleep(1.2 + attempt)
                    continue
                if resp.status != 200:
                    return None
                return await resp.json(content_type=None)
        except Exception:
            await asyncio.sleep(0.5)
    return None


async def audit_wallet_onchain(session: aiohttp.ClientSession, wallet: str, sol_usd: float) -> dict:
    """Strictly audit wallet balance, pace, error rate, and realized Native+WSOL win rate/PnL."""
    d_sigs = await _rpc_post(session, {"jsonrpc": "2.0", "id": 1, "method": "getSignaturesForAddress", "params": [wallet, {"limit": 60}]})
    sigs = (d_sigs or {}).get("result") or []
    if len(sigs) < 8:
        return {"ok": False, "reason": "too_few_txs"}

    now = time.time()
    newest_t = sigs[0].get("blockTime") or now
    oldest_t = sigs[-1].get("blockTime") or now
    days_idle = (now - newest_t) / 86400.0
    span_hrs = max(0.05, (newest_t - oldest_t) / 3600.0)
    txs_per_hr = len(sigs) / span_hrs
    err_rate = sum(1 for s in sigs[:30] if s.get("err") is not None) / min(30, len(sigs))

    if days_idle > 4.0 or txs_per_hr > 15.0 or err_rate > 0.25:
        return {"ok": False, "reason": f"filter idle={days_idle:.1f}d pace={txs_per_hr:.1f}/hr err={err_rate*100:.0f}%"}

    d_bal = await _rpc_post(session, {"jsonrpc": "2.0", "id": 2, "method": "getBalance", "params": [wallet]})
    sol_bal = ((d_bal or {}).get("result") or {}).get("value", 0) / 1e9
    if sol_bal < 2.0:
        return {"ok": False, "reason": f"low_bal {sol_bal:.2f}"}

    ok_sigs = [s["signature"] for s in sigs if s.get("err") is None][:30]
    token_spent = defaultdict(float)
    token_recv = defaultdict(float)
    entry_mcs = []

    for i in range(0, len(ok_sigs), 6):
        chunk = ok_sigs[i : i + 6]
        req = [
            {"jsonrpc": "2.0", "id": j, "method": "getTransaction", "params": [sg, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]}
            for j, sg in enumerate(chunk)
        ]
        res = await _rpc_post(session, req)
        if isinstance(res, list):
            for item in res:
                tx = item.get("result")
                if not tx:
                    continue
                meta = tx.get("meta") or {}
                if meta.get("err") is not None:
                    continue
                keys = ((tx.get("transaction") or {}).get("message") or {}).get("accountKeys") or []
                widx = next((idx for idx, k in enumerate(keys) if (k["pubkey"] if isinstance(k, dict) else k) == wallet), None)
                if widx is None:
                    continue
                pre_b = meta.get("preBalances") or []
                post_b = meta.get("postBalances") or []
                if widx >= len(pre_b) or widx >= len(post_b):
                    continue
                native_delta = (post_b[widx] - pre_b[widx]) / 1e9

                pre_tok = defaultdict(float)
                post_tok = defaultdict(float)
                for b in (meta.get("preTokenBalances") or []):
                    if b.get("owner") == wallet and b.get("mint"):
                        pre_tok[b["mint"]] += float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
                for b in (meta.get("postTokenBalances") or []):
                    if b.get("owner") == wallet and b.get("mint"):
                        post_tok[b["mint"]] += float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)

                wsol_delta = post_tok.get(WSOL_MINT, 0.0) - pre_tok.get(WSOL_MINT, 0.0)
                net_sol_delta = native_delta + wsol_delta

                all_mints = (set(pre_tok.keys()) | set(post_tok.keys())) - STABLE_AND_BASE_MINTS
                if not all_mints:
                    continue
                best_m = max(all_mints, key=lambda m: abs(post_tok[m] - pre_tok[m]))
                tok_delta = post_tok[best_m] - pre_tok[best_m]

                if tok_delta > 1000 and net_sol_delta < -0.10:
                    spent = -net_sol_delta
                    token_spent[best_m] += spent
                    if best_m.endswith("pump"):
                        est_mc = (spent / tok_delta) * 1_000_000_000.0 * sol_usd
                        if 2_000 <= est_mc <= 500_000:
                            entry_mcs.append(est_mc)
                elif tok_delta < -1000 and net_sol_delta > 0.01:
                    token_recv[best_m] += net_sol_delta
        await asyncio.sleep(0.35)

    round_trips = [m for m in token_spent.keys() if token_recv.get(m, 0.0) > 0]
    if len(round_trips) < 3:
        return {"ok": False, "reason": "few_round_trips"}

    wins = sum(1 for m in round_trips if (token_recv[m] - token_spent[m]) > 0)
    total_pnl = sum(token_recv[m] - token_spent[m] for m in round_trips)
    wr_pct = (wins / len(round_trips)) * 100.0
    med_mc = statistics.median(entry_mcs) if entry_mcs else 0.0

    passed = wr_pct >= 55.0 and total_pnl > 0.2 and (5_000 <= med_mc <= 22_000)
    return {
        "ok": passed,
        "wallet": wallet,
        "sol_bal": round(sol_bal, 2),
        "txs_per_hr": round(txs_per_hr, 2),
        "err_pct": round(err_rate * 100, 1),
        "wr_pct": round(wr_pct, 1),
        "wins": wins,
        "round_trips": len(round_trips),
        "rt_pnl_sol": round(total_pnl, 2),
        "med_mc": round(med_mc, 0),
    }


async def mine_and_save(db_path: str = DB_PATH, out_path: str = WALLETS_PATH, lookback_days: int = 14, max_winners: int = 35):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cutoff = time.time() - lookback_days * 86400
    winners = conn.execute("""
        SELECT mint, name, symbol, initial_mc, peak_mc, mc_15min, (peak_mc / initial_mc) as mult, detected_at
        FROM coins
        WHERE detected_at >= ?
          AND mint LIKE '%pump'
          AND initial_mc BETWEEN 9000 AND 35000
          AND peak_mc BETWEEN 55000 AND 8000000
          AND COALESCE(mc_15min, 0) >= 25000
          AND (peak_mc / initial_mc) >= 3.0
        ORDER BY detected_at DESC
        LIMIT ?
    """, (cutoff, max_winners)).fetchall()
    conn.close()

    print(f"[Miner] Scanning early bonding-curve buyers across {len(winners)} recent 3x+ winners...")
    wallet_hits = defaultdict(set)
    session = get_http_session()
    try:
        sol_usd = await get_sol_price_usd(session)
        for idx, w in enumerate(winners):
            mint = w["mint"]
            try:
                pda, _ = Pubkey.find_program_address([b"bonding-curve", bytes(Pubkey.from_string(mint))], PUMPFUN_PROGRAM)
                pda_str = str(pda)
            except Exception:
                continue

            before = None
            earliest_sigs = []
            for _ in range(2):
                params = [pda_str, {"limit": 1000}]
                if before:
                    params[1]["before"] = before
                d = await _rpc_post(session, {"jsonrpc": "2.0", "id": 1, "method": "getSignaturesForAddress", "params": params})
                batch = (d or {}).get("result") or []
                if not batch:
                    break
                earliest_sigs = batch
                before = batch[-1]["signature"]
                if len(batch) < 1000:
                    break
                await asyncio.sleep(0.25)

            if not earliest_sigs:
                continue

            oldest_first = [x["signature"] for x in reversed(earliest_sigs) if not x.get("err")]
            sample_sigs = oldest_first[5:35]
            buyers_this_coin = set()

            for i in range(0, len(sample_sigs), 6):
                chunk = sample_sigs[i : i + 6]
                batch_req = [
                    {"jsonrpc": "2.0", "id": j, "method": "getTransaction", "params": [sg, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]}
                    for j, sg in enumerate(chunk)
                ]
                res_list = await _rpc_post(session, batch_req)
                if isinstance(res_list, list):
                    for item in res_list:
                        tx = item.get("result")
                        if not tx:
                            continue
                        meta = tx.get("meta") or {}
                        if meta.get("err") is not None:
                            continue
                        pre = {}
                        for b in (meta.get("preTokenBalances") or []):
                            if b.get("mint") == mint and b.get("owner"):
                                pre[b["owner"]] = float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
                        for b in (meta.get("postTokenBalances") or []):
                            if b.get("mint") == mint and b.get("owner"):
                                own = b["owner"]
                                if own in IGNORE_ADDRS or own == pda_str:
                                    continue
                                post_amt = float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
                                if (post_amt - pre.get(own, 0.0)) >= 400_000:
                                    buyers_this_coin.add(own)
                await asyncio.sleep(0.32)

            for buyer in buyers_this_coin:
                wallet_hits[buyer].add(w["name"])
            print(f"  [{idx+1:2d}/{len(winners)}] {w['name'][:20]:20s} ({w['mult']:5.1f}x) -> {len(buyers_this_coin):2d} early buyers", flush=True)

        candidates = [(w, hits) for w, hits in wallet_hits.items() if len(hits) >= 2]
        candidates.sort(key=lambda x: len(x[1]), reverse=True)

        vetted = []
        for w, hits in candidates[:25]:
            audit = await audit_wallet_onchain(session, w, sol_usd)
            if audit.get("ok"):
                vetted.append({
                    "wallet": w,
                    "label": f"SW-{w[:6]}",
                    "winners": len(hits),
                    "txs_per_hr": audit["txs_per_hr"],
                    "sol_balance": audit["sol_bal"],
                    "coins": sorted(list(hits))[:5] + [
                        f"Audited ({audit['wins']}/{audit['round_trips']}={audit['wr_pct']:.0f}% WR, {audit['rt_pnl_sol']:+.2f} SOL, medMC ${audit['med_mc']/1000:.1f}k)"
                    ],
                })
    finally:
        await close_http_session()

    vetted = vetted[:10]
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(vetted, f, indent=2)
    print(f"[Miner] Saved {len(vetted)} strictly vetted smart-money wallets -> {out_path}")
    return vetted


if __name__ == "__main__":
    asyncio.run(mine_and_save())
