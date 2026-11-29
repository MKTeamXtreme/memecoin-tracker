"""
paper.py — APEX 3-Tier Exit Ladder Paper-Trade Accounting & Stats Engine.
"""
import sqlite3
import time
from typing import Set

from database import get_connection

# Strategy: APEX 3-Tier Exit Ladder (50% @ 1.40x, 35% @ 1.75x, 10% @ 2.50x, 5% Moonbag)
PAPER_INVEST      = 0.02
PAPER_HALF_AT     = 1.40  # Tier 1: sell 50% at 1.40x (banks 70.0% principal & raises stop floor to 0.95x)
PAPER_TIER2_AT    = 1.75  # Tier 2: sell 35% at 1.75x (banks +61.25% -> 1.3125x locked cash + 15% remaining)
PAPER_TIER3_AT    = 2.50  # Tier 3: sell 10% at 2.50x (banks +25.0% -> 1.5625x locked cash + 5% Moonbag!)
PAPER_EXIT_HRS    = 24    # close moonbag after 24 hours
TRAILING_STOP_PCT = 0.28  # Trailing stop loss (28% drop from peak = 0.72x peak)


def init_paper_db():
    conn = get_connection()
    try:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS paper_trades (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                mint            TEXT    UNIQUE NOT NULL,
                entry_mc        REAL    NOT NULL,
                invested_sol    REAL    NOT NULL,
                sold_half       INTEGER DEFAULT 0,
                sold_half_sol   REAL    DEFAULT 0,
                sold_tier2      INTEGER DEFAULT 0,
                sold_tier2_sol  REAL    DEFAULT 0,
                sold_tier3      INTEGER DEFAULT 0,
                sold_tier3_sol  REAL    DEFAULT 0,
                exit_mc         REAL,
                exit_sol        REAL    DEFAULT 0,
                profit_sol      REAL    DEFAULT 0,
                status          TEXT    DEFAULT 'OPEN',
                created_at      REAL    NOT NULL
            )
        """)
        conn.commit()

        # Safely upgrade existing databases with newer columns
        for col_sql in (
            "ALTER TABLE paper_trades ADD COLUMN strategy TEXT DEFAULT 'V1'",
            "ALTER TABLE paper_trades ADD COLUMN peak_mc REAL",
            "ALTER TABLE paper_trades ADD COLUMN sold_tier2 INTEGER DEFAULT 0",
            "ALTER TABLE paper_trades ADD COLUMN sold_tier2_sol REAL DEFAULT 0",
            "ALTER TABLE paper_trades ADD COLUMN sold_tier3 INTEGER DEFAULT 0",
            "ALTER TABLE paper_trades ADD COLUMN sold_tier3_sol REAL DEFAULT 0",
            "ALTER TABLE paper_trades ADD COLUMN buy_reason TEXT DEFAULT ''",
            "ALTER TABLE paper_trades ADD COLUMN buy_source TEXT DEFAULT ''",
        ):
            try:
                conn.execute(col_sql)
                conn.commit()
            except sqlite3.OperationalError:
                pass

        # Historical strategy migrations (idempotent)
        try:
            conn.execute("UPDATE paper_trades SET strategy = 'V4' WHERE strategy = 'V3' AND created_at >= 1792260200")
            conn.execute("UPDATE paper_trades SET strategy = 'APEX' WHERE strategy = 'V5' AND id >= 891")
            conn.commit()
        except sqlite3.OperationalError:
            pass

        # Indexes for fast dashboard stats, daily breaker, and monitor restore
        conn.execute("CREATE INDEX IF NOT EXISTS idx_paper_status_strat ON paper_trades(status, strategy)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_paper_created_at ON paper_trades(created_at DESC)")
        conn.commit()
    finally:
        conn.close()


def get_open_paper_mints(exclude_apex: bool = False) -> Set[str]:
    """Return set of mints currently OPEN in paper_trades (used by tracker.py to skip irrelevant DB hits)."""
    conn = get_connection()
    try:
        if exclude_apex:
            rows = conn.execute(
                "SELECT mint FROM paper_trades WHERE status = 'OPEN' AND strategy NOT IN ('V4', 'V5', 'APEX')"
            ).fetchall()
        else:
            rows = conn.execute("SELECT mint FROM paper_trades WHERE status = 'OPEN'").fetchall()
        return {r[0] for r in rows}
    except sqlite3.OperationalError:
        return set()
    finally:
        conn.close()


def open_paper_trade(
    mint: str,
    entry_mc: float,
    amount_sol: float = PAPER_INVEST,
    strategy: str = "APEX",
    buy_reason: str = "",
    buy_source: str = "",
):
    if entry_mc <= 0:
        return
    conn = get_connection()
    try:
        conn.execute(
            """INSERT OR IGNORE INTO paper_trades
               (mint, entry_mc, invested_sol, created_at, strategy, buy_reason, buy_source)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (mint, entry_mc, amount_sol, time.time(), strategy, buy_reason, buy_source),
        )
        conn.commit()
    finally:
        conn.close()


def update_paper_trade(mint: str, current_mc: float, elapsed_secs: float, from_monitor: bool = False):
    """Call on every tracking tick. V4/V5/APEX trades are exclusively managed by autotrader's 3s on-chain monitor_loop."""
    if current_mc is None or current_mc <= 0:
        return
    conn = get_connection()
    try:
        trade = conn.execute("SELECT * FROM paper_trades WHERE mint = ? AND status = 'OPEN'", (mint,)).fetchone()
        if not trade:
            return

        trade = dict(trade)
        # Prevent tracker.py's DexScreener poll from colliding with or prematurely closing live V4/V5/APEX trades
        if not from_monitor and trade.get("strategy") in ("V4", "V5", "APEX"):
            return
        updates = {}

        # Tier 1: Sell 50% at 1.40x (banks 70.0% principal & raises stop floor to 0.95x)
        if not trade["sold_half"] and current_mc >= trade["entry_mc"] * PAPER_HALF_AT:
            sold_half_sol = (trade["invested_sol"] * 0.50) * PAPER_HALF_AT
            updates["sold_half"]     = 1
            updates["sold_half_sol"] = sold_half_sol
            trade["sold_half"]     = 1
            trade["sold_half_sol"] = sold_half_sol

        # Tier 2: Sell 35% at 1.75x (banks +61.25% -> 1.3125x locked cash + 15% remaining)
        if trade["sold_half"] and not trade.get("sold_tier2") and current_mc >= trade["entry_mc"] * PAPER_TIER2_AT:
            sold_tier2_sol = (trade["invested_sol"] * 0.35) * PAPER_TIER2_AT
            updates["sold_tier2"]     = 1
            updates["sold_tier2_sol"] = sold_tier2_sol
            trade["sold_tier2"]     = 1
            trade["sold_tier2_sol"] = sold_tier2_sol

        # Tier 3: Sell 10% at 2.50x (banks +25.0% -> 1.5625x locked cash + 5% Moonbag!)
        if trade.get("sold_tier2") and not trade.get("sold_tier3") and current_mc >= trade["entry_mc"] * PAPER_TIER3_AT:
            sold_tier3_sol = (trade["invested_sol"] * 0.10) * PAPER_TIER3_AT
            updates["sold_tier3"]     = 1
            updates["sold_tier3_sol"] = sold_tier3_sol
            trade["sold_tier3"]     = 1
            trade["sold_tier3_sol"] = sold_tier3_sol

        # Track peak MC
        peak_mc = max(trade.get("peak_mc") or current_mc, current_mc)
        if peak_mc > (trade.get("peak_mc") or 0):
            updates["peak_mc"] = peak_mc
            trade["peak_mc"] = peak_mc

        mult = current_mc / trade["entry_mc"]
        peak_mult = peak_mc / trade["entry_mc"]
        trade_elapsed = time.time() - (trade.get("created_at") or time.time())

        # Determine remaining position fraction
        if trade.get("sold_tier3") or updates.get("sold_tier3"):
            rem_frac = 0.05
        elif trade.get("sold_tier2") or updates.get("sold_tier2"):
            rem_frac = 0.15
        elif trade.get("sold_half") or updates.get("sold_half"):
            rem_frac = 0.50
        else:
            rem_frac = 1.0

        # Structural Stop Loss (0.58x) or 180s Stagnation Time-Stop (<=0.95x after 180s if peak < 1.18x)
        is_failed_breakout = (not trade["sold_half"] and trade_elapsed >= 180 and mult <= 0.95 and peak_mult < 1.18)
        is_stop_loss = not trade["sold_half"] and (mult <= 0.58 or is_failed_breakout)

        # Trailing Stop Loss on moonbag/remainder
        trailing_threshold = max(0.95, peak_mult * (1.0 - TRAILING_STOP_PCT))
        is_trailing_stop = trade["sold_half"] and mult <= trailing_threshold

        # Close moonbag at 24hr
        is_final = elapsed_secs >= PAPER_EXIT_HRS * 3600

        # Already realized returned SOL from previous tier sales (trade dict is updated in-place above)
        already_locked = (
            (trade.get("sold_half_sol") or 0.0) +
            (trade.get("sold_tier2_sol") or 0.0) +
            (trade.get("sold_tier3_sol") or 0.0)
        )

        # Real-time mark-to-market
        rem_sol = trade["invested_sol"] * rem_frac
        exit_sol = rem_sol * mult
        updates["profit_sol"] = already_locked + exit_sol - trade["invested_sol"]

        if is_final or is_stop_loss or is_trailing_stop:
            updates["exit_mc"] = current_mc
            updates["exit_sol"] = exit_sol
            updates["profit_sol"] = already_locked + exit_sol - trade["invested_sol"]
            updates["status"] = "CLOSED"

        if updates:
            set_clause = ", ".join([f"{k} = ?" for k in updates.keys()])
            conn.execute(f"UPDATE paper_trades SET {set_clause} WHERE mint = ?", list(updates.values()) + [mint])
            conn.commit()
    finally:
        conn.close()


def estimate_live_net_sol(
    invested_sol: float,
    profit_sol: float,
    sold_half: bool,
    sold_tier2: bool,
    sold_tier3: bool = False,
    live_size: float = 0.10,
) -> float:
    """
    Estimate realistic live mainnet net profit (SOL) at `live_size` (default 0.10 SOL/trade)
    after:
      - 2.0% entry cost (1.0% Pump.fun fee + 1.0% slippage)
      - 2.0% exit cost  (1.0% Pump.fun fee + 1.0% slippage)
      - 0.0004 SOL priority gas per transaction (2 txs on stop/rug, 3 on T1, 4 on T1+T2, 5 on T1+T2+T3)
      (assumes empty SPL ATA rent 0.00204 SOL is auto-reclaimed on close).
    """
    inv = float(invested_sol or 0.0)
    if inv <= 0:
        return 0.0
    scale = live_size / inv
    gross_returned = max(0.0, (inv + float(profit_sol or 0.0)) * scale)
    tx_count = 5 if sold_tier3 else (4 if sold_tier2 else (3 if sold_half else 2))
    var_fees = 0.02 * live_size + 0.02 * gross_returned
    gas_fees = tx_count * 0.0004
    return gross_returned - live_size - var_fees - gas_fees


def get_paper_stats():
    """Aggregate paper trade statistics in 2 fast indexed queries (down from 14 queries)."""
    empty = {
        "total_trades": 0, "open_trades": 0, "closed_trades": 0, "net_profit_sol": 0.0,
        "v1_profit_sol": 0.0, "v2_profit_sol": 0.0, "v3_profit_sol": 0.0,
        "v4_profit_sol": 0.0, "v5_profit_sol": 0.0, "v5_closed": 0, "v5_wins": 0,
        "apex_profit_sol": 0.0, "apex_closed": 0, "apex_wins": 0, "apex_live_est_sol": 0.0,
    }
    conn = get_connection()
    try:
        try:
            agg_rows = conn.execute("""
                SELECT
                    COALESCE(strategy, 'V1') AS strat,
                    status,
                    COUNT(*) AS cnt,
                    COALESCE(SUM(profit_sol), 0.0) AS pnl,
                    SUM(CASE WHEN profit_sol > 0 THEN 1 ELSE 0 END) AS wins
                FROM paper_trades
                GROUP BY strat, status
            """).fetchall()
        except sqlite3.OperationalError:
            return empty

        total = 0
        open_trades = 0
        closed_trades = 0
        net_profit = 0.0
        strat_pnl = {"V1": 0.0, "V2": 0.0, "V3": 0.0, "V4": 0.0, "V5": 0.0, "APEX": 0.0}
        v5_closed = v5_wins = apex_closed = apex_wins = 0

        for r in agg_rows:
            strat = r["strat"]
            status = r["status"]
            cnt = int(r["cnt"] or 0)
            pnl = float(r["pnl"] or 0.0)
            wins = int(r["wins"] or 0)

            total += cnt
            net_profit += pnl
            if status == "OPEN":
                open_trades += cnt
            elif status == "CLOSED":
                closed_trades += cnt

            if strat in strat_pnl:
                strat_pnl[strat] += pnl
            if strat == "V5" and status == "CLOSED":
                v5_closed += cnt
                v5_wins += wins
            elif strat == "APEX" and status == "CLOSED":
                apex_closed += cnt
                apex_wins += wins

        apex_live_est = 0.0
        if apex_closed > 0:
            apex_rows = conn.execute(
                "SELECT invested_sol, profit_sol, sold_half, COALESCE(sold_tier2, 0), COALESCE(sold_tier3, 0) "
                "FROM paper_trades WHERE strategy = 'APEX' AND status = 'CLOSED'"
            ).fetchall()
            apex_live_est = sum(
                estimate_live_net_sol(r[0], r[1], bool(r[2]), bool(r[3]), bool(r[4]), live_size=0.10)
                for r in apex_rows
            )

        return {
            "total_trades": total,
            "open_trades": open_trades,
            "closed_trades": closed_trades,
            "net_profit_sol": round(net_profit, 4),
            "v1_profit_sol": round(strat_pnl["V1"], 4),
            "v2_profit_sol": round(strat_pnl["V2"], 4),
            "v3_profit_sol": round(strat_pnl["V3"], 4),
            "v4_profit_sol": round(strat_pnl["V4"], 4),
            "v5_profit_sol": round(strat_pnl["V5"], 4),
            "v5_closed": v5_closed,
            "v5_wins": v5_wins,
            "apex_profit_sol": round(strat_pnl["APEX"], 4),
            "apex_closed": apex_closed,
            "apex_wins": apex_wins,
            "apex_live_est_sol": round(apex_live_est, 4),
        }
    finally:
        conn.close()


def get_recent_paper_trades(limit: int = 50):
    conn = get_connection()
    try:
        rows = conn.execute("""
            SELECT pt.mint, c.name, pt.entry_mc, pt.invested_sol,
                   pt.sold_half, pt.sold_half_sol, pt.profit_sol,
                   pt.status, pt.created_at, pt.exit_mc, c.score_breakdown, pt.strategy,
                   COALESCE(pt.sold_tier2, 0), COALESCE(pt.sold_tier2_sol, 0),
                   COALESCE(pt.buy_reason, ''), COALESCE(pt.buy_source, ''),
                   COALESCE(pt.sold_tier3, 0), COALESCE(pt.sold_tier3_sol, 0)
            FROM paper_trades pt
            LEFT JOIN coins c ON c.mint = pt.mint
            ORDER BY pt.created_at DESC LIMIT ?
        """, (limit,)).fetchall()

        trades = []
        for r in rows:
            is_news = False
            if r[10]:
                is_news = "trend_bonus" in r[10] or "NEWS/HYPE MATCH" in r[10]

            live_est = estimate_live_net_sol(r[3], r[6] or 0.0, bool(r[4]), bool(r[12]), bool(r[16]), live_size=0.10)
            trades.append({
                "mint": r[0],
                "name": r[1],
                "entry_mc": r[2],
                "invested_sol": r[3],
                "sold_half": bool(r[4]),
                "sold_half_sol": r[5],
                "profit_sol": r[6] or 0.0,
                "live_est_sol": round(live_est, 4),
                "status": r[7],
                "created_at": r[8],
                "exit_mc": r[9],
                "is_news": is_news,
                "strategy": r[11] if len(r) > 11 else "V1",
                "sold_tier2": bool(r[12]),
                "sold_tier2_sol": r[13],
                "sold_tier3": bool(r[16]),
                "sold_tier3_sol": r[17],
                "buy_reason": r[14] or "",
                "buy_source": r[15] or "",
            })
        return trades
    except sqlite3.OperationalError:
        return []
    finally:
        conn.close()
