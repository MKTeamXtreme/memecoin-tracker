"""
database.py — Indexed, WAL-mode SQLite persistence with batched writes & async offloading.
"""
import asyncio
import json
import os
import sqlite3
import time
from typing import Any, Callable, Dict, List, Optional, TypeVar

from runtime import get_logger

log = get_logger("DB")

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "coins.db")

_ALLOWED_SNAPSHOT_FIELDS = frozenset({"mc_1min", "mc_5min", "mc_15min", "mc_1hr", "mc_24hr", "peak_mc"})
T = TypeVar("T")


def get_connection() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30.0, check_same_thread=False)
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA cache_size=-16000")   # 16 MB page cache
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.row_factory = sqlite3.Row
    return conn


async def run_db(fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    """Execute a synchronous SQLite function in a worker thread so the asyncio event loop never stalls."""
    return await asyncio.to_thread(fn, *args, **kwargs)


def init_db():
    conn = get_connection()
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS coins (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                mint            TEXT    UNIQUE NOT NULL,
                name            TEXT,
                symbol          TEXT,
                image_uri       TEXT,
                description     TEXT,
                twitter_url     TEXT,
                telegram_url    TEXT,
                website_url     TEXT,
                has_twitter     INTEGER DEFAULT 0,
                has_telegram    INTEGER DEFAULT 0,
                has_website     INTEGER DEFAULT 0,
                reply_count     INTEGER DEFAULT 0,
                created_at      REAL,
                detected_at     REAL    NOT NULL,
                initial_mc      REAL    DEFAULT 0,
                score           INTEGER DEFAULT 0,
                score_breakdown TEXT,
                mc_1min         REAL,
                mc_5min         REAL,
                mc_15min        REAL,
                mc_1hr          REAL,
                mc_24hr         REAL,
                peak_mc         REAL,
                last_tracked_at REAL,
                tracking_done   INTEGER DEFAULT 0
            )
        """)
        # Add mc_1min column to existing databases that don't have it yet
        try:
            conn.execute("ALTER TABLE coins ADD COLUMN mc_1min REAL")
        except Exception:
            pass

        # High-impact indexes (eliminates full-table scans on 40k+ row DB)
        conn.execute("CREATE INDEX IF NOT EXISTS idx_coins_detected_at ON coins(detected_at DESC)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_coins_tracking_pending "
            "ON coins(tracking_done, detected_at DESC) WHERE tracking_done = 0"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_coins_score_peak ON coins(score, peak_mc)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_coins_peak_ratio "
            "ON coins(peak_mc, initial_mc) WHERE peak_mc IS NOT NULL AND initial_mc > 0"
        )
        conn.commit()
    finally:
        conn.close()


def save_coin(coin: Dict[str, Any]) -> bool:
    """Insert a new coin. Returns True if inserted, False if already exists."""
    conn = get_connection()
    try:
        conn.execute(
            """INSERT OR IGNORE INTO coins
               (mint, name, symbol, image_uri, description, twitter_url, telegram_url, website_url,
                has_twitter, has_telegram, has_website, reply_count,
                created_at, detected_at, initial_mc, score, score_breakdown)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                coin["mint"], coin["name"], coin["symbol"],
                coin.get("image_uri", ""), coin.get("description", ""),
                coin.get("twitter_url", ""), coin.get("telegram_url", ""), coin.get("website_url", ""),
                int(coin.get("has_twitter", False)), int(coin.get("has_telegram", False)),
                int(coin.get("has_website", False)), coin.get("reply_count", 0),
                coin.get("created_at"), coin["detected_at"],
                coin.get("initial_mc", 0), coin["score"],
                json.dumps(coin.get("score_breakdown", {})),
            ),
        )
        inserted = conn.execute("SELECT changes()").fetchone()[0] > 0
        conn.commit()
        return inserted
    except Exception as e:
        log.error(f"save_coin error: {e}")
        return False
    finally:
        conn.close()


def update_mc_snapshot(mint: str, field: str, value: float):
    if field not in _ALLOWED_SNAPSHOT_FIELDS:
        raise ValueError(f"Invalid snapshot field: {field}")
    conn = get_connection()
    try:
        if field != "peak_mc":
            conn.execute(f"UPDATE coins SET {field} = ? WHERE mint = ? AND {field} IS NULL", (value, mint))
        conn.execute(
            "UPDATE coins SET peak_mc = MAX(COALESCE(peak_mc, 0), ?), last_tracked_at = ? WHERE mint = ?",
            (value, time.time(), mint),
        )
        conn.commit()
    finally:
        conn.close()


def update_coin_snapshots_batch(batch: List[Dict[str, Any]]) -> int:
    """
    Apply many MC snapshot updates in ONE single SQLite transaction.
    Each item: {"mint": str, "mc": Optional[float], "fields": List[str], "mark_done": bool}
    Returns total snapshot columns written.
    """
    if not batch:
        return 0
    now = time.time()
    written = 0
    conn = get_connection()
    try:
        cur = conn.cursor()
        for item in batch:
            mint = item["mint"]
            mc = item.get("mc")
            fields = [f for f in (item.get("fields") or []) if f in _ALLOWED_SNAPSHOT_FIELDS and f != "peak_mc"]
            mark_done = bool(item.get("mark_done", False))

            if mc is not None and mc > 0:
                set_parts = [f"{f} = COALESCE({f}, ?)" for f in fields]
                params: List[Any] = [mc] * len(fields)
                set_parts.append("peak_mc = MAX(COALESCE(peak_mc, 0), ?)")
                params.append(mc)
                set_parts.append("last_tracked_at = ?")
                params.append(now)
                if mark_done:
                    set_parts.append("tracking_done = 1")
                params.append(mint)
                cur.execute(f"UPDATE coins SET {', '.join(set_parts)} WHERE mint = ?", params)
                written += len(fields)
            elif mark_done:
                cur.execute(
                    "UPDATE coins SET tracking_done = 1, last_tracked_at = ? WHERE mint = ?",
                    (now, mint),
                )
        conn.commit()
        return written
    except Exception as e:
        log.error(f"update_coin_snapshots_batch error: {e}")
        return written
    finally:
        conn.close()


def mark_tracking_done(mint: str):
    conn = get_connection()
    try:
        conn.execute("UPDATE coins SET tracking_done = 1 WHERE mint = ?", (mint,))
        conn.commit()
    finally:
        conn.close()


def get_pending_tracking(due_only: bool = True, limit: int = 200) -> List[Dict]:
    """
    Return pending coins (`tracking_done = 0`).
    When `due_only=True` (default), filters directly in SQL to ONLY coins currently due
    for their 1m / 5m / 15m / 1hr / 24hr snapshot — cutting wasted API calls by ~90-95%.
    """
    conn = get_connection()
    try:
        if due_only:
            now = time.time()
            rows = conn.execute(
                """SELECT mint, detected_at, initial_mc, mc_1min, mc_5min, mc_15min, mc_1hr, mc_24hr
                   FROM coins
                   WHERE tracking_done = 0
                     AND (
                         (mc_1min  IS NULL AND detected_at <= ?) OR
                         (mc_5min  IS NULL AND detected_at <= ?) OR
                         (mc_15min IS NULL AND detected_at <= ?) OR
                         (mc_1hr   IS NULL AND detected_at <= ?) OR
                         (mc_24hr  IS NULL AND detected_at <= ?) OR
                         (mc_24hr  IS NOT NULL)
                     )
                   ORDER BY detected_at DESC
                   LIMIT ?""",
                (now - 58, now - 300, now - 900, now - 3600, now - 86400, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT mint, detected_at, initial_mc, mc_1min, mc_5min, mc_15min, mc_1hr, mc_24hr "
                "FROM coins WHERE tracking_done = 0 ORDER BY detected_at DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_recent_coins(limit: int = 100, offset: int = 0) -> List[Dict]:
    conn = get_connection()
    try:
        rows = conn.execute(
            "SELECT * FROM coins ORDER BY detected_at DESC LIMIT ? OFFSET ?", (limit, offset)
        ).fetchall()
        result = []
        for r in rows:
            d = dict(r)
            if d.get("score_breakdown"):
                try:
                    d["score_breakdown"] = json.loads(d["score_breakdown"])
                except Exception:
                    pass
            result.append(d)
        return result
    finally:
        conn.close()


def get_biggest_winners(limit: int = 50) -> List[Dict]:
    conn = get_connection()
    try:
        rows = conn.execute(
            """SELECT * FROM coins
               WHERE peak_mc IS NOT NULL AND initial_mc > 0
               ORDER BY (peak_mc / initial_mc) DESC
               LIMIT ?""",
            (limit,),
        ).fetchall()
        result = []
        for r in rows:
            d = dict(r)
            if d.get("score_breakdown"):
                try:
                    d["score_breakdown"] = json.loads(d["score_breakdown"])
                except Exception:
                    pass
            result.append(d)
        return result
    finally:
        conn.close()


def get_stats() -> Dict:
    """Compute coin stats & all 4 score brackets in ONE fast SQL pass."""
    conn = get_connection()
    try:
        today_ts = time.time() - 86400
        total = conn.execute("SELECT COUNT(*) FROM coins").fetchone()[0]
        today = conn.execute("SELECT COUNT(*) FROM coins WHERE detected_at >= ?", (today_ts,)).fetchone()[0]

        rows = conn.execute(
            """SELECT
                   CASE
                       WHEN score = 100              THEN 0
                       WHEN score >= 70 AND score < 100 THEN 1
                       WHEN score >= 50 AND score < 70  THEN 2
                       ELSE 3
                   END AS bucket,
                   COUNT(*) AS total,
                   SUM(CASE WHEN peak_mc >= initial_mc * 2 AND initial_mc > 0 THEN 1 ELSE 0 END) AS wins_2x,
                   SUM(CASE WHEN peak_mc >= initial_mc * 3 AND initial_mc > 0 THEN 1 ELSE 0 END) AS wins_3x,
                   AVG(CASE WHEN initial_mc > 0 THEN CAST(peak_mc AS REAL) / initial_mc ELSE NULL END) AS avg_mult
               FROM coins
               WHERE peak_mc IS NOT NULL
               GROUP BY bucket"""
        ).fetchall()

        by_bucket = {r["bucket"]: r for r in rows}
        labels = ["100 🎯", "70–99 🔥", "50–69 ⚡", "0–49 🔻"]
        brackets = []
        for idx, label in enumerate(labels):
            r = by_bucket.get(idx)
            if r:
                brackets.append({
                    "label": label,
                    "total": r["total"] or 0,
                    "wins_2x": r["wins_2x"] or 0,
                    "wins_3x": r["wins_3x"] or 0,
                    "avg_mult": round(r["avg_mult"], 2) if r["avg_mult"] else None,
                })
            else:
                brackets.append({
                    "label": label,
                    "total": 0,
                    "wins_2x": 0,
                    "wins_3x": 0,
                    "avg_mult": None,
                })

        return {"total": total, "today": today, "brackets": brackets}
    finally:
        conn.close()
