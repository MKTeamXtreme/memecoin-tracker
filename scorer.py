"""
scorer.py — SOL-Scaled Data-Driven Scoring Engine.

Automatically scales Market Cap scoring bands with the live SOL/USD price so Pump.fun
bonding-curve zones remain locked to the exact same curve progress whether SOL is $50, $72, or $150+:
  - 208–362 SOL MC (~$15k–$26k @ $72 SOL) -> 60 pts (Golden early-mid bonding curve)
  - 138–208 SOL MC (~$10k–$15k @ $72 SOL) -> 40 pts (Early bonding curve)
  - 362–528 SOL MC (~$26k–$38k @ $72 SOL) -> 35 pts (Pre-graduation / early Raydium)
  - Zero-image + zero-description organic bonus -> +20 pts
  - Zero-social organic bonus -> +20 pts
  - Live Breaking News / CoinGecko Trending bonus -> up to +25 pts
"""
from typing import Any, Dict, Optional, Tuple
from news import get_news_score_bonus


def _current_sol_usd(sol_usd: Optional[float] = None) -> float:
    if sol_usd is not None and sol_usd > 10.0:
        return float(sol_usd)
    try:
        from pumpportal import get_cached_sol_price_usd
        return get_cached_sol_price_usd()
    except Exception:
        return 72.0


def score_coin(coin: Dict[str, Any], sol_usd: Optional[float] = None) -> Tuple[int, Dict]:
    """
    Score a coin 0-100 using self-calibrating SOL-scaled MC brackets.
    """
    score = 0
    breakdown: Dict[str, Any] = {}

    # ── 1. SOL-SCALED MARKET CAP RANGE (max 60 pts) ──────────────────────────
    mc = float(coin.get("usd_market_cap") or coin.get("initial_mc") or 0)
    sol_px = _current_sol_usd(sol_usd)
    mc_sol = (mc / sol_px) if sol_px > 0 else 0.0

    if   208.0 <= mc_sol <= 362.0:  mc_pts = 60   # Golden zone (~$15k-$26k @ $72 SOL)
    elif 138.0 <= mc_sol <  208.0:  mc_pts = 40   # Solid early bonding curve (~$10k-$15k @ $72)
    elif 362.0 <  mc_sol <= 528.0:  mc_pts = 35   # Pre-graduation / early Raydium (~$26k-$38k @ $72)
    elif 528.0 <  mc_sol <= 2780.0: mc_pts = 15   # Post-graduation / higher rug risk
    elif mc_sol > 2780.0:           mc_pts = 10   # Already moved
    elif 70.0  <= mc_sol <  138.0:  mc_pts = 5    # Too small
    else:                           mc_pts = 0

    breakdown["market_cap"] = {
        "score": mc_pts, "max": 60, "usd_mc": mc,
        "sol_mc": round(mc_sol, 1), "sol_usd": round(sol_px, 2),
    }
    score += mc_pts

    # ── 2. ANTI-RUG CONTENT (max 20 pts) ─────────────────────────────────────
    has_image = bool(coin.get("image_uri"))
    has_desc  = bool((coin.get("description") or "").strip())

    content_pts = 20 if not has_image and not has_desc else 0
    breakdown["content"] = {
        "score": content_pts, "max": 20,
        "has_image": has_image, "has_description": has_desc,
        "note": "Data-driven bonus for lazy/organic tokens",
    }
    score += content_pts

    # ── 3. ANTI-RUG SOCIALS (max 20 pts) ─────────────────────────────────────
    has_twitter  = bool(coin.get("twitter")  or coin.get("twitter_url"))
    has_telegram = bool(coin.get("telegram") or coin.get("telegram_url"))
    has_website  = bool(coin.get("website")  or coin.get("website_url"))

    social_pts = 20 if not has_twitter and not has_telegram and not has_website else 0
    breakdown["social"] = {
        "score": social_pts, "max": 20,
        "twitter": has_twitter, "telegram": has_telegram, "website": has_website,
        "note": "Data-driven bonus for zero-social organic tokens",
    }
    score += social_pts

    flags = []

    # ── 4. GLOBAL NEWS / TRENDING MATCHER ────────────────────────────────────
    bonus, reasons = get_news_score_bonus(coin.get("symbol"), coin.get("name"))
    if bonus > 0:
        breakdown["trend_bonus"] = {"score": bonus, "max": 25, "reasons": reasons}
        score += bonus
        flags.append(f"NEWS/HYPE MATCH: {', '.join(reasons)}")

    # ── RED FLAG DEDUCTIONS (SOL-SCALED) ─────────────────────────────────────
    deductions = 0

    if 0 < mc_sol < 138.0:
        deductions += 15
        flags.append(f"MC ${mc:,.0f} ({mc_sol:.0f} SOL) too low — high flatline risk")

    if mc_sol > 2780.0:
        deductions += 5
        flags.append(f"MC ${mc:,.0f} ({mc_sol:.0f} SOL) very high — less room to grow")

    breakdown["flags"]      = flags
    breakdown["deductions"] = deductions
    score = max(0, min(100, score - deductions))

    return score, breakdown
