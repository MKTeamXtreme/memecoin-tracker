"""
runtime.py — Centralized Config, Shared HTTP Connection Pool, Rotating Logging & Phone Alerts.

Zero internal dependencies so every module can safely import this without circular imports.
  - Loads `.env` once cleanly at import time (never overwrites existing environment variables).
  - Provides ONE persistent keep-alive `aiohttp.ClientSession` per running asyncio event loop
    (eliminating repeated DNS/TCP/TLS handshakes across all 7+ modules).
  - Configures structured console + rotating file logging (`logs/apex.log`, 5 MB x 5 backups).
  - Sends non-blocking Discord Webhook and/or Telegram Bot alerts for trades, exits & health events.
"""

from __future__ import annotations

import asyncio
import html
import logging
from logging.handlers import RotatingFileHandler
import os
from typing import Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import aiohttp

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOGS_DIR = os.path.join(BASE_DIR, "logs")

# Default fallback RPC (overridden automatically when SOLANA_RPC_URL is set in .env)
DEFAULT_SOLANA_RPC = "https://mainnet.helius-rpc.com/?api-key=87eeee41-3eb7-499f-9fad-0c242d9be5bf"

# Official Helius Sender regional HTTP endpoints (SWQoS-only: zero API credits, lowest latency)
HELIUS_SENDER_REGIONS: Dict[str, str] = {
    "lon":    "http://lon-sender.helius-rpc.com/fast",
    "ams":    "http://ams-sender.helius-rpc.com/fast",
    "fra":    "http://fra-sender.helius-rpc.com/fast",
    "ewr":    "http://ewr-sender.helius-rpc.com/fast",
    "slc":    "http://slc-sender.helius-rpc.com/fast",
    "sg":     "http://sg-sender.helius-rpc.com/fast",
    "sgp":    "http://sg-sender.helius-rpc.com/fast",
    "tyo":    "http://tyo-sender.helius-rpc.com/fast",
    "global": "https://sender.helius-rpc.com/fast",
}
HELIUS_SENDER_GLOBAL = "https://sender.helius-rpc.com/fast"

DEFAULT_HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; APEX-Memecoin-Bot/2.0)",
    "Accept": "application/json",
}

_dotenv_loaded = False
_logging_configured = False
_http_session: Optional[aiohttp.ClientSession] = None
_http_session_loop: Optional[asyncio.AbstractEventLoop] = None


# ── ZERO-DEPENDENCY .ENV LOADER ───────────────────────────────────────────────
def load_dotenv_file(env_path: Optional[str] = None, force: bool = False) -> None:
    """Load KEY=VALUE pairs from `.env` into `os.environ` without overwriting existing vars."""
    global _dotenv_loaded
    if _dotenv_loaded and not force and env_path is None:
        return
    if env_path is None:
        env_path = os.path.join(BASE_DIR, ".env")
        _dotenv_loaded = True
    if not os.path.exists(env_path):
        return
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for raw_line in f:
                line = raw_line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                key = key.strip()
                val = val.strip().strip('"').strip("'")
                if key and key not in os.environ:
                    os.environ[key] = val
    except Exception:
        pass


load_dotenv_file()


# ── CENTRALIZED RPC & SENDER ENDPOINT HELPERS ─────────────────────────────────
def get_rpc_url(default: str = DEFAULT_SOLANA_RPC) -> str:
    load_dotenv_file()
    return os.getenv("SOLANA_RPC_URL", "").strip() or default


def get_ws_rpc_url(rpc_url: Optional[str] = None) -> str:
    """Derive WebSocket RPC endpoint (`wss://...`) from HTTP RPC URL or `SOLANA_WS_URL`."""
    load_dotenv_file()
    explicit = os.getenv("SOLANA_WS_URL", "").strip()
    if explicit:
        return explicit
    url = rpc_url or get_rpc_url()
    if url.startswith("https://"):
        return "wss://" + url[len("https://"):]
    if url.startswith("http://"):
        return "ws://" + url[len("http://"):]
    return url


def _extract_api_key(rpc_url: str) -> str:
    try:
        qs = parse_qs(urlparse(rpc_url).query)
        return (qs.get("api-key") or [""])[0].strip()
    except Exception:
        return ""


def get_helius_sender_region() -> str:
    load_dotenv_file()
    region = os.getenv("HELIUS_SENDER_REGION", "lon").strip().lower()
    return region if region in HELIUS_SENDER_REGIONS else "lon"


def get_helius_sender_urls(rpc_url: Optional[str] = None, region: Optional[str] = None) -> List[Tuple[str, str]]:
    """
    Return ordered `(label, url)` Helius Sender SWQoS endpoints:
      1. Closest regional HTTP endpoint (zero TLS overhead, e.g. `lon-sender`)
      2. Global HTTPS fallback (`sender.helius-rpc.com`)
    """
    url = rpc_url or get_rpc_url()
    api_key = _extract_api_key(url)
    suffix = f"?swqos_only=true&api-key={api_key}" if api_key else "?swqos_only=true"

    reg = (region or get_helius_sender_region()).strip().lower()
    out: List[Tuple[str, str]] = []
    if reg in HELIUS_SENDER_REGIONS and reg != "global":
        out.append((f"HeliusSender-{reg.upper()}", f"{HELIUS_SENDER_REGIONS[reg]}{suffix}"))
    out.append(("HeliusSender-Global", f"{HELIUS_SENDER_GLOBAL}{suffix}"))
    return out


# ── ROTATING STRUCTURED LOGGING ───────────────────────────────────────────────
def setup_logging(level: int = logging.INFO) -> None:
    """Configure console + rotating file logging (`logs/apex.log`) once."""
    global _logging_configured
    if _logging_configured:
        return
    _logging_configured = True

    os.makedirs(LOGS_DIR, exist_ok=True)
    log_file = os.path.join(LOGS_DIR, "apex.log")

    fmt = logging.Formatter(
        fmt="%(asctime)s [%(name)s] %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    console_fmt = logging.Formatter(
        fmt="%(asctime)s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    root = logging.getLogger()
    root.setLevel(level)

    # Avoid duplicating handlers if uvicorn/basicConfig already attached one
    has_stream = any(isinstance(h, logging.StreamHandler) and not isinstance(h, RotatingFileHandler) for h in root.handlers)
    if not has_stream:
        sh = logging.StreamHandler()
        sh.setLevel(level)
        sh.setFormatter(console_fmt)
        root.addHandler(sh)

    has_file = any(isinstance(h, RotatingFileHandler) for h in root.handlers)
    if not has_file:
        try:
            fh = RotatingFileHandler(
                log_file,
                maxBytes=5 * 1024 * 1024,
                backupCount=5,
                encoding="utf-8",
            )
            fh.setLevel(level)
            fh.setFormatter(fmt)
            root.addHandler(fh)
        except Exception:
            pass

    # Quiet noisy third-party loggers
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    setup_logging()
    return logging.getLogger(name)


log = get_logger("APEX")


# ── SHARED PERSISTENT AIOHTTP CONNECTION POOL ─────────────────────────────────
def get_http_session() -> aiohttp.ClientSession:
    """
    Return the shared persistent `aiohttp.ClientSession` bound to the active event loop.
    Reuses DNS cache + keep-alive TLS/TCP sockets across the entire bot.
    """
    global _http_session, _http_session_loop
    loop = asyncio.get_running_loop()
    if _http_session is not None and not _http_session.closed and _http_session_loop is loop:
        return _http_session

    # Close stale session from a previous loop if still open
    if _http_session is not None and not _http_session.closed:
        try:
            if _http_session_loop and _http_session_loop.is_running():
                _http_session_loop.create_task(_http_session.close())
        except Exception:
            pass

    connector = aiohttp.TCPConnector(
        limit=80,
        limit_per_host=24,
        ttl_dns_cache=300,
        keepalive_timeout=45,
        enable_cleanup_closed=True,
        ssl=False,
    )
    _http_session = aiohttp.ClientSession(
        connector=connector,
        headers=DEFAULT_HTTP_HEADERS,
        timeout=aiohttp.ClientTimeout(total=15),
    )
    _http_session_loop = loop
    return _http_session


async def close_http_session() -> None:
    """Gracefully close the shared HTTP connection pool on app shutdown."""
    global _http_session, _http_session_loop
    if _http_session is not None and not _http_session.closed:
        try:
            await _http_session.close()
        except Exception:
            pass
    _http_session = None
    _http_session_loop = None


# ── NON-BLOCKING DISCORD / TELEGRAM PHONE ALERTS ──────────────────────────────
_DISCORD_COLORS = {
    "buy":   0x7C3AED,  # purple
    "win":   0x10B981,  # green
    "loss":  0xEF4444,  # red
    "warn":  0xF59E0B,  # amber
    "info":  0x3B82F6,  # blue
}


def alerts_configured() -> bool:
    load_dotenv_file()
    has_discord = bool(os.getenv("DISCORD_WEBHOOK_URL", "").strip())
    has_tg = bool(os.getenv("TELEGRAM_BOT_TOKEN", "").strip() and os.getenv("TELEGRAM_CHAT_ID", "").strip())
    return has_discord or has_tg


async def send_alert(
    title: str,
    message: str,
    level: str = "info",
    mint: str = "",
    tx_sig: str = "",
    is_paper: bool = False,
) -> bool:
    """
    Send a clean trade/health alert to Discord and/or Telegram if configured in `.env`.
    Silently no-ops when unconfigured; never raises.
    """
    load_dotenv_file()
    if is_paper:
        inc_paper = os.getenv("ALERTS_INCLUDE_PAPER", "true").strip().lower() in ("1", "true", "yes")
        if not inc_paper:
            return False

    discord_url = os.getenv("DISCORD_WEBHOOK_URL", "").strip()
    tg_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    tg_chat = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not discord_url and not (tg_token and tg_chat):
        return False

    mode_badge = "[PAPER] " if is_paper else "[LIVE] "
    full_title = f"{mode_badge}{title}"

    links = []
    if mint:
        links.append(("DexScreener", f"https://dexscreener.com/solana/{mint}"))
        links.append(("Pump.fun", f"https://pump.fun/coin/{mint}"))
    if tx_sig and tx_sig != "PAPER_TX":
        links.append(("Solscan TX", f"https://solscan.io/tx/{tx_sig}"))

    sent_any = False
    try:
        session = get_http_session()
    except RuntimeError:
        return False

    # 1. Discord Webhook Embed
    if discord_url:
        try:
            desc = message
            if links:
                desc += "\n\n" + " • ".join(f"[{lbl}]({u})" for lbl, u in links)
            payload = {
                "username": "APEX Bot",
                "embeds": [{
                    "title": full_title[:250],
                    "description": desc[:3800],
                    "color": _DISCORD_COLORS.get(level, 0x3B82F6),
                }],
            }
            async with session.post(discord_url, json=payload, timeout=aiohttp.ClientTimeout(total=6)) as resp:
                if 200 <= resp.status < 300:
                    sent_any = True
        except Exception as e:
            log.debug(f"Discord alert skipped: {e}")

    # 2. Telegram Bot API
    if tg_token and tg_chat:
        try:
            tg_lines = [f"<b>{html.escape(full_title)}</b>", html.escape(message)]
            if links:
                tg_lines.append(" | ".join(f'<a href="{u}">{html.escape(lbl)}</a>' for lbl, u in links))
            tg_url = f"https://api.telegram.org/bot{tg_token}/sendMessage"
            payload = {
                "chat_id": tg_chat,
                "text": "\n".join(tg_lines)[:4000],
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }
            async with session.post(tg_url, json=payload, timeout=aiohttp.ClientTimeout(total=6)) as resp:
                if 200 <= resp.status < 300:
                    sent_any = True
        except Exception as e:
            log.debug(f"Telegram alert skipped: {e}")

    return sent_any


def fire_alert(
    title: str,
    message: str,
    level: str = "info",
    mint: str = "",
    tx_sig: str = "",
    is_paper: bool = False,
) -> None:
    """Fire-and-forget alert helper that never blocks trading loops."""
    if not alerts_configured():
        return
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(send_alert(title, message, level=level, mint=mint, tx_sig=tx_sig, is_paper=is_paper))
    except RuntimeError:
        pass
