#!/usr/bin/env python3
"""
Polymarket BTC 5-minute Paper Trader — Clean Strategy
═══════════════════════════════════════════════════════
Strategy (simple, precise):
  1. Observe first 10 seconds — gather market data, let odds stabilize.
  2. After 10s: look at UP and DOWN prices. Bet $5 on the favourite ONLY
     if its price is between 0.51 and 0.60 (51%–60% implied probability).
     This avoids chasing already-extreme odds.
  3. Trade 2 (recovery hedge): if the market FLIPS and opposite side reaches
     88-90%, place a recovery bet sized to cover Trade 1 loss + fees + $1 profit.
  4. Trade 3 (re-hedge): if market reverses AGAIN, place a third trade to
     cover Trade 2 exposure dynamically.
  5. Settle at window close: winning side pays $1/share, losing side = $0.

Fee model: 0.5% per side (matching Polymarket CLOB).
Risk controls: max exposure, consecutive loss limit, stop-loss percentage.
Just the market price, one clear bet, up to two conditional hedges.

Setup:
  pip install requests python-dotenv

Environment (optional):
  PAPER_STARTING_CASH=500
  DASHBOARD_PORT=8787
  TELEGRAM_BOT_TOKEN=...
  TELEGRAM_CHAT_ID=...

Run:
  python paper.py
"""

from __future__ import annotations

import json
import logging
import math
import os
import sys
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn
from typing import Any, Dict, List, Optional, Tuple

import requests

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# ─────────────────────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

WINDOW_SECONDS      = 300
OBSERVE_SECONDS     = 10            # watch for 10 seconds before doing anything
BET_SIZE            = float(os.getenv("BET_SIZE", "5.00"))          # flat $5 per bet
MIN_FAVOURITE_PROB  = float(os.getenv("MIN_FAVOURITE_PROB", "0.51")) # >=51% to bet
MAX_FAVOURITE_PROB  = float(os.getenv("MAX_FAVOURITE_PROB", "0.60")) # <=60% to bet (avoid chasing extreme odds)
HEDGE_TRIGGER_MIN   = float(os.getenv("HEDGE_TRIGGER_MIN", "0.88"))  # hedge when opp token >= 88%
HEDGE_TRIGGER_MAX   = float(os.getenv("HEDGE_TRIGGER_MAX", "0.92"))  # don't hedge above 92% (too expensive)
DESIRED_NET_PROFIT  = float(os.getenv("DESIRED_NET_PROFIT", "1.00"))  # target $1 net profit from hedge
MAX_TOTAL_EXPOSURE  = float(os.getenv("MAX_TOTAL_EXPOSURE", "200.00"))# max total $ committed per window
MAX_HEDGE_COUNT     = int(os.getenv("MAX_HEDGE_COUNT", "2"))          # max 2 hedges (Trade 2 + Trade 3)
MAX_SESSION_LOSSES  = int(os.getenv("MAX_SESSION_LOSSES", "5"))       # stop trading after N consecutive losses
STOP_LOSS_PCT       = float(os.getenv("STOP_LOSS_PCT", "0.10"))       # stop trading if equity drops >10%
STARTING_CASH       = float(os.getenv("PAPER_STARTING_CASH", "500"))
SETTLE_DELAY_SECONDS= int(os.getenv("SETTLE_DELAY_SECONDS", "3"))
FEE_RATE            = float(os.getenv("FEE_RATE", "0.005"))         # 0.5% per side
TRADE_LOG_PATH      = os.getenv("TRADE_LOG_PATH", "paper_trades.jsonl")

# ── API endpoints ──────────────────────────────────────────────────────────
GAMMA_API      = "https://gamma-api.polymarket.com"
CLOB_API       = "https://clob.polymarket.com"
SLUG_PREFIX    = "btc-updown-5m"
PYTH_BTC_FEED  = "0xe62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43"

# ── Polymarket CLOB credentials (L2 auth) ──────────────────────────────────
POLY_API_KEY        = os.getenv("POLY_API_KEY",        "2bdeefea-40dd-ad5a-60e0-82ce55667ca8")
POLY_API_SECRET     = os.getenv("POLY_API_SECRET",     "yu88L8FjOB3fJ2miTGqzjjby9nRFbvAkgwHDe4wTDeA=")
POLY_API_PASSPHRASE = os.getenv("POLY_API_PASSPHRASE", "23e14d5554b5460198d50cf204a5c015138f67f0ee93d751dcf97bc9aacdb083")

# ── Telegram ──────────────────────────────────────────────────────────────
_DEMO = {
    "TELEGRAM_BOT_TOKEN": "8780927178:AAHyOg_UE9YRKXyP80tpBi6KyS__HnIij8I",
    "TELEGRAM_CHAT_ID":   "-1003754056591",
}
DASHBOARD_HOST     = os.getenv("DASHBOARD_HOST", "127.0.0.1")
DASHBOARD_PORT     = int(os.getenv("DASHBOARD_PORT", "8787"))
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", _DEMO["TELEGRAM_BOT_TOKEN"]).strip()
TELEGRAM_CHAT_ID   = os.getenv("TELEGRAM_CHAT_ID", _DEMO["TELEGRAM_CHAT_ID"]).strip()
TELEGRAM_ENABLED   = bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)

# ─────────────────────────────────────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-5s | %(message)s",
    datefmt="%H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler("paper.log")],
)
log = logging.getLogger("paper")


# ─────────────────────────────────────────────────────────────────────────────
# DATA STRUCTURES
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class Quote:
    buy: float = 0.0
    sell: float = 0.0
    mid: float = 0.0
    spread: float = 0.0
    depth_usd: float = 0.0


@dataclass
class WindowState:
    slug: str = ""
    label: str = ""
    start_ts: int = 0
    end_ts: int = 0
    price_to_beat: float = 0.0
    up_token: str = ""
    down_token: str = ""
    up_quote: Quote = field(default_factory=Quote)
    down_quote: Quote = field(default_factory=Quote)
    settled: bool = False


@dataclass
class Bet:
    id: int
    window_slug: str
    window_label: str
    side: str           # "up" or "down"
    stake: float        # cash spent (incl. fee)
    price: float        # buy price paid
    shares: float       # how many shares bought
    fee_paid: float
    opened_ts: float
    token_id: str
    kind: str           # "main" or "hedge"
    # settlement
    closed: bool = False
    close_price: float = 0.0
    pnl_gross: float = 0.0
    pnl_net: float = 0.0
    result: str = "open"  # "open" | "win" | "loss"


# ─────────────────────────────────────────────────────────────────────────────
# GLOBAL STATE
# ─────────────────────────────────────────────────────────────────────────────

state_lock       = threading.RLock()
cash             = STARTING_CASH
realized_pnl     = 0.0
total_fees_paid  = 0.0
next_bet_id      = 1
current_window   = WindowState()
open_bets:   List[Bet] = []
closed_bets: List[Bet] = []
activity_log: List[Dict[str, Any]] = []
latest_btc_price = 0.0
latest_error     = ""
btc_ticks: List[Tuple[float, float]] = []  # (ts, price)
running          = True

# Per-window tracking
window_main_placed   = False   # have we placed the main bet this window?
window_hedge_placed  = False   # have we placed hedge-1 this window?
window_hedge2_placed = False   # have we placed hedge-2 this window?
window_main_side     = ""      # which side was the main bet on?

# Session stats
session_trades = 0
session_wins   = 0
session_losses = 0
consecutive_losses = 0
session_stopped = False


# ─────────────────────────────────────────────────────────────────────────────
# UTILITIES
# ─────────────────────────────────────────────────────────────────────────────

def now_ts() -> float:
    return time.time()


def activity(message: str, level: str = "info") -> None:
    entry = {
        "ts": now_ts(),
        "time": datetime.now().strftime("%H:%M:%S"),
        "level": level,
        "message": message,
    }
    with state_lock:
        activity_log.append(entry)
        del activity_log[:-400]
    lvl = "warning" if level == "warn" else ("error" if level == "error" else "info")
    getattr(log, lvl)(message)


def trade_log(kind: str, payload: Dict[str, Any]) -> None:
    try:
        def _coerce(o: Any) -> Any:
            if isinstance(o, dict):
                return {k: _coerce(v) for k, v in o.items()}
            if isinstance(o, (list, tuple)):
                return [_coerce(i) for i in o]
            if hasattr(o, "__dataclass_fields__"):
                import dataclasses
                return _coerce(dataclasses.asdict(o))
            if isinstance(o, float) and (o != o or abs(o) == float('inf')):
                return 0.0
            return o
        row = _coerce({"ts": now_ts(), "kind": kind, **payload})
        with open(TRADE_LOG_PATH, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(row, separators=(",", ":")) + "\n")
    except Exception as exc:
        log.warning(f"trade log write failed: {exc}")


def tg_send(message: str) -> None:
    if not TELEGRAM_ENABLED:
        return
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message,
                  "parse_mode": "HTML", "disable_web_page_preview": True},
            timeout=10,
        )
    except Exception as exc:
        activity(f"Telegram send failed: {exc}", "warn")


# ─────────────────────────────────────────────────────────────────────────────
# WINDOW / MARKET HELPERS
# ─────────────────────────────────────────────────────────────────────────────

def current_window_start() -> int:
    return int(time.time()) // WINDOW_SECONDS * WINDOW_SECONDS


def slug_for(start_ts: int) -> str:
    return f"{SLUG_PREFIX}-{start_ts}"


def fmt_window(start_ts: int) -> str:
    s = datetime.fromtimestamp(start_ts, tz=timezone.utc)
    e = datetime.fromtimestamp(start_ts + WINDOW_SECONDS, tz=timezone.utc)
    return f"{s:%H:%M}-{e:%H:%M} UTC"


def secs_left(start_ts: int) -> float:
    return start_ts + WINDOW_SECONDS - time.time()


def parse_jsonish(value: Any, default: Any) -> Any:
    if value is None:
        return default
    if isinstance(value, str):
        try:
            return json.loads(value)
        except Exception:
            return default
    return value


def _clob_headers() -> Dict[str, str]:
    """Return CLOB L2 auth headers if credentials are configured, else empty dict."""
    if POLY_API_KEY and POLY_API_SECRET and POLY_API_PASSPHRASE:
        return {
            "POLY-API-KEY":        POLY_API_KEY,
            "POLY-API-SECRET":     POLY_API_SECRET,
            "POLY-API-PASSPHRASE": POLY_API_PASSPHRASE,
        }
    return {}


def api_get(url: str, params: Optional[Dict[str, Any]] = None,
            timeout: int = 12, retries: int = 3,
            auth: bool = False) -> Any:
    """GET with retry. Raises RuntimeError on 403 (don't retry — it's a policy block)."""
    headers = _clob_headers() if auth else {}
    last_exc: Exception = RuntimeError("no attempts made")
    for attempt in range(retries):
        try:
            res = requests.get(url, params=params, headers=headers, timeout=timeout)
            if res.status_code == 403:
                raise RuntimeError(
                    f"403 Forbidden — host may be blocked by proxy: {url}"
                )
            if res.status_code == 404:
                return None
            res.raise_for_status()
            return res.json()
        except RuntimeError:
            raise          # propagate 403 immediately, no retry
        except Exception as exc:
            last_exc = exc
            if attempt < retries - 1:
                time.sleep(1.5)
    raise RuntimeError(f"GET failed after {retries} attempts {url}: {last_exc}")


# ── Gamma event / market helpers ───────────────────────────────────────────

def fetch_event(slug: str) -> Optional[Dict[str, Any]]:
    return api_get(f"{GAMMA_API}/events/slug/{slug}")


def extract_market(event: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    markets = event.get("markets") or []
    if not markets and event.get("clobTokenIds"):
        markets = [event]
    for market in markets:
        outcomes = [str(x).lower() for x in parse_jsonish(market.get("outcomes"), [])]
        if "up" in outcomes and "down" in outcomes:
            return market
    return markets[0] if markets else None


def token_for(market: Dict[str, Any], side: str) -> str:
    outcomes  = [str(x).lower() for x in parse_jsonish(market.get("outcomes"), [])]
    token_ids = [str(x) for x in parse_jsonish(market.get("clobTokenIds"), [])]
    for idx, outcome in enumerate(outcomes):
        if outcome == side and idx < len(token_ids):
            return token_ids[idx]
    if side == "up" and token_ids:
        return token_ids[0]
    if side == "down" and len(token_ids) > 1:
        return token_ids[1]
    return ""


def outcome_prices_from_market(market: Dict[str, Any]) -> Tuple[float, float]:
    """
    Extract real UP and DOWN prices from the Gamma market object.

    Polymarket stores the current market prices in several fields:
      - outcomePrices : JSON array like ["0.62","0.38"]  (preferred — real-time)
      - bestAsk       : sometimes present per outcome
      - lastTradePrice: last matched price
    The order matches the outcomes array: index 0 = first outcome, index 1 = second.
    We identify which index is UP and which is DOWN from the outcomes array.

    Returns (up_price, down_price) as floats in [0, 1].
    Returns (0.0, 0.0) if prices cannot be determined.
    """
    outcomes   = [str(x).lower() for x in parse_jsonish(market.get("outcomes"),   [])]
    op_raw     = parse_jsonish(market.get("outcomePrices"), [])

    # normalise outcome prices to a list of floats
    op: List[float] = []
    for v in op_raw:
        try:
            f = float(v)
            if 0.0 <= f <= 1.0:
                op.append(f)
        except Exception:
            pass

    if len(op) < 2 or len(outcomes) < 2:
        return 0.0, 0.0

    # Map outcome names to indices
    up_idx, down_idx = -1, -1
    for i, name in enumerate(outcomes):
        if name == "up":
            up_idx = i
        elif name == "down":
            down_idx = i

    # Fallback: if names aren't "up"/"down", assume 0=up, 1=down
    if up_idx == -1:
        up_idx = 0
    if down_idx == -1:
        down_idx = 1 if len(op) > 1 else 0

    up_p   = op[up_idx]   if up_idx   < len(op) else 0.0
    down_p = op[down_idx] if down_idx < len(op) else 0.0

    # Sanity check: prices should roughly sum to 1 (within 5%)
    total = up_p + down_p
    if total > 0.01:
        # Normalise to enforce sum = 1
        up_p   = up_p   / total
        down_p = down_p / total

    return round(up_p, 6), round(down_p, 6)


def quote_from_clob_book(token_id: str) -> Optional[Quote]:
    """
    Fetch real bid/ask from the CLOB order book for a token.
    Returns None if the endpoint is unavailable (403/network error).
    """
    if not token_id:
        return None
    try:
        book = api_get(f"{CLOB_API}/book", params={"token_id": token_id}, timeout=8, auth=True)
        if not book:
            return None
        bids = book.get("bids") or []
        asks = book.get("asks") or []
        # Both sides must have real resting orders — hollow book = unusable
        if not bids or not asks:
            return None
        best_bid = float(bids[0]["price"])
        best_ask = float(asks[0]["price"])
        # Sanity: prices must be in (0, 1)
        if not (0.0 < best_bid < 1.0) or not (0.0 < best_ask < 1.0):
            return None
        # Sanity: ask > bid, spread must be reasonable (hollow books show 0.01/0.99)
        if best_ask <= best_bid or (best_ask - best_bid) > 0.20:
            return None
        mid    = (best_bid + best_ask) / 2.0
        spread = best_ask - best_bid
        depth  = sum(float(b.get("size", 0)) * float(b.get("price", 0)) for b in bids[:5])
        return Quote(buy=best_ask, sell=best_bid, mid=mid, spread=spread, depth_usd=depth)
    except RuntimeError:
        return None   # 403 blocked — don't log noise every 2s
    except Exception:
        return None


def quote_from_clob_midpoint(token_id: str) -> Optional[float]:
    """
    Lightweight midpoint fetch via CLOB /midpoint endpoint.
    Returns the midpoint price or None.
    """
    if not token_id:
        return None
    try:
        data = api_get(f"{CLOB_API}/midpoint", params={"token_id": token_id}, timeout=6, auth=True)
        if data and "mid" in data:
            v = float(data["mid"])
            if 0.0 < v < 1.0:
                return v
    except Exception:
        pass
    return None


def quote_from_clob_price(token_id: str) -> Optional[float]:
    """
    Fetch last trade price via CLOB /price endpoint.
    Returns the price or None.
    """
    if not token_id:
        return None
    try:
        data = api_get(f"{CLOB_API}/price",
                       params={"token_id": token_id, "side": "BUY"}, timeout=6, auth=True)
        if data and "price" in data:
            v = float(data["price"])
            if 0.0 < v < 1.0:
                return v
    except Exception:
        pass
    return None


def build_quote_from_price(price: float) -> Quote:
    """Build a synthetic Quote from a single mid/last price."""
    # Simulate a 1-cent spread around the price
    half = 0.005
    bid  = max(0.001, price - half)
    ask  = min(0.999, price + half)
    return Quote(buy=ask, sell=bid, mid=price, spread=ask - bid, depth_usd=0.0)


def fetch_quotes_for_window(
    market: Dict[str, Any],
    up_token: str,
    down_token: str,
) -> Tuple[Quote, Quote]:
    """
    Fetch real UP/DOWN quotes using a waterfall of data sources:

    1. CLOB order book  (best_ask / best_bid — most accurate)
    2. CLOB /midpoint   (mid price — good)
    3. CLOB /price      (last trade price — acceptable)
    4. Gamma outcomePrices (stored in market object — refreshed every ~10s by Polymarket)

    Source 4 is always available and is the ground truth for display odds.
    Sources 1-3 require direct CLOB access (may be blocked in some environments).
    """
    # Try CLOB book first for both tokens
    up_q   = quote_from_clob_book(up_token)
    down_q = quote_from_clob_book(down_token)

    if up_q and down_q:
        # Cross-token sanity: the two mids should sum to ~1.0 (within 15%).
        # If both sides show ~0.99 ask (thin/just-opened book), the data is
        # unreliable — fall through to the next source instead.
        total_mid = up_q.mid + down_q.mid
        if 0.70 <= total_mid <= 1.30:
            log.info(f"Quotes from CLOB book: UP={up_q.buy:.4f} DN={down_q.buy:.4f}")
            return up_q, down_q
        else:
            log.info(
                f"CLOB book quotes rejected (mid sum={total_mid:.4f} ≠ ~1.0) — "
                f"UP mid={up_q.mid:.4f} DN mid={down_q.mid:.4f}"
            )

    # Try midpoint
    up_mid   = quote_from_clob_midpoint(up_token)
    down_mid = quote_from_clob_midpoint(down_token)
    if up_mid and down_mid:
        total_mid = up_mid + down_mid
        if 0.70 <= total_mid <= 1.30:
            log.info(f"Quotes from CLOB midpoint: UP={up_mid:.4f} DN={down_mid:.4f}")
            return build_quote_from_price(up_mid), build_quote_from_price(down_mid)
        else:
            # Normalise
            up_mid_n   = up_mid   / total_mid
            down_mid_n = down_mid / total_mid
            log.info(
                f"Quotes from CLOB midpoint (normalised, sum was {total_mid:.4f}): "
                f"UP={up_mid_n:.4f} DN={down_mid_n:.4f}"
            )
            return build_quote_from_price(up_mid_n), build_quote_from_price(down_mid_n)

    # Try last trade price
    up_lp   = quote_from_clob_price(up_token)
    down_lp = quote_from_clob_price(down_token)
    if up_lp and down_lp:
        total_lp = up_lp + down_lp
        if 0.70 <= total_lp <= 1.30:
            log.info(f"Quotes from CLOB price: UP={up_lp:.4f} DN={down_lp:.4f}")
            return build_quote_from_price(up_lp), build_quote_from_price(down_lp)
        else:
            up_lp_n   = up_lp   / total_lp
            down_lp_n = down_lp / total_lp
            log.info(
                f"Quotes from CLOB price (normalised, sum was {total_lp:.4f}): "
                f"UP={up_lp_n:.4f} DN={down_lp_n:.4f}"
            )
            return build_quote_from_price(up_lp_n), build_quote_from_price(down_lp_n)

    # Fallback: Gamma outcomePrices (always available, embedded in market JSON)
    up_p, down_p = outcome_prices_from_market(market)
    if up_p > 0 and down_p > 0:
        log.info(f"Quotes from Gamma outcomePrices: UP={up_p:.4f} DN={down_p:.4f}")
        return build_quote_from_price(up_p), build_quote_from_price(down_p)

    # Nothing worked — return empty (caller must handle)
    log.warning("All quote sources failed — returning empty quotes")
    return Quote(), Quote()


def refresh_quotes_for_window(market_cache: Dict[str, Any]) -> None:
    """
    Refresh quotes every tick.  market_cache holds the last-loaded market dict
    from Gamma (used as fallback).  Re-fetches the Gamma market to get fresh
    outcomePrices, then tries CLOB sources on top.
    """
    with state_lock:
        up_token   = current_window.up_token
        down_token = current_window.down_token
        slug       = current_window.slug

    if not up_token or not down_token:
        return

    # Try to get a fresh Gamma market object for updated outcomePrices
    fresh_market = market_cache  # default to cached
    try:
        event = api_get(f"{GAMMA_API}/events/slug/{slug}", timeout=8)
        if event:
            m = extract_market(event)
            if m:
                fresh_market = m
    except Exception:
        pass   # use cached market

    up_q, down_q = fetch_quotes_for_window(fresh_market, up_token, down_token)

    with state_lock:
        current_window.up_quote   = up_q
        current_window.down_quote = down_q


# ── BTC price ─────────────────────────────────────────────────────────────

def pyth_btc_price_at(unix_ts: Optional[int] = None) -> Optional[float]:
    try:
        if unix_ts is None:
            url = "https://hermes.pyth.network/v2/updates/price/latest"
        else:
            url = f"https://hermes.pyth.network/v2/updates/price/{unix_ts}"
        data = api_get(url, params={"ids[]": PYTH_BTC_FEED}, timeout=8)
        parsed = (data or {}).get("parsed") or []
        if parsed:
            po = parsed[0]["price"]
            return float(int(po["price"]) * (10 ** int(po["expo"])))
    except Exception:
        return None
    return None


def btc_price() -> Optional[float]:
    global latest_btc_price
    price = pyth_btc_price_at()
    if price is None:
        try:
            data = api_get("https://api.coinbase.com/v2/prices/BTC-USD/spot", timeout=8)
            price = float(data["data"]["amount"])
        except Exception:
            price = None
    if price:
        with state_lock:
            latest_btc_price = price
            btc_ticks.append((now_ts(), price))
            while len(btc_ticks) > 600:
                btc_ticks.pop(0)
    return price


def fetch_ptb(event: Dict[str, Any], market: Dict[str, Any], start_ts: int) -> float:
    pyth_p = pyth_btc_price_at(start_ts)
    if pyth_p:
        return pyth_p
    for obj in (market, event):
        for key in ("priceToBeat", "startPrice", "openPrice", "benchmarkPrice", "strikePrice"):
            try:
                val = float(obj.get(key))
                if 10_000 <= val <= 500_000:
                    return val
            except Exception:
                pass
    return btc_price() or 0.0


# ── Window loader ─────────────────────────────────────────────────────────

# Module-level cache: holds the last successfully loaded market dict
_market_cache: Dict[str, Any] = {}


def load_window(start_ts: int) -> Optional[WindowState]:
    global _market_cache
    slug = slug_for(start_ts)
    event = None
    for _ in range(8):
        try:
            event = fetch_event(slug)
            if event:
                break
        except Exception as exc:
            activity(f"Waiting for Polymarket event {slug}: {exc}", "warn")
        time.sleep(2)
    if not event:
        return None
    market = extract_market(event)
    if not market:
        return None
    up_token   = token_for(market, "up")
    down_token = token_for(market, "down")
    if not up_token or not down_token:
        return None

    _market_cache = market  # cache for refresh fallback

    up_q, down_q = fetch_quotes_for_window(market, up_token, down_token)

    return WindowState(
        slug=slug, label=fmt_window(start_ts),
        start_ts=start_ts, end_ts=start_ts + WINDOW_SECONDS,
        price_to_beat=fetch_ptb(event, market, start_ts),
        up_token=up_token, down_token=down_token,
        up_quote=up_q, down_quote=down_q,
    )


# ─────────────────────────────────────────────────────────────────────────────
# STRATEGY: PRICES & PROBABILITY
# ─────────────────────────────────────────────────────────────────────────────

def implied_prob(buy_price: float) -> float:
    """Convert a Polymarket buy price to implied probability.
    Price IS the probability in a binary market (no-vigorish).
    e.g. buy price 0.44 → 44% implied probability of winning.
    The favourite has the LOWER buy price (closer to 0 means cheaper to buy,
    which means the market thinks it's MORE likely to win).
    Wait — actually on Polymarket, a higher price = higher probability.
    UP at 0.60 means 60% chance BTC goes up.
    """
    return max(0.0, min(1.0, buy_price))


def favourite_side(up_q: Quote, down_q: Quote) -> Tuple[str, float, float]:
    """Return the favourite side, its implied probability, and buy price."""
    up_price   = up_q.buy   or up_q.mid   or 0.5
    down_price = down_q.buy or down_q.mid or 0.5
    if up_price >= down_price:
        return "up", up_price, up_price
    else:
        return "down", down_price, down_price


def equity() -> float:
    with state_lock:
        bets_copy = list(open_bets)
        free_cash = cash
    # Mark open bets at current mid price
    mtm = 0.0
    for b in bets_copy:
        if not b.closed:
            with state_lock:
                q = current_window.up_quote if b.side == "up" else current_window.down_quote
            mark = q.sell or q.mid or b.price
            mtm += b.shares * mark
    return free_cash + mtm


# ─────────────────────────────────────────────────────────────────────────────
# BREAKEVEN CALCULATION
# ─────────────────────────────────────────────────────────────────────────────

def breakeven_analysis(
    main_stake: float, main_price: float, main_side: str,
    hedge_stake: float, hedge_price: float,
    hedge2_stake: float = 0.0, hedge2_price: float = 0.0, hedge2_side: str = ""
) -> Dict[str, float]:
    """
    For a main bet + hedge-1 + optional hedge-2, calculate P/L for each outcome.

    All bets on UP side contribute to up_shares; all bets on DOWN side to dn_shares.
    At settlement, winning side pays $1/share net of 0.5% fee.

    Returns pnl_if_up_wins, pnl_if_down_wins, total_cost, breakeven (bool).
    Also returns legacy keys pnl_if_main_wins / pnl_if_hedge_wins for
    backwards-compat with the single-hedge display path.
    """
    fee = FEE_RATE

    # Build share positions by side
    up_shares = 0.0
    dn_shares = 0.0
    # total_cost includes buy fees (0.5% per leg)
    main_fee   = main_stake * fee
    hedge_fee  = hedge_stake * fee if hedge_stake > 0 else 0.0
    hedge2_fee = hedge2_stake * fee if hedge2_stake > 0 else 0.0
    total_cost = main_stake + main_fee + hedge_stake + hedge_fee + hedge2_stake + hedge2_fee

    # Main bet
    if main_price > 0:
        sh = main_stake / main_price
        if main_side == "up":
            up_shares += sh
        else:
            dn_shares += sh

    # Hedge-1 (opposite to main)
    opp_side = "down" if main_side == "up" else "up"
    if hedge_price > 0 and hedge_stake > 0:
        sh = hedge_stake / hedge_price
        if opp_side == "up":
            up_shares += sh
        else:
            dn_shares += sh

    # Hedge-2 (same side as hedge-1 by default, but respect explicit hedge2_side)
    h2_side = hedge2_side if hedge2_side else opp_side
    if hedge2_price > 0 and hedge2_stake > 0:
        sh = hedge2_stake / hedge2_price
        if h2_side == "up":
            up_shares += sh
        else:
            dn_shares += sh

    pnl_if_up   = up_shares * (1.0 - fee) - total_cost
    pnl_if_down = dn_shares * (1.0 - fee) - total_cost

    # Legacy keys: map to whichever scenario is "main wins" vs "hedge wins"
    if main_side == "up":
        pnl_if_main_wins  = pnl_if_up
        pnl_if_hedge_wins = pnl_if_down
    else:
        pnl_if_main_wins  = pnl_if_down
        pnl_if_hedge_wins = pnl_if_up

    return {
        "pnl_if_main_wins":  round(pnl_if_main_wins,  4),
        "pnl_if_hedge_wins": round(pnl_if_hedge_wins, 4),
        "pnl_if_up_wins":    round(pnl_if_up,   4),
        "pnl_if_down_wins":  round(pnl_if_down, 4),
        "total_cost":        round(total_cost, 2),
        "main_shares":       round(main_stake / max(0.001, main_price), 4),
        "hedge_shares":      round(hedge_stake / max(0.001, hedge_price) if hedge_price > 0 else 0, 4),
        "hedge2_shares":     round(hedge2_stake / max(0.001, hedge2_price) if hedge2_price > 0 else 0, 4),
        "up_shares":         round(up_shares, 4),
        "dn_shares":         round(dn_shares, 4),
        "breakeven":         pnl_if_up >= 0 and pnl_if_down >= 0,
        "has_hedge2":        hedge2_stake > 0,
    }


# ─────────────────────────────────────────────────────────────────────────────
# EXECUTION
# ─────────────────────────────────────────────────────────────────────────────

def execute_buy(
    side: str, stake: float, quote: Quote, token_id: str,
    slug: str, label: str, kind: str, reason: str
) -> Optional[Bet]:
    global cash, total_fees_paid, next_bet_id

    buy_price = quote.buy or quote.mid
    if buy_price <= 0:
        activity(f"Cannot buy {side}: no valid price", "warn")
        return None

    fee      = stake * FEE_RATE
    net_cash = stake + fee          # total cash out
    shares   = stake / buy_price    # shares received

    with state_lock:
        if cash < net_cash:
            activity(f"Insufficient cash for {kind} {side}: need ${net_cash:.2f} have ${cash:.2f}", "warn")
            return None

        bet = Bet(
            id=next_bet_id,
            window_slug=slug,
            window_label=label,
            side=side,
            stake=stake,
            price=buy_price,
            shares=round(shares, 6),
            fee_paid=round(fee, 5),
            opened_ts=now_ts(),
            token_id=token_id,
            kind=kind,
        )
        next_bet_id += 1
        cash = round(cash - net_cash, 4)
        open_bets.append(bet)
        total_fees_paid += fee

    kind_label = {"main": "MAIN BET", "hedge": "HEDGE-1", "hedge2": "HEDGE-2"}.get(kind, kind.upper())
    trade_log("buy", {**asdict(bet), "cash_after": round(cash, 4), "reason": reason})
    activity(
        f"{kind_label} #{bet.id} "
        f"{side.upper()} ${stake:.2f} @ {buy_price:.4f} → {shares:.4f}sh "
        f"fee=${fee:.3f} cash_after=${cash:.2f} | {reason}"
    )
    tg_send(
        f"<b>{kind_label} #{bet.id}</b> [{label}]\n"
        f"Side: <b>{side.upper()}</b> | ${stake:.2f} @ {buy_price:.4f}\n"
        f"Shares: {shares:.4f} | Fee: ${fee:.3f}\n"
        f"Cash remaining: ${cash:.2f}\n"
        f"<i>{reason}</i>"
    )
    return bet


def settle_window(slug: str, ptb: float) -> None:
    global cash, realized_pnl, session_trades, session_wins, session_losses, consecutive_losses

    time.sleep(SETTLE_DELAY_SECONDS)
    close_btc = btc_price() or latest_btc_price
    if not close_btc or not ptb:
        activity(f"Settlement skipped for {slug}: missing BTC/PTB", "warn")
        return

    winner = "up" if close_btc >= ptb else "down"
    settled: List[Bet] = []
    total_pnl = 0.0
    total_payout = 0.0

    with state_lock:
        for bet in open_bets:
            if bet.window_slug != slug or bet.closed:
                continue

            win_bet = bet.side == winner
            payout  = bet.shares * 1.0 if win_bet else 0.0
            fee_s   = payout * FEE_RATE if win_bet else 0.0
            net     = payout - fee_s
            pnl_gross = payout - bet.stake
            pnl_net   = net - bet.stake - bet.fee_paid

            bet.closed      = True
            bet.close_price = 1.0 if win_bet else 0.0
            bet.pnl_gross   = round(pnl_gross, 4)
            bet.pnl_net     = round(pnl_net, 4)
            bet.result      = "win" if win_bet else "loss"

            total_payout += net
            total_pnl    += pnl_net
            settled.append(bet)

        # Track session wins/losses per window, not per bet
        if settled:
            session_trades += 1
            if total_pnl >= 0:
                session_wins += 1
                consecutive_losses = 0
            else:
                session_losses += 1
                consecutive_losses += 1

        cash         = round(cash + total_payout, 4)
        realized_pnl = round(realized_pnl + total_pnl, 4)
        # Clean up: move settled bets from open_bets to closed_bets
        open_bets[:] = [b for b in open_bets if not b.closed]
        closed_bets.extend(settled)

    # Build settlement message
    settled_info = []
    for b in settled:
        settled_info.append(f"  #{b.id} {b.kind.upper()} {b.side.upper()} → {b.result.upper()} P/L ${b.pnl_net:+.2f}")

    msg = (
        f"SETTLED {winner.upper()} | BTC ${close_btc:,.2f} vs PTB ${ptb:,.2f} | "
        f"Net P/L ${total_pnl:+.2f} | Cash ${cash:.2f} | Equity ${equity():.2f}"
    )
    activity(msg)

    trade_log("settle", {
        "slug": slug, "winner": winner,
        "btc_close": round(close_btc, 2), "price_to_beat": round(ptb, 2),
        "payout": round(total_payout, 4), "pnl_net": round(total_pnl, 4),
        "cash_after": round(cash, 4),
    })
    tg_send(
        f"<b>Window Settled ✅</b> [{fmt_window(int(slug.split('-')[-1]))}]\n"
        f"Winner: <b>{winner.upper()}</b>\n"
        f"BTC ${close_btc:,.2f} vs PTB ${ptb:,.2f}\n"
        + "\n".join(settled_info) + "\n"
        f"Net P/L <b>${total_pnl:+.2f}</b>\n"
        f"Cash ${cash:.2f} | Equity ${equity():.2f}"
    )


# ─────────────────────────────────────────────────────────────────────────────
# STRATEGY ENGINE
# ─────────────────────────────────────────────────────────────────────────────

def calc_recovery_hedge(
    loss_to_cover: float,
    desired_profit: float,
    hedge_price: float,
    fee_rate: float = FEE_RATE,
) -> Dict[str, float]:
    """
    Calculate the recovery hedge trade size.

    Goal: if the hedge side wins, net profit = desired_profit after covering
    the loss from Trade 1 (or accumulated losses) plus fees.

    Formula:
      profit_per_share = (1.0 - fee_rate) - hedge_price   (net payout minus cost)
      Wait — each share costs hedge_price. If it wins, payout = $1.
      Net per share = (1 - fee_rate) - hedge_price*(1 + fee_rate)
                    = settlement_payout_per_share - cost_per_share_incl_buy_fee

      target = loss_to_cover + desired_profit
      required_shares = target / net_per_share
      stake = required_shares * hedge_price
      total_cost = stake * (1 + fee_rate)

    Returns dict with shares, stake, total_cost, profit_if_wins, etc.
    """
    if hedge_price <= 0 or hedge_price >= 1.0:
        return {"viable": False, "reason": "invalid price"}

    net_per_share = (1.0 - fee_rate) - hedge_price * (1.0 + fee_rate)
    if net_per_share <= 0:
        return {"viable": False, "reason": f"no profit margin at {hedge_price:.4f}"}

    target = loss_to_cover + desired_profit
    required_shares = target / net_per_share
    stake = required_shares * hedge_price
    buy_fee = stake * fee_rate
    total_cost = stake + buy_fee

    # If hedge wins
    payout = required_shares * (1.0 - fee_rate)
    profit_if_wins = payout - total_cost

    return {
        "viable": True,
        "shares": round(required_shares, 4),
        "stake": math.ceil(stake * 100) / 100.0,
        "buy_fee": round(buy_fee, 4),
        "total_cost": round(total_cost, 2),
        "profit_if_wins": round(profit_if_wins, 4),
        "net_per_share": round(net_per_share, 6),
        "loss_to_cover": round(loss_to_cover, 4),
        "target_profit": round(target, 4),
    }


def _total_window_exposure(slug: str) -> float:
    """Sum of (stake + fee_paid) for all open bets in this window."""
    with state_lock:
        return sum(b.stake + b.fee_paid for b in open_bets if b.window_slug == slug and not b.closed)


def _window_bets_by_kind(slug: str) -> Dict[str, List[Any]]:
    """Get open bets for a window grouped by kind."""
    with state_lock:
        result: Dict[str, List[Any]] = {"main": [], "hedge": [], "hedge2": []}
        for b in open_bets:
            if b.window_slug == slug and not b.closed and b.kind in result:
                result[b.kind].append(b)
        return result


def strategy_tick() -> None:
    """
    Called every ~2 seconds. Implements the probability-hedging system:

    STEP 1-2: Wait for round, observe 10 seconds.
    STEP 3 (Trade 1): Bet $5 on favourite if 51%-60% probability.
    STEP 4: Monitor for extreme reversal (opposite side reaches 88-90%).
    STEP 5 (Trade 2): Recovery hedge — sized to cover Trade 1 loss + fees + $1 profit.
    STEP 6: Monitor for second reversal.
    STEP 7 (Trade 3): Re-hedge — sized dynamically to cover Trade 2 exposure.

    Risk controls: max exposure, max hedge count, stop-loss, consecutive loss limit.
    """
    global window_main_placed, window_hedge_placed, window_hedge2_placed, window_main_side
    global session_stopped

    # ── Risk gate: stop trading if session-level limits hit ────────────────
    if session_stopped:
        return

    with state_lock:
        eq = equity()
        if STOP_LOSS_PCT > 0 and eq < STARTING_CASH * (1 - STOP_LOSS_PCT):
            if not session_stopped:
                session_stopped = True
                activity(
                    f"STOP-LOSS: equity ${eq:.2f} < ${STARTING_CASH*(1-STOP_LOSS_PCT):.2f} "
                    f"({STOP_LOSS_PCT*100:.0f}% drawdown). Trading halted.", "warn"
                )
                tg_send(f"<b>STOP-LOSS TRIGGERED</b>\nEquity ${eq:.2f} — trading halted.")
            return

        if consecutive_losses >= MAX_SESSION_LOSSES:
            if not session_stopped:
                session_stopped = True
                activity(
                    f"LOSS LIMIT: {consecutive_losses} consecutive losses. Trading halted.", "warn"
                )
                tg_send(f"<b>LOSS LIMIT TRIGGERED</b>\n{consecutive_losses} consecutive losses — trading halted.")
            return

    with state_lock:
        win     = current_window
        slug    = win.slug
        up_q    = win.up_quote
        down_q  = win.down_quote
        up_tok  = win.up_token
        dn_tok  = win.down_token
        label   = win.label
        start   = win.start_ts
        main_p  = window_main_placed
        hedge_p = window_hedge_placed
        hedge2_p = window_hedge2_placed
        main_s  = window_main_side

    if not slug or not start:
        return

    elapsed = time.time() - start
    left    = secs_left(start)

    if elapsed < OBSERVE_SECONDS or left < 5:
        return

    up_price   = up_q.buy   or up_q.mid   or 0.0
    down_price = down_q.buy or down_q.mid or 0.0

    if up_price <= 0 or down_price <= 0:
        return

    # ── STEP 3: Trade 1 — Place main bet ─────────────────────────────────────
    if not main_p:
        fav_side, fav_price, _ = favourite_side(up_q, down_q)

        in_range = MIN_FAVOURITE_PROB <= fav_price <= MAX_FAVOURITE_PROB

        if in_range:
            quote  = up_q   if fav_side == "up" else down_q
            tok    = up_tok if fav_side == "up" else dn_tok
            shares = BET_SIZE / fav_price
            reason = (
                f"TRADE 1: {fav_side.upper()} @ {fav_price:.4f} ({fav_price*100:.1f}%). "
                f"${BET_SIZE:.2f} buys {shares:.2f} shares. "
                f"If wins: payout ${shares:.2f} → profit ${shares - BET_SIZE:.2f}. "
                f"If loses: -${BET_SIZE:.2f}."
            )
            bet = execute_buy(fav_side, BET_SIZE, quote, tok, slug, label, "main", reason)
            if bet:
                with state_lock:
                    window_main_placed = True
                    window_main_side   = fav_side
        else:
            if fav_price < MIN_FAVOURITE_PROB:
                reason_skip = f"no clear favourite ({fav_price*100:.1f}% < {MIN_FAVOURITE_PROB*100:.0f}%)"
            else:
                reason_skip = (
                    f"favourite too strong ({fav_price*100:.1f}% > {MAX_FAVOURITE_PROB*100:.0f}%) "
                    f"— recovery hedge would be too expensive"
                )
            activity(
                f"SITTING OUT: {reason_skip}. UP {up_price:.3f} / DN {down_price:.3f}",
                "warn"
            )
            with state_lock:
                window_main_placed = True
                window_main_side   = ""
        return

    # ── STEP 4-5: Trade 2 — Recovery hedge at 88-90% ─────────────────────────
    if main_s and not hedge_p:
        bets = _window_bets_by_kind(slug)
        if not bets["main"]:
            return

        main_bet = bets["main"][0]
        opp_side  = "down" if main_s == "up" else "up"
        opp_price = down_price if main_s == "up" else up_price
        our_price = up_price   if main_s == "up" else down_price

        # TRIGGER: opposite side has reached extreme probability (88-90%)
        in_hedge_zone = HEDGE_TRIGGER_MIN <= opp_price <= HEDGE_TRIGGER_MAX

        if opp_price > our_price and in_hedge_zone:
            opp_q   = down_q if main_s == "up" else up_q
            opp_tok = dn_tok if main_s == "up" else up_tok
            hedge_price = opp_q.buy or opp_q.mid
            if hedge_price <= 0:
                return

            # Calculate recovery hedge: cover Trade 1 loss + fees + desired profit
            loss_if_trade1_loses = main_bet.stake + main_bet.fee_paid
            calc = calc_recovery_hedge(
                loss_to_cover=loss_if_trade1_loses,
                desired_profit=DESIRED_NET_PROFIT,
                hedge_price=hedge_price,
            )

            if not calc.get("viable"):
                activity(
                    f"TRADE 2: recovery calc not viable at {hedge_price:.4f} — "
                    f"{calc.get('reason', 'unknown')}", "warn"
                )
                return

            hedge_stake = calc["stake"]

            # Check exposure limits
            current_exposure = _total_window_exposure(slug)
            if current_exposure + hedge_stake * (1 + FEE_RATE) > MAX_TOTAL_EXPOSURE:
                activity(
                    f"TRADE 2: would exceed max exposure (${current_exposure:.2f} + "
                    f"${hedge_stake:.2f} > ${MAX_TOTAL_EXPOSURE:.2f}) — skipping", "warn"
                )
                return

            reason = (
                f"TRADE 2 (recovery hedge): {opp_side.upper()} @ {hedge_price:.4f} ({opp_price*100:.1f}%). "
                f"Trade 1 loss=${loss_if_trade1_loses:.2f}. "
                f"Hedge: {calc['shares']:.2f} shares × ${hedge_price:.4f} = ${hedge_stake:.2f}. "
                f"Net/share=${calc['net_per_share']:.4f}. "
                f"If hedge wins: +${calc['profit_if_wins']:.2f}. "
                f"Target: cover ${loss_if_trade1_loses:.2f} + ${DESIRED_NET_PROFIT:.2f} profit."
            )
            activity(
                f"TRADE 2 SIGNAL: {opp_side.upper()} @ {hedge_price:.4f} | "
                f"${hedge_stake:.2f} ({calc['shares']:.1f} shares) | "
                f"net/sh ${calc['net_per_share']:.4f} | "
                f"if wins: +${calc['profit_if_wins']:.2f}"
            )

            bet = execute_buy(opp_side, hedge_stake, opp_q, opp_tok, slug, label, "hedge", reason)
            if bet:
                with state_lock:
                    window_hedge_placed = True
        return

    # ── STEP 6-7: Trade 3 — Re-hedge on second reversal ──────────────────────
    # Trade 3 ONLY allowed if Trade 2 exists. Triggers when sentiment reverses again.
    if main_s and hedge_p and not hedge2_p:
        bets = _window_bets_by_kind(slug)
        if not bets["main"] or not bets["hedge"]:
            return

        main_bet  = bets["main"][0]
        hedge_bet = bets["hedge"][0]

        # Triggers when ORIGINAL side rises back to extreme (our side >= 88%)
        our_price = up_price   if main_s == "up" else down_price
        opp_price = down_price if main_s == "up" else up_price

        in_reversal_zone = our_price >= HEDGE_TRIGGER_MIN

        if not in_reversal_zone:
            return

        # Calculate total exposure from Trade 2 if it loses
        # Trade 2 loses all its stake if original side wins
        loss_from_trade2 = hedge_bet.stake + hedge_bet.fee_paid

        # But Trade 1 wins: payout covers some
        main_shares = main_bet.stake / max(0.0001, main_bet.price)
        main_payout = main_shares * (1.0 - FEE_RATE)
        total_cost_so_far = (main_bet.stake + main_bet.fee_paid +
                             hedge_bet.stake + hedge_bet.fee_paid)
        net_if_main_wins = main_payout - total_cost_so_far

        # If main wins and net is already positive, no Trade 3 needed
        if net_if_main_wins >= 0:
            activity(
                f"TRADE 3: not needed — net if main wins = ${net_if_main_wins:+.2f}", "info"
            )
            with state_lock:
                window_hedge2_placed = True
            return

        # Need to cover the negative net_if_main_wins on the opposite side
        h2_side  = "down" if main_s == "up" else "up"
        h2_q     = down_q if main_s == "up" else up_q
        h2_tok   = dn_tok if main_s == "up" else up_tok
        h2_price = h2_q.buy or h2_q.mid
        if h2_price <= 0:
            return

        # Trade 3 covers the net loss + desired profit
        loss_to_cover = abs(net_if_main_wins)
        calc = calc_recovery_hedge(
            loss_to_cover=loss_to_cover,
            desired_profit=DESIRED_NET_PROFIT,
            hedge_price=h2_price,
        )

        if not calc.get("viable"):
            activity(
                f"TRADE 3: recovery calc not viable at {h2_price:.4f} — "
                f"{calc.get('reason', 'unknown')}", "warn"
            )
            return

        h2_stake = calc["stake"]

        # Check exposure limits
        current_exposure = _total_window_exposure(slug)
        if current_exposure + h2_stake * (1 + FEE_RATE) > MAX_TOTAL_EXPOSURE:
            activity(
                f"TRADE 3: would exceed max exposure — skipping", "warn"
            )
            return

        # Verify outcome
        be = breakeven_analysis(
            main_stake=main_bet.stake, main_price=main_bet.price, main_side=main_s,
            hedge_stake=hedge_bet.stake, hedge_price=hedge_bet.price,
            hedge2_stake=h2_stake, hedge2_price=h2_price, hedge2_side=h2_side,
        )

        reason = (
            f"TRADE 3 (re-hedge): {main_s.upper()} reversed back to {our_price:.4f}. "
            f"Net if main wins (no T3) = ${net_if_main_wins:+.2f}. "
            f"T3: {h2_side.upper()} {calc['shares']:.2f} sh @ {h2_price:.4f} = ${h2_stake:.2f}. "
            f"if_UP=${be['pnl_if_up_wins']:+.2f} if_DN=${be['pnl_if_down_wins']:+.2f} "
            f"total=${be['total_cost']:.2f}"
        )
        activity(
            f"TRADE 3 SIGNAL: {h2_side.upper()} @ {h2_price:.4f} | "
            f"${h2_stake:.2f} ({calc['shares']:.1f} shares) | "
            f"if_UP=${be['pnl_if_up_wins']:+.2f} if_DN=${be['pnl_if_down_wins']:+.2f}"
        )
        tg_send(
            f"<b>Trade 3 (Re-Hedge)</b> [{label}]\n"
            f"{main_s.upper()} reversed to {our_price:.4f}\n"
            f"T3: {h2_side.upper()} ${h2_stake:.2f} @ {h2_price:.4f}\n"
            f"if UP: ${be['pnl_if_up_wins']:+.2f} | if DN: ${be['pnl_if_down_wins']:+.2f}\n"
            f"Total committed: ${be['total_cost']:.2f}"
        )

        bet = execute_buy(h2_side, h2_stake, h2_q, h2_tok, slug, label, "hedge2", reason)
        if bet:
            with state_lock:
                window_hedge2_placed = True


# ─────────────────────────────────────────────────────────────────────────────
# TRADING LOOP
# ─────────────────────────────────────────────────────────────────────────────

def trading_loop() -> None:
    global current_window, running
    global window_main_placed, window_hedge_placed, window_main_side

    activity(
        f"Paper Trader online | Cash ${STARTING_CASH:.0f} | "
        f"Bet ${BET_SIZE:.0f} | Entry {MIN_FAVOURITE_PROB*100:.0f}%-{MAX_FAVOURITE_PROB*100:.0f}% | "
        f"Observe {OBSERVE_SECONDS}s | Hedge trigger {HEDGE_TRIGGER_MIN*100:.0f}%-{HEDGE_TRIGGER_MAX*100:.0f}% | "
        f"Fee {FEE_RATE*100:.1f}% | Max exposure ${MAX_TOTAL_EXPOSURE:.0f} | "
        f"Recovery target +${DESIRED_NET_PROFIT:.2f}"
    )
    tg_send(
        f"<b>Paper Trader Online</b>\n"
        f"Cash: ${STARTING_CASH:.0f} | Bet: ${BET_SIZE:.0f}\n"
        f"Strategy: observe {OBSERVE_SECONDS}s → bet favourite if {MIN_FAVOURITE_PROB*100:.0f}%–{MAX_FAVOURITE_PROB*100:.0f}%\n"
        f"Recovery hedge if opp {HEDGE_TRIGGER_MIN*100:.0f}%–{HEDGE_TRIGGER_MAX*100:.0f}% | "
        f"Target +${DESIRED_NET_PROFIT:.2f} | Max exposure ${MAX_TOTAL_EXPOSURE:.0f}"
    )

    last_strategy_ts = 0.0
    last_loaded      = ""
    settled_slugs: set = set()

    while running:
        try:
            start = current_window_start()
            slug  = slug_for(start)

            # ── Load new window ───────────────────────────────────────────
            if slug != last_loaded:
                # Settle previous window
                with state_lock:
                    prev_slug = current_window.slug
                    prev_ptb  = current_window.price_to_beat
                if prev_slug and prev_slug not in settled_slugs:
                    settled_slugs.add(prev_slug)
                    settle_window(prev_slug, prev_ptb)

                # Reset per-window state
                with state_lock:
                    window_main_placed   = False
                    window_hedge_placed  = False
                    window_hedge2_placed = False
                    window_main_side     = ""

                activity(f"Loading window {fmt_window(start)} ({slug})")
                loaded = load_window(start)
                if loaded:
                    with state_lock:
                        current_window = loaded
                    up_p  = loaded.up_quote.buy   or loaded.up_quote.mid
                    dn_p  = loaded.down_quote.buy or loaded.down_quote.mid
                    fav   = "UP" if up_p >= dn_p else "DOWN"
                    activity(
                        f"Window ready | PTB ${loaded.price_to_beat:,.2f} | "
                        f"UP {up_p:.4f} | DN {dn_p:.4f} | Fav: {fav} | "
                        f"Observing {OBSERVE_SECONDS}s…"
                    )
                    tg_send(
                        f"<b>New Window</b> [{loaded.label}]\n"
                        f"PTB ${loaded.price_to_beat:,.2f}\n"
                        f"UP {up_p:.4f} ({up_p*100:.1f}%) | DN {dn_p:.4f} ({dn_p*100:.1f}%)\n"
                        f"Observing first {OBSERVE_SECONDS}s…"
                    )
                    last_loaded = slug
                else:
                    activity(f"Window not yet available: {slug}", "warn")
                    time.sleep(3)
                    continue

            # ── Tick ──────────────────────────────────────────────────────
            btc_price()
            refresh_quotes_for_window(_market_cache)

            left    = secs_left(start)
            elapsed = WINDOW_SECONDS - left

            if left <= 0 and slug not in settled_slugs:
                settled_slugs.add(slug)
                with state_lock:
                    ptb = current_window.price_to_beat
                settle_window(slug, ptb)
                time.sleep(1)
                continue

            # ── Strategy ──────────────────────────────────────────────────
            if now_ts() - last_strategy_ts >= 2.0:
                last_strategy_ts = now_ts()
                strategy_tick()

            time.sleep(0.75)

        except KeyboardInterrupt:
            running = False
            break
        except Exception as exc:
            activity(f"Loop error: {exc}", "error")
            time.sleep(3)


# ─────────────────────────────────────────────────────────────────────────────
# DASHBOARD HTML
# ─────────────────────────────────────────────────────────────────────────────

DASHBOARD_HTML = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>BTC/5M Trader — Quant Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&family=JetBrains+Mono:wght@400;500;600;700&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/Chart.js/4.4.1/chart.umd.min.js"></script>
<style>
:root{
  --bg:#060b10;--bg1:#080e15;--bg2:#0c1520;--bg3:#101c2a;--bg4:#142030;
  --border:#1a2d40;--border2:#243d55;
  --txt:#c8dff0;--txt2:#7a9eb8;--txt3:#3a607a;
  --grn:#00d68f;--grn2:#00a06a;--grnd:rgba(0,214,143,.08);
  --red:#ff4060;--red2:#c02840;--redd:rgba(255,64,96,.08);
  --amb:#ffb020;--ambd:rgba(255,176,32,.08);
  --blu:#29b6f6;--blu2:#0d8ab8;--blud:rgba(41,182,246,.08);
  --vio:#9c7af5;--viod:rgba(156,122,245,.08);
  --cyn:#00e5ff;
  font-family:"Inter",sans-serif;
  font-size:13px;
  color-scheme:dark;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%;background:var(--bg);color:var(--txt);overflow-x:hidden}
::-webkit-scrollbar{width:5px;height:5px}
::-webkit-scrollbar-track{background:var(--bg1)}
::-webkit-scrollbar-thumb{background:var(--border2);border-radius:3px}
header{
  position:sticky;top:0;z-index:100;
  display:flex;align-items:center;justify-content:space-between;
  padding:0 24px;height:52px;
  background:rgba(6,11,16,.92);backdrop-filter:blur(20px);
  border-bottom:1px solid var(--border);
}
.logo{display:flex;align-items:center;gap:10px;font-family:"JetBrains Mono",monospace;font-weight:700;font-size:14px;letter-spacing:.05em;color:var(--cyn);text-transform:uppercase}
.logo-icon{width:28px;height:28px;border-radius:6px;background:linear-gradient(135deg,#0d8ab8,#00d68f);display:flex;align-items:center;justify-content:center;font-size:14px;font-weight:900;color:#fff}
.header-right{display:flex;align-items:center;gap:8px}
.pill{display:inline-flex;align-items:center;gap:5px;border:1px solid var(--border2);border-radius:20px;padding:3px 10px;font-size:11px;font-weight:600;letter-spacing:.04em;text-transform:uppercase;font-family:"JetBrains Mono",monospace;background:var(--bg2);color:var(--txt2)}
.pill.live{border-color:var(--grn2);color:var(--grn);background:var(--grnd)}
.pill.warn{border-color:#7a5500;color:var(--amb);background:var(--ambd)}
.pill.info{border-color:var(--blu2);color:var(--blu);background:var(--blud)}
.pill.vio{border-color:#5a3db0;color:var(--vio);background:var(--viod)}
.dot{width:6px;height:6px;border-radius:50%}
.dot.grn{background:var(--grn);box-shadow:0 0 6px var(--grn)}
.dashboard{display:grid;grid-template-columns:repeat(12,1fr);gap:10px;padding:12px;max-width:1900px;margin:0 auto}
.g2{grid-column:span 2}.g3{grid-column:span 3}.g4{grid-column:span 4}
.g5{grid-column:span 5}.g6{grid-column:span 6}.g7{grid-column:span 7}
.g8{grid-column:span 8}.g9{grid-column:span 9}.g12{grid-column:span 12}
.card{background:linear-gradient(145deg,var(--bg2) 0%,var(--bg1) 100%);border:1px solid var(--border);border-radius:10px;padding:16px 18px;position:relative;overflow:hidden}
.card::before{content:"";position:absolute;inset:0;border-radius:10px;background:linear-gradient(135deg,rgba(255,255,255,.025) 0%,transparent 60%);pointer-events:none}
.card-title{font-size:10px;font-weight:600;letter-spacing:.12em;text-transform:uppercase;color:var(--txt3);margin-bottom:10px;display:flex;align-items:center;gap:6px}
.metric-val{font-family:"JetBrains Mono",monospace;font-size:26px;font-weight:700;line-height:1;margin-bottom:4px}
.metric-sub{font-size:11px;color:var(--txt3);display:flex;align-items:center;gap:4px}
.delta{font-weight:600;font-size:11px}
.delta.pos{color:var(--grn)}.delta.neg{color:var(--red)}.delta.neu{color:var(--txt2)}
.c-grn{color:var(--grn)}.c-red{color:var(--red)}.c-amb{color:var(--amb)}
.c-blu{color:var(--blu)}.c-vio{color:var(--vio)}.c-cyn{color:var(--cyn)}
.c-txt2{color:var(--txt2)}.c-txt3{color:var(--txt3)}
.stat-grid{display:grid;gap:6px;margin-top:10px}
.stat-row{display:flex;align-items:center;justify-content:space-between;padding:7px 10px;border-radius:7px;background:var(--bg3);border:1px solid var(--border);font-size:12px}
.stat-label{color:var(--txt2);font-size:11px}
.stat-val{font-family:"JetBrains Mono",monospace;font-weight:600}
.badge{display:inline-block;border-radius:5px;padding:2px 8px;font-size:10px;font-weight:700;letter-spacing:.06em;text-transform:uppercase;font-family:"JetBrains Mono",monospace}
.badge-grn{background:rgba(0,214,143,.15);color:var(--grn);border:1px solid rgba(0,214,143,.3)}
.badge-red{background:rgba(255,64,96,.15);color:var(--red);border:1px solid rgba(255,64,96,.3)}
.badge-blu{background:rgba(41,182,246,.15);color:var(--blu);border:1px solid rgba(41,182,246,.3)}
.badge-vio{background:rgba(156,122,245,.15);color:var(--vio);border:1px solid rgba(156,122,245,.3)}
.badge-amb{background:rgba(255,176,32,.15);color:var(--amb);border:1px solid rgba(255,176,32,.3)}
.badge-neu{background:var(--bg3);color:var(--txt2);border:1px solid var(--border2)}
.progress-track{height:6px;background:var(--bg4);border-radius:4px;overflow:hidden;margin-top:8px}
.progress-fill{height:100%;border-radius:4px;transition:width .5s ease}
.progress-fill.time{background:linear-gradient(90deg,var(--grn),var(--amb),var(--red))}
.progress-fill.prob{background:linear-gradient(90deg,var(--blu),var(--cyn))}
.progress-fill.win-bar{background:var(--grn)}
.chart-wrap{position:relative;height:160px;margin-top:8px}
.chart-wrap.tall{height:220px}
.chart-wrap.sm{height:90px}
canvas{width:100%!important}
.phase-strip{display:flex;align-items:center;gap:10px;margin-top:10px;padding:10px 14px;border-radius:8px;border:1px solid var(--border2)}
.phase-badge{padding:4px 12px;border-radius:6px;font-size:11px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;font-family:"JetBrains Mono",monospace;white-space:nowrap}
.ph-observe{background:rgba(41,182,246,.15);color:var(--blu);border:1px solid var(--blu2)}
.ph-scanning{background:rgba(255,176,32,.12);color:var(--amb);border:1px solid #7a5500}
.ph-bet{background:rgba(0,214,143,.12);color:var(--grn);border:1px solid var(--grn2)}
.ph-h1{background:rgba(156,122,245,.15);color:var(--vio);border:1px solid #5a3db0}
.ph-full{background:rgba(0,229,255,.12);color:var(--cyn);border:1px solid #007090}
.ph-idle{background:var(--bg3);color:var(--txt3);border:1px solid var(--border)}
.phase-desc{font-size:11px;color:var(--txt2);line-height:1.5}
.bet-card{border-radius:8px;padding:12px 14px;border:1px solid var(--border2);border-left-width:3px;margin-bottom:8px;background:var(--bg3)}
.bet-card.main{border-left-color:var(--blu)}.bet-card.hedge{border-left-color:var(--vio)}
.bet-card.hedge2{border-left-color:var(--grn)}.bet-card.win{border-left-color:var(--grn)}.bet-card.loss{border-left-color:var(--red)}
.bet-row{display:flex;align-items:center;justify-content:space-between;gap:8px}
.be-grid{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:10px}
.be-cell{background:var(--bg4);border:1px solid var(--border);border-radius:8px;padding:12px;text-align:center}
.be-lbl{font-size:9px;color:var(--txt3);text-transform:uppercase;letter-spacing:.12em;margin-bottom:6px}
.be-num{font-family:"JetBrains Mono",monospace;font-size:20px;font-weight:700}
.cond-row{display:flex;align-items:center;gap:8px;padding:7px 10px;border-radius:7px;background:var(--bg4);border:1px solid var(--border);margin-bottom:6px;font-size:11px;transition:all .3s}
.cond-row.met{border-color:var(--grn2);background:rgba(0,214,143,.05)}
.cond-icon{font-size:14px;flex-shrink:0}
.cond-text{color:var(--txt2);line-height:1.4}
.data-table{width:100%;border-collapse:collapse;font-size:11px}
.data-table th{padding:6px 10px;text-align:left;font-size:9px;font-weight:700;letter-spacing:.1em;text-transform:uppercase;color:var(--txt3);background:var(--bg1);border-bottom:1px solid var(--border)}
.data-table td{padding:7px 10px;border-bottom:1px solid rgba(20,32,48,.6)}
.data-table tr:hover td{background:rgba(30,50,80,.2)}
.log-wrap{max-height:200px;overflow-y:auto;margin-top:8px}
.log-row{display:flex;gap:8px;padding:4px 0;border-bottom:1px solid rgba(18,32,48,.4);font-size:10.5px;line-height:1.45}
.log-ts{font-family:"JetBrains Mono",monospace;color:var(--txt3);white-space:nowrap;font-size:10px;min-width:56px}
.log-row.error .log-msg{color:var(--red)}.log-row.warn .log-msg{color:var(--amb)}.log-row.info .log-msg{color:var(--txt2)}
.payoff-row{display:flex;align-items:center;justify-content:space-between;padding:10px 14px;border-radius:8px;background:var(--bg4);border:1px solid var(--border);margin-bottom:8px}
.payoff-val{font-family:"JetBrains Mono",monospace;font-size:16px;font-weight:700}
.glowline{height:1px;background:linear-gradient(90deg,transparent,var(--border2),transparent);margin:12px 0}
.donut-wrap{position:relative;width:100px;height:100px;margin:8px auto}
.donut-center{position:absolute;inset:0;display:flex;flex-direction:column;align-items:center;justify-content:center;pointer-events:none}
.donut-num{font-family:"JetBrains Mono",monospace;font-size:18px;font-weight:700}
.donut-sub{font-size:9px;color:var(--txt3);text-transform:uppercase;letter-spacing:.08em}
.mini-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:6px;margin-top:8px}
.mini-cell{background:var(--bg4);border:1px solid var(--border);border-radius:7px;padding:9px;text-align:center}
.mini-lbl{font-size:9px;color:var(--txt3);text-transform:uppercase;letter-spacing:.1em;margin-bottom:4px}
.mini-val{font-family:"JetBrains Mono",monospace;font-size:16px;font-weight:700}
.section-title{grid-column:span 12;font-size:10px;font-weight:700;letter-spacing:.15em;text-transform:uppercase;color:var(--txt3);padding:4px 0 2px;border-bottom:1px solid var(--border);display:flex;align-items:center;gap:8px}
.section-title::after{content:"";flex:1;height:1px;background:var(--border)}
@media(max-width:1200px){.g3,.g4,.g5,.g6,.g7,.g8,.g9{grid-column:span 12}.g2{grid-column:span 6}}
@media(max-width:720px){.g2{grid-column:span 12}.mini-grid{grid-template-columns:repeat(2,1fr)}}
</style>
</head>
<body>
<header>
  <div class="logo"><div class="logo-icon">B</div>BTC/5M TRADER<span style="color:var(--txt3);font-weight:400;font-size:11px">PAPER</span></div>
  <div class="header-right">
    <span class="pill live"><span class="dot grn"></span> LIVE</span>
    <span class="pill info" id="hPhase">OBSERVE</span>
    <span class="pill" id="hWindow">--</span>
    <span class="pill vio" id="hTimer">--</span>
  </div>
</header>
<div class="dashboard">
  <div class="section-title">Portfolio</div>
  <div class="card g3">
    <div class="card-title">Cash Balance</div>
    <div class="metric-val c-blu" id="mCash">$--</div>
    <div class="metric-sub"><span class="delta" id="mCashDelta">--</span><span style="color:var(--txt3)">vs start</span></div>
    <div class="progress-track" style="margin-top:12px"><div class="progress-fill win-bar" id="mCashBar" style="width:100%"></div></div>
    <div class="metric-sub" style="margin-top:5px"><span style="color:var(--txt3)">Start:</span><span style="margin-left:4px;font-family:JetBrains Mono,monospace" id="mStartCash">$500</span></div>
  </div>
  <div class="card g3">
    <div class="card-title">Mark-to-Market Equity</div>
    <div class="metric-val" id="mEquity">$--</div>
    <div class="metric-sub"><span class="delta" id="mEqDelta">--</span><span style="color:var(--txt3)">total return</span></div>
    <div class="glowline"></div>
    <div class="stat-row"><span class="stat-label">Realized P/L</span><span class="stat-val" id="mRpnl">--</span></div>
    <div class="stat-row" style="margin-top:6px"><span class="stat-label">Fees Paid</span><span class="stat-val c-amb" id="mFees">--</span></div>
  </div>
  <div class="card g3">
    <div class="card-title">Session Performance</div>
    <div class="mini-grid" style="margin-top:4px">
      <div class="mini-cell"><div class="mini-lbl">Trades</div><div class="mini-val c-blu" id="stTrades">0</div></div>
      <div class="mini-cell"><div class="mini-lbl">Wins</div><div class="mini-val c-grn" id="stWins">0</div></div>
      <div class="mini-cell"><div class="mini-lbl">Losses</div><div class="mini-val c-red" id="stLosses">0</div></div>
    </div>
    <div class="donut-wrap" style="margin-top:12px">
      <canvas id="winChart"></canvas>
      <div class="donut-center"><div class="donut-num" id="winRate">--</div><div class="donut-sub">Win Rate</div></div>
    </div>
  </div>
  <div class="card g3">
    <div class="card-title">Window Status</div>
    <div style="font-family:JetBrains Mono,monospace;font-size:15px;font-weight:700" id="mWindow">--</div>
    <div class="stat-grid" style="margin-top:10px">
      <div class="stat-row"><span class="stat-label">BTC Price</span><span class="stat-val c-blu" id="mBtcVal">$--</span></div>
      <div class="stat-row"><span class="stat-label">Price to Beat</span><span class="stat-val" id="mPtbVal">$--</span></div>
      <div class="stat-row"><span class="stat-label">Delta BTC-PTB</span><span class="stat-val" id="mDiff">--</span></div>
      <div class="stat-row"><span class="stat-label">Time Left</span><span class="stat-val c-amb" id="mLeft">--</span></div>
    </div>
    <div class="progress-track"><div class="progress-fill time" id="mTimebar" style="width:100%"></div></div>
  </div>
  <div class="section-title">Market</div>
  <div class="card g8">
    <div class="card-title" style="display:flex;justify-content:space-between"><span>BTC Live Price - 5-Min Window</span><span class="c-txt2" style="font-family:JetBrains Mono,monospace;font-size:12px" id="mBtcLive">$--</span></div>
    <div class="chart-wrap tall"><canvas id="btcChart"></canvas></div>
  </div>
  <div class="card g4">
    <div class="card-title">Market Probabilities</div>
    <div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:4px">
      <div class="be-cell" id="upCell"><div class="be-lbl">UP</div><div class="be-num c-grn" id="mUpPrice">--</div><div style="font-size:10px;color:var(--txt3);margin-top:3px" id="mUpProb">--%</div></div>
      <div class="be-cell" id="dnCell"><div class="be-lbl">DOWN</div><div class="be-num c-red" id="mDnPrice">--</div><div style="font-size:10px;color:var(--txt3);margin-top:3px" id="mDnProb">--%</div></div>
    </div>
    <div class="progress-track" style="margin-top:12px"><div class="progress-fill prob" id="mProbbar" style="width:50%"></div></div>
    <div style="display:flex;justify-content:space-between;font-size:10px;color:var(--txt3);margin-top:4px"><span id="mProbUp">UP 50%</span><span id="mProbDn">DOWN 50%</span></div>
    <div class="glowline"></div>
    <div class="chart-wrap sm"><canvas id="probChart"></canvas></div>
  </div>
  <div class="section-title">Strategy Engine</div>
  <div class="card g5">
    <div class="card-title">Strategy State</div>
    <div class="phase-strip" id="phaseStrip">
      <div class="phase-badge ph-observe" id="stratPhase">OBSERVE</div>
      <div class="phase-desc" id="stratDesc">Waiting for observe period...</div>
    </div>
    <div style="margin-top:14px">
      <div class="card-title">Open Positions</div>
      <div id="openBets"><div style="font-size:12px;color:var(--txt3)">No open positions.</div></div>
    </div>
  </div>
  <div class="card g4">
    <div class="card-title">Payoff Analysis</div>
    <div id="beEmpty" style="font-size:12px;color:var(--txt3);margin-top:4px">Place a bet to see analysis.</div>
    <div id="beBody" style="display:none">
      <div class="be-grid">
        <div class="be-cell"><div class="be-lbl">If UP Wins</div><div class="be-num" id="beUp">--</div></div>
        <div class="be-cell"><div class="be-lbl">If DOWN Wins</div><div class="be-num" id="beDn">--</div></div>
        <div class="be-cell"><div class="be-lbl">Total Committed</div><div class="be-num c-amb" id="beCost">--</div></div>
        <div class="be-cell"><div class="be-lbl">Status</div><div class="be-num" id="beStatus">--</div></div>
      </div>
      <div class="glowline"></div>
      <div class="chart-wrap sm"><canvas id="payoffChart"></canvas></div>
    </div>
  </div>
  <div class="card g3">
    <div class="card-title">Hedge Trigger Monitor</div>
    <div id="hedgeConds" style="margin-top:6px">
      <div class="cond-row unmet" id="hc1"><span class="cond-icon">[ ]</span><div class="cond-text">Market flipped (opp. side now favourite)</div></div>
      <div class="cond-row unmet" id="hc2"><span class="cond-icon">[ ]</span><div class="cond-text">Opp token >= 88% (recovery trigger)</div></div>
      <div class="cond-row unmet" id="hc3"><span class="cond-icon">[ ]</span><div class="cond-text">Trade 2 not placed</div></div>
    </div>
    <div class="glowline"></div>
    <div class="card-title">Settlement Payoff</div>
    <div class="payoff-row"><div style="font-size:11px;color:var(--txt2)">If UP Wins</div><div class="payoff-val" id="payIfUp">$0.00</div></div>
    <div class="payoff-row" style="margin-bottom:0"><div style="font-size:11px;color:var(--txt2)">If DOWN Wins</div><div class="payoff-val" id="payIfDown">$0.00</div></div>
  </div>
  <div class="section-title">Trade History and Logs</div>
  <div class="card g7">
    <div class="card-title">Settled Windows</div>
    <div style="overflow:auto;margin-top:8px;max-height:320px" id="windowHistory">
      <div style="font-size:12px;color:var(--txt3)">No settled windows yet.</div>
    </div>
  </div>
  <div class="card g5">
    <div class="card-title">Activity Log</div>
    <div class="log-wrap" id="logWrap"></div>
  </div>
</div>
<script>
const $ = id => document.getElementById(id);
const fmt  = (v, d=2) => "$" + Number(v||0).toLocaleString(undefined,{minimumFractionDigits:d,maximumFractionDigits:d});
const fmtPN = v => (v>=0?"+":"")+fmt(v);
const clsPN = v => v>0?"c-grn":v<0?"c-red":"c-txt2";
let lastTicks = [], lastPtb = 0;

const winCtx = $("winChart").getContext("2d");
let winChart = new Chart(winCtx, {
  type:"doughnut",
  data:{datasets:[{data:[0,100],backgroundColor:["rgba(0,214,143,.7)","rgba(255,64,96,.3)"],borderWidth:0,cutout:"80%"}]},
  options:{responsive:true,maintainAspectRatio:true,plugins:{legend:{display:false},tooltip:{enabled:false}},animation:{duration:600}}
});

const btcCtx = $("btcChart").getContext("2d");
let btcChart = new Chart(btcCtx, {
  type:"line",
  data:{labels:[],datasets:[
    {label:"BTC",data:[],borderColor:"#29b6f6",borderWidth:2,
     backgroundColor:(ctx)=>{const g=ctx.chart.ctx.createLinearGradient(0,0,0,ctx.chart.height);g.addColorStop(0,"rgba(41,182,246,.25)");g.addColorStop(1,"rgba(41,182,246,0)");return g},
     fill:true,tension:0.3,pointRadius:0,pointHoverRadius:3},
    {label:"PTB",data:[],borderColor:"rgba(255,176,32,.7)",borderWidth:1.5,borderDash:[6,4],fill:false,pointRadius:0,tension:0}
  ]},
  options:{
    responsive:true,maintainAspectRatio:false,animation:{duration:300},
    interaction:{mode:"index",intersect:false},
    plugins:{legend:{display:false},tooltip:{backgroundColor:"rgba(8,14,21,.95)",borderColor:"rgba(26,45,64,.8)",borderWidth:1,titleColor:"#7a9eb8",bodyColor:"#c8dff0",
      callbacks:{label:c=>(c.dataset.label==="PTB"?"PTB ":"BTC ")+"$"+c.parsed.y?.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2})}}},
    scales:{
      x:{grid:{color:"rgba(20,32,48,.5)"},ticks:{color:"#3a607a",font:{size:9},maxTicksLimit:8}},
      y:{grid:{color:"rgba(20,32,48,.5)"},ticks:{color:"#3a607a",font:{size:10,family:"JetBrains Mono"},callback:v=>"$"+Number(v).toLocaleString()}}
    }
  }
});

const probHistCtx = $("probChart").getContext("2d");
let probTs = 0;
let probChart = new Chart(probHistCtx, {
  type:"line",
  data:{labels:[],datasets:[
    {label:"UP",data:[],borderColor:"rgba(0,214,143,.8)",backgroundColor:"rgba(0,214,143,.1)",fill:true,tension:0.4,pointRadius:0,borderWidth:1.5},
    {label:"DN",data:[],borderColor:"rgba(255,64,96,.8)",backgroundColor:"rgba(255,64,96,.1)",fill:true,tension:0.4,pointRadius:0,borderWidth:1.5}
  ]},
  options:{responsive:true,maintainAspectRatio:false,animation:{duration:200},plugins:{legend:{display:false},tooltip:{enabled:false}},
    scales:{x:{display:false},y:{min:0,max:1,grid:{color:"rgba(20,32,48,.5)"},ticks:{color:"#3a607a",font:{size:9},callback:v=>(v*100).toFixed(0)+"%"}}}}
});

const payoffCtx = $("payoffChart").getContext("2d");
let payoffChart = new Chart(payoffCtx, {
  type:"bar",
  data:{labels:["If UP Wins","If DOWN Wins"],datasets:[{data:[0,0],backgroundColor:["rgba(41,182,246,.5)","rgba(255,64,96,.5)"],borderColor:["#29b6f6","#ff4060"],borderWidth:1.5,borderRadius:5}]},
  options:{responsive:true,maintainAspectRatio:false,animation:{duration:400},plugins:{legend:{display:false},
    tooltip:{callbacks:{label:c=>fmtPN(c.parsed.y)}}},
    scales:{x:{grid:{display:false},ticks:{color:"#7a9eb8",font:{size:10}}},y:{grid:{color:"rgba(20,32,48,.5)"},ticks:{color:"#7a9eb8",font:{size:9},callback:v=>(v>=0?"+":"")+v.toFixed(2)}}}}
});

function updateBtcChart(ticks, ptb) {
  if (!ticks||ticks.length<2) return;
  const subset = ticks.slice(-300);
  const labels = subset.map(t=>{const d=new Date(t.t*1000);return d.getHours().toString().padStart(2,"0")+":"+d.getMinutes().toString().padStart(2,"0")+":"+d.getSeconds().toString().padStart(2,"0")});
  btcChart.data.labels = labels;
  btcChart.data.datasets[0].data = subset.map(t=>t.p);
  btcChart.data.datasets[1].data = subset.map(()=>ptb);
  btcChart.update("none");
}

function updateProbChart(up, dn) {
  const now = Date.now()/1000;
  if (now-probTs<1) return;
  probTs = now;
  if (probChart.data.labels.length>120){probChart.data.labels.shift();probChart.data.datasets[0].data.shift();probChart.data.datasets[1].data.shift()}
  probChart.data.labels.push(new Date().toLocaleTimeString());
  probChart.data.datasets[0].data.push(up);
  probChart.data.datasets[1].data.push(dn);
  probChart.update("none");
}

async function tick() {
  let s;
  try{const r=await fetch("/state");s=await r.json()}catch(e){return}

  const sl=s.window?.seconds_left||0;
  $("hTimer").textContent=sl>0?Math.floor(sl)+"s":"DONE";
  $("hWindow").textContent=s.window?.label||"--";
  const mainPlaced=s.window_main_placed,hedgePlaced=s.window_hedge_placed,h2Placed=s.window_hedge2_placed;
  const elapsed=300-(s.window?.seconds_left||300);
  let ph="OBSERVE";
  if(elapsed<10)ph="OBSERVE";else if(!mainPlaced)ph="SCANNING";else if(!hedgePlaced)ph="TRADE 1";else if(!h2Placed)ph="TRADE 2";else ph="TRADE 3";
  $("hPhase").textContent=ph;

  const startCash=s.starting_cash||500,cash=s.cash||0,cashDelta=cash-startCash;
  $("mCash").textContent=fmt(cash);$("mCash").className="metric-val "+clsPN(cashDelta);
  const cdEl=$("mCashDelta");cdEl.textContent=fmtPN(cashDelta);cdEl.className="delta "+(cashDelta>=0?"pos":cashDelta<0?"neg":"neu");
  $("mStartCash").textContent=fmt(startCash,0);
  $("mCashBar").style.width=Math.max(2,Math.min(100,(cash/startCash)*100))+"%";

  const eq=s.equity||0,eqDelta=eq-startCash;
  $("mEquity").textContent=fmt(eq);$("mEquity").className="metric-val "+clsPN(eqDelta);
  const eqEl=$("mEqDelta");eqEl.textContent=fmtPN(eqDelta);eqEl.className="delta "+(eqDelta>=0?"pos":eqDelta<0?"neg":"neu");
  const rpnl=s.realized_pnl||0;
  $("mRpnl").textContent=fmtPN(rpnl);$("mRpnl").className="stat-val "+clsPN(rpnl);
  $("mFees").textContent="$"+(s.total_fees||0).toFixed(3);

  const wins=s.session?.wins||0,total=s.session?.trades||0;
  $("stTrades").textContent=total;$("stWins").textContent=wins;$("stLosses").textContent=s.session?.losses||0;
  const wr=total>0?Math.round(wins/total*100):0;
  $("winRate").textContent=wr+"%";
  winChart.data.datasets[0].data=[wins,Math.max(0,total-wins)];
  if(total===0)winChart.data.datasets[0].data=[0,1];
  winChart.update("none");

  $("mWindow").textContent=s.window?.label||"--";
  const btc=s.btc_price||0,ptb=s.window?.price_to_beat||0,diff=btc-ptb;
  $("mBtcVal").textContent=fmt(btc);$("mPtbVal").textContent=fmt(ptb);
  const dEl=$("mDiff");dEl.textContent=(diff>=0?"+":"")+fmt(diff);dEl.className="stat-val "+clsPN(diff);
  $("mLeft").textContent=sl>0?Math.floor(sl)+"s":"EXPIRED";
  $("mTimebar").style.width=Math.max(0,Math.min(100,(sl/300)*100))+"%";
  $("mBtcLive").textContent=fmt(btc);

  const up_p=s.window?.up_quote?.buy||s.window?.up_quote?.mid||0;
  const dn_p=s.window?.down_quote?.buy||s.window?.down_quote?.mid||0;
  const up_fav=up_p>=dn_p;
  $("mUpPrice").textContent=up_p>0?up_p.toFixed(4):"--";$("mDnPrice").textContent=dn_p>0?dn_p.toFixed(4):"--";
  $("mUpProb").textContent=up_p>0?(up_p*100).toFixed(1)+"%":"--";$("mDnProb").textContent=dn_p>0?(dn_p*100).toFixed(1)+"%":"--";
  $("mUpPrice").className="be-num "+(up_fav?"c-grn":"c-txt2");$("mDnPrice").className="be-num "+(!up_fav&&dn_p>0?"c-red":"c-txt2");
  $("upCell").style.borderColor=up_fav?"rgba(0,214,143,.3)":"var(--border)";
  $("dnCell").style.borderColor=!up_fav&&dn_p>0?"rgba(255,64,96,.3)":"var(--border)";
  const probPct=up_p>0?up_p*100:50;
  $("mProbbar").style.width=probPct+"%";$("mProbUp").textContent="UP "+probPct.toFixed(1)+"%";$("mProbDn").textContent="DOWN "+(100-probPct).toFixed(1)+"%";
  if(up_p>0&&dn_p>0)updateProbChart(up_p,dn_p);
  if(s.btc_ticks&&s.btc_ticks.length>1)updateBtcChart(s.btc_ticks,ptb);

  const sp=$("stratPhase"),sd=$("stratDesc"),ps=$("phaseStrip");
  if(elapsed<10){sp.className="phase-badge ph-observe";sp.textContent="OBSERVE";sd.textContent="Gathering market data for "+Math.max(0,10-Math.floor(elapsed))+"s more...";ps.style.background="rgba(41,182,246,.05)";ps.style.borderColor="rgba(41,182,246,.2)"}
  else if(!mainPlaced){sp.className="phase-badge ph-scanning";sp.textContent="SCANNING";sd.textContent="Looking for favourite between "+((s.config?.min_fav_prob||.51)*100).toFixed(0)+"%-"+((s.config?.max_fav_prob||.60)*100).toFixed(0)+"%";ps.style.background="rgba(255,176,32,.05)";ps.style.borderColor="rgba(255,176,32,.2)"}
  else if(s.window_main_side&&!hedgePlaced){sp.className="phase-badge ph-bet";sp.textContent="TRADE 1 LIVE";sd.textContent="Trade 1: "+(s.window_main_side||"?").toUpperCase()+". Monitoring for reversal (opp >= "+((s.config?.hedge_trigger_min||.88)*100).toFixed(0)+"%)...";ps.style.background="rgba(0,214,143,.05)";ps.style.borderColor="rgba(0,214,143,.2)"}
  else if(hedgePlaced&&!h2Placed){sp.className="phase-badge ph-h1";sp.textContent="TRADE 2 LIVE";sd.textContent="Recovery hedge placed. Monitoring for second reversal...";ps.style.background="rgba(156,122,245,.05)";ps.style.borderColor="rgba(156,122,245,.2)"}
  else if(h2Placed){sp.className="phase-badge ph-full";sp.textContent="TRADE 3 LIVE";sd.textContent="All three trades placed. Awaiting settlement.";ps.style.background="rgba(0,229,255,.05)";ps.style.borderColor="rgba(0,229,255,.2)"}
  else{sp.className="phase-badge ph-idle";sp.textContent="NO BET";sd.textContent="No bet this window - odds outside strategy range.";ps.style.background="";ps.style.borderColor=""}

  const ob=s.open_positions||[];
  if(ob.length===0){$("openBets").innerHTML="<div style=\"font-size:12px;color:var(--txt3)\">No open positions this window.</div>"}
  else{$("openBets").innerHTML=ob.map(b=>{const mark=b.mark_price||b.price;const upnl=b.unrealized_pnl||(b.shares*mark-b.stake);const kc=b.kind==="main"?"badge-blu":b.kind==="hedge"?"badge-vio":"badge-grn";return "<div class=\"bet-card "+b.kind+"\" style=\"margin-top:6px\"><div class=\"bet-row\"><div style=\"display:flex;align-items:center;gap:6px\"><span class=\"badge "+kc+"\">"+b.kind.toUpperCase()+"</span><span class=\"badge "+(b.side==="up"?"badge-grn":"badge-red")+"\">"+b.side.toUpperCase()+"</span><span style=\"font-size:10px;color:var(--txt3)\">#"+b.id+"</span></div><span class=\""+clsPN(upnl)+"\" style=\"font-family:JetBrains Mono,monospace;font-weight:700\">"+fmtPN(upnl)+"</span></div><div class=\"bet-row\" style=\"margin-top:8px\"><span style=\"font-size:11px;color:var(--txt3)\">"+(b.shares||0).toFixed(4)+" sh @ "+(b.price||0).toFixed(4)+"</span><span style=\"font-size:11px;color:var(--txt2)\">mark: "+mark.toFixed(4)+"</span><span style=\"font-size:11px;color:var(--txt3)\">cost: $"+(b.stake||0).toFixed(2)+"</span></div></div>"}).join("")}

  if(s.breakeven){
    const be=s.breakeven;$("beEmpty").style.display="none";$("beBody").style.display="block";
    const ifUp=be.pnl_if_up_wins!=null?be.pnl_if_up_wins:be.pnl_if_main_wins||0;
    const ifDown=be.pnl_if_down_wins!=null?be.pnl_if_down_wins:be.pnl_if_hedge_wins||0;
    $("beUp").textContent=fmtPN(ifUp);$("beUp").className="be-num "+clsPN(ifUp);
    $("beDn").textContent=fmtPN(ifDown);$("beDn").className="be-num "+clsPN(ifDown);
    $("beCost").textContent="$"+(be.total_cost||0).toFixed(2)+(be.projected?" (proj)":"");
    const beOk=be.breakeven;$("beStatus").textContent=beOk?"BREAK-EVEN":"EXPOSURE";$("beStatus").className="be-num "+(beOk?"c-grn":"c-red");
    payoffChart.data.datasets[0].data=[ifUp,ifDown];
    payoffChart.data.datasets[0].backgroundColor=[ifUp>=0?"rgba(0,214,143,.5)":"rgba(255,64,96,.5)",ifDown>=0?"rgba(0,214,143,.5)":"rgba(255,64,96,.5)"];
    payoffChart.data.datasets[0].borderColor=[ifUp>=0?"#00d68f":"#ff4060",ifDown>=0?"#00d68f":"#ff4060"];
    payoffChart.update("none");
  }else{$("beEmpty").style.display="";$("beBody").style.display="none"}

  const mainSide=s.window_main_side;
  function setCond(el,met,text){el.querySelector(".cond-icon").textContent=met?"OK":"[ ]";el.querySelector(".cond-text").textContent=text;el.className="cond-row "+(met?"met":"unmet")}
  if(mainSide&&!hedgePlaced){
    const oppP=mainSide==="up"?dn_p:up_p,ourP=mainSide==="up"?up_p:dn_p;
    const hMin=s.config?.hedge_trigger_min||0.88,hMax=s.config?.hedge_trigger_max||0.92;
    setCond($("hc1"),oppP>ourP,"Market flipped - opp "+(mainSide==="up"?"DOWN":"UP")+" @ "+oppP.toFixed(4)+" vs "+ourP.toFixed(4));
    setCond($("hc2"),oppP>=hMin&&oppP<=hMax,"Opp in "+(hMin*100).toFixed(0)+"-"+(hMax*100).toFixed(0)+"% zone → "+oppP.toFixed(4));
    setCond($("hc3"),true,"Trade 2 not yet placed");
  }else if(hedgePlaced&&!h2Placed){
    const ourP=mainSide==="up"?up_p:dn_p;
    const hMin=s.config?.hedge_trigger_min||0.88;
    setCond($("hc1"),true,"Trade 2 placed (recovery hedge)");
    setCond($("hc2"),ourP>=hMin,"Orig side "+(mainSide||"").toUpperCase()+" @ "+ourP.toFixed(4)+" (T3 trigger ≥"+(hMin*100).toFixed(0)+"%)");
    setCond($("hc3"),false,"Trade 3 not yet placed");
  }else if(h2Placed){setCond($("hc1"),true,"Trade 2 placed");setCond($("hc2"),true,"Trade 3 placed");setCond($("hc3"),true,"All 3 trades active")}
  else{const hMin=s.config?.hedge_trigger_min||0.88;setCond($("hc1"),false,"Market flipped (opp. side now favourite)");setCond($("hc2"),false,"Opp token ≥ "+(hMin*100).toFixed(0)+"% (recovery trigger)");setCond($("hc3"),false,"Trade 2 not yet placed")}

  const ops=s.open_positions||[];
  let upSh=0,dnSh=0,totCost=0;
  ops.forEach(b=>{if(b.side==="up")upSh+=b.shares||0;else dnSh+=b.shares||0;totCost+=(b.stake||0)+(b.fee_paid||0)});
  const pifUp=upSh*(1-0.005)-totCost,pifDown=dnSh*(1-0.005)-totCost;
  const puEl=$("payIfUp"),pdEl=$("payIfDown");
  puEl.textContent=fmtPN(pifUp);puEl.className="payoff-val "+clsPN(pifUp);
  pdEl.textContent=fmtPN(pifDown);pdEl.className="payoff-val "+clsPN(pifDown);

  // Group closed bets by window for per-window P&L display
  const cb=(s.closed_positions||[]).slice(-40);
  const kindBadge=k=>k==="main"?"badge-blu":k==="hedge2"?"badge-grn":"badge-vio";
  const windows={};const wOrder=[];
  cb.forEach(b=>{const wl=b.window_label||b.window_slug||"?";if(!windows[wl]){windows[wl]={bets:[],pnl:0,totalStake:0};wOrder.push(wl)}windows[wl].bets.push(b);windows[wl].pnl+=(b.pnl_net||0);windows[wl].totalStake+=(b.stake||0)});
  const wKeys=wOrder.slice().reverse();
  if(wKeys.length){
    $("windowHistory").innerHTML=wKeys.map(wl=>{const w=windows[wl];const pnlCls=clsPN(w.pnl);const winnerBets=w.bets.filter(b=>b.result==="win");const winner=winnerBets.length?winnerBets[0].side.toUpperCase():"--";
      return "<div style='margin-bottom:12px;border:1px solid var(--border);border-radius:8px;overflow:hidden'>"+
        "<div style='display:flex;justify-content:space-between;align-items:center;padding:10px 14px;background:var(--bg3);border-bottom:1px solid var(--border)'>"+
        "<div style='display:flex;align-items:center;gap:8px'><span style='font-family:JetBrains Mono,monospace;font-size:12px;font-weight:600'>"+wl+"</span>"+
        "<span class='badge "+(winner!=="--"?"badge-"+(winner==="UP"?"grn":"red"):"badge-neu")+"'>"+winner+" WINS</span></div>"+
        "<span class='"+pnlCls+"' style='font-family:JetBrains Mono,monospace;font-weight:700;font-size:14px'>"+fmtPN(w.pnl)+"</span></div>"+
        "<table class='data-table'><thead><tr><th>#</th><th>Kind</th><th>Side</th><th>Entry</th><th>Shares</th><th>Stake</th><th>Result</th><th>P/L</th></tr></thead><tbody>"+
        w.bets.map(b=>"<tr><td class='c-txt3'>#"+b.id+"</td><td><span class='badge "+kindBadge(b.kind)+"'>"+(b.kind||"?").toUpperCase()+"</span></td><td><span class='badge "+(b.side==="up"?"badge-grn":"badge-red")+"'>"+b.side.toUpperCase()+"</span></td><td class='c-txt2' style='font-family:JetBrains Mono,monospace'>"+(b.price||0).toFixed(4)+"</td><td class='c-txt2' style='font-family:JetBrains Mono,monospace'>"+(b.shares||0).toFixed(4)+"</td><td class='c-txt2' style='font-family:JetBrains Mono,monospace'>$"+(b.stake||0).toFixed(2)+"</td><td><span class='badge "+(b.result==="win"?"badge-grn":b.result==="loss"?"badge-red":"badge-neu")+"'>"+(b.result||"--").toUpperCase()+"</span></td><td class='"+clsPN(b.pnl_net)+"' style='font-family:JetBrains Mono,monospace;font-weight:600'>"+fmtPN(b.pnl_net||0)+"</td></tr>").join("")+
        "</tbody></table></div>"}).join("");
  }else{$("windowHistory").innerHTML="<div style='font-size:12px;color:var(--txt3)'>No settled windows yet.</div>"}

  $("logWrap").innerHTML=(s.activity||[]).slice().reverse().map(x=>"<div class=\"log-row "+(x.level||"info")+"\"><span class=\"log-ts\">"+x.time+"</span><span class=\"log-msg\">"+x.message+"</span></div>").join("");
}

tick();
setInterval(tick,1000);
</script>
</body>
</html>"""


# ─────────────────────────────────────────────────────────────────────────────
# HTTP SERVER  (snapshot endpoint + dashboard)
# ─────────────────────────────────────────────────────────────────────────────

def _safe_json(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: _safe_json(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_safe_json(i) for i in obj]
    if hasattr(obj, "__dataclass_fields__"):
        import dataclasses
        return _safe_json(dataclasses.asdict(obj))
    if isinstance(obj, float) and (obj != obj or abs(obj) == float('inf')):
        return 0.0
    return obj


def _quote_dict(q: Quote) -> Dict[str, Any]:
    return {"buy": q.buy, "sell": q.sell, "mid": q.mid, "spread": q.spread, "depth_usd": q.depth_usd}


def snapshot() -> Dict[str, Any]:
    global window_main_placed, window_hedge_placed, window_hedge2_placed, window_main_side

    with state_lock:
        # Open positions with mark prices
        positions = []
        for b in open_bets:
            if b.closed:
                continue
            q    = current_window.up_quote if b.side == "up" else current_window.down_quote
            mark = q.sell or q.mid or b.price
            row  = asdict(b)
            row["mark_price"]     = round(mark, 5)
            row["mark_value"]     = round(b.shares * mark, 4)
            row["unrealized_pnl"] = round(b.shares * mark - b.stake, 4)
            positions.append(row)

        closed_snap = [asdict(b) for b in closed_bets[-40:]]
        ticks = list(btc_ticks[-300:])

        win = current_window
        start = win.start_ts or current_window_start()
        sl = secs_left(start) if start else 0

        win_dict = {
            "slug": win.slug, "label": win.label,
            "start_ts": win.start_ts, "end_ts": win.end_ts,
            "price_to_beat": win.price_to_beat,
            "up_quote":   _quote_dict(win.up_quote),
            "down_quote": _quote_dict(win.down_quote),
            "seconds_left": sl,
        }

        # Build breakeven from all open bets
        main_bets   = [b for b in open_bets if not b.closed and b.kind == "main"]
        hedge_bets  = [b for b in open_bets if not b.closed and b.kind == "hedge"]
        hedge2_bets = [b for b in open_bets if not b.closed and b.kind == "hedge2"]
        be_data = None

        if main_bets and hedge_bets:
            mb  = main_bets[0]
            hb  = hedge_bets[0]
            h2b = hedge2_bets[0] if hedge2_bets else None
            be_data = breakeven_analysis(
                main_stake=mb.stake, main_price=mb.price, main_side=mb.side,
                hedge_stake=hb.stake, hedge_price=hb.price,
                hedge2_stake=h2b.stake if h2b else 0.0,
                hedge2_price=h2b.price if h2b else 0.0,
                hedge2_side=h2b.side  if h2b else "",
            )
        elif main_bets:
            # Show projected recovery hedge if we were to hedge now at current market price
            mb = main_bets[0]
            opp_q = win.down_quote if mb.side == "up" else win.up_quote
            hedge_price = opp_q.buy or opp_q.mid
            if hedge_price > 0:
                loss_to_cover = mb.stake + mb.fee_paid
                calc = calc_recovery_hedge(loss_to_cover, DESIRED_NET_PROFIT, hedge_price)
                proj_stake = calc.get("stake", 0.01) if calc.get("viable") else 0.01
                be_data = breakeven_analysis(
                    main_stake=mb.stake, main_price=mb.price, main_side=mb.side,
                    hedge_stake=max(proj_stake, 0.01), hedge_price=hedge_price,
                )
                be_data["projected"] = True
                if calc.get("viable"):
                    be_data["recovery_calc"] = calc

    raw = {
        "cash":            cash,
        "equity":          round(equity(), 4),
        "realized_pnl":    realized_pnl,
        "total_fees":      round(total_fees_paid, 4),
        "starting_cash":   STARTING_CASH,
        "btc_price":       latest_btc_price,
        "window":          win_dict,
        "open_positions":  positions,
        "closed_positions": closed_snap,
        "activity":        list(activity_log[-200:]),
        "btc_ticks":       [{"t": float(t), "p": float(p)} for t, p in ticks],
        "breakeven":       be_data,
        "window_main_placed":   window_main_placed,
        "window_hedge_placed":  window_hedge_placed,
        "window_hedge2_placed": window_hedge2_placed,
        "window_main_side":     window_main_side,
        "session": {
            "trades": session_trades,
            "wins":   session_wins,
            "losses": session_losses,
            "consecutive_losses": consecutive_losses,
            "stopped": session_stopped,
        },
        "config": {
            "bet_size":           BET_SIZE,
            "min_fav_prob":       MIN_FAVOURITE_PROB,
            "max_fav_prob":       MAX_FAVOURITE_PROB,
            "hedge_trigger_min":  HEDGE_TRIGGER_MIN,
            "hedge_trigger_max":  HEDGE_TRIGGER_MAX,
            "desired_net_profit": DESIRED_NET_PROFIT,
            "max_total_exposure": MAX_TOTAL_EXPOSURE,
            "max_hedge_count":    MAX_HEDGE_COUNT,
            "max_session_losses": MAX_SESSION_LOSSES,
            "stop_loss_pct":      STOP_LOSS_PCT,
            "observe_seconds":    OBSERVE_SECONDS,
            "fee_rate":           FEE_RATE,
        },
    }
    return _safe_json(raw)


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True


class DashboardHandler(BaseHTTPRequestHandler):
    def log_message(self, *_: Any) -> None:
        return

    def do_GET(self) -> None:
        if self.path.startswith("/state"):
            try:
                body = json.dumps(snapshot()).encode()
            except Exception as exc:
                log.error(f"snapshot error: {exc}")
                body = json.dumps({"error": str(exc)}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        body = DASHBOARD_HTML.encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def start_dashboard() -> None:
    server = ThreadingHTTPServer((DASHBOARD_HOST, DASHBOARD_PORT), DashboardHandler)
    t = threading.Thread(target=server.serve_forever, daemon=True, name="dashboard")
    t.start()
    activity(f"Dashboard → http://{DASHBOARD_HOST}:{DASHBOARD_PORT}")


# ─────────────────────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────────────────────

def main() -> None:
    activity(
        f"BTC 5M Paper Trader | Cash=${STARTING_CASH:.0f} | "
        f"Bet=${BET_SIZE:.0f} | "
        f"Entry={MIN_FAVOURITE_PROB*100:.0f}%-{MAX_FAVOURITE_PROB*100:.0f}% | "
        f"HedgeTrigger={HEDGE_TRIGGER_MIN*100:.0f}%-{HEDGE_TRIGGER_MAX*100:.0f}% | Fee={FEE_RATE*100:.1f}%"
    )
    start_dashboard()
    trading_loop()


if __name__ == "__main__":
    main()
