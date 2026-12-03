import os
import time
import json
import math
import urllib.request
import urllib.parse
import http.cookiejar
import asyncio
from datetime import datetime, timezone, timedelta
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="HKY-AI Institutional Pro v16 — Low-Latency Multi-Market Engine")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM", "COPPERM", "ALUMINI"}

NSE_FNO_UNIVERSE = [
    "RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "SBIN", "BEL", "HAL",
    "RVNL", "ADANIPORTS", "ADANIENT", "BAJAJ-AUTO", "M&M", "TATAMOTORS", "LT",
    "AXISBANK", "KOTAKBANK", "SUNPHARMA", "POWERGRID", "NTPC", "TATASTEEL",
    "JSWENERGY", "BHEL", "TRENT", "INDIGO", "DLF", "POLYCAB", "PERSISTENT",
    "COFORGE", "TECHM", "ASIANPAINT", "TITAN", "BAJFINANCE", "IRFC", "SWIGGY", "ZOMATO"
]

BG_BASE_INDICES = ["NIFTY", "BANKNIFTY", "SENSEX"]
BG_MCX_LIST = ["CRUDEOILM", "GOLDM", "SILVERM", "NATGASMINI", "COPPERM", "ALUMINI"]

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0),
    "BANKNIFTY": ("^NSEBANK", 1.0),
    "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"),
    "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"),
    "SILVERM": ("SI=F", "SILVER1KG"),
    "COPPERM": ("HG=F", "COPPER1KG"),
    "ALUMINI": ("ALI=F", "ALUM1KG"),
}

LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 20}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100}

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "72")),
    "mcx_min_score": int(os.getenv("MCX_CONFLUENCE_SCORE", "68")),
    "mcx_after_close_only": True,
    "capital": 100000.0,
    "max_trade_cap": 35000.0,
}

GROWW_CONFIG = {"access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip()}

SENTIMENT_CACHE = {
    "updated_at": 0.0,
    "score": 0,
    "label": "NEUTRAL",
    "vix": 14.5,
    "usdinr": 93.0,
    "crude": 95.0,
    "sp500_chg": 0.0,
    "nikkei_chg": 0.0,
    "pcr_nifty": 0.85,
}
NSE_CHAIN_CACHE = {}
MOVERS_CACHE = {"updated_at": 0.0, "list": [], "top_keys": ["EQ_BEL", "EQ_TCS", "EQ_ADANIPORTS", "EQ_RELIANCE"]}
CUSTOM_WATCHED_OPTIONS = set()

CANDLE_BUFFERS = {}
OHLC_HISTORY = {}
LAST_SIGNAL_TS = {}
SERVER_POSITIONS = {}
LATEST_METRICS = {}
LATEST_SCAN_SNAPSHOT = {}

class ConfigPayload(BaseModel):
    token: str = ""
    chat_id: str = ""
    min_score: int = 72
    mcx_min_score: int = 68
    mcx_after_close_only: bool = True
    groww_token: str = ""
    capital: float = 100000.0
    max_trade_cap: float = 35000.0

def get_ist_now():
    return datetime.now(IST)

def is_mcx_evening_window(ist_dt: datetime) -> bool:
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    if TG_CONFIG["mcx_after_close_only"]:
        return (15 * 60 + 30) <= mins <= (23 * 60 + 35)
    return (9 * 60) <= mins <= (23 * 60 + 35)

def get_active_expiry(underlying: str, ref_dt: datetime) -> str:
    if underlying == "BANKNIFTY":
        return "29 DEC 26" if ref_dt.date() <= datetime(2026, 12, 29).date() else "26 JAN 27"
    target_wd = 3 if underlying == "SENSEX" else 1
    days_ahead = (target_wd - ref_dt.weekday()) % 7
    if days_ahead == 0 and (ref_dt.hour > 15 or (ref_dt.hour == 15 and ref_dt.minute >= 30)):
        days_ahead = 7
    return (ref_dt + timedelta(days=days_ahead)).strftime("%d %b %y").upper()

def build_dynamic_atm_options(prices: dict, ist_now: datetime) -> list:
    nifty_spot = prices.get("NIFTY", 25650.0)
    sensex_spot = prices.get("SENSEX", 83450.0)
    bnf_spot = prices.get("BANKNIFTY", 63800.0)

    n_atm = int(round(nifty_spot / 50.0) * 50)
    s_atm = int(round(sensex_spot / 100.0) * 100)
    b_atm = int(round(bnf_spot / 100.0) * 100)

    n_exp = get_active_expiry("NIFTY", ist_now)
    s_exp = get_active_expiry("SENSEX", ist_now)
    b_exp = get_active_expiry("BANKNIFTY", ist_now)

    auto_opts = [
        f"OPT|NIFTY|{n_exp}|{n_atm}|CE",
        f"OPT|NIFTY|{n_exp}|{n_atm}|PE",
        f"OPT|SENSEX|{s_exp}|{s_atm}|CE",
        f"OPT|SENSEX|{s_exp}|{s_atm}|PE",
        f"OPT|BANKNIFTY|{b_exp}|{b_atm}|CE",
        f"OPT|BANKNIFTY|{b_exp}|{b_atm}|PE",
    ]
    return list(dict.fromkeys(auto_opts + list(CUSTOM_WATCHED_OPTIONS)))

def send_telegram_sync(html_text: str, token: str = "", chat_id: str = "") -> dict:
    tok = (token or TG_CONFIG["token"]).strip()
    cid = (chat_id or TG_CONFIG["chat_id"]).strip()
    if not tok or not cid:
        return {"ok": False, "error": "Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID"}
    url = f"https://api.telegram.org/bot{tok}/sendMessage"
    payload = json.dumps({
        "chat_id": cid,
        "text": html_text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }).encode("utf-8")
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return {"ok": False, "error": str(e)}

async def notify_telegram(html_text: str):
    if TG_CONFIG["token"] and TG_CONFIG["chat_id"]:
        await asyncio.to_thread(send_telegram_sync, html_text)

def parse_option_key(key: str):
    if not key.startswith("OPT|"):
        return None
    parts = key.split("|")
    if len(parts) != 5:
        return None
    return {
        "underlying": parts[1],
        "expiry": parts[2],
        "strike": float(parts[3]),
        "opt_type": parts[4].upper(),
    }

def format_display_name(key: str) -> str:
    opt = parse_option_key(key)
    if opt:
        return f"{opt['underlying']} {int(opt['strike'])} {opt['opt_type']} ({opt['expiry']})"
    if key in MCX_SYMBOLS:
        return f"MCX: {key}"
    return key.replace("EQ_", "NSE: ")

def to_groww_symbol(opt_meta: dict) -> str:
    exch = "BSE" if opt_meta["underlying"] == "SENSEX" else "NSE"
    exp_compact = opt_meta["expiry"].replace(" ", "").upper()
    return f"{exch}_{opt_meta['underlying']}{exp_compact}{int(opt_meta['strike'])}{opt_meta['opt_type']}"

def fetch_groww_live_ltps(opt_keys: list) -> dict:
    token = GROWW_CONFIG["access_token"]
    if not token or not opt_keys:
        return {}
    sym_map = {to_groww_symbol(parse_option_key(k)): k for k in opt_keys if parse_option_key(k)}
    if not sym_map:
        return {}
    try:
        url = f"https://api.groww.in/v1/live-data/ltp?segment=FNO&exchange_symbols={urllib.parse.quote(','.join(sym_map.keys()))}"
        req = urllib.request.Request(
            url,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json", "X-API-VERSION": "1.0"},
        )
        with urllib.request.urlopen(req, timeout=3.5) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            payload = body.get("payload", body)
            return {orig: round(float(payload[g]), 2) for g, orig in sym_map.items() if g in payload and float(payload[g]) > 0}
    except Exception:
        return {}

def fetch_nse_option_chain_ltps(underlying: str) -> dict:
    if underlying not in ("NIFTY", "BANKNIFTY"):
        return {}
    now = time.time()
    cached = NSE_CHAIN_CACHE.get(underlying)
    if cached and (now - cached["ts"] < 12):
        return cached["data"]
    try:
        cj = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        headers = {
            "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15",
            "Accept": "application/json, text/plain, */*",
            "Referer": "https://www.nseindia.com/option-chain",
        }
        opener.open(urllib.request.Request("https://www.nseindia.com/option-chain", headers=headers), timeout=3).read()
        raw = json.loads(
            opener.open(
                urllib.request.Request(f"https://www.nseindia.com/api/option-chain-indices?symbol={underlying}", headers=headers),
                timeout=4,
            ).read().decode("utf-8")
        )
        lookup = {}
        tot_ce_oi, tot_pe_oi = 0.0, 0.0
        for row in raw.get("records", {}).get("data", []):
            try:
                exp_key = datetime.strptime(row.get("expiryDate", ""), "%d-%b-%Y").strftime("%d %b %y").upper()
            except Exception:
                continue
            strike = int(row.get("strikePrice", 0))
            if "CE" in row and row["CE"].get("lastPrice", 0) > 0:
                lookup[f"OPT|{underlying}|{exp_key}|{strike}|CE"] = round(float(row["CE"]["lastPrice"]), 2)
                tot_ce_oi += float(row["CE"].get("openInterest", 0) or 0)
            if "PE" in row and row["PE"].get("lastPrice", 0) > 0:
                lookup[f"OPT|{underlying}|{exp_key}|{strike}|PE"] = round(float(row["PE"]["lastPrice"]), 2)
                tot_pe_oi += float(row["PE"].get("openInterest", 0) or 0)
        if underlying == "NIFTY" and tot_ce_oi > 0:
            SENTIMENT_CACHE["pcr_nifty"] = round(tot_pe_oi / tot_ce_oi, 2)
        if lookup:
            NSE_CHAIN_CACHE[underlying] = {"ts": now, "data": lookup}
        return lookup
    except Exception:
        return cached["data"] if cached else {}

def days_to_expiry(expiry_str: str, ref_dt: datetime) -> float:
    try:
        exp_dt = datetime.strptime(expiry_str.strip(), "%d %b %y").replace(hour=15, minute=30, tzinfo=IST)
        return max((exp_dt - ref_dt).total_seconds() / 86400.0, 0.06)
    except Exception:
        return 2.0

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def compute_model_iv(spot: float, strike: float, dte_days: float, underlying: str, vix_pct: float) -> float:
    base_vix = (vix_pct / 100.0) * (1.05 if underlying == "BANKNIFTY" else 1.0)
    term_factor = 1.02 if dte_days <= 1.5 else (0.87 if dte_days <= 10.0 else 0.94)
    moneyness = (strike - spot) / max(spot, 1.0)
    smile_factor = max(0.88, min(1.24, 1.0 - 0.22 * moneyness + 2.0 * (moneyness ** 2)))
    return max(0.08, min(1.30, base_vix * term_factor * smile_factor))

def black76_greeks(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str, vix_pct: float = 14.5) -> dict:
    """Computes theoretical option price + real-time Delta, Gamma, Theta (per day), Vega & IV%."""
    if spot <= 0 or strike <= 0:
        return {"price": 10.0, "delta": 0.5, "gamma": 0.001, "theta": -8.0, "vega": 5.0, "iv": 14.0}
    T = max(dte_days, 0.06) / 365.0
    r = 0.065
    q = 0.011 if underlying in ("NIFTY", "SENSEX") else 0.008
    F = spot * math.exp((r - q) * T)
    iv = compute_model_iv(F, strike, dte_days, underlying, vix_pct)
    sqrt_t = math.sqrt(T)
    vol_sqrt_t = iv * sqrt_t
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    disc = math.exp(-r * T)
    pdf_d1 = norm_pdf(d1)

    if opt_type == "CE":
        price = disc * (F * norm_cdf(d1) - strike * norm_cdf(d2))
        delta = disc * norm_cdf(d1)
    else:
        price = disc * (strike * norm_cdf(-d2) - F * norm_cdf(-d1))
        delta = -disc * norm_cdf(-d1)

    gamma = (disc * pdf_d1) / max(F * vol_sqrt_t, 1e-6)
    theta_annual = -(F * disc * pdf_d1 * iv) / max(2.0 * sqrt_t, 1e-6)
    theta_day = theta_annual / 365.0
    vega = (F * disc * pdf_d1 * sqrt_t) / 100.0

    return {
        "price": round(max(price, 1.0), 2),
        "delta": round(delta, 2),
        "gamma": round(gamma, 5),
        "theta": round(theta_day, 2),
        "vega": round(vega, 2),
        "iv": round(iv * 100.0, 1),
    }

def black76_option_price(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str, vix_pct: float = 14.5) -> float:
    return black76_greeks(spot, strike, opt_type, dte_days, underlying, vix_pct)["price"]

def spot_candle_to_option_candle(spot_c: dict, opt_meta: dict, ref_dt: datetime, vix_pct: float) -> dict:
    dte = days_to_expiry(opt_meta["expiry"], ref_dt)
    k, t, u = opt_meta["strike"], opt_meta["opt_type"], opt_meta["underlying"]
    o_opt = black76_option_price(spot_c["open"], k, t, dte, u, vix_pct)
    c_opt = black76_option_price(spot_c["close"], k, t, dte, u, vix_pct)
    h_opt = black76_option_price(spot_c["high"], k, t, dte, u, vix_pct)
    l_opt = black76_option_price(spot_c["low"], k, t, dte, u, vix_pct)
    pts = [o_opt, c_opt, h_opt, l_opt]
    return {"time": spot_c["time"], "open": o_opt, "high": round(max(pts), 2), "low": round(min(pts), 2), "close": c_opt, "volume": spot_c.get("volume", 100)}

def is_within_session(ist_dt: datetime, is_mcx: bool) -> bool:
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    if is_mcx:
        return (9 * 60) <= mins <= (23 * 60 + 55)
    return (9 * 60 + 15) <= mins <= (15 * 60 + 30)

def check_market_open(symbol: str):
    ist = get_ist_now()
    opt = parse_option_key(symbol)
    clean = opt["underlying"] if opt else symbol.replace("EQ_", "")
    is_mcx = clean in MCX_SYMBOLS
    if is_within_session(ist, is_mcx):
        return True, ("MCX LIVE" if is_mcx else "NSE/BSE LIVE")
    return False, ("MCX CLOSED" if is_mcx else "NSE/BSE CLOSED")

def resolve_symbol(key: str):
    opt = parse_option_key(key)
    clean = opt["underlying"] if opt else key.replace("EQ_", "")
    if clean in SYMBOL_MAP:
        return SYMBOL_MAP[clean]
    return f"{clean}.NS", 1.0

def convert_price(val: float, mode, usdinr: float) -> float:
    if mode == "INR":
        return round(val * usdinr, 2)
    if mode == "GOLD10G":
        return round((val / 31.1035) * 10 * usdinr, 2)
    if mode == "SILVER1KG":
        return round((val / 31.1035) * 1000 * usdinr, 2)
    if mode == "COPPER1KG":
        return round(val * 2.20462 * usdinr, 2)
    if mode == "ALUM1KG":
        return round((val / 1000.0) * usdinr, 2)
    return round(val, 2)

def fetch_batch_ltps_sync(symbols: list, usdinr: float) -> dict:
    """Single batched Yahoo Finance fetch (~1.2s total instead of 12s sequential loop)."""
    if not symbols:
        return {}
    yf_to_orig = {}
    for sym in symbols:
        yf_sym, mode = resolve_symbol(sym)
        yf_to_orig.setdefault(yf_sym, []).append((sym, mode))

    tickers = list(yf_to_orig.keys())
    prices = {}
    try:
        df = yf.download(tickers, period="1d", interval="1m", group_by="ticker", progress=False, threads=True)
        for yf_sym, mappings in yf_to_orig.items():
            try:
                series = df["Close"].dropna() if len(tickers) == 1 else df[yf_sym]["Close"].dropna()
                if len(series) > 0:
                    raw_px = float(series.iloc[-1])
                    for orig_sym, mode in mappings:
                        prices[orig_sym] = round(raw_px, 2) if mode == 1.0 else convert_price(raw_px, mode, usdinr)
            except Exception:
                continue
    except Exception:
        pass
    return prices

def fetch_global_sentiment_sync() -> dict:
    now = time.time()
    if now - SENTIMENT_CACHE["updated_at"] < 30:
        return SENTIMENT_CACHE
    try:
        tickers = ["^INDIAVIX", "INR=X", "BZ=F", "ES=F", "^N225"]
        df = yf.download(tickers, period="2d", interval="1d", group_by="ticker", progress=False, threads=True)

        def last_and_chg(t):
            s = df[t]["Close"].dropna()
            if len(s) >= 2:
                v, p = float(s.iloc[-1]), float(s.iloc[-2])
                return round(v, 2), round(((v - p) / p) * 100.0, 2) if p > 0 else 0.0
            if len(s) == 1:
                return round(float(s.iloc[-1]), 2), 0.0
            return None, 0.0

        vix, _ = last_and_chg("^INDIAVIX")
        inr, inr_chg = last_and_chg("INR=X")
        crude, crude_chg = last_and_chg("BZ=F")
        sp, sp_chg = last_and_chg("ES=F")
        nk, nk_chg = last_and_chg("^N225")

        if vix and 7.0 <= vix <= 60.0:
            SENTIMENT_CACHE["vix"] = vix
        if inr and inr > 60:
            SENTIMENT_CACHE["usdinr"] = inr
        if crude and crude > 20:
            SENTIMENT_CACHE["crude"] = crude
        SENTIMENT_CACHE["sp500_chg"] = sp_chg
        SENTIMENT_CACHE["nikkei_chg"] = nk_chg

        macro_score = int(max(-100, min(100, round((sp_chg * 22) + (nk_chg * 14) - (crude_chg * 10) - (inr_chg * 18)))))
        label = "BULLISH" if macro_score >= 18 else ("BEARISH" if macro_score <= -18 else "NEUTRAL")
        SENTIMENT_CACHE["score"] = macro_score
        SENTIMENT_CACHE["label"] = f"{label} ({macro_score:+d})"
        SENTIMENT_CACHE["updated_at"] = now
    except Exception:
        pass
    return SENTIMENT_CACHE

def scan_top_market_movers_sync() -> list:
    now = time.time()
    if MOVERS_CACHE["list"] and (now - MOVERS_CACHE["updated_at"] < 25):
        return MOVERS_CACHE["list"]
    try:
        tickers = [f"{s}.NS" for s in NSE_FNO_UNIVERSE]
        df = yf.download(tickers, period="2d", interval="1d", group_by="ticker", progress=False, threads=True)
        movers = []
        for sym in NSE_FNO_UNIVERSE:
            t_key = f"{sym}.NS"
            try:
                sub = df[t_key]["Close"].dropna()
                if len(sub) >= 2:
                    prev_c, ltp = float(sub.iloc[-2]), float(sub.iloc[-1])
                    chg_pct = round(((ltp - prev_c) / prev_c) * 100.0, 2) if prev_c > 0 else 0.0
                    movers.append({"symbol": sym, "key": f"EQ_{sym}", "ltp": round(ltp, 2), "chg_pct": chg_pct, "abs_move": abs(chg_pct)})
            except Exception:
                continue
        if movers:
            movers.sort(key=lambda x: x["abs_move"], reverse=True)
            top12 = movers[:12]
            MOVERS_CACHE["list"] = top12
            MOVERS_CACHE["top_keys"] = [m["key"] for m in top12[:6]]
            MOVERS_CACHE["updated_at"] = now
            return top12
    except Exception:
        pass
    return MOVERS_CACHE["list"]

# --- Quantitative Indicators (SuperTrend, EMA, VWAP, RSI, ATR, RVOL) ---
def compute_ema(values, period: int) -> float:
    if not values:
        return 0.0
    k = 2.0 / (period + 1)
    ema = values[0]
    for v in values[1:]:
        ema = v * k + ema * (1.0 - k)
    return ema

def compute_rsi(closes, period: int = 14) -> float:
    if len(closes) < period + 1:
        return 55.0
    deltas = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    avg_gain = sum(max(d, 0.0) for d in deltas[:period]) / period
    avg_loss = sum(max(-d, 0.0) for d in deltas[:period]) / period
    for d in deltas[period:]:
        avg_gain = (avg_gain * (period - 1) + max(d, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-d, 0.0)) / period
    if avg_loss == 0:
        return 100.0
    return round(100.0 - (100.0 / (1.0 + (avg_gain / avg_loss))), 1)

def compute_atr(candles, period: int = 14) -> float:
    if len(candles) < 2:
        c = candles[-1] if candles else {"high": 100, "low": 99}
        return round(max(c["high"] - c["low"], 0.5), 2)
    trs = [max(candles[i]["high"] - candles[i]["low"], abs(candles[i]["high"] - candles[i - 1]["close"]), abs(candles[i]["low"] - candles[i - 1]["close"])) for i in range(1, len(candles))]
    recent = trs[-period:]
    return round(sum(recent) / len(recent), 2)

def compute_supertrend_bias(candles, period: int = 7, mult: float = 2.5) -> str:
    if len(candles) < period + 2:
        return "NEUTRAL"
    atr = compute_atr(candles, period)
    hl2 = (candles[-1]["high"] + candles[-1]["low"]) / 2.0
    upper = hl2 + mult * atr
    lower = hl2 - mult * atr
    c_now = candles[-1]["close"]
    c_prev = candles[-2]["close"]
    if c_now > (hl2 + 0.15 * atr) and c_now >= c_prev:
        return "BULLISH"
    if c_now < (hl2 - 0.15 * atr) and c_now <= c_prev:
        return "BEARISH"
    return "BULLISH" if c_now > lower and c_now > compute_ema([x["close"] for x in candles[-9:]], 9) else "BEARISH"

def seed_symbol_history_sync(sym: str):
    if len(OHLC_HISTORY.get(sym, [])) >= 16:
        return
    try:
        opt_meta = parse_option_key(sym)
        yf_sym, mode = resolve_symbol(sym)
        df = yf.Ticker(yf_sym).history(period="5d", interval="5m")
        if df.empty:
            return
        usdinr = SENTIMENT_CACHE["usdinr"]
        vix_pct = SENTIMENT_CACHE["vix"]
        candles = []
        for idx, row in df.tail(45).iterrows():
            ist_dt = idx.astimezone(IST)
            raw_c = {
                "time": int(idx.timestamp()),
                "open": convert_price(float(row["Open"]), mode, usdinr),
                "high": convert_price(float(row["High"]), mode, usdinr),
                "low": convert_price(float(row["Low"]), mode, usdinr),
                "close": convert_price(float(row["Close"]), mode, usdinr),
                "volume": float(row.get("Volume", 100) or 100),
            }
            candles.append(spot_candle_to_option_candle(raw_c, opt_meta, ist_dt, vix_pct) if opt_meta else raw_c)
        if candles:
            OHLC_HISTORY[sym] = candles
    except Exception:
        pass

def institutional_ai_score(hist: list, live_candle: dict, is_opt: bool, is_mcx: bool, greeks: dict = None) -> dict:
    """7-Factor Institutional Confluence Engine evaluated live (intrabar + closed bars)."""
    bars = hist + [live_candle]
    closes = [c["close"] for c in bars]
    vols = [float(c.get("volume", 100) or 100) for c in bars]
    ltp = live_candle["close"]

    ema9 = round(compute_ema(closes[-9:], 9), 2)
    ema21 = round(compute_ema(closes[-21:], 21), 2)
    rsi14 = compute_rsi(closes, 14)
    rsi_prev = compute_rsi(closes[:-1], 14)
    atr14 = compute_atr(bars, 14)
    atr_pct = round((atr14 / max(ltp, 1.0)) * 100.0, 2)
    vwap = round(sum((c["high"] + c["low"] + c["close"]) / 3.0 for c in bars[-20:]) / min(20, len(bars)), 2)
    st_bias = compute_supertrend_bias(bars, 7, 2.5)

    avg_vol = sum(vols[-20:-1]) / max(1, len(vols[-20:-1]))
    rvol = round(vols[-1] / max(avg_vol, 1.0), 2)

    recent_high = max(c["high"] for c in hist[-12:]) if len(hist) >= 12 else hist[-1]["high"]
    recent_low = min(c["low"] for c in hist[-12:]) if len(hist) >= 12 else hist[-1]["low"]

    body = live_candle["close"] - live_candle["open"]
    rng = max(live_candle["high"] - live_candle["low"], 0.01)

    # Delta quality filter for Options: prefer 0.35 - 0.72 delta strikes
    delta_ok = True
    if is_opt and greeks:
        abs_d = abs(greeks.get("delta", 0.5))
        delta_ok = 0.28 <= abs_d <= 0.78

    pattern = "EMA 9/21 + SuperTrend Continuation"
    if ltp > recent_high:
        pattern = f"Range Breakout > ₹{recent_high:.1f} (RVOL {rvol}x)"
    elif ltp < recent_low:
        pattern = f"Range Breakdown < ₹{recent_low:.1f} (RVOL {rvol}x)"
    elif body > 0 and ltp > vwap and st_bias == "BULLISH":
        pattern = "VWAP + SuperTrend Bullish Alignment"
    elif body < 0 and ltp < vwap and st_bias == "BEARISH":
        pattern = "VWAP + SuperTrend Bearish Alignment"

    bull_w = (
        (0.22 if ltp > ema9 else 0.0)
        + (0.16 if ema9 >= ema21 else 0.0)
        + (0.16 if ltp >= vwap else 0.0)
        + (0.16 if st_bias == "BULLISH" else 0.0)
        + (0.18 if (52 <= rsi14 <= 86 and rsi14 >= rsi_prev - 1.0) else 0.0)
        + (0.06 if (ltp > recent_high or rvol >= 1.1) else 0.0)
        + (0.06 if delta_ok else 0.0)
    )
    bear_w = (
        (0.22 if ltp < ema9 else 0.0)
        + (0.16 if ema9 <= ema21 else 0.0)
        + (0.16 if ltp <= vwap else 0.0)
        + (0.16 if st_bias == "BEARISH" else 0.0)
        + (0.18 if (14 <= rsi14 <= 48 and rsi14 <= rsi_prev + 1.0) else 0.0)
        + (0.06 if (ltp < recent_low or rvol >= 1.1) else 0.0)
        + (0.06 if delta_ok else 0.0)
    )

    bull_score = min(99, int(round(bull_w * 100)))
    bear_score = min(99, int(round(bear_w * 100)))

    sl_mult = 2.2 if is_opt else 1.8
    t1_mult = 2.0 if is_opt else 1.8
    t2_mult = 3.8 if is_opt else 3.2
    t3_mult = 6.0 if is_opt else 5.0

    return {
        "atr": atr14,
        "atr_pct": atr_pct,
        "rvol": rvol,
        "rsi": rsi14,
        "ema9": ema9,
        "ema21": ema21,
        "vwap": vwap,
        "supertrend": st_bias,
        "score": max(bull_score, bear_score),
        "bull_score": bull_score,
        "bear_score": bear_score,
        "delta_ok": delta_ok,
        "pattern": pattern,
        "body": body,
        "sl_dist": round(atr14 * sl_mult, 2),
        "t1_dist": round(atr14 * t1_mult, 2),
        "t2_dist": round(atr14 * t2_mult, 2),
        "t3_dist": round(atr14 * t3_mult, 2),
        "be_dist": round(atr14 * 1.0, 2),
        "greeks": greeks or {},
    }

def evaluate_live_signal(sym: str, ltp: float, now_sec: int, ist_now: datetime, greeks: dict = None):
    is_mcx = sym in MCX_SYMBOLS
    is_opt = sym.startswith("OPT|")
    bar_sec = 60  # Fast 1-minute live candles for responsive intrabar entries
    bucket = now_sec - (now_sec % bar_sec)
    prev_c = CANDLE_BUFFERS.get(sym)

    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = OHLC_HISTORY.setdefault(sym, [])
            hist.append(dict(prev_c))
            if len(hist) > 60:
                hist.pop(0)
        candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 100}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"] = max(prev_c["high"], ltp)
        prev_c["low"] = min(prev_c["low"], ltp)
        prev_c["close"] = ltp
        prev_c["volume"] = prev_c.get("volume", 100) + 20
        candle = prev_c

    hist = OHLC_HISTORY.get(sym, [])
    if len(hist) < 12:
        return candle, None

    nn = institutional_ai_score(hist, candle, is_opt, is_mcx, greeks)
    LATEST_METRICS[sym] = nn

    if is_mcx and not is_mcx_evening_window(ist_now):
        return candle, None

    threshold = TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]
    cooldown_ok = (now_sec - LAST_SIGNAL_TS.get(sym, 0)) >= 300  # 5-min anti-spam cooldown

    signal = None
    if cooldown_ok and nn["delta_ok"]:
        if nn["bull_score"] >= threshold and nn["body"] >= 0:
            sl = round(max(1.0, ltp - nn["sl_dist"]), 2)
            t1 = round(ltp + nn["t1_dist"], 2)
            t2 = round(ltp + nn["t2_dist"], 2)
            t3 = round(ltp + nn["t3_dist"], 2)
            rr = round((t2 - ltp) / max(ltp - sl, 0.5), 1)
            signal = {
                "symbol": sym,
                "segment": "MCX" if is_mcx else ("FNO" if is_opt else "EQ"),
                "name": format_display_name(sym),
                "action": "BUY",
                "price": ltp,
                "sl": sl,
                "target": t1,
                "t2": t2,
                "t3": t3,
                "rr": rr,
                "be_trigger": round(ltp + nn["be_dist"], 2),
                "atr": nn["atr"],
                "rsi": nn["rsi"],
                "vwap": nn["vwap"],
                "supertrend": nn["supertrend"],
                "rvol": nn["rvol"],
                "score": nn["bull_score"],
                "pattern": nn["pattern"],
                "greeks": greeks or {},
                "time": bucket,
            }
            LAST_SIGNAL_TS[sym] = now_sec
        elif nn["bear_score"] >= threshold and nn["body"] <= 0 and not is_opt:
            sl = round(ltp + nn["sl_dist"], 2)
            t1 = round(max(1.0, ltp - nn["t1_dist"]), 2)
            t2 = round(max(1.0, ltp - nn["t2_dist"]), 2)
            t3 = round(max(1.0, ltp - nn["t3_dist"]), 2)
            rr = round((ltp - t2) / max(sl - ltp, 0.5), 1)
            signal = {
                "symbol": sym,
                "segment": "MCX" if is_mcx else "EQ",
                "name": format_display_name(sym),
                "action": "SHORT",
                "price": ltp,
                "sl": sl,
                "target": t1,
                "t2": t2,
                "t3": t3,
                "rr": rr,
                "be_trigger": round(max(1.0, ltp - nn["be_dist"]), 2),
                "atr": nn["atr"],
                "rsi": nn["rsi"],
                "vwap": nn["vwap"],
                "supertrend": nn["supertrend"],
                "rvol": nn["rvol"],
                "score": nn["bear_score"],
                "pattern": nn["pattern"],
                "greeks": {},
                "time": bucket,
            }
            LAST_SIGNAL_TS[sym] = now_sec

    return candle, signal

def build_premium_telegram_card(sig: dict, time_str: str) -> str:
    seg = sig["segment"]
    header = "⚡ F&O OPTIONS" if seg == "FNO" else ("🪙 MCX COMMODITIES" if seg == "MCX" else "📈 NSE EQUITY")
    opt = parse_option_key(sig["symbol"])
    qty_line = ""
    if opt:
        lot = LOT_SIZES.get(opt["underlying"], 50)
        lot_cost = round(sig["price"] * lot, 0)
        lots = max(1, int(min(TG_CONFIG["max_trade_cap"], TG_CONFIG["capital"] * 0.5) // max(lot_cost, 1)))
        qty_line = f"📦 <b>Size:</b> {lots} Lot ({lots * lot} Qty) • Est. Capital: ₹{int(lot_cost * lots):,}\n"
    elif seg == "EQ":
        qty = max(1, int(min(TG_CONFIG["max_trade_cap"], TG_CONFIG["capital"] * 0.25) // max(sig["price"], 1)))
        qty_line = f"📦 <b>Size:</b> {qty} Shares • Est. Capital: ₹{int(sig['price'] * qty):,}\n"

    g = sig.get("greeks") or {}
    greeks_line = ""
    if g and "delta" in g:
        greeks_line = f"📐 <b>Greeks:</b> Δ {g['delta']} | Θ {g['theta']}/d | IV {g['iv']}%\n"

    return (
        f"🏛️ <b>HKY-AI INSTITUTIONAL SIGNAL</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🔹 <b>Segment:</b> {header}\n"
        f"📌 <b>Contract:</b> {sig['name']}\n"
        f"🟢 <b>Action:</b> {sig['action']} @ <b>₹{sig['price']}</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Target 1:</b> ₹{sig['target']}\n"
        f"🎯 <b>Target 2:</b> ₹{sig['t2']}  |  <b>T3:</b> ₹{sig['t3']}\n"
        f"🛡️ <b>Stop-Loss:</b> ₹{sig['sl']}  (R:R <b>1:{sig['rr']}</b>)\n"
        f"🔒 <b>Breakeven Lock:</b> Arms @ ₹{sig['be_trigger']}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{qty_line}"
        f"{greeks_line}"
        f"📊 <b>Technicals:</b> ST {sig['supertrend']} | VWAP ₹{sig['vwap']} | RSI {sig['rsi']} | ATR {sig['atr']}\n"
        f"🧠 <b>Setup ({sig['score']}%):</b> {sig['pattern']}\n"
        f"🌐 <b>Macro:</b> {SENTIMENT_CACHE['label']} | VIX {SENTIMENT_CACHE['vix']}% | PCR {SENTIMENT_CACHE['pcr_nifty']}\n"
        f"🕒 {time_str}"
    )

async def manage_server_positions(prices: dict, signals: list):
    ist = get_ist_now()
    cur_min = ist.hour * 60 + ist.minute
    today_str = ist.strftime("%Y-%m-%d")
    time_str = ist.strftime("%I:%M %p IST")

    for sig in signals:
        sym = sig["symbol"]
        if sym in SERVER_POSITIONS:
            continue
        is_mcx = sym in MCX_SYMBOLS
        if is_mcx and not is_mcx_evening_window(ist):
            continue
        if (not is_mcx) and cur_min >= 15 * 60 + 10:
            continue

        SERVER_POSITIONS[sym] = {
            "symbol": sym,
            "segment": sig["segment"],
            "name": sig["name"],
            "action": sig["action"],
            "entry": sig["price"],
            "entry_date": today_str,
            "sl": sig["sl"],
            "target": sig["target"],
            "t2": sig["t2"],
            "t3": sig["t3"],
            "be_trigger": sig["be_trigger"],
            "be_locked": False,
            "atr": sig["atr"],
            "trails": 0,
        }
        await notify_telegram(build_premium_telegram_card(sig, time_str))

    for sym in list(SERVER_POSITIONS.keys()):
        pos = SERVER_POSITIONS[sym]
        is_mcx = sym in MCX_SYMBOLS
        is_short = pos["action"] == "SHORT"
        ltp = prices.get(sym, pos["entry"])

        nse_past_close = (not is_mcx) and (cur_min >= 15 * 60 + 15 or pos.get("entry_date") != today_str)
        mcx_past_close = is_mcx and (cur_min >= 23 * 60 + 40 or pos.get("entry_date") != today_str)

        if nse_past_close or mcx_past_close:
            pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(
                f"🛡️ <b>EXIT — PRE-CLOSE SQUARE-OFF</b>\n"
                f"📌 <b>{pos['name']}</b>\n"
                f"💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({'+' if pts >= 0 else ''}{pts} pts)\n"
                f"🕒 {time_str}"
            )
            continue

        if sym not in prices:
            continue

        if not pos["be_locked"]:
            if (not is_short and ltp >= pos["be_trigger"]) or (is_short and ltp <= pos["be_trigger"]):
                pos["be_locked"] = True
                buf = round(pos["entry"] * 0.003, 2)
                pos["sl"] = round(pos["entry"] - buf if is_short else pos["entry"] + buf, 2)
                await notify_telegram(
                    f"🔒 <b>SL MOVED TO BREAKEVEN</b>\n"
                    f"📌 <b>{pos['name']}</b> @ ₹{ltp}\n"
                    f"🛡️ Updated SL: <b>₹{pos['sl']}</b>\n"
                    f"🕒 {time_str}"
                )

        if (not is_short and ltp >= pos["target"]) or (is_short and ltp <= pos["target"]):
            pos["trails"] += 1
            step = max(pos["atr"] * 1.6, ltp * 0.02)
            pos["sl"] = round(pos["target"] + step * 0.35 if is_short else pos["target"] - step * 0.35, 2)
            pos["target"] = round(ltp - step if is_short else ltp + step, 2)
            await notify_telegram(
                f"📈 <b>TARGET HIT — TRAILING SL #{pos['trails']}</b>\n"
                f"📌 <b>{pos['name']}</b> @ <b>₹{ltp}</b>\n"
                f"🛡️ Locked SL: <b>₹{pos['sl']}</b> | Next Target: <b>₹{pos['target']}</b>\n"
                f"🕒 {time_str}"
            )
        elif (not is_short and ltp <= pos["sl"]) or (is_short and ltp >= pos["sl"]):
            pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
            reason = "TRAILING PROFIT EXIT" if pos["trails"] > 0 else ("BREAKEVEN EXIT" if pos["be_locked"] else "STOP-LOSS EXIT")
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(
                f"{'✅' if pts >= 0 else '🛑'} <b>EXIT — {reason}</b>\n"
                f"📌 <b>{pos['name']}</b>\n"
                f"💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({'+' if pts >= 0 else ''}{pts} pts)\n"
                f"🕒 {time_str}"
            )

CONNECTED_CLIENTS = set()

async def run_scan_cycle(active_sym: str = ""):
    ist_now = get_ist_now()
    sentiment = await asyncio.to_thread(fetch_global_sentiment_sync)
    movers_list = await asyncio.to_thread(scan_top_market_movers_sync)
    dynamic_eq_keys = MOVERS_CACHE["top_keys"]

    base_targets = list(
        dict.fromkeys(
            BG_BASE_INDICES
            + BG_MCX_LIST
            + dynamic_eq_keys
            + ([active_sym] if active_sym and not active_sym.startswith("OPT|") else [])
        )
    )
    open_bases = [s for s in base_targets if check_market_open(s)[0]]

    if not open_bases:
        if SERVER_POSITIONS:
            await manage_server_positions({}, [])
        return LATEST_SCAN_SNAPSHOT or None

    usdinr = sentiment["usdinr"]
    vix_pct = sentiment["vix"]

    # Fast single batched download for all active base symbols (~1.2s total)
    prices = await asyncio.to_thread(fetch_batch_ltps_sync, open_bases, usdinr)

    now_sec = int(time.time())
    signals = []
    candles = {}

    for sym, px in list(prices.items()):
        if len(OHLC_HISTORY.get(sym, [])) < 12:
            await asyncio.to_thread(seed_symbol_history_sync, sym)
        candle, sig = evaluate_live_signal(sym, px, now_sec, ist_now)
        candles[sym] = candle
        if sig and sym not in {"NIFTY", "BANKNIFTY", "SENSEX"}:
            signals.append(sig)

    if active_sym.startswith("OPT|"):
        CUSTOM_WATCHED_OPTIONS.add(active_sym)
    opt_list = build_dynamic_atm_options(prices, ist_now)

    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_list) if GROWW_CONFIG["access_token"] else {}
    nse_nifty = await asyncio.to_thread(fetch_nse_option_chain_ltps, "NIFTY") if any("|NIFTY|" in k and k not in groww_ltps for k in opt_list) else {}
    nse_bnf = await asyncio.to_thread(fetch_nse_option_chain_ltps, "BANKNIFTY") if any("|BANKNIFTY|" in k and k not in groww_ltps for k in opt_list) else {}

    feed_source = "GROWW LIVE" if groww_ltps else ("NSE LIVE" if (nse_nifty or nse_bnf) else "LIVE STREAM")

    for opt_key in opt_list:
        opt_meta = parse_option_key(opt_key)
        if not opt_meta:
            continue
        if len(OHLC_HISTORY.get(opt_key, [])) < 12:
            await asyncio.to_thread(seed_symbol_history_sync, opt_key)

        spot_ltp = prices.get(opt_meta["underlying"])
        dte = days_to_expiry(opt_meta["expiry"], ist_now)
        greeks = black76_greeks(spot_ltp or 25650, opt_meta["strike"], opt_meta["opt_type"], dte, opt_meta["underlying"], vix_pct)

        opt_ltp = groww_ltps.get(opt_key) or nse_nifty.get(opt_key) or nse_bnf.get(opt_key) or greeks["price"]
        prices[opt_key] = opt_ltp
        opt_candle, opt_sig = evaluate_live_signal(opt_key, opt_ltp, now_sec, ist_now, greeks)
        candles[opt_key] = opt_candle
        if opt_sig:
            signals.append(opt_sig)

    await manage_server_positions(prices, signals)

    snapshot = {
        "type": "scan",
        "time": now_sec,
        "vix": vix_pct,
        "sentiment": sentiment,
        "feed_source": feed_source,
        "mcx_window_active": is_mcx_evening_window(ist_now),
        "atm_options": opt_list[:6],
        "movers": movers_list,
        "prices": prices,
        "signals": signals,
        "candles": candles,
        "metrics": LATEST_METRICS,
    }
    LATEST_SCAN_SNAPSHOT.clear()
    LATEST_SCAN_SNAPSHOT.update(snapshot)
    return snapshot

async def background_autonomous_loop():
    while True:
        try:
            if not CONNECTED_CLIENTS:
                await run_scan_cycle()
        except Exception:
            pass
        await asyncio.sleep(3)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(background_autonomous_loop())

@app.get("/health")
def health():
    ist = get_ist_now()
    return {
        "status": "online",
        "mode": "HKY_AI_INSTITUTIONAL_V16",
        "sentiment": SENTIMENT_CACHE,
        "mcx_evening_window_active": is_mcx_evening_window(ist),
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/chain")
async def get_option_chain(underlying: str = "NIFTY"):
    """Live ATM ± 4 Option Chain with Delta, Gamma, Theta, IV%, Straddle & PCR (Dhan/Sensibull style)."""
    u = underlying.upper() if underlying.upper() in ("NIFTY", "BANKNIFTY", "SENSEX") else "NIFTY"
    ist = get_ist_now()
    exp = get_active_expiry(u, ist)
    spot = LATEST_SCAN_SNAPSHOT.get("prices", {}).get(u)
    if not spot:
        p = await asyncio.to_thread(fetch_batch_ltps_sync, [u], SENTIMENT_CACHE["usdinr"])
        spot = p.get(u, 25650.0 if u == "NIFTY" else (83450.0 if u == "SENSEX" else 63800.0))

    step = STRIKE_STEPS[u]
    atm = int(round(spot / step) * step)
    strikes = [atm + i * step for i in range(-4, 5)]
    dte = days_to_expiry(exp, ist)
    vix = SENTIMENT_CACHE["vix"]

    opt_keys = []
    for k in strikes:
        opt_keys.append(f"OPT|{u}|{exp}|{k}|CE")
        opt_keys.append(f"OPT|{u}|{exp}|{k}|PE")

    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_keys) if GROWW_CONFIG["access_token"] else {}
    nse_ltps = await asyncio.to_thread(fetch_nse_option_chain_ltps, u) if u in ("NIFTY", "BANKNIFTY") and not groww_ltps else {}

    rows = []
    atm_straddle = 0.0
    for k in strikes:
        ce_key = f"OPT|{u}|{exp}|{k}|CE"
        pe_key = f"OPT|{u}|{exp}|{k}|PE"
        ce_g = black76_greeks(spot, k, "CE", dte, u, vix)
        pe_g = black76_greeks(spot, k, "PE", dte, u, vix)
        ce_ltp = groww_ltps.get(ce_key) or nse_ltps.get(ce_key) or ce_g["price"]
        pe_ltp = groww_ltps.get(pe_key) or nse_ltps.get(pe_key) or pe_g["price"]
        if k == atm:
            atm_straddle = round(ce_ltp + pe_ltp, 2)
        rows.append({
            "strike": k,
            "is_atm": k == atm,
            "ce": {"key": ce_key, "ltp": ce_ltp, **ce_g},
            "pe": {"key": pe_key, "ltp": pe_ltp, **pe_g},
        })

    return {
        "underlying": u,
        "expiry": exp,
        "spot": round(spot, 2),
        "atm": atm,
        "lot_size": LOT_SIZES[u],
        "atm_straddle": atm_straddle,
        "expected_move_pct": round((atm_straddle / max(spot, 1.0)) * 100.0, 2),
        "pcr": SENTIMENT_CACHE["pcr_nifty"],
        "vix": vix,
        "rows": rows,
    }

@app.get("/pulse")
async def http_live_pulse(symbol: str = ""):
    if symbol.startswith("OPT|"):
        CUSTOM_WATCHED_OPTIONS.add(symbol)
    if not LATEST_SCAN_SNAPSHOT or (time.time() - LATEST_SCAN_SNAPSHOT.get("time", 0) > 2.0):
        snap = await run_scan_cycle(symbol)
    else:
        snap = LATEST_SCAN_SNAPSHOT
    return snap or {"type": "market_closed", "sentiment": SENTIMENT_CACHE}

@app.post("/telegram/test")
async def test_telegram(cfg: ConfigPayload):
    if cfg.token.strip():
        TG_CONFIG["token"] = cfg.token.strip()
    if cfg.chat_id.strip():
        TG_CONFIG["chat_id"] = cfg.chat_id.strip()
    if cfg.min_score:
        TG_CONFIG["min_score"] = max(50, min(95, cfg.min_score))
    if cfg.mcx_min_score:
        TG_CONFIG["mcx_min_score"] = max(50, min(95, cfg.mcx_min_score))
    TG_CONFIG["mcx_after_close_only"] = bool(cfg.mcx_after_close_only)
    if cfg.capital > 0:
        TG_CONFIG["capital"] = cfg.capital
    if cfg.max_trade_cap > 0:
        TG_CONFIG["max_trade_cap"] = cfg.max_trade_cap
    if cfg.groww_token.strip():
        GROWW_CONFIG["access_token"] = cfg.groww_token.strip()

    ist_str = get_ist_now().strftime("%d %b %Y, %I:%M %p IST")
    res = await asyncio.to_thread(
        send_telegram_sync,
        f"🏛️ <b>HKY-AI INSTITUTIONAL PRO (v16) ONLINE</b>\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📡 <b>Feed:</b> {'Groww Live API' if GROWW_CONFIG['access_token'] else 'Batched Low-Latency Engine'}\n"
        f"🧠 <b>Indicators:</b> SuperTrend • VWAP • ORB • EMA 9/21 • RSI • Greeks\n"
        f"🛡️ <b>Risk Guard:</b> Breakeven SL Lock + 15:15 / 23:40 Auto-Exit\n"
        f"🌐 <b>Macro:</b> {SENTIMENT_CACHE['label']} | VIX {SENTIMENT_CACHE['vix']}%\n"
        f"🕒 {ist_str}"
    )
    return res

@app.get("/history")
def get_history(symbol: str = "OPT|NIFTY|08 DEC 26|25650|CE", interval: str = "5m"):
    try:
        opt_meta = parse_option_key(symbol)
        clean = opt_meta["underlying"] if opt_meta else symbol.replace("EQ_", "")
        is_mcx = clean in MCX_SYMBOLS
        yf_sym, mode = resolve_symbol(symbol)
        valid_iv = interval if interval in ["1m", "2m", "5m", "15m", "1h"] else "5m"
        period = "5d" if valid_iv in ["1m", "2m"] else "1mo"
        df = yf.Ticker(yf_sym).history(period=period, interval=valid_iv)
        usdinr = SENTIMENT_CACHE["usdinr"]
        vix_pct = SENTIMENT_CACHE["vix"]

        candles = []
        for idx, row in df.iterrows():
            ist_dt = idx.astimezone(IST)
            if not is_within_session(ist_dt, is_mcx):
                continue
            raw_c = {
                "time": int(idx.timestamp()),
                "open": convert_price(float(row["Open"]), mode, usdinr),
                "high": convert_price(float(row["High"]), mode, usdinr),
                "low": convert_price(float(row["Low"]), mode, usdinr),
                "close": convert_price(float(row["Close"]), mode, usdinr),
                "volume": float(row.get("Volume", 100) or 100),
            }
            candles.append(spot_candle_to_option_candle(raw_c, opt_meta, ist_dt, vix_pct) if opt_meta else raw_c)

        if len(candles) >= 16:
            OHLC_HISTORY[symbol] = candles[-50:]
            LATEST_METRICS[symbol] = institutional_ai_score(candles[-30:-1], candles[-1], bool(opt_meta), is_mcx)

        is_open, status_msg = check_market_open(symbol)
        return {
            "symbol": symbol,
            "market_open": is_open,
            "status": status_msg,
            "india_vix": vix_pct,
            "sentiment": SENTIMENT_CACHE,
            "metrics": LATEST_METRICS.get(symbol, {}),
            "candles": candles[-120:],
        }
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    CONNECTED_CLIENTS.add(websocket)
    state = {"symbol": ""}

    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
                    if msg["symbol"].startswith("OPT|"):
                        CUSTOM_WATCHED_OPTIONS.add(msg["symbol"])
                if "options" in msg and isinstance(msg["options"], list):
                    for o in msg["options"]:
                        if o.startswith("OPT|"):
                            CUSTOM_WATCHED_OPTIONS.add(o)
                if "telegram" in msg and isinstance(msg["telegram"], dict):
                    tg = msg["telegram"]
                    if tg.get("token"):
                        TG_CONFIG["token"] = str(tg["token"]).strip()
                    if tg.get("chat_id"):
                        TG_CONFIG["chat_id"] = str(tg["chat_id"]).strip()
                    if tg.get("min_score"):
                        TG_CONFIG["min_score"] = int(tg["min_score"])
                    if tg.get("mcx_min_score"):
                        TG_CONFIG["mcx_min_score"] = int(tg["mcx_min_score"])
                    if "mcx_after_close_only" in tg:
                        TG_CONFIG["mcx_after_close_only"] = bool(tg["mcx_after_close_only"])
                    if tg.get("capital"):
                        TG_CONFIG["capital"] = float(tg["capital"])
                    if tg.get("max_trade_cap"):
                        TG_CONFIG["max_trade_cap"] = float(tg["max_trade_cap"])
                    if tg.get("groww_token"):
                        GROWW_CONFIG["access_token"] = str(tg["groww_token"]).strip()
        except Exception:
            pass

    listener = asyncio.create_task(listen_client())
    try:
        while True:
            active_sym = state["symbol"]
            if active_sym:
                active_open, active_status = check_market_open(active_sym)
                if not active_open:
                    await websocket.send_json({"type": "market_closed", "status": active_status, "symbol": active_sym, "sentiment": SENTIMENT_CACHE})

            batch = await run_scan_cycle(active_sym)
            if batch:
                if active_sym and active_sym in batch.get("candles", {}):
                    await websocket.send_json({"type": "tick", **batch["candles"][active_sym]})
                await websocket.send_json(batch)
                await asyncio.sleep(1.5)
            else:
                await asyncio.sleep(4)
    except WebSocketDisconnect:
        pass
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        listener.cancel()
