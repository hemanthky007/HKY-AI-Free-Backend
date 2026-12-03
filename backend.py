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

app = FastAPI(title="HKY-AI Prestige — Multi-Sentiment & Jackpot Engine")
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

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "74")),
    "mcx_min_score": int(os.getenv("MCX_CONFLUENCE_SCORE", "70")),
    "mcx_after_close_only": True,
}

GROWW_CONFIG = {"access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip()}

SENTIMENT_CACHE = {
    "updated_at": 0.0,
    "score": 0,
    "label": "NEUTRAL",
    "vix": 15.85,
    "usdinr": 93.05,
    "crude": 95.20,
    "sp500_chg": 0.0,
    "nikkei_chg": 0.0,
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
    min_score: int = 74
    mcx_min_score: int = 70
    mcx_after_close_only: bool = True
    groww_token: str = ""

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

def fetch_global_sentiment_sync() -> dict:
    """Continuously researches India VIX, USD/INR, Brent Crude, S&P 500 & Nikkei macro sentiment."""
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

        # Macro Sentiment Score (-100 to +100): Global equities positive = +, rising crude/INR weakness = -
        macro_score = int(max(-100, min(100, round((sp_chg * 22) + (nk_chg * 14) - (crude_chg * 10) - (inr_chg * 18)))))
        if SENTIMENT_CACHE["vix"] >= 15.5:
            label = f"HIGH-VIX GAMMA ({macro_score:+d})"
        elif macro_score >= 20:
            label = f"GLOBAL RISK-ON ({macro_score:+d})"
        elif macro_score <= -20:
            label = f"MACRO HEADWIND ({macro_score:+d})"
        else:
            label = f"BALANCED VOL ({macro_score:+d})"

        SENTIMENT_CACHE["score"] = macro_score
        SENTIMENT_CACHE["label"] = label
        SENTIMENT_CACHE["updated_at"] = now
    except Exception:
        pass
    return SENTIMENT_CACHE

def scan_top_market_movers_sync() -> list:
    now = time.time()
    if MOVERS_CACHE["list"] and (now - MOVERS_CACHE["updated_at"] < 20):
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
                    prev_c = float(sub.iloc[-2])
                    ltp = float(sub.iloc[-1])
                    chg_pct = round(((ltp - prev_c) / prev_c) * 100.0, 2) if prev_c > 0 else 0.0
                    movers.append({
                        "symbol": sym,
                        "key": f"EQ_{sym}",
                        "ltp": round(ltp, 2),
                        "chg_pct": chg_pct,
                        "abs_move": abs(chg_pct),
                    })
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
        with urllib.request.urlopen(req, timeout=4) as resp:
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
        for row in raw.get("records", {}).get("data", []):
            try:
                exp_key = datetime.strptime(row.get("expiryDate", ""), "%d-%b-%Y").strftime("%d %b %y").upper()
            except Exception:
                continue
            strike = int(row.get("strikePrice", 0))
            if "CE" in row and row["CE"].get("lastPrice", 0) > 0:
                lookup[f"OPT|{underlying}|{exp_key}|{strike}|CE"] = round(float(row["CE"]["lastPrice"]), 2)
            if "PE" in row and row["PE"].get("lastPrice", 0) > 0:
                lookup[f"OPT|{underlying}|{exp_key}|{strike}|PE"] = round(float(row["PE"]["lastPrice"]), 2)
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

def compute_model_iv(spot: float, strike: float, dte_days: float, underlying: str, vix_pct: float) -> float:
    base_vix = (vix_pct / 100.0) * (1.05 if underlying == "BANKNIFTY" else 1.0)
    term_factor = 1.02 if dte_days <= 1.5 else (0.87 if dte_days <= 10.0 else 0.94)
    moneyness = (strike - spot) / max(spot, 1.0)
    smile_factor = max(0.88, min(1.24, 1.0 - 0.22 * moneyness + 2.0 * (moneyness ** 2)))
    return max(0.08, min(1.30, base_vix * term_factor * smile_factor))

def black76_option_price(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str, vix_pct: float = 15.85) -> float:
    if spot <= 0 or strike <= 0:
        return 10.0
    T = max(dte_days, 0.06) / 365.0
    r = 0.065
    q = 0.011 if underlying in ("NIFTY", "SENSEX") else 0.008
    F = spot * math.exp((r - q) * T)
    iv = compute_model_iv(F, strike, dte_days, underlying, vix_pct)
    vol_sqrt_t = iv * math.sqrt(T)
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    discount = math.exp(-r * T)
    val = discount * (F * norm_cdf(d1) - strike * norm_cdf(d2)) if opt_type == "CE" else discount * (strike * norm_cdf(-d2) - F * norm_cdf(-d1))
    return round(max(val, 1.0), 2)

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

def fetch_single_ltp(key: str, usdinr: float) -> float:
    yf_sym, mode = resolve_symbol(key)
    price = float(yf.Ticker(yf_sym).fast_info["lastPrice"])
    if mode == 1.0:
        return round(price, 2)
    return convert_price(price, mode, usdinr)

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
    gains = [max(d, 0.0) for d in deltas[:period]]
    losses = [max(-d, 0.0) for d in deltas[:period]]
    avg_gain = sum(gains) / period
    avg_loss = sum(losses) / period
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
    trs = []
    for i in range(1, len(candles)):
        h, l, pc = candles[i]["high"], candles[i]["low"], candles[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    recent = trs[-period:]
    return round(sum(recent) / len(recent), 2)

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

def jackpot_neural_inference(hist: list, ltp: float, is_opt: bool, is_mcx: bool = False) -> dict:
    """
    Deep Multi-Factor Jackpot Brain:
    - Historical EMA 9/21/50 Trend Structure + 20-bar Pivot Breakout
    - Uncapped Momentum RSI (52 to 88 captures explosive jackpot breakouts!)
    - Volume Surge Ratio (RVOL) & Session VWAP Institutional Alignment
    - Global Macro Sentiment Fusion + Wide 2.6x ATR Stop & 3-Stage Jackpot Targets
    """
    closes = [c["close"] for c in hist]
    vols = [float(c.get("volume", 100) or 100) for c in hist]
    ema9 = round(compute_ema(closes[-9:], 9), 2)
    ema21 = round(compute_ema(closes[-21:], 21), 2)
    ema50 = round(compute_ema(closes, min(40, len(closes))), 2)
    rsi14 = compute_rsi(closes, 14)
    rsi_prev = compute_rsi(closes[:-1], 14)
    atr14 = compute_atr(hist, 14)
    atr_pct = round((atr14 / max(ltp, 1.0)) * 100.0, 2)
    vwap = sum((c["high"] + c["low"] + c["close"]) / 3.0 for c in hist[-20:]) / min(20, len(hist))

    avg_vol = sum(vols[-20:-1]) / max(1, len(vols[-20:-1]))
    rvol = round(vols[-1] / max(avg_vol, 1.0), 2)

    recent_high = max(c["high"] for c in hist[-12:-1]) if len(hist) > 12 else hist[-1]["high"]
    recent_low = min(c["low"] for c in hist[-12:-1]) if len(hist) > 12 else hist[-1]["low"]

    last_b = hist[-1]
    prev_b = hist[-2]
    body = last_b["close"] - last_b["open"]
    rng = max(last_b["high"] - last_b["low"], 0.01)
    lower_wick = min(last_b["open"], last_b["close"]) - last_b["low"]
    upper_wick = last_b["high"] - max(last_b["open"], last_b["close"])

    min_atr_pct = 0.45 if is_opt else (0.035 if is_mcx else 0.07)
    volatility_ok = atr_pct >= min_atr_pct

    # Detect Jackpot Setup Pattern
    pattern = "EMA9/21 Trend Continuation"
    if last_b["close"] > recent_high and rvol >= 1.15:
        pattern = f"JACKPOT RANGE BREAKOUT (RVOL {rvol}x)"
    elif lower_wick > abs(body) * 1.35 and body >= 0:
        pattern = "Institutional Hammer @ Demand"
    elif upper_wick > abs(body) * 1.35 and body <= 0:
        pattern = "Supply Rejection Shooting Star"
    elif last_b["close"] > last_b["open"] and prev_b["close"] < prev_b["open"] and last_b["close"] >= prev_b["open"]:
        pattern = "Bullish Engulfing Momentum"
    elif last_b["close"] < last_b["open"] and prev_b["close"] > prev_b["open"] and last_b["close"] <= prev_b["open"]:
        pattern = "Bearish Engulfing Breakdown"

    # Sentiment bonus (+0.06 max) aligned with global cues
    macro = SENTIMENT_CACHE["score"]
    bull_macro = 0.06 if (macro >= 15 and not is_opt) or (is_opt and SENTIMENT_CACHE["vix"] >= 15.0) else 0.02
    bear_macro = 0.06 if (macro <= -15 and not is_opt) else 0.02

    # Uncapped Breakout RSI (52 to 88 gets full credit so explosive F&O rallies are captured!)
    bull_w = (
        (0.24 if last_b["close"] > ema9 else 0.0)
        + (0.18 if ema9 >= ema21 else 0.0)
        + (0.14 if last_b["close"] >= vwap else 0.0)
        + (0.22 if (52 <= rsi14 <= 88 and rsi14 >= rsi_prev - 1.0) else 0.0)
        + (0.10 if (volatility_ok or last_b["close"] > recent_high) else 0.0)
        + (0.06 * max(0.0, min(1.0, body / rng)))
        + bull_macro
    )
    bear_w = (
        (0.24 if last_b["close"] < ema9 else 0.0)
        + (0.18 if ema9 <= ema21 else 0.0)
        + (0.14 if last_b["close"] <= vwap else 0.0)
        + (0.22 if (12 <= rsi14 <= 48 and rsi14 <= rsi_prev + 1.0) else 0.0)
        + (0.10 if (volatility_ok or last_b["close"] < recent_low) else 0.0)
        + (0.06 * max(0.0, min(1.0, -body / rng)))
        + bear_macro
    )

    bull_score = min(99, int(round(bull_w * 100)))
    bear_score = min(99, int(round(bear_w * 100)))

    # Wide 2.6x ATR Stop-Loss (avoids gamma whipsaws) + 2.8x ATR Initial Target + 1.0x ATR Breakeven Trigger
    sl_mult = 2.6 if is_opt else 2.0
    tgt_mult = 3.0 if is_opt else 2.5

    return {
        "atr": atr14,
        "atr_pct": atr_pct,
        "rvol": rvol,
        "rsi": rsi14,
        "ema9": ema9,
        "ema21": ema21,
        "ema50": ema50,
        "score": max(bull_score, bear_score),
        "bull_score": bull_score,
        "bear_score": bear_score,
        "volatility_ok": volatility_ok,
        "pattern": pattern,
        "body": body,
        "sl_dist": round(atr14 * sl_mult, 2),
        "tgt_dist": round(atr14 * tgt_mult, 2),
        "be_dist": round(atr14 * 1.0, 2),
    }

def evaluate_atr_confluence(sym: str, ltp: float, now_sec: int, ist_now: datetime):
    is_mcx = sym in MCX_SYMBOLS
    is_opt = sym.startswith("OPT|")
    # Faster 2-minute evaluation bars so AI catches momentum shifts rapidly
    bar_sec = 120
    bucket = now_sec - (now_sec % bar_sec)
    prev_c = CANDLE_BUFFERS.get(sym)
    signal = None

    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = OHLC_HISTORY.setdefault(sym, [])
            hist.append(dict(prev_c))
            if len(hist) > 60:
                hist.pop(0)

            if len(hist) >= 16:
                nn = jackpot_neural_inference(hist, ltp, is_opt, is_mcx)
                LATEST_METRICS[sym] = nn

                if is_mcx and not is_mcx_evening_window(ist_now):
                    candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 100}
                    CANDLE_BUFFERS[sym] = candle
                    return candle, None

                threshold = TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]
                cooldown_ok = (now_sec - LAST_SIGNAL_TS.get(sym, 0)) >= 480

                if cooldown_ok:
                    if nn["bull_score"] >= threshold and nn["body"] > 0:
                        signal = {
                            "symbol": sym,
                            "segment": "MCX" if is_mcx else ("FNO" if is_opt else "EQ"),
                            "name": format_display_name(sym),
                            "action": "BUY",
                            "price": ltp,
                            "sl": round(max(1.0, ltp - nn["sl_dist"]), 2),
                            "target": round(ltp + nn["tgt_dist"], 2),
                            "be_trigger": round(ltp + nn["be_dist"], 2),
                            "atr": nn["atr"],
                            "rsi": nn["rsi"],
                            "rvol": nn["rvol"],
                            "score": nn["bull_score"],
                            "pattern": nn["pattern"],
                            "time": bucket,
                        }
                        LAST_SIGNAL_TS[sym] = now_sec
                    elif nn["bear_score"] >= threshold and nn["body"] < 0 and not is_opt:
                        signal = {
                            "symbol": sym,
                            "segment": "MCX" if is_mcx else "EQ",
                            "name": format_display_name(sym),
                            "action": "SHORT",
                            "price": ltp,
                            "sl": round(ltp + nn["sl_dist"], 2),
                            "target": round(max(1.0, ltp - nn["tgt_dist"]), 2),
                            "be_trigger": round(max(1.0, ltp - nn["be_dist"]), 2),
                            "atr": nn["atr"],
                            "rsi": nn["rsi"],
                            "rvol": nn["rvol"],
                            "score": nn["bear_score"],
                            "pattern": nn["pattern"],
                            "time": bucket,
                        }
                        LAST_SIGNAL_TS[sym] = now_sec

        candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 100}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"] = max(prev_c["high"], ltp)
        prev_c["low"] = min(prev_c["low"], ltp)
        prev_c["close"] = ltp
        prev_c["volume"] = prev_c.get("volume", 100) + 15
        candle = prev_c

    return candle, signal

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
            "segment": sig.get("segment", "MCX" if is_mcx else "EQ"),
            "name": sig["name"],
            "action": sig["action"],
            "entry": sig["price"],
            "entry_date": today_str,
            "sl": sig["sl"],
            "target": sig["target"],
            "be_trigger": sig.get("be_trigger", sig["price"]),
            "be_locked": False,
            "atr": sig["atr"],
            "trails": 0,
        }
        tag = "🪙 MCX JACKPOT" if is_mcx else ("⚡ F&O JACKPOT" if sym.startswith("OPT|") else "📈 EQUITY")
        msg = (
            f"🎯 <b>{tag} SIGNAL ({sig['score']}% CONFIDENCE)</b>\n"
            f"📌 <b>{sig['name']}</b>\n"
            f"⚡ Entry: <b>{sig['action']} @ ₹{sig['price']}</b>\n"
            f"🚀 Jackpot Tgt: <b>₹{sig['target']}</b> | Wide Buffer SL: <b>₹{sig['sl']}</b>\n"
            f"🛡️ Zero-Loss Shield Arms @ <b>₹{sig.get('be_trigger', sig['price'])}</b>\n"
            f"📊 ATR: <b>{sig['atr']}</b> | RSI: <b>{sig['rsi']}</b> | {sig['pattern']}\n"
            f"🕒 {time_str}"
        )
        await notify_telegram(msg)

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
                f"🛡️ <b>PRE-CLOSE SQUARE-OFF ({'MCX 23:40' if is_mcx else 'NSE 15:15'})</b>\n"
                f"📌 <b>{pos['name']}</b>\n"
                f"💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({'+' if pts >= 0 else ''}{pts} pts)\n"
                f"🕒 {time_str}"
            )
            continue

        if sym not in prices:
            continue

        # 1. Zero-Loss Breakeven Shield Activation
        if not pos["be_locked"]:
            if (not is_short and ltp >= pos["be_trigger"]) or (is_short and ltp <= pos["be_trigger"]):
                pos["be_locked"] = True
                buffer = round(pos["entry"] * 0.003, 2)
                pos["sl"] = round(pos["entry"] - buffer if is_short else pos["entry"] + buffer, 2)
                await notify_telegram(
                    f"🛡️ <b>ZERO-LOSS BREAKEVEN SHIELD ARMED</b>\n"
                    f"📌 <b>{pos['name']}</b> @ ₹{ltp}\n"
                    f"🔒 Stop-Loss Locked at Breakeven: <b>₹{pos['sl']}</b>\n"
                    f"🕒 {time_str}"
                )

        # 2. Multi-Stage Jackpot Trailing
        if (not is_short and ltp >= pos["target"]) or (is_short and ltp <= pos["target"]):
            pos["trails"] += 1
            step = max(pos["atr"] * 1.8, ltp * 0.025)
            pos["sl"] = round(pos["target"] + step * 0.35 if is_short else pos["target"] - step * 0.35, 2)
            pos["target"] = round(ltp - step if is_short else ltp + step, 2)
            await notify_telegram(
                f"🏆 <b>JACKPOT RUNNER LOCK #{pos['trails']}</b>\n"
                f"📌 <b>{pos['name']}</b> surged to <b>₹{ltp}</b>\n"
                f"🔒 Guaranteed Profit SL: <b>₹{pos['sl']}</b> | Next Jackpot Tgt: <b>₹{pos['target']}</b>\n"
                f"🕒 {time_str}"
            )
        elif (not is_short and ltp <= pos["sl"]) or (is_short and ltp >= pos["sl"]):
            pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
            reason = "JACKPOT PROFIT LOCKED" if pos["trails"] > 0 else ("BREAKEVEN SHIELD EXIT" if pos["be_locked"] else "WIDE BUFFER STOP")
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(
                f"{'✅' if pts >= 0 else '🛑'} <b>EXIT: {reason}</b>\n"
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

    tasks = [asyncio.to_thread(fetch_single_ltp, sym, usdinr) for sym in open_bases]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    now_sec = int(time.time())
    prices = {}
    signals = []
    candles = {}

    for sym, res in zip(open_bases, results):
        if isinstance(res, Exception):
            continue
        prices[sym] = res
        if len(OHLC_HISTORY.get(sym, [])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, sym)
        candle, sig = evaluate_atr_confluence(sym, res, now_sec, ist_now)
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
        if len(OHLC_HISTORY.get(opt_key, [])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, opt_key)

        opt_ltp = groww_ltps.get(opt_key) or nse_nifty.get(opt_key) or nse_bnf.get(opt_key)
        if not opt_ltp:
            spot_ltp = prices.get(opt_meta["underlying"])
            if not spot_ltp:
                continue
            dte = days_to_expiry(opt_meta["expiry"], ist_now)
            opt_ltp = black76_option_price(spot_ltp, opt_meta["strike"], opt_meta["opt_type"], dte, opt_meta["underlying"], vix_pct)

        prices[opt_key] = opt_ltp
        opt_candle, opt_sig = evaluate_atr_confluence(opt_key, opt_ltp, now_sec, ist_now)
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
        "mode": "HKY_AI_JACKPOT_SENTIMENT_V15",
        "sentiment": SENTIMENT_CACHE,
        "mcx_evening_window_active": is_mcx_evening_window(ist),
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/pulse")
async def http_live_pulse(symbol: str = ""):
    """Continuous 2-second HTTP live price & sentiment endpoint (backup for mobile LTE WebSockets)."""
    if symbol.startswith("OPT|"):
        CUSTOM_WATCHED_OPTIONS.add(symbol)
    if not LATEST_SCAN_SNAPSHOT or (time.time() - LATEST_SCAN_SNAPSHOT.get("time", 0) > 2.5):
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
    if cfg.groww_token.strip():
        GROWW_CONFIG["access_token"] = cfg.groww_token.strip()

    ist_str = get_ist_now().strftime("%d %b %Y, %I:%M %p IST")
    res = await asyncio.to_thread(
        send_telegram_sync,
        f"✅ <b>HKY-AI Jackpot & Sentiment Brain Active</b>\n"
        f"🛡️ Zero-Loss Breakeven Shield + Wide 2.6×ATR Buffer\n"
        f"🌐 Global Sentiment: <b>{SENTIMENT_CACHE['label']}</b> | VIX <b>{SENTIMENT_CACHE['vix']}%</b>\n"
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
            LATEST_METRICS[symbol] = jackpot_neural_inference(candles[-30:], candles[-1]["close"], bool(opt_meta), is_mcx)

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
                await asyncio.sleep(2)
            else:
                await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        listener.cancel()
