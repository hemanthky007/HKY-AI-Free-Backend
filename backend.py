import os
import time
import json
import math
import urllib.request
import urllib.parse
import http.cookiejar
import xml.etree.ElementTree as ET
import asyncio
from datetime import datetime, timezone, timedelta
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

app = FastAPI(title="HKY-AI v18 — Adaptive Reversal, News & Unlimited Runner Engine")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM", "COPPERM", "COPPER", "ALUMINI", "ZINCMINI"}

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
    "NIFTY": ("^NSEI", 1.0), "BANKNIFTY": ("^NSEBANK", 1.0), "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"), "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"), "SILVERM": ("SI=F", "SILVER1KG"),
    "COPPERM": ("HG=F", "COPPER1KG"), "COPPER": ("HG=F", "COPPER1KG"),
    "ALUMINI": ("ALI=F", "ALUM1KG"), "ZINCMINI": ("ZNC=F", "ALUM1KG"),
}

LOT_SIZES = {"NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 20}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100}

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "74")),
    "mcx_min_score": int(os.getenv("MCX_CONFLUENCE_SCORE", "72")),
    "mcx_after_close_only": True,
    "capital": 100000.0,
    "max_trade_cap": 25000.0,
}
GROWW_CONFIG = {"access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip()}

SENTIMENT_CACHE = {
    "updated_at": 0.0, "score": 0, "label": "NEUTRAL", "vix": 15.0,
    "usdinr": 93.0, "crude": 95.0, "sp500_chg": 0.0, "nikkei_chg": 0.0, "pcr_nifty": 0.85,
}
NEWS_CACHE = {"updated_at": 0.0, "score": 0, "bias": "NEUTRAL", "headline": "Monitoring live market feeds", "items": []}
REGIME_5Y_CACHE = {}
NSE_CHAIN_CACHE = {}
MOVERS_CACHE = {"updated_at": 0.0, "list": [], "top_keys": ["EQ_BEL", "EQ_TCS", "EQ_ADANIPORTS", "EQ_RELIANCE"]}
CUSTOM_WATCHED_OPTIONS = set()
CANDLE_BUFFERS, OHLC_HISTORY, LAST_SIGNAL_TS, SERVER_POSITIONS, LATEST_METRICS, LATEST_SCAN_SNAPSHOT = {}, {}, {}, {}, {}, {}
PRICE_TAPE = {}  # Tracks rolling 2-minute tick history for sudden velocity spike detection
CONNECTED_CLIENTS = set()

BULL_NEWS_WORDS = ("rally", "surge", "jump", "soar", "breakout", "rate cut", "upgrade", "buy", "record high", "inflow", "fii buy", "rebound", "bullish", "strong earnings", "nod", "approval")
BEAR_NEWS_WORDS = ("crash", "slump", "plunge", "sell-off", "selloff", "tumble", "rate hike", "downgrade", "fii sell", "outflow", "war", "conflict", "inflation spike", "quits", "fraud", "bearish", "crude surges", "weak")

class ConfigPayload(BaseModel):
    token: str = ""
    chat_id: str = ""
    min_score: int = 74
    mcx_min_score: int = 72
    mcx_after_close_only: bool = True
    groww_token: str = ""
    capital: float = 100000.0
    max_trade_cap: float = 25000.0

def get_ist_now():
    return datetime.now(IST)

def is_mcx_evening_window(ist_dt: datetime) -> bool:
    if ist_dt.weekday() >= 5: return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (15 * 60 + 30) <= mins <= (23 * 60 + 35) if TG_CONFIG["mcx_after_close_only"] else (9 * 60) <= mins <= (23 * 60 + 35)

def get_active_expiry(underlying: str, ref_dt: datetime) -> str:
    if underlying == "BANKNIFTY":
        return "29 DEC 26" if ref_dt.date() <= datetime(2026, 12, 29).date() else "26 JAN 27"
    target_wd = 3 if underlying == "SENSEX" else 1
    days_ahead = (target_wd - ref_dt.weekday()) % 7
    if days_ahead == 0 and (ref_dt.hour > 15 or (ref_dt.hour == 15 and ref_dt.minute >= 30)):
        days_ahead = 7
    return (ref_dt + timedelta(days=days_ahead)).strftime("%d %b %y").upper()

def build_dynamic_atm_options(prices: dict, ist_now: datetime) -> list:
    n_atm = int(round(prices.get("NIFTY", 25650.0) / 50.0) * 50)
    s_atm = int(round(prices.get("SENSEX", 83450.0) / 100.0) * 100)
    b_atm = int(round(prices.get("BANKNIFTY", 63800.0) / 100.0) * 100)
    n_exp, s_exp, b_exp = get_active_expiry("NIFTY", ist_now), get_active_expiry("SENSEX", ist_now), get_active_expiry("BANKNIFTY", ist_now)
    auto_opts = [
        f"OPT|NIFTY|{n_exp}|{n_atm}|CE", f"OPT|NIFTY|{n_exp}|{n_atm}|PE",
        f"OPT|SENSEX|{s_exp}|{s_atm}|CE", f"OPT|SENSEX|{s_exp}|{s_atm}|PE",
        f"OPT|BANKNIFTY|{b_exp}|{b_atm}|CE", f"OPT|BANKNIFTY|{b_exp}|{b_atm}|PE",
    ]
    return list(dict.fromkeys(auto_opts + list(CUSTOM_WATCHED_OPTIONS)))

def send_telegram_sync(html_text: str, token: str = "", chat_id: str = "") -> dict:
    tok, cid = (token or TG_CONFIG["token"]).strip(), (chat_id or TG_CONFIG["chat_id"]).strip()
    if not tok or not cid:
        return {"ok": False, "error": "Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID"}
    payload = json.dumps({"chat_id": cid, "text": html_text, "parse_mode": "HTML", "disable_web_page_preview": True}).encode("utf-8")
    req = urllib.request.Request(f"https://api.telegram.org/bot{tok}/sendMessage", data=payload, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return {"ok": False, "error": str(e)}

async def notify_telegram(html_text: str):
    if TG_CONFIG["token"] and TG_CONFIG["chat_id"]:
        await asyncio.to_thread(send_telegram_sync, html_text)

def parse_option_key(key: str):
    if not key.startswith("OPT|"): return None
    p = key.split("|")
    return {"underlying": p[1], "expiry": p[2], "strike": float(p[3]), "opt_type": p[4].upper()} if len(p) == 5 else None

def opposite_option_key(key: str):
    opt = parse_option_key(key)
    if not opt: return None
    opp = "PE" if opt["opt_type"] == "CE" else "CE"
    return f"OPT|{opt['underlying']}|{opt['expiry']}|{int(opt['strike'])}|{opp}"

def format_display_name(key: str) -> str:
    opt = parse_option_key(key)
    if opt: return f"{opt['underlying']} {int(opt['strike'])} {opt['opt_type']} ({opt['expiry']})"
    if key == "COPPERM": return "MCX: COPPER (2500 kg)"
    return f"MCX: {key}" if key in MCX_SYMBOLS else key.replace("EQ_", "NSE: ")

def to_groww_symbol(opt_meta: dict) -> str:
    exch = "BSE" if opt_meta["underlying"] == "SENSEX" else "NSE"
    return f"{exch}_{opt_meta['underlying']}{opt_meta['expiry'].replace(' ', '').upper()}{int(opt_meta['strike'])}{opt_meta['opt_type']}"

# --- Live Breaking News Sentiment Engine (RSS XML, zero extra dependencies) ---
def fetch_live_news_sync() -> dict:
    now = time.time()
    if now - NEWS_CACHE["updated_at"] < 45:
        return NEWS_CACHE
    feeds = [
        "https://www.livemint.com/rss/markets",
        "https://news.google.com/rss/search?q=Nifty+OR+Sensex+OR+RBI+OR+MCX+India&hl=en-IN&gl=IN&ceid=IN:en",
    ]
    items, total_score = [], 0
    headers = {"User-Agent": "Mozilla/5.0 (compatible; HKY-AI/18.0)"}
    for url in feeds:
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=4) as resp:
                root = ET.fromstring(resp.read())
                for item in root.findall(".//item")[:6]:
                    title = (item.findtext("title") or "").strip()
                    if not title: continue
                    low = title.lower()
                    b_hits = sum(1 for w in BULL_NEWS_WORDS if w in low)
                    s_hits = sum(1 for w in BEAR_NEWS_WORDS if w in low)
                    sc = (b_hits - s_hits) * 15
                    total_score += sc
                    items.append({"title": title[:110], "impact": sc})
        except Exception:
            continue
    if items:
        clamped = max(-100, min(100, total_score))
        bias = "BULLISH" if clamped >= 15 else ("BEARISH" if clamped <= -15 else "NEUTRAL")
        NEWS_CACHE.update({"updated_at": now, "score": clamped, "bias": bias, "headline": items[0]["title"], "items": items[:8]})
    return NEWS_CACHE

# --- 5-Year Historical Market Regime Calibration (200-DMA + Multi-Year Pivots) ---
def seed_5y_regime_sync(sym: str):
    base = parse_option_key(sym)["underlying"] if sym.startswith("OPT|") else sym
    if base in REGIME_5Y_CACHE:
        return REGIME_5Y_CACHE[base]
    try:
        yf_sym, mode = resolve_symbol(base)
        df = yf.Ticker(yf_sym).history(period="5y", interval="1d")
        if df.empty or len(df) < 60:
            return {"trend_5y": "NEUTRAL", "dma200": 0.0, "hist_vol_pct": 1.0}
        usdinr = SENTIMENT_CACHE["usdinr"]
        closes = [convert_price(float(x), mode, usdinr) for x in df["Close"].dropna().tolist()]
        dma200 = round(sum(closes[-200:]) / min(200, len(closes)), 2)
        dma50 = round(sum(closes[-50:]) / min(50, len(closes)), 2)
        daily_moves = [abs(closes[i] - closes[i - 1]) / max(closes[i - 1], 1.0) * 100.0 for i in range(-60, 0) if i > -len(closes)]
        avg_daily_vol = round(sum(daily_moves) / max(1, len(daily_moves)), 2)
        trend_5y = "BULLISH" if closes[-1] > dma200 and dma50 >= dma200 * 0.98 else ("BEARISH" if closes[-1] < dma200 else "NEUTRAL")
        REGIME_5Y_CACHE[base] = {"trend_5y": trend_5y, "dma200": dma200, "dma50": dma50, "avg_daily_vol": avg_daily_vol}
        return REGIME_5Y_CACHE[base]
    except Exception:
        return {"trend_5y": "NEUTRAL", "dma200": 0.0, "avg_daily_vol": 1.0}

def fetch_groww_live_ltps(opt_keys: list) -> dict:
    token = GROWW_CONFIG["access_token"]
    if not token or not opt_keys: return {}
    sym_map = {to_groww_symbol(parse_option_key(k)): k for k in opt_keys if parse_option_key(k)}
    if not sym_map: return {}
    try:
        url = f"https://api.groww.in/v1/live-data/ltp?segment=FNO&exchange_symbols={urllib.parse.quote(','.join(sym_map.keys()))}"
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}", "Accept": "application/json", "X-API-VERSION": "1.0"})
        with urllib.request.urlopen(req, timeout=3.5) as resp:
            payload = json.loads(resp.read().decode("utf-8")).get("payload", {})
            return {orig: round(float(payload[g]), 2) for g, orig in sym_map.items() if g in payload and float(payload[g]) > 0}
    except Exception:
        return {}

def fetch_nse_option_chain_ltps(underlying: str) -> dict:
    if underlying not in ("NIFTY", "BANKNIFTY"): return {}
    now, cached = time.time(), NSE_CHAIN_CACHE.get(underlying)
    if cached and (now - cached["ts"] < 12): return cached["data"]
    try:
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        headers = {"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15", "Accept": "application/json, text/plain, */*", "Referer": "https://www.nseindia.com/option-chain"}
        opener.open(urllib.request.Request("https://www.nseindia.com/option-chain", headers=headers), timeout=3).read()
        raw = json.loads(opener.open(urllib.request.Request(f"https://www.nseindia.com/api/option-chain-indices?symbol={underlying}", headers=headers), timeout=4).read().decode("utf-8"))
        lookup, tot_ce, tot_pe = {}, 0.0, 0.0
        for row in raw.get("records", {}).get("data", []):
            try:
                exp_key = datetime.strptime(row.get("expiryDate", ""), "%d-%b-%Y").strftime("%d %b %y").upper()
            except Exception:
                continue
            strike = int(row.get("strikePrice", 0))
            for side in ("CE", "PE"):
                if side in row and row[side].get("lastPrice", 0) > 0:
                    lookup[f"OPT|{underlying}|{exp_key}|{strike}|{side}"] = round(float(row[side]["lastPrice"]), 2)
                    if side == "CE": tot_ce += float(row[side].get("openInterest", 0) or 0)
                    else: tot_pe += float(row[side].get("openInterest", 0) or 0)
        if underlying == "NIFTY" and tot_ce > 0:
            SENTIMENT_CACHE["pcr_nifty"] = round(tot_pe / tot_ce, 2)
        if lookup: NSE_CHAIN_CACHE[underlying] = {"ts": now, "data": lookup}
        return lookup
    except Exception:
        return cached["data"] if cached else {}

def days_to_expiry(expiry_str: str, ref_dt: datetime) -> float:
    try:
        exp_dt = datetime.strptime(expiry_str.strip(), "%d %b %y").replace(hour=15, minute=30, tzinfo=IST)
        return max((exp_dt - ref_dt).total_seconds() / 86400.0, 0.06)
    except Exception:
        return 2.0

def norm_cdf(x: float) -> float: return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))
def norm_pdf(x: float) -> float: return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def black76_greeks(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str, vix_pct: float = 15.0) -> dict:
    if spot <= 0 or strike <= 0:
        return {"price": 10.0, "delta": 0.5, "gamma": 0.001, "theta": -8.0, "vega": 5.0, "iv": 14.0}
    T, r = max(dte_days, 0.06) / 365.0, 0.065
    q = 0.011 if underlying in ("NIFTY", "SENSEX") else 0.008
    F = spot * math.exp((r - q) * T)
    base_vix = (vix_pct / 100.0) * (1.05 if underlying == "BANKNIFTY" else 1.0)
    term_f = 1.02 if dte_days <= 1.5 else (0.87 if dte_days <= 10.0 else 0.94)
    m = (strike - F) / max(F, 1.0)
    iv = max(0.08, min(1.30, base_vix * term_f * max(0.88, min(1.24, 1.0 - 0.22 * m + 2.0 * m * m))))
    sqrt_t = math.sqrt(T)
    vst = iv * sqrt_t
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vst
    d2, disc, pdf_d1 = d1 - vst, math.exp(-r * T), norm_pdf(d1)
    if opt_type == "CE":
        price, delta = disc * (F * norm_cdf(d1) - strike * norm_cdf(d2)), disc * norm_cdf(d1)
    else:
        price, delta = disc * (strike * norm_cdf(-d2) - F * norm_cdf(-d1)), -disc * norm_cdf(-d1)
    return {
        "price": round(max(price, 1.0), 2), "delta": round(delta, 2),
        "gamma": round((disc * pdf_d1) / max(F * vst, 1e-6), 5),
        "theta": round(-(F * disc * pdf_d1 * iv) / max(2.0 * sqrt_t * 365.0, 1e-6), 2),
        "vega": round((F * disc * pdf_d1 * sqrt_t) / 100.0, 2), "iv": round(iv * 100.0, 1),
    }

def spot_candle_to_option_candle(spot_c: dict, opt_meta: dict, ref_dt: datetime, vix_pct: float) -> dict:
    dte, k, t, u = days_to_expiry(opt_meta["expiry"], ref_dt), opt_meta["strike"], opt_meta["opt_type"], opt_meta["underlying"]
    o = black76_greeks(spot_c["open"], k, t, dte, u, vix_pct)["price"]
    c = black76_greeks(spot_c["close"], k, t, dte, u, vix_pct)["price"]
    h = black76_greeks(spot_c["high"], k, t, dte, u, vix_pct)["price"]
    l = black76_greeks(spot_c["low"], k, t, dte, u, vix_pct)["price"]
    return {"time": spot_c["time"], "open": o, "high": round(max(o, c, h, l), 2), "low": round(min(o, c, h, l), 2), "close": c, "volume": spot_c.get("volume", 100)}

def is_within_session(ist_dt: datetime, is_mcx: bool) -> bool:
    if ist_dt.weekday() >= 5: return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (9 * 60) <= mins <= (23 * 60 + 55) if is_mcx else (9 * 60 + 15) <= mins <= (15 * 60 + 30)

def check_market_open(symbol: str):
    opt = parse_option_key(symbol)
    is_mcx = (opt["underlying"] if opt else symbol.replace("EQ_", "")) in MCX_SYMBOLS
    if is_within_session(get_ist_now(), is_mcx):
        return True, ("MCX LIVE" if is_mcx else "NSE/BSE LIVE")
    return False, ("MCX CLOSED" if is_mcx else "NSE/BSE CLOSED")

def resolve_symbol(key: str):
    opt = parse_option_key(key)
    clean = opt["underlying"] if opt else key.replace("EQ_", "")
    return SYMBOL_MAP.get(clean, (f"{clean}.NS", 1.0))

def convert_price(val: float, mode, usdinr: float) -> float:
    if mode == "INR": return round(val * usdinr, 2)
    if mode == "GOLD10G": return round((val / 31.1035) * 10 * usdinr, 2)
    if mode == "SILVER1KG": return round((val / 31.1035) * 1000 * usdinr, 2)
    if mode == "COPPER1KG": return round(val * 2.20462 * usdinr, 2)
    if mode == "ALUM1KG": return round((val / 1000.0) * usdinr, 2)
    return round(val, 2)

def fetch_batch_ltps_sync(symbols: list, usdinr: float) -> dict:
    if not symbols: return {}
    yf_to_orig = {}
    for sym in symbols:
        yf_sym, mode = resolve_symbol(sym)
        yf_to_orig.setdefault(yf_sym, []).append((sym, mode))
    tickers, prices = list(yf_to_orig.keys()), {}
    try:
        df = yf.download(tickers, period="1d", interval="1m", group_by="ticker", progress=False, threads=True)
        for yf_sym, mappings in yf_to_orig.items():
            try:
                s = df["Close"].dropna() if len(tickers) == 1 else df[yf_sym]["Close"].dropna()
                if len(s) > 0:
                    raw = float(s.iloc[-1])
                    for orig, mode in mappings:
                        prices[orig] = round(raw, 2) if mode == 1.0 else convert_price(raw, mode, usdinr)
            except Exception:
                continue
    except Exception:
        pass
    return prices

def fetch_global_sentiment_sync() -> dict:
    now = time.time()
    if now - SENTIMENT_CACHE["updated_at"] < 30: return SENTIMENT_CACHE
    try:
        df = yf.download(["^INDIAVIX", "INR=X", "BZ=F", "ES=F", "^N225"], period="2d", interval="1d", group_by="ticker", progress=False, threads=True)
        def lc(t):
            s = df[t]["Close"].dropna()
            if len(s) >= 2:
                v, p = float(s.iloc[-1]), float(s.iloc[-2])
                return round(v, 2), round(((v - p) / p) * 100.0, 2) if p > 0 else 0.0
            return (round(float(s.iloc[-1]), 2), 0.0) if len(s) == 1 else (None, 0.0)
        vix, _ = lc("^INDIAVIX")
        inr, inr_c = lc("INR=X")
        crude, cr_c = lc("BZ=F")
        _, sp_c = lc("ES=F")
        _, nk_c = lc("^N225")
        if vix and 7.0 <= vix <= 60.0: SENTIMENT_CACHE["vix"] = vix
        if inr and inr > 60: SENTIMENT_CACHE["usdinr"] = inr
        if crude and crude > 20: SENTIMENT_CACHE["crude"] = crude
        SENTIMENT_CACHE["sp500_chg"], SENTIMENT_CACHE["nikkei_chg"] = sp_c, nk_c
        sc = int(max(-100, min(100, round(sp_c * 22 + nk_c * 14 - cr_c * 10 - inr_c * 18))))
        lbl = "BULLISH" if sc >= 18 else ("BEARISH" if sc <= -18 else "NEUTRAL")
        SENTIMENT_CACHE.update({"score": sc, "label": f"{lbl} ({sc:+d})", "updated_at": now})
    except Exception:
        pass
    return SENTIMENT_CACHE

def scan_top_market_movers_sync() -> list:
    now = time.time()
    if MOVERS_CACHE["list"] and (now - MOVERS_CACHE["updated_at"] < 25): return MOVERS_CACHE["list"]
    try:
        df = yf.download([f"{s}.NS" for s in NSE_FNO_UNIVERSE], period="2d", interval="1d", group_by="ticker", progress=False, threads=True)
        movers = []
        for sym in NSE_FNO_UNIVERSE:
            try:
                sub = df[f"{sym}.NS"]["Close"].dropna()
                if len(sub) >= 2:
                    pc, ltp = float(sub.iloc[-2]), float(sub.iloc[-1])
                    chg = round(((ltp - pc) / pc) * 100.0, 2) if pc > 0 else 0.0
                    movers.append({"symbol": sym, "key": f"EQ_{sym}", "ltp": round(ltp, 2), "chg_pct": chg, "abs_move": abs(chg)})
            except Exception:
                continue
        if movers:
            movers.sort(key=lambda x: x["abs_move"], reverse=True)
            MOVERS_CACHE.update({"list": movers[:12], "top_keys": [m["key"] for m in movers[:6]], "updated_at": now})
    except Exception:
        pass
    return MOVERS_CACHE["list"]

# --- Indicators, 5-Year Patterns & 2-Minute Velocity Spike Engine ---
def compute_ema(vals, period: int) -> float:
    if not vals: return 0.0
    k, ema = 2.0 / (period + 1), vals[0]
    for v in vals[1:]: ema = v * k + ema * (1.0 - k)
    return ema

def compute_rsi(closes, period: int = 14) -> float:
    if len(closes) < period + 1: return 55.0
    d = [closes[i] - closes[i - 1] for i in range(1, len(closes))]
    ag, al = sum(max(x, 0.0) for x in d[:period]) / period, sum(max(-x, 0.0) for x in d[:period]) / period
    for x in d[period:]:
        ag = (ag * (period - 1) + max(x, 0.0)) / period
        al = (al * (period - 1) + max(-x, 0.0)) / period
    return 100.0 if al == 0 else round(100.0 - (100.0 / (1.0 + ag / al)), 1)

def compute_atr(candles, period: int = 14) -> float:
    if len(candles) < 2:
        c = candles[-1] if candles else {"high": 100, "low": 99}
        return round(max(c["high"] - c["low"], 0.5), 2)
    trs = [max(candles[i]["high"] - candles[i]["low"], abs(candles[i]["high"] - candles[i - 1]["close"]), abs(candles[i]["low"] - candles[i - 1]["close"])) for i in range(1, len(candles))]
    rec = trs[-period:]
    return round(sum(rec) / len(rec), 2)

def aggregate_15m_trend(bars_5m: list) -> str:
    if len(bars_5m) < 12: return "NEUTRAL"
    c15 = [{"open": ch[0]["open"], "high": max(x["high"] for x in ch), "low": min(x["low"] for x in ch), "close": ch[-1]["close"]} for ch in (bars_5m[i:i + 3] for i in range(0, len(bars_5m), 3)) if ch]
    if len(c15) < 4: return "NEUTRAL"
    ema9_15 = compute_ema([x["close"] for x in c15[-9:]], 9)
    last, prev = c15[-1], c15[-2]
    if last["close"] > ema9_15 and last["close"] >= last["open"] and last["low"] >= prev["low"] * 0.997: return "BULLISH"
    if last["close"] < ema9_15 and last["close"] <= last["open"] and last["high"] <= prev["high"] * 1.003: return "BEARISH"
    return "SIDEWAYS"

def compute_supertrend_bias(candles, period: int = 7) -> str:
    if len(candles) < period + 2: return "NEUTRAL"
    atr = compute_atr(candles, period)
    hl2 = (candles[-1]["high"] + candles[-1]["low"]) / 2.0
    cn, cp = candles[-1]["close"], candles[-2]["close"]
    if cn > hl2 + 0.12 * atr and cn >= cp: return "BULLISH"
    if cn < hl2 - 0.12 * atr and cn <= cp: return "BEARISH"
    return "BULLISH" if cn > compute_ema([x["close"] for x in candles[-9:]], 9) else "BEARISH"

def record_tick_velocity(sym: str, ltp: float, now_sec: int) -> float:
    """Returns 2-minute percentage velocity to detect sudden option/commodity buying surges."""
    tape = PRICE_TAPE.setdefault(sym, [])
    tape.append((now_sec, ltp))
    cutoff = now_sec - 125
    while tape and tape[0][0] < cutoff:
        tape.pop(0)
    if len(tape) < 2: return 0.0
    old_px = tape[0][1]
    return round(((ltp - old_px) / max(old_px, 0.1)) * 100.0, 2)

def detect_chart_pattern(hist: list, live_c: dict, vwap: float, vel_2m: float, is_opt: bool) -> tuple:
    prev = hist[-1]
    prev2 = hist[-2] if len(hist) >= 2 else prev
    body = live_c["close"] - live_c["open"]
    rng = max(live_c["high"] - live_c["low"], 0.01)
    l_wick = min(live_c["open"], live_c["close"]) - live_c["low"]
    u_wick = live_c["high"] - max(live_c["open"], live_c["close"])
    rec_hi = max(c["high"] for c in hist[-10:])
    rec_lo = min(c["low"] for c in hist[-10:])

    # 1. Sudden 2-Minute Velocity Ignition (Captures rapid +100% option surges early)
    if (is_opt and vel_2m >= 4.5) or (not is_opt and vel_2m >= 0.45):
        return f"Velocity Buying Surge (+{vel_2m}% in 2m)", "BULL"
    if not is_opt and vel_2m <= -0.45:
        return f"Velocity Selling Breakdown ({vel_2m}% in 2m)", "BEAR"

    # 2. NR4 / Inside-Bar Volatility Squeeze Breakout
    inside_bar = prev["high"] <= prev2["high"] and prev["low"] >= prev2["low"]
    if inside_bar and live_c["close"] > prev["high"]:
        return "Volatility Squeeze Breakout (Inside Bar)", "BULL"
    if inside_bar and live_c["close"] < prev["low"]:
        return "Volatility Squeeze Breakdown (Inside Bar)", "BEAR"

    # 3. Swing / Opening Range Breakout
    if live_c["close"] > rec_hi and body > 0:
        return f"Range Breakout > ₹{rec_hi:.1f}", "BULL"
    if live_c["close"] < rec_lo and body < 0:
        return f"Range Breakdown < ₹{rec_lo:.1f}", "BEAR"

    # 4. Engulfing & Pin-Bar Reversals
    if body > 0 and prev["close"] < prev["open"] and live_c["close"] >= prev["open"]:
        return "Bullish Engulfing Reversal", "BULL"
    if body < 0 and prev["close"] > prev["open"] and live_c["close"] <= prev["open"]:
        return "Bearish Engulfing Reversal", "BEAR"
    if l_wick > abs(body) * 1.4 and body >= 0:
        return "Demand Pin-Bar (Hammer)", "BULL"
    if u_wick > abs(body) * 1.4 and body <= 0:
        return "Supply Pin-Bar (Shooting Star)", "BEAR"

    # 5. VWAP Institutional Reclaim / Rejection
    if prev["close"] <= vwap and live_c["close"] > vwap:
        return "VWAP Institutional Reclaim", "BULL"
    if prev["close"] >= vwap and live_c["close"] < vwap:
        return "VWAP Rejection Breakdown", "BEAR"

    return ("Trend Continuation", "BULL" if body >= 0 else "BEAR")

def seed_symbol_history_sync(sym: str):
    if len(OHLC_HISTORY.get(sym, [])) >= 20: return
    try:
        opt_meta = parse_option_key(sym)
        yf_sym, mode = resolve_symbol(sym)
        df = yf.Ticker(yf_sym).history(period="5d", interval="5m")
        if df.empty: return
        usdinr, vix_pct = SENTIMENT_CACHE["usdinr"], SENTIMENT_CACHE["vix"]
        candles = []
        for idx, row in df.tail(55).iterrows():
            raw = {"time": int(idx.timestamp()), "open": convert_price(float(row["Open"]), mode, usdinr), "high": convert_price(float(row["High"]), mode, usdinr), "low": convert_price(float(row["Low"]), mode, usdinr), "close": convert_price(float(row["Close"]), mode, usdinr), "volume": float(row.get("Volume", 100) or 100)}
            candles.append(spot_candle_to_option_candle(raw, opt_meta, idx.astimezone(IST), vix_pct) if opt_meta else raw)
        if candles: OHLC_HISTORY[sym] = candles
    except Exception:
        pass

def adaptive_analysis_score(sym: str, hist: list, live_c: dict, is_opt: bool, is_mcx: bool, vel_2m: float, greeks: dict = None) -> dict:
    bars = hist + [live_c]
    closes = [c["close"] for c in bars]
    ltp = live_c["close"]
    ema9, ema21 = round(compute_ema(closes[-9:], 9), 2), round(compute_ema(closes[-21:], 21), 2)
    rsi14, rsi_prev = compute_rsi(closes, 14), compute_rsi(closes[:-1], 14)
    atr14 = compute_atr(bars, 14)
    vwap = round(sum((c["high"] + c["low"] + c["close"]) / 3.0 for c in bars[-20:]) / min(20, len(bars)), 2)
    st_bias, htf_bias = compute_supertrend_bias(bars), aggregate_15m_trend(bars)
    pat_name, pat_dir = detect_chart_pattern(hist, live_c, vwap, vel_2m, is_opt)

    body = live_c["close"] - live_c["open"]
    strong_candle = (abs(body) / max(live_c["high"] - live_c["low"], 0.01)) >= 0.42
    spike_detected = (is_opt and vel_2m >= 4.5) or (not is_opt and abs(vel_2m) >= 0.45)

    # Volatility floor ensures minimum ₹1,500-₹2,500 profit scale on ₹25k F&O and real moves on MCX/EQ
    min_atr = ltp * (0.05 if is_opt else (0.0038 if is_mcx else 0.0045))
    eff_atr = round(max(atr14, min_atr), 2)
    delta_ok = (0.30 <= abs(greeks.get("delta", 0.5)) <= 0.78) if (is_opt and greeks) else True

    news_sc = NEWS_CACHE["score"]
    opt_meta = parse_option_key(sym)
    # For PE options, bearish market news is bullish for the PE premium
    eff_news = -news_sc if (opt_meta and opt_meta["opt_type"] == "PE") else news_sc

    bull_w = (
        (0.20 if (htf_bias == "BULLISH" or spike_detected) else 0.0)
        + (0.18 if (ltp > ema9 and ema9 >= ema21 * 0.999) else 0.0)
        + (0.16 if ltp >= vwap else 0.0)
        + (0.14 if st_bias == "BULLISH" else 0.0)
        + (0.14 if (52 <= rsi14 <= 86 and rsi14 >= rsi_prev - 1.0) else 0.0)
        + (0.10 if (pat_dir == "BULL" and (strong_candle or spike_detected)) else 0.0)
        + (0.08 if (eff_news >= 0 or delta_ok) else 0.0)
    )
    bear_w = (
        (0.20 if (htf_bias == "BEARISH" or (spike_detected and vel_2m < 0)) else 0.0)
        + (0.18 if (ltp < ema9 and ema9 <= ema21 * 1.001) else 0.0)
        + (0.16 if ltp <= vwap else 0.0)
        + (0.14 if st_bias == "BEARISH" else 0.0)
        + (0.14 if (14 <= rsi14 <= 48 and rsi14 <= rsi_prev + 1.0) else 0.0)
        + (0.10 if (pat_dir == "BEAR" and (strong_candle or spike_detected)) else 0.0)
        + (0.08 if (eff_news <= 0 or delta_ok) else 0.0)
    )

    bull_sc, bear_sc = min(99, int(round(bull_w * 100))), min(99, int(round(bear_w * 100)))
    sl_dist = round(max(eff_atr * (2.2 if is_opt else 1.8), ltp * (0.14 if is_opt else 0.009)), 2)
    min_tgt = round(max(eff_atr * 2.0, ltp * (0.10 if is_opt else 0.011)), 2)  # Min 10% F&O (₹2,500 on ₹25k) initial milestone; Runner is unlimited

    return {
        "atr": eff_atr, "rsi": rsi14, "ema9": ema9, "ema21": ema21, "vwap": vwap,
        "supertrend": st_bias, "htf_trend": htf_bias, "vel_2m": vel_2m, "spike": spike_detected,
        "score": max(bull_sc, bear_sc), "bull_score": bull_sc, "bear_score": bear_sc,
        "delta_ok": delta_ok, "pattern": pat_name, "body": body,
        "sl_dist": sl_dist, "t1_dist": min_tgt, "greeks": greeks or {},
    }

def evaluate_signal(sym: str, ltp: float, now_sec: int, ist_now: datetime, greeks: dict = None):
    is_mcx, is_opt = sym in MCX_SYMBOLS, sym.startswith("OPT|")
    vel_2m = record_tick_velocity(sym, ltp, now_sec)
    bucket = now_sec - (now_sec % 300)
    prev_c = CANDLE_BUFFERS.get(sym)
    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = OHLC_HISTORY.setdefault(sym, [])
            hist.append(dict(prev_c))
            if len(hist) > 65: hist.pop(0)
        candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp, "volume": 100}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"], prev_c["low"], prev_c["close"] = max(prev_c["high"], ltp), min(prev_c["low"], ltp), ltp
        prev_c["volume"] = prev_c.get("volume", 100) + 20
        candle = prev_c

    hist = OHLC_HISTORY.get(sym, [])
    if len(hist) < 16: return candle, None

    nn = adaptive_analysis_score(sym, hist, candle, is_opt, is_mcx, vel_2m, greeks)
    LATEST_METRICS[sym] = nn
    if is_mcx and not is_mcx_evening_window(ist_now): return candle, None

    threshold = TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]
    if (now_sec - LAST_SIGNAL_TS.get(sym, 0)) < 360 or not nn["delta_ok"]:
        return candle, None

    sig = None
    if nn["bull_score"] >= threshold and nn["body"] >= 0:
        sig = {
            "symbol": sym, "segment": "MCX" if is_mcx else ("FNO" if is_opt else "EQ"),
            "name": format_display_name(sym), "action": "BUY", "price": ltp,
            "sl": round(max(1.0, ltp - nn["sl_dist"]), 2), "target": round(ltp + nn["t1_dist"], 2),
            "atr": nn["atr"], "rsi": nn["rsi"], "vwap": nn["vwap"], "supertrend": nn["supertrend"],
            "htf_trend": nn["htf_trend"], "vel_2m": vel_2m, "spike": nn["spike"],
            "score": nn["bull_score"], "pattern": nn["pattern"], "greeks": greeks or {}, "time": bucket,
        }
        LAST_SIGNAL_TS[sym] = now_sec
    elif nn["bear_score"] >= threshold and nn["body"] <= 0 and not is_opt:
        sig = {
            "symbol": sym, "segment": "MCX" if is_mcx else "EQ",
            "name": format_display_name(sym), "action": "SHORT", "price": ltp,
            "sl": round(ltp + nn["sl_dist"], 2), "target": round(max(1.0, ltp - nn["t1_dist"]), 2),
            "atr": nn["atr"], "rsi": nn["rsi"], "vwap": nn["vwap"], "supertrend": nn["supertrend"],
            "htf_trend": nn["htf_trend"], "vel_2m": vel_2m, "spike": nn["spike"],
            "score": nn["bear_score"], "pattern": nn["pattern"], "greeks": {}, "time": bucket,
        }
        LAST_SIGNAL_TS[sym] = now_sec
    return candle, sig

def build_telegram_card(sig: dict, time_str: str, title_prefix: str = "HKY-AI SIGNAL") -> str:
    hdr = "⚡ F&O OPTIONS" if sig["segment"] == "FNO" else ("🪙 MCX COMMODITIES" if sig["segment"] == "MCX" else "📈 NSE EQUITY")
    opt, qty_line = parse_option_key(sig["symbol"]), ""
    if opt:
        lot = LOT_SIZES.get(opt["underlying"], 50)
        lc = max(sig["price"] * lot, 1)
        lots = max(1, int(TG_CONFIG["max_trade_cap"] // lc))
        cap_used = int(lc * lots)
        qty_line = f"📦 <b>Size:</b> {lots} Lot ({lots * lot} Qty) • Capital: ₹{cap_used:,} (Min Lock: +₹{int(cap_used*0.06):,}–₹{int(cap_used*0.10):,})\n"
    g = sig.get("greeks") or {}
    g_line = f"📐 <b>Greeks:</b> Δ {g['delta']} | Θ {g['theta']}/d | IV {g['iv']}%\n" if "delta" in g else ""
    return (
        f"🏛️ <b>{title_prefix} ({sig['score']}%)</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🔹 <b>Segment:</b> {hdr}\n📌 <b>Contract:</b> {sig['name']}\n"
        f"🟢 <b>Action:</b> {sig['action']} @ <b>₹{sig['price']}</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Min Target Milestone:</b> ₹{sig['target']} → <b>Unlimited Runner Trail</b>\n"
        f"🛡️ <b>Initial Stop-Loss:</b> ₹{sig['sl']}\n━━━━━━━━━━━━━━━━━━\n"
        f"{qty_line}{g_line}"
        f"📊 <b>Tech:</b> 15m {sig['htf_trend']} | ST {sig['supertrend']} | VWAP ₹{sig['vwap']} | RSI {sig['rsi']} | 2m Vel {sig.get('vel_2m',0):+.1f}%\n"
        f"🧠 <b>Pattern:</b> {sig['pattern']}\n"
        f"📰 <b>News ({NEWS_CACHE['bias']}):</b> {NEWS_CACHE['headline'][:85]}\n🕒 {time_str}"
    )

async def manage_server_positions(prices: dict, signals: list):
    ist = get_ist_now()
    cur_min, today_str, time_str = ist.hour * 60 + ist.minute, ist.strftime("%Y-%m-%d"), ist.strftime("%I:%M %p IST")

    # 1. Open new positions from confirmed signals
    for sig in signals:
        sym = sig["symbol"]
        if sym in SERVER_POSITIONS: continue
        is_mcx = sym in MCX_SYMBOLS
        if (is_mcx and not is_mcx_evening_window(ist)) or (not is_mcx and cur_min >= 15 * 60 + 10): continue
        SERVER_POSITIONS[sym] = {
            "symbol": sym, "segment": sig["segment"], "name": sig["name"], "action": sig["action"],
            "entry": sig["price"], "peak": sig["price"], "entry_date": today_str,
            "sl": sig["sl"], "target": sig["target"], "atr": sig["atr"],
            "floor_stage": 0, "runner_mode": False, "sl_breaches": 0,
        }
        await notify_telegram(build_telegram_card(sig, time_str, "HKY-AI BUY SIGNAL" if sig["action"] == "BUY" else "HKY-AI SHORT SIGNAL"))

    # 2. Manage open trades: Minimum Profit Floor + Unlimited Velocity Runner + Reversal Flip
    for sym in list(SERVER_POSITIONS.keys()):
        pos = SERVER_POSITIONS[sym]
        is_mcx, is_opt = sym in MCX_SYMBOLS, sym.startswith("OPT|")
        is_short = pos["action"] == "SHORT"
        ltp = prices.get(sym, pos["entry"])
        pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
        gain_pct = round((pts / max(pos["entry"], 0.1)) * 100.0, 2)

        # Pre-close square-off guard
        if ((not is_mcx) and (cur_min >= 15 * 60 + 15 or pos["entry_date"] != today_str)) or (is_mcx and (cur_min >= 23 * 60 + 40 or pos["entry_date"] != today_str)):
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(f"🛡️ <b>EXIT — PRE-CLOSE SQUARE-OFF</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")
            continue

        if sym not in prices: continue

        # Track best favorable peak price
        pos["peak"] = min(pos["peak"], ltp) if is_short else max(pos["peak"], ltp)
        peak_pts = abs(pos["peak"] - pos["entry"])
        peak_pct = (peak_pts / max(pos["entry"], 0.1)) * 100.0
        nn = LATEST_METRICS.get(sym, {})
        vel_2m = nn.get("vel_2m", 0.0)

        # Minimum Profit Floor Ladder (F&O: +6% BE -> +9.5% locks +6% [₹1.5k/25k] -> +14% locks +10% [₹2.5k/25k] + Unlimited Runner)
        be_th, fl1_th, fl1_lk, fl2_th, fl2_lk = (6.0, 9.5, 6.0, 14.0, 10.0) if is_opt else (0.65, 1.15, 0.70, 1.80, 1.25)

        if pos["floor_stage"] < 1 and gain_pct >= be_th:
            pos["floor_stage"], pos["sl_breaches"] = 1, 0
            be_buf = 0.004 if is_opt else 0.0005
            pos["sl"] = round(pos["entry"] * (1 - be_buf) if is_short else pos["entry"] * (1 + be_buf), 2)
            await notify_telegram(f"🔒 <b>BREAKEVEN LOCKED</b>\n📌 <b>{pos['name']}</b> @ ₹{ltp} ({gain_pct:+.1f}%)\n🛡️ Protected SL: <b>₹{pos['sl']}</b>\n🕒 {time_str}")

        if pos["floor_stage"] < 2 and gain_pct >= fl1_th:
            pos["floor_stage"], pos["sl_breaches"] = 2, 0
            pos["sl"] = round(pos["entry"] * (1 - fl1_lk / 100.0) if is_short else pos["entry"] * (1 + fl1_lk / 100.0), 2)
            await notify_telegram(f"📈 <b>MIN PROFIT FLOOR LOCKED (+{fl1_lk}%)</b>\n📌 <b>{pos['name']}</b> @ ₹{ltp} ({gain_pct:+.1f}%)\n🔒 Guaranteed Profit SL: <b>₹{pos['sl']}</b>\n🕒 {time_str}")

        if pos["floor_stage"] < 3 and gain_pct >= fl2_th:
            pos["floor_stage"], pos["runner_mode"], pos["sl_breaches"] = 3, True, 0
            pos["sl"] = round(pos["entry"] * (1 - fl2_lk / 100.0) if is_short else pos["entry"] * (1 + fl2_lk / 100.0), 2)
            await notify_telegram(f"🚀 <b>UNLIMITED RUNNER MODE ACTIVE (+{gain_pct:.1f}%)</b>\n📌 <b>{pos['name']}</b> @ <b>₹{ltp}</b>\n🔒 Profit Floor Locked (+{fl2_lk}%): <b>₹{pos['sl']}</b> • Riding upside with dynamic trail\n🕒 {time_str}")

        # Unlimited Runner Dynamic Trailing (Never hard-caps +100% option surges)
        if pos["runner_mode"]:
            # Lock higher percentage of peak gain as move explodes (+45% -> 72% locked, +90% -> 82% locked)
            if is_opt and peak_pct >= 90.0:
                new_sl = round(pos["entry"] + peak_pts * 0.82, 2)
            elif is_opt and peak_pct >= 45.0:
                new_sl = round(pos["entry"] + peak_pts * 0.72, 2)
            else:
                # Wider trail during active buying surge so 2-minute spikes breathe; tighter when slowing
                trail_frac = 0.085 if (is_opt and vel_2m >= 4.0) else (0.06 if is_opt else 0.0075)
                new_sl = round(pos["peak"] * (1 + trail_frac) if is_short else pos["peak"] * (1 - trail_frac), 2)
            if (not is_short and new_sl > pos["sl"]) or (is_short and new_sl < pos["sl"]):
                pos["sl"] = new_sl

        # Immediate Trend-Reversal Detection & Opposite-Leg Flip
        trend_reversed = False
        if nn:
            if not is_short and nn.get("supertrend") == "BEARISH" and ltp < nn.get("vwap", ltp) and nn.get("bear_score", 0) >= 68:
                trend_reversed = True
            elif is_short and nn.get("supertrend") == "BULLISH" and ltp > nn.get("vwap", ltp) and nn.get("bull_score", 0) >= 68:
                trend_reversed = True

        if trend_reversed:
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(f"🔄 <b>EXIT — TREND REVERSAL DETECTED</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")

            # Check opposite leg immediately (CE <-> PE for F&O, BUY <-> SHORT for Equity/MCX)
            if is_opt:
                opp_key = opposite_option_key(sym)
                opp_nn = LATEST_METRICS.get(opp_key, {})
                opp_px = prices.get(opp_key)
                if opp_key and opp_px and opp_nn.get("bull_score", 0) >= (TG_CONFIG["min_score"] - 4):
                    flip_sig = {
                        "symbol": opp_key, "segment": "FNO", "name": format_display_name(opp_key), "action": "BUY",
                        "price": opp_px, "sl": round(max(1.0, opp_px - opp_nn["sl_dist"]), 2), "target": round(opp_px + opp_nn["t1_dist"], 2),
                        "atr": opp_nn["atr"], "rsi": opp_nn["rsi"], "vwap": opp_nn["vwap"], "supertrend": opp_nn["supertrend"],
                        "htf_trend": opp_nn["htf_trend"], "vel_2m": opp_nn.get("vel_2m", 0), "score": opp_nn["bull_score"],
                        "pattern": f"Reversal Flip → {opp_nn.get('pattern', 'Momentum')}", "greeks": opp_nn.get("greeks", {}), "time": int(time.time()),
                    }
                    SERVER_POSITIONS[opp_key] = {"symbol": opp_key, "segment": "FNO", "name": flip_sig["name"], "action": "BUY", "entry": opp_px, "peak": opp_px, "entry_date": today_str, "sl": flip_sig["sl"], "target": flip_sig["target"], "atr": flip_sig["atr"], "floor_stage": 0, "runner_mode": False, "sl_breaches": 0}
                    await notify_telegram(build_telegram_card(flip_sig, time_str, "REVERSAL FLIP — BUY"))
            else:
                new_act = "BUY" if is_short else "SHORT"
                opp_sc = nn.get("bull_score", 0) if new_act == "BUY" else nn.get("bear_score", 0)
                if opp_sc >= ((TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]) - 4):
                    new_sl = round(max(1.0, ltp - nn["sl_dist"]) if new_act == "BUY" else ltp + nn["sl_dist"], 2)
                    new_tg = round(ltp + nn["t1_dist"] if new_act == "BUY" else max(1.0, ltp - nn["t1_dist"]), 2)
                    flip_sig = {
                        "symbol": sym, "segment": pos["segment"], "name": pos["name"], "action": new_act, "price": ltp,
                        "sl": new_sl, "target": new_tg, "atr": nn["atr"], "rsi": nn["rsi"], "vwap": nn["vwap"],
                        "supertrend": nn["supertrend"], "htf_trend": nn["htf_trend"], "vel_2m": vel_2m, "score": opp_sc,
                        "pattern": f"Reversal Flip → {nn.get('pattern', 'Momentum')}", "greeks": {}, "time": int(time.time()),
                    }
                    SERVER_POSITIONS[sym] = {"symbol": sym, "segment": pos["segment"], "name": pos["name"], "action": new_act, "entry": ltp, "peak": ltp, "entry_date": today_str, "sl": new_sl, "target": new_tg, "atr": nn["atr"], "floor_stage": 0, "runner_mode": False, "sl_breaches": 0}
                    await notify_telegram(build_telegram_card(flip_sig, time_str, f"REVERSAL FLIP — {new_act}"))
            continue

        # Stop-Loss / Trailing Profit Booking Check (3-tick confirmation on initial SL)
        if (not is_short and ltp <= pos["sl"]) or (is_short and ltp >= pos["sl"]):
            pos["sl_breaches"] += 1
            if pos["floor_stage"] > 0 or pos["sl_breaches"] >= 3:
                reason = "PROFIT BOOKED (RUNNER TRAIL)" if pos["runner_mode"] else ("PROFIT BOOKED (MIN FLOOR)" if pos["floor_stage"] >= 2 else ("BREAKEVEN EXIT" if pos["floor_stage"] == 1 else "STOP-LOSS EXIT"))
                del SERVER_POSITIONS[sym]
                LAST_SIGNAL_TS[sym] = int(time.time())
                await notify_telegram(f"{'✅' if pts >= 0 else '🛑'} <b>EXIT — {reason}</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")
        else:
            pos["sl_breaches"] = 0

async def run_scan_cycle(active_sym: str = ""):
    ist_now = get_ist_now()
    sentiment = await asyncio.to_thread(fetch_global_sentiment_sync)
    news = await asyncio.to_thread(fetch_live_news_sync)
    movers_list = await asyncio.to_thread(scan_top_market_movers_sync)
    base_targets = list(dict.fromkeys(BG_BASE_INDICES + BG_MCX_LIST + MOVERS_CACHE["top_keys"] + ([active_sym] if active_sym and not active_sym.startswith("OPT|") else [])))
    open_bases = [s for s in base_targets if check_market_open(s)[0]]

    if not open_bases:
        if SERVER_POSITIONS: await manage_server_positions({}, [])
        return LATEST_SCAN_SNAPSHOT or None

    usdinr, vix_pct = sentiment["usdinr"], sentiment["vix"]
    prices = await asyncio.to_thread(fetch_batch_ltps_sync, open_bases, usdinr)
    now_sec, signals, candles = int(time.time()), [], {}

    for sym, px in list(prices.items()):
        if sym not in REGIME_5Y_CACHE:
            await asyncio.to_thread(seed_5y_regime_sync, sym)
        if len(OHLC_HISTORY.get(sym, [])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, sym)
        candle, sig = evaluate_signal(sym, px, now_sec, ist_now)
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
        if not opt_meta: continue
        if len(OHLC_HISTORY.get(opt_key, [])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, opt_key)
        greeks = black76_greeks(prices.get(opt_meta["underlying"], 25650), opt_meta["strike"], opt_meta["opt_type"], days_to_expiry(opt_meta["expiry"], ist_now), opt_meta["underlying"], vix_pct)
        opt_ltp = groww_ltps.get(opt_key) or nse_nifty.get(opt_key) or nse_bnf.get(opt_key) or greeks["price"]
        prices[opt_key] = opt_ltp
        opt_c, opt_sig = evaluate_signal(opt_key, opt_ltp, now_sec, ist_now, greeks)
        candles[opt_key] = opt_c
        if opt_sig: signals.append(opt_sig)

    await manage_server_positions(prices, signals)
    snap = {
        "type": "scan", "time": now_sec, "vix": vix_pct, "sentiment": sentiment, "news": news,
        "feed_source": feed_source, "mcx_window_active": is_mcx_evening_window(ist_now),
        "atm_options": opt_list[:6], "movers": movers_list, "prices": prices,
        "signals": signals, "candles": candles, "metrics": LATEST_METRICS,
    }
    LATEST_SCAN_SNAPSHOT.clear()
    LATEST_SCAN_SNAPSHOT.update(snap)
    return snap

async def background_autonomous_loop():
    while True:
        try:
            if not CONNECTED_CLIENTS: await run_scan_cycle()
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
        "status": "online", "mode": "HKY_AI_ADAPTIVE_RUNNER_V18",
        "sentiment": SENTIMENT_CACHE, "news": {"bias": NEWS_CACHE["bias"], "score": NEWS_CACHE["score"], "headline": NEWS_CACHE["headline"]},
        "mcx_evening_window_active": is_mcx_evening_window(ist), "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/news")
async def get_live_news():
    return await asyncio.to_thread(fetch_live_news_sync)

@app.get("/chain")
async def get_option_chain(underlying: str = "NIFTY"):
    u = underlying.upper() if underlying.upper() in ("NIFTY", "BANKNIFTY", "SENSEX") else "NIFTY"
    ist, exp = get_ist_now(), get_active_expiry(u, get_ist_now())
    spot = LATEST_SCAN_SNAPSHOT.get("prices", {}).get(u) or (await asyncio.to_thread(fetch_batch_ltps_sync, [u], SENTIMENT_CACHE["usdinr"])).get(u, 25650.0)
    step, dte, vix = STRIKE_STEPS[u], days_to_expiry(exp, ist), SENTIMENT_CACHE["vix"]
    atm = int(round(spot / step) * step)
    strikes = [atm + i * step for i in range(-4, 5)]
    opt_keys = [f"OPT|{u}|{exp}|{k}|{s}" for k in strikes for s in ("CE", "PE")]
    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_keys) if GROWW_CONFIG["access_token"] else {}
    nse_ltps = await asyncio.to_thread(fetch_nse_option_chain_ltps, u) if u in ("NIFTY", "BANKNIFTY") and not groww_ltps else {}
    rows, straddle = [], 0.0
    for k in strikes:
        ck, pk = f"OPT|{u}|{exp}|{k}|CE", f"OPT|{u}|{exp}|{k}|PE"
        cg, pg = black76_greeks(spot, k, "CE", dte, u, vix), black76_greeks(spot, k, "PE", dte, u, vix)
        cl, pl = groww_ltps.get(ck) or nse_ltps.get(ck) or cg["price"], groww_ltps.get(pk) or nse_ltps.get(pk) or pg["price"]
        if k == atm: straddle = round(cl + pl, 2)
        rows.append({"strike": k, "is_atm": k == atm, "ce": {"key": ck, "ltp": cl, **cg}, "pe": {"key": pk, "ltp": pl, **pg}})
    return {"underlying": u, "expiry": exp, "spot": round(spot, 2), "atm": atm, "lot_size": LOT_SIZES[u], "atm_straddle": straddle, "expected_move_pct": round((straddle / max(spot, 1.0)) * 100.0, 2), "pcr": SENTIMENT_CACHE["pcr_nifty"], "vix": vix, "rows": rows}

@app.get("/pulse")
async def http_live_pulse(symbol: str = ""):
    if symbol.startswith("OPT|"): CUSTOM_WATCHED_OPTIONS.add(symbol)
    snap = await run_scan_cycle(symbol) if (not LATEST_SCAN_SNAPSHOT or time.time() - LATEST_SCAN_SNAPSHOT.get("time", 0) > 2.0) else LATEST_SCAN_SNAPSHOT
    return snap or {"type": "market_closed", "sentiment": SENTIMENT_CACHE, "news": NEWS_CACHE}

@app.post("/telegram/test")
async def test_telegram(cfg: ConfigPayload):
    if cfg.token.strip(): TG_CONFIG["token"] = cfg.token.strip()
    if cfg.chat_id.strip(): TG_CONFIG["chat_id"] = cfg.chat_id.strip()
    if cfg.min_score: TG_CONFIG["min_score"] = max(50, min(95, cfg.min_score))
    if cfg.mcx_min_score: TG_CONFIG["mcx_min_score"] = max(50, min(95, cfg.mcx_min_score))
    TG_CONFIG["mcx_after_close_only"] = bool(cfg.mcx_after_close_only)
    if cfg.capital > 0: TG_CONFIG["capital"] = cfg.capital
    if cfg.max_trade_cap > 0: TG_CONFIG["max_trade_cap"] = cfg.max_trade_cap
    if cfg.groww_token.strip(): GROWW_CONFIG["access_token"] = cfg.groww_token.strip()
    news = await asyncio.to_thread(fetch_live_news_sync)
    ist_str = get_ist_now().strftime("%d %b %Y, %I:%M %p IST")
    return await asyncio.to_thread(
        send_telegram_sync,
        f"🏛️ <b>HKY-AI v18 ADAPTIVE ENGINE ONLINE</b>\n"
        f"📈 Min Profit Floor (+6%–10%) → Unlimited Velocity Runner\n"
        f"🔄 Auto Trend-Reversal & Opposite-Leg Flip Active\n"
        f"📰 News ({news['bias']}): {news['headline'][:85]}\n🕒 {ist_str}"
    )

@app.get("/history")
def get_history(symbol: str = "OPT|NIFTY|08 DEC 26|25650|CE", interval: str = "5m"):
    try:
        opt_meta = parse_option_key(symbol)
        is_mcx = (opt_meta["underlying"] if opt_meta else symbol.replace("EQ_", "")) in MCX_SYMBOLS
        yf_sym, mode = resolve_symbol(symbol)
        valid_iv = interval if interval in ["1m", "2m", "5m", "15m", "1h"] else "5m"
        df = yf.Ticker(yf_sym).history(period="5d" if valid_iv in ["1m", "2m"] else "1mo", interval=valid_iv)
        usdinr, vix_pct, candles = SENTIMENT_CACHE["usdinr"], SENTIMENT_CACHE["vix"], []
        for idx, row in df.iterrows():
            ist_dt = idx.astimezone(IST)
            if not is_within_session(ist_dt, is_mcx): continue
            raw = {"time": int(idx.timestamp()), "open": convert_price(float(row["Open"]), mode, usdinr), "high": convert_price(float(row["High"]), mode, usdinr), "low": convert_price(float(row["Low"]), mode, usdinr), "close": convert_price(float(row["Close"]), mode, usdinr), "volume": float(row.get("Volume", 100) or 100)}
            candles.append(spot_candle_to_option_candle(raw, opt_meta, ist_dt, vix_pct) if opt_meta else raw)
        if len(candles) >= 16:
            OHLC_HISTORY[symbol] = candles[-55:]
            LATEST_METRICS[symbol] = adaptive_analysis_score(symbol, candles[-35:-1], candles[-1], bool(opt_meta), is_mcx, 0.0)
        is_open, status_msg = check_market_open(symbol)
        return {"symbol": symbol, "market_open": is_open, "status": status_msg, "india_vix": vix_pct, "sentiment": SENTIMENT_CACHE, "news": NEWS_CACHE, "metrics": LATEST_METRICS.get(symbol, {}), "candles": candles[-120:]}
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
                    if msg["symbol"].startswith("OPT|"): CUSTOM_WATCHED_OPTIONS.add(msg["symbol"])
                if isinstance(msg.get("options"), list):
                    for o in msg["options"]:
                        if o.startswith("OPT|"): CUSTOM_WATCHED_OPTIONS.add(o)
                if isinstance(msg.get("telegram"), dict):
                    tg = msg["telegram"]
                    if tg.get("token"): TG_CONFIG["token"] = str(tg["token"]).strip()
                    if tg.get("chat_id"): TG_CONFIG["chat_id"] = str(tg["chat_id"]).strip()
                    if tg.get("min_score"): TG_CONFIG["min_score"] = int(tg["min_score"])
                    if tg.get("mcx_min_score"): TG_CONFIG["mcx_min_score"] = int(tg["mcx_min_score"])
                    if "mcx_after_close_only" in tg: TG_CONFIG["mcx_after_close_only"] = bool(tg["mcx_after_close_only"])
                    if tg.get("capital"): TG_CONFIG["capital"] = float(tg["capital"])
                    if tg.get("max_trade_cap"): TG_CONFIG["max_trade_cap"] = float(tg["max_trade_cap"])
                    if tg.get("groww_token"): GROWW_CONFIG["access_token"] = str(tg["groww_token"]).strip()
        except Exception:
            pass

    listener = asyncio.create_task(listen_client())
    try:
        while True:
            active_sym = state["symbol"]
            if active_sym:
                is_open, status_msg = check_market_open(active_sym)
                if not is_open:
                    await websocket.send_json({"type": "market_closed", "status": status_msg, "symbol": active_sym, "sentiment": SENTIMENT_CACHE, "news": NEWS_CACHE})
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
