import os
import time
import json
import math
import calendar
import urllib.request
import urllib.parse
import http.cookiejar
import xml.etree.ElementTree as ET
import asyncio
from datetime import datetime, timezone, timedelta, date
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

try:
    import pyotp
except ImportError:
    pyotp = None

app = FastAPI(title="HKY-AI v22 — VIX-Adaptive Neural, Shadow Dry-Run & Auto-Expiry Engine")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
STATE_FILE = "/tmp/hky_ai_v22_state.json"
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDGUINEA", "SILVERMIC", "ALUMINI"}

NSE_FNO_UNIVERSE = [
    "RELIANCE", "TCS", "HDFCBANK", "ICICIBANK", "INFY", "SBIN", "BEL", "HAL",
    "RVNL", "ADANIPORTS", "ADANIENT", "BAJAJ-AUTO", "M&M", "TATAMOTORS", "LT",
    "AXISBANK", "KOTAKBANK", "SUNPHARMA", "POWERGRID", "NTPC", "TATASTEEL",
    "JSWENERGY", "BHEL", "TRENT", "INDIGO", "DLF", "POLYCAB", "PERSISTENT",
    "COFORGE", "TECHM", "ASIANPAINT", "TITAN", "BAJFINANCE", "IRFC", "SWIGGY", "ZOMATO"
]

BG_BASE_INDICES = ["NIFTY", "BANKNIFTY", "SENSEX"]
BG_MCX_LIST = ["CRUDEOILM", "NATGASMINI", "GOLDGUINEA", "SILVERMIC", "ALUMINI"]

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0), "BANKNIFTY": ("^NSEBANK", 1.0), "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"), "NATGASMINI": ("NG=F", "INR"),
    "GOLDGUINEA": ("GC=F", "GOLD8G"), "SILVERMIC": ("SI=F", "SILVER1KG"),
    "ALUMINI": ("ALI=F", "ALUM1KG"),
}

LOT_SIZES = {
    "NIFTY": 65, "BANKNIFTY": 30, "SENSEX": 20, "FINNIFTY": 60, "MIDCPNIFTY": 120,
    "RELIANCE": 500, "TCS": 225, "HDFCBANK": 650, "ICICIBANK": 700, "INFY": 400,
    "SBIN": 750, "BEL": 1425, "HAL": 150, "RVNL": 1925, "ADANIPORTS": 475,
    "ADANIENT": 309, "BAJAJ-AUTO": 75, "M&M": 200, "TATAMOTORS": 550, "LT": 175,
    "AXISBANK": 625, "KOTAKBANK": 400, "SUNPHARMA": 350, "POWERGRID": 1900,
    "NTPC": 1500, "TATASTEEL": 5500, "BHEL": 2625, "TRENT": 100, "INDIGO": 150,
    "DLF": 825, "ASIANPAINT": 250, "TITAN": 175, "BAJFINANCE": 750, "IRFC": 5425,
}
MCX_MARGINS = {"CRUDEOILM": 25000, "NATGASMINI": 14500, "GOLDGUINEA": 11000, "SILVERMIC": 21000, "ALUMINI": 24000}
MCX_MULTIPLIERS = {"CRUDEOILM": 10, "NATGASMINI": 250, "GOLDGUINEA": 1, "SILVERMIC": 1, "ALUMINI": 1000}
STRIKE_STEPS = {"NIFTY": 50, "BANKNIFTY": 100, "SENSEX": 100, "FINNIFTY": 50, "MIDCPNIFTY": 25}

FIXED_ANNUAL_HOLIDAYS = {(1, 26), (5, 1), (8, 15), (10, 2), (12, 25)}
DATED_HOLIDAYS = {
    "2026-12-25", "2027-01-26", "2027-03-08", "2027-03-22", "2027-03-26",
    "2027-04-14", "2027-04-15", "2027-05-01", "2027-08-15", "2027-10-02",
    "2027-10-29", "2027-11-15", "2027-12-25",
}

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "74")),
    "mcx_min_score": int(os.getenv("MCX_CONFLUENCE_SCORE", "72")),
    "mcx_after_close_only": True,
    "capital": float(os.getenv("TRADING_CAPITAL", "100000")),
    "max_trade_cap": float(os.getenv("MAX_TRADE_CAP", "25000")),
    "fno_pct": 50.0, "eq_pct": 25.0, "mcx_pct": 25.0,
    "daily_max_loss": float(os.getenv("DAILY_MAX_LOSS", "3500")),
    "live_orders": os.getenv("GROWW_LIVE_ORDERS", "false").lower() == "true",
}

GROWW_CONFIG = {
    "access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip(),
    "totp_token": os.getenv("GROWW_TOTP_TOKEN", "").strip(),
    "totp_secret": os.getenv("GROWW_TOTP_SECRET", "").strip(),
    "token_minted_date": "",
}

DAILY_RISK = {"date": "", "realized_pnl": 0.0, "shadow_pnl": 0.0, "halted": False, "halt_reason": ""}
CLOSED_AUDIT_LOG = []
LAST_BRIEFING_DATE = ""

SENTIMENT_CACHE = {
    "updated_at": 0.0, "score": 0, "label": "NEUTRAL", "vix": 15.31,
    "usdinr": 93.0, "crude": 95.0, "sp500_chg": 0.0, "nikkei_chg": 0.0, "pcr_nifty": 0.85,
}
NEWS_CACHE = {"updated_at": 0.0, "score": 0, "bias": "NEUTRAL", "headline": "Monitoring live market feeds", "items": []}
LAST_GOOD_PRICES, LAST_FETCH_TS = {}, 0.0
NSE_CHAIN_CACHE, NSE_EXPIRY_CACHE = {}, {}
MOVERS_CACHE = {"updated_at": 0.0, "list": [], "top_keys": ["EQ_BEL", "EQ_TCS", "EQ_ADANIPORTS", "EQ_RELIANCE"]}
CUSTOM_WATCHED_OPTIONS = set()
CANDLE_BUFFERS, OHLC_HISTORY, LAST_SIGNAL_TS, SERVER_POSITIONS, LATEST_METRICS, LATEST_SCAN_SNAPSHOT = {}, {}, {}, {}, {}, {}
PRICE_TAPE, CONNECTED_CLIENTS = {}, set()

BULL_NEWS_WORDS = ("rally", "surge", "jump", "soar", "breakout", "rate cut", "upgrade", "buy", "record high", "inflow", "fii buy", "rebound", "bullish", "strong earnings", "nod", "approval")
BEAR_NEWS_WORDS = ("crash", "slump", "plunge", "sell-off", "selloff", "tumble", "rate hike", "downgrade", "fii sell", "outflow", "war", "conflict", "inflation spike", "quits", "fraud", "bearish", "crude surges", "weak")

class ConfigPayload(BaseModel):
    token: str = ""
    chat_id: str = ""
    min_score: int = 74
    mcx_min_score: int = 72
    mcx_after_close_only: bool = True
    groww_token: str = ""
    groww_totp_token: str = ""
    groww_totp_secret: str = ""
    capital: float = 100000.0
    max_trade_cap: float = 25000.0
    fno_pct: float = 50.0
    eq_pct: float = 25.0
    mcx_pct: float = 25.0
    daily_max_loss: float = 3500.0
    live_orders: bool = False

def get_ist_now():
    return datetime.now(IST)

def get_vix_regime(vix: float) -> tuple:
    if vix < 13.5:
        return "LOW_VOL_COMPRESSION", {"htf": 0.24, "ema": 0.20, "vwap": 0.20, "st": 0.14, "rsi": 0.10, "pat": 0.06, "flow": 0.06}
    if vix > 17.5:
        return "HIGH_VOL_EXPANSION", {"htf": 0.14, "ema": 0.14, "vwap": 0.14, "st": 0.14, "rsi": 0.14, "pat": 0.18, "flow": 0.12}
    return "MODERATE_BALANCED", {"htf": 0.20, "ema": 0.18, "vwap": 0.16, "st": 0.14, "rsi": 0.14, "pat": 0.10, "flow": 0.08}

def get_lot_size(underlying: str, ref_dt: datetime = None) -> int:
    u, dt = underlying.upper(), ref_dt or get_ist_now()
    if u == "SENSEX": return 25 if dt.year >= 2027 else 20
    return LOT_SIZES.get(u, 250)

def persist_runtime_state():
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump({"positions": SERVER_POSITIONS, "daily_risk": DAILY_RISK, "closed_audit": CLOSED_AUDIT_LOG[:180]}, f)
    except Exception:
        pass

def load_runtime_state():
    try:
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data.get("positions"), dict): SERVER_POSITIONS.update(data["positions"])
                if isinstance(data.get("daily_risk"), dict): DAILY_RISK.update(data["daily_risk"])
                if isinstance(data.get("closed_audit"), list):
                    CLOSED_AUDIT_LOG.clear()
                    CLOSED_AUDIT_LOG.extend(data["closed_audit"][:180])
    except Exception:
        pass

def check_daily_risk_guard(ist_now: datetime) -> bool:
    today = ist_now.strftime("%Y-%m-%d")
    if DAILY_RISK["date"] != today:
        DAILY_RISK.update({"date": today, "realized_pnl": 0.0, "shadow_pnl": 0.0, "halted": False, "halt_reason": ""})
        persist_runtime_state()
    return not DAILY_RISK["halted"]

def refresh_groww_totp_token_sync(force: bool = False) -> str:
    totp_tok, totp_sec = GROWW_CONFIG["totp_token"], GROWW_CONFIG["totp_secret"]
    if not totp_tok or not totp_sec or pyotp is None: return GROWW_CONFIG["access_token"]
    today = get_ist_now().strftime("%Y-%m-%d")
    if not force and GROWW_CONFIG["access_token"] and GROWW_CONFIG["token_minted_date"] == today:
        return GROWW_CONFIG["access_token"]
    try:
        otp = pyotp.TOTP(totp_sec).now()
        payload = json.dumps({"key_type": "totp", "totp": otp}).encode("utf-8")
        req = urllib.request.Request("https://api.groww.in/v1/token/api/access", data=payload, headers={"Authorization": f"Bearer {totp_tok}", "Content-Type": "application/json", "Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=6) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            new_tok = body.get("token") or body.get("payload", {}).get("token", "")
            if new_tok:
                GROWW_CONFIG["access_token"], GROWW_CONFIG["token_minted_date"] = new_tok.strip(), today
    except Exception:
        pass
    return GROWW_CONFIG["access_token"]

def is_trading_holiday(d: date) -> bool:
    return d.weekday() >= 5 or (d.month, d.day) in FIXED_ANNUAL_HOLIDAYS or d.isoformat() in DATED_HOLIDAYS

def adjust_for_holiday(d: date) -> date:
    cur = d
    for _ in range(7):
        if not is_trading_holiday(cur): return cur
        cur -= timedelta(days=1)
    return cur

def last_weekday_of_month(year: int, month: int, target_wd: int) -> date:
    d = date(year, month, calendar.monthrange(year, month)[1])
    return adjust_for_holiday(d - timedelta(days=(d.weekday() - target_wd) % 7))

def get_upcoming_expiries(underlying: str, ref_dt: datetime, count: int = 4) -> list:
    u, live_list = underlying.upper(), NSE_EXPIRY_CACHE.get(underlying.upper(), [])
    if live_list:
        valid = []
        for exp_s in live_list:
            try:
                ed = datetime.strptime(exp_s, "%d %b %y").date()
                if ed > ref_dt.date() or (ed == ref_dt.date() and (ref_dt.hour < 15 or (ref_dt.hour == 15 and ref_dt.minute < 30))):
                    valid.append(exp_s)
            except Exception:
                continue
        if valid: return valid[:count]

    results, cur_date = [], ref_dt.date()
    past_close = ref_dt.hour > 15 or (ref_dt.hour == 15 and ref_dt.minute >= 30)
    if u in ("NIFTY", "SENSEX"):
        target_wd = 3 if u == "SENSEX" else 1
        cand = cur_date + timedelta(days=(target_wd - cur_date.weekday()) % 7)
        for _ in range(count + 2):
            adj = adjust_for_holiday(cand)
            if adj > cur_date or (adj == cur_date and not past_close):
                s = adj.strftime("%d %b %y").upper()
                if s not in results: results.append(s)
            cand += timedelta(days=7)
            if len(results) >= count: break
    else:
        target_wd = 3 if u == "BANKEX" else 1
        y, m = cur_date.year, cur_date.month
        for _ in range(count + 2):
            adj = last_weekday_of_month(y, m, target_wd)
            if adj > cur_date or (adj == cur_date and not past_close):
                s = adj.strftime("%d %b %y").upper()
                if s not in results: results.append(s)
            m += 1
            if m > 12: m, y = 1, y + 1
            if len(results) >= count: break
    return results

def get_active_expiry(underlying: str, ref_dt: datetime) -> str:
    exps = get_upcoming_expiries(underlying, ref_dt, 1)
    return exps[0] if exps else ref_dt.strftime("%d %b %y").upper()

def get_mcx_active_expiry(sym: str, ref_dt: datetime) -> date:
    y, m = ref_dt.year, ref_dt.month
    if sym == "SILVERMIC":
        cycle = [2, 4, 6, 8, 11]
        target_m = next((cm for cm in cycle if cm > m or (cm == m and ref_dt.day <= 22)), 2)
        target_y = y + (1 if target_m < m else 0)
        return adjust_for_holiday(date(target_y, target_m, min(26, calendar.monthrange(target_y, target_m)[1])))
    cutoff = 15 if sym == "CRUDEOILM" else 24
    if ref_dt.day > cutoff:
        m += 1
        if m > 12: m, y = 1, y + 1
    target_day = 18 if sym == "CRUDEOILM" else (27 if sym == "NATGASMINI" else calendar.monthrange(y, m)[1])
    return adjust_for_holiday(date(y, m, min(target_day, calendar.monthrange(y, m)[1])))

def get_stock_strike_step(spot: float, underlying: str) -> float:
    u = underlying.upper()
    if u in STRIKE_STEPS: return float(STRIKE_STEPS[u])
    if spot < 300: return 5.0
    if spot < 600: return 10.0
    if spot < 1500: return 20.0
    if spot < 3500: return 50.0
    if spot < 8000: return 100.0
    return 200.0

def is_mcx_evening_window(ist_dt: datetime) -> bool:
    if ist_dt.weekday() >= 5: return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (15 * 60 + 30) <= mins <= (23 * 60 + 35) if TG_CONFIG["mcx_after_close_only"] else (9 * 60) <= mins <= (23 * 60 + 35)

def build_dynamic_atm_options(prices: dict, ist_now: datetime) -> list:
    auto_opts = []
    for idx_sym, default_px in (("NIFTY", 25650.0), ("SENSEX", 83450.0), ("BANKNIFTY", 63800.0)):
        spot = prices.get(idx_sym, default_px)
        step = get_stock_strike_step(spot, idx_sym)
        atm, exp = int(round(spot / step) * step), get_active_expiry(idx_sym, ist_now)
        auto_opts.extend([f"OPT|{idx_sym}|{exp}|{atm}|CE", f"OPT|{idx_sym}|{exp}|{atm}|PE"])
    for eq_key in MOVERS_CACHE["top_keys"][:2]:
        stk, spot = eq_key.replace("EQ_", ""), prices.get(eq_key)
        if spot and spot > 0:
            step = get_stock_strike_step(spot, stk)
            atm, exp = int(round(spot / step) * step), get_active_expiry(stk, ist_now)
            auto_opts.extend([f"OPT|{stk}|{exp}|{atm}|CE", f"OPT|{stk}|{exp}|{atm}|PE"])
    return list(dict.fromkeys(auto_opts + list(CUSTOM_WATCHED_OPTIONS)))

def send_telegram_sync(html_text: str, token: str = "", chat_id: str = "") -> dict:
    tok, cid = (token or TG_CONFIG["token"]).strip(), (chat_id or TG_CONFIG["chat_id"]).strip()
    if not tok or not cid: return {"ok": False, "error": "Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID"}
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

def format_display_name(key: str) -> str:
    opt = parse_option_key(key)
    if opt: return f"{opt['underlying']} {int(opt['strike'])} {opt['opt_type']} ({opt['expiry']})"
    if key in MCX_SYMBOLS:
        tag = get_mcx_active_expiry(key, get_ist_now()).strftime("%d %b %y").upper()
        units = {"CRUDEOILM": "10 bbl", "NATGASMINI": "250", "GOLDGUINEA": "8g", "SILVERMIC": "1kg", "ALUMINI": "1 MT"}
        return f"MCX: {key} {tag} FUT ({units.get(key, '1L')})"
    return key.replace("EQ_", "NSE: ")

def to_groww_symbol(opt_meta: dict) -> str:
    exch = "BSE" if opt_meta["underlying"] in ("SENSEX", "BANKEX") else "NSE"
    return f"{exch}_{opt_meta['underlying']}{opt_meta['expiry'].replace(' ', '').upper()}{int(opt_meta['strike'])}{opt_meta['opt_type']}"

def evaluate_capital_and_sizing(sym: str, seg: str, price: float, ist_now: datetime) -> dict:
    net_acc = max(1000.0, TG_CONFIG["capital"] + DAILY_RISK["realized_pnl"])
    pct_map = {"FNO": TG_CONFIG["fno_pct"], "EQ": TG_CONFIG["eq_pct"], "MCX": TG_CONFIG["mcx_pct"]}
    seg_pool = net_acc * (pct_map.get(seg, 25.0) / 100.0)
    total_used = sum(p.get("capital_used", 0.0) for p in SERVER_POSITIONS.values() if not p.get("is_shadow"))
    seg_used = sum(p.get("capital_used", 0.0) for p in SERVER_POSITIONS.values() if not p.get("is_shadow") and p.get("segment") == seg)
    free_seg = round(max(0.0, min(max(0.0, net_acc - total_used), seg_pool - seg_used)), 2)

    if seg == "FNO":
        opt = parse_option_key(sym)
        lot = get_lot_size(opt["underlying"], ist_now) if opt else 65
        unit_cost = round(price * lot, 2)
        budget = min(max(TG_CONFIG["max_trade_cap"], unit_cost), free_seg)
        lots = max(1, int(budget // max(unit_cost, 1.0))) if free_seg >= unit_cost else 1
        req_cap, qty, mult = round(unit_cost * lots, 2), lots * lot, lots * lot
    elif seg == "MCX":
        unit_cost = float(MCX_MARGINS.get(sym, 20000))
        budget = min(max(TG_CONFIG["max_trade_cap"], unit_cost), free_seg)
        lots = max(1, int(budget // max(unit_cost, 1.0))) if free_seg >= unit_cost else 1
        req_cap, qty, mult = round(unit_cost * lots, 2), lots, MCX_MULTIPLIERS.get(sym, 1) * lots
    else:
        qty = max(1, int(min(TG_CONFIG["max_trade_cap"], max(free_seg, price)) // max(price, 1.0)))
        req_cap, mult = round(price * qty, 2), qty

    approved = (free_seg + 1.0) >= req_cap
    reject_reason = "" if approved else f"Insufficient funds: Required ₹{int(req_cap):,} • Available ₹{int(free_seg):,}"
    return {"approved": approved, "req_cap": req_cap, "avail_cap": free_seg, "qty": qty, "mult": mult, "reject_reason": reject_reason}

def place_groww_order_sync(sym: str, action: str, price: float, qty: int) -> dict:
    if not TG_CONFIG["live_orders"] or not GROWW_CONFIG["access_token"]:
        return {"mode": "PAPER", "status": "EXECUTED_PAPER"}
    opt = parse_option_key(sym)
    if opt:
        exchange, segment, product = ("BSE" if opt["underlying"] in ("SENSEX", "BANKEX") else "NSE"), "FNO", "NRML"
        t_sym = f"{opt['underlying']}{opt['expiry'].replace(' ', '').upper()}{int(opt['strike'])}{opt['opt_type']}"
    elif sym in MCX_SYMBOLS:
        exchange, segment, product = "MCX", "COMMODITY", "NRML"
        t_sym = f"{sym}{get_mcx_active_expiry(sym, get_ist_now()).strftime('%y%b').upper()}FUT"
    else:
        exchange, segment, product, t_sym = "NSE", "CASH", "MIS", sym.replace("EQ_", "")
    limit_px = round(price * (1.004 if action == "BUY" else 0.996), 1)
    body = {"trading_symbol": t_sym, "quantity": int(qty), "price": limit_px, "validity": "DAY", "exchange": exchange, "segment": segment, "product": product, "order_type": "LIMIT", "transaction_type": action, "order_reference_id": f"HKY-{int(time.time())}"}
    try:
        req = urllib.request.Request("https://api.groww.in/v1/order/create", data=json.dumps(body).encode("utf-8"), headers={"Authorization": f"Bearer {GROWW_CONFIG['access_token']}", "Content-Type": "application/json", "X-API-VERSION": "1.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return {"status": "FAILURE", "error": str(e)}

def fetch_live_news_sync() -> dict:
    now = time.time()
    if now - NEWS_CACHE["updated_at"] < 45: return NEWS_CACHE
    feeds = ["https://www.livemint.com/rss/markets", "https://news.google.com/rss/search?q=Nifty+OR+Sensex+OR+RBI+OR+MCX+India&hl=en-IN&gl=IN&ceid=IN:en"]
    items, total_score = [], 0
    for url in feeds:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; HKY-AI/22.0)"})
            with urllib.request.urlopen(req, timeout=4) as resp:
                root = ET.fromstring(resp.read())
                for item in root.findall(".//item")[:6]:
                    title = (item.findtext("title") or "").strip()
                    if not title: continue
                    low = title.lower()
                    sc = (sum(1 for w in BULL_NEWS_WORDS if w in low) - sum(1 for w in BEAR_NEWS_WORDS if w in low)) * 15
                    total_score += sc
                    items.append({"title": title[:110], "impact": sc})
        except Exception:
            continue
    if items:
        clamped = max(-100, min(100, total_score))
        bias = "BULLISH" if clamped >= 15 else ("BEARISH" if clamped <= -15 else "NEUTRAL")
        NEWS_CACHE.update({"updated_at": now, "score": clamped, "bias": bias, "headline": items[0]["title"], "items": items[:8]})
    return NEWS_CACHE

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
    u = underlying.upper()
    if u in ("SENSEX", "BANKEX") or u in MCX_SYMBOLS: return {}
    now, cached = time.time(), NSE_CHAIN_CACHE.get(u)
    if cached and (now - cached["ts"] < 14): return cached["data"]
    try:
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        headers = {"User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15", "Accept": "application/json, text/plain, */*", "Referer": "https://www.nseindia.com/option-chain"}
        opener.open(urllib.request.Request("https://www.nseindia.com/option-chain", headers=headers), timeout=3).read()
        ep = "option-chain-indices" if u in ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY") else "option-chain-equities"
        raw = json.loads(opener.open(urllib.request.Request(f"https://www.nseindia.com/api/{ep}?symbol={urllib.parse.quote(u)}", headers=headers), timeout=4).read().decode("utf-8"))
        live_exps = []
        for raw_e in raw.get("records", {}).get("expiryDates", []):
            try: live_exps.append(datetime.strptime(raw_e, "%d-%b-%Y").strftime("%d %b %y").upper())
            except Exception: continue
        if live_exps: NSE_EXPIRY_CACHE[u] = live_exps
        lookup, tot_ce, tot_pe = {}, 0.0, 0.0
        for row in raw.get("records", {}).get("data", []):
            try: exp_key = datetime.strptime(row.get("expiryDate", ""), "%d-%b-%Y").strftime("%d %b %y").upper()
            except Exception: continue
            strike = int(row.get("strikePrice", 0))
            for side in ("CE", "PE"):
                if side in row and row[side].get("lastPrice", 0) > 0:
                    lookup[f"OPT|{u}|{exp_key}|{strike}|{side}"] = round(float(row[side]["lastPrice"]), 2)
                    if side == "CE": tot_ce += float(row[side].get("openInterest", 0) or 0)
                    else: tot_pe += float(row[side].get("openInterest", 0) or 0)
        if u == "NIFTY" and tot_ce > 0: SENTIMENT_CACHE["pcr_nifty"] = round(tot_pe / tot_ce, 2)
        if lookup: NSE_CHAIN_CACHE[u] = {"ts": now, "data": lookup}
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
    is_idx = underlying in ("NIFTY", "SENSEX", "BANKNIFTY", "FINNIFTY")
    F = spot * math.exp((r - (0.011 if is_idx else 0.006)) * T)
    base_vix = (vix_pct / 100.0) * (1.0 if underlying in ("NIFTY", "SENSEX") else (1.06 if underlying == "BANKNIFTY" else 1.65))
    term_f = 1.02 if dte_days <= 1.5 else (0.90 if dte_days <= 12.0 else 0.96)
    m = (strike - F) / max(F, 1.0)
    iv = max(0.08, min(1.30, base_vix * term_f * max(0.88, min(1.24, 1.0 - 0.22 * m + 2.0 * m * m))))
    sqrt_t = math.sqrt(T)
    vst = iv * sqrt_t
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vst
    d2, disc, pdf_d1 = d1 - vst, math.exp(-r * T), norm_pdf(d1)
    if opt_type == "CE": price, delta = disc * (F * norm_cdf(d1) - strike * norm_cdf(d2)), disc * norm_cdf(d1)
    else: price, delta = disc * (strike * norm_cdf(-d2) - F * norm_cdf(-d1)), -disc * norm_cdf(-d1)
    return {"price": round(max(price, 1.0), 2), "delta": round(delta, 2), "gamma": round((disc * pdf_d1) / max(F * vst, 1e-6), 5), "theta": round(-(F * disc * pdf_d1 * iv) / max(2.0 * sqrt_t * 365.0, 1e-6), 2), "vega": round((F * disc * pdf_d1 * sqrt_t) / 100.0, 2), "iv": round(iv * 100.0, 1)}

def spot_candle_to_option_candle(spot_c: dict, opt_meta: dict, ref_dt: datetime, vix_pct: float) -> dict:
    dte, k, t, u = days_to_expiry(opt_meta["expiry"], ref_dt), opt_meta["strike"], opt_meta["opt_type"], opt_meta["underlying"]
    o, c = black76_greeks(spot_c["open"], k, t, dte, u, vix_pct)["price"], black76_greeks(spot_c["close"], k, t, dte, u, vix_pct)["price"]
    h, l = black76_greeks(spot_c["high"], k, t, dte, u, vix_pct)["price"], black76_greeks(spot_c["low"], k, t, dte, u, vix_pct)["price"]
    return {"time": spot_c["time"], "open": o, "high": round(max(o, c, h, l), 2), "low": round(min(o, c, h, l), 2), "close": c, "volume": spot_c.get("volume", 100)}

def is_within_session(ist_dt: datetime, is_mcx: bool) -> bool:
    if ist_dt.weekday() >= 5: return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (9 * 60) <= mins <= (23 * 60 + 55) if is_mcx else (9 * 60 + 15) <= mins <= (15 * 60 + 30)

def check_market_open(symbol: str):
    opt = parse_option_key(symbol)
    is_mcx = (opt["underlying"] if opt else symbol.replace("EQ_", "")) in MCX_SYMBOLS
    if is_within_session(get_ist_now(), is_mcx): return True, ("MCX LIVE" if is_mcx else "NSE/BSE LIVE")
    return False, ("MCX CLOSED" if is_mcx else "NSE/BSE CLOSED")

def resolve_symbol(key: str):
    opt = parse_option_key(key)
    clean = opt["underlying"] if opt else key.replace("EQ_", "")
    return SYMBOL_MAP.get(clean, (f"{clean}.NS", 1.0))

def convert_price(val: float, mode, usdinr: float) -> float:
    if mode == "INR": return round(val * usdinr, 2)
    if mode == "GOLD8G": return round((val / 31.1035) * 8 * usdinr, 2)
    if mode == "SILVER1KG": return round((val / 31.1035) * 1000 * usdinr, 2)
    if mode == "ALUM1KG": return round((val / 1000.0) * usdinr, 2)
    return round(val, 2)

def fetch_batch_ltps_sync(symbols: list, usdinr: float) -> dict:
    global LAST_FETCH_TS
    if not symbols: return {}
    now = time.time()
    if (now - LAST_FETCH_TS < 3.5) and LAST_GOOD_PRICES and all(s in LAST_GOOD_PRICES for s in symbols):
        return {s: LAST_GOOD_PRICES[s] for s in symbols}
    yf_to_orig = {}
    for sym in symbols:
        yf_sym, mode = resolve_symbol(sym)
        yf_to_orig.setdefault(yf_sym, []).append((sym, mode))
    tickers, prices = list(yf_to_orig.keys()), {s: LAST_GOOD_PRICES[s] for s in symbols if s in LAST_GOOD_PRICES}
    try:
        df = yf.download(tickers, period="1d", interval="1m", group_by="ticker", progress=False, threads=True)
        for yf_sym, mappings in yf_to_orig.items():
            raw = None
            try:
                s = df["Close"].dropna() if len(tickers) == 1 else df[yf_sym]["Close"].dropna()
                if len(s) > 0: raw = float(s.iloc[-1])
            except Exception: pass
            if not raw or raw <= 0:
                try: raw = float(yf.Ticker(yf_sym).fast_info["lastPrice"])
                except Exception: raw = None
            if raw and raw > 0:
                for orig, mode in mappings:
                    px = round(raw, 2) if mode == 1.0 else convert_price(raw, mode, usdinr)
                    prices[orig] = LAST_GOOD_PRICES[orig] = px
        LAST_FETCH_TS = now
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
            except Exception: continue
        if movers:
            movers.sort(key=lambda x: x["abs_move"], reverse=True)
            MOVERS_CACHE.update({"list": movers[:12], "top_keys": [m["key"] for m in movers[:6]], "updated_at": now})
    except Exception:
        pass
    return MOVERS_CACHE["list"]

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
    ema9_15, last, prev = compute_ema([x["close"] for x in c15[-9:]], 9), c15[-1], c15[-2]
    if last["close"] > ema9_15 and last["close"] >= last["open"] and last["low"] >= prev["low"] * 0.997: return "BULLISH"
    if last["close"] < ema9_15 and last["close"] <= last["open"] and last["high"] <= prev["high"] * 1.003: return "BEARISH"
    return "SIDEWAYS"

def compute_supertrend_bias(candles, period: int = 7) -> str:
    if len(candles) < period + 2: return "NEUTRAL"
    atr, hl2 = compute_atr(candles, period), (candles[-1]["high"] + candles[-1]["low"]) / 2.0
    cn, cp = candles[-1]["close"], candles[-2]["close"]
    if cn > hl2 + 0.12 * atr and cn >= cp: return "BULLISH"
    if cn < hl2 - 0.12 * atr and cn <= cp: return "BEARISH"
    return "BULLISH" if cn > compute_ema([x["close"] for x in candles[-9:]], 9) else "BEARISH"

def record_tick_velocity(sym: str, ltp: float, now_sec: int) -> float:
    tape = PRICE_TAPE.setdefault(sym, [])
    tape.append((now_sec, ltp))
    cutoff = now_sec - 125
    while tape and tape[0][0] < cutoff: tape.pop(0)
    if len(tape) < 2: return 0.0
    return round(((ltp - tape[0][1]) / max(tape[0][1], 0.1)) * 100.0, 2)

def detect_chart_pattern(hist: list, live_c: dict, vwap: float, vel_2m: float, is_opt: bool) -> tuple:
    prev, prev2 = hist[-1], (hist[-2] if len(hist) >= 2 else hist[-1])
    body, rec_hi, rec_lo = live_c["close"] - live_c["open"], max(c["high"] for c in hist[-10:]), min(c["low"] for c in hist[-10:])
    if (is_opt and vel_2m >= 4.5) or (not is_opt and vel_2m >= 0.45): return f"Velocity Buying Surge (+{vel_2m}% in 2m)", "BULL"
    if not is_opt and vel_2m <= -0.45: return f"Velocity Selling Breakdown ({vel_2m}% in 2m)", "BEAR"
    if prev["high"] <= prev2["high"] and prev["low"] >= prev2["low"]:
        if live_c["close"] > prev["high"]: return "Volatility Squeeze Breakout", "BULL"
        if live_c["close"] < prev["low"]: return "Volatility Squeeze Breakdown", "BEAR"
    if live_c["close"] > rec_hi and body > 0: return f"Range Breakout > ₹{rec_hi:.1f}", "BULL"
    if live_c["close"] < rec_lo and body < 0: return f"Range Breakdown < ₹{rec_lo:.1f}", "BEAR"
    if prev["close"] <= vwap and live_c["close"] > vwap: return "VWAP Institutional Reclaim", "BULL"
    if prev["close"] >= vwap and live_c["close"] < vwap: return "VWAP Rejection Breakdown", "BEAR"
    return ("Trend Continuation", "BULL" if body >= 0 else "BEAR")

def seed_symbol_history_sync(sym: str):
    if len(OHLC_HISTORY.get(sym, [])) >= 20: return
    try:
        opt_meta, (yf_sym, mode) = parse_option_key(sym), resolve_symbol(sym)
        df = yf.Ticker(yf_sym).history(period="5d", interval="5m")
        if df.empty: return
        usdinr, vix_pct, candles = SENTIMENT_CACHE["usdinr"], SENTIMENT_CACHE["vix"], []
        for idx, row in df.tail(55).iterrows():
            raw = {"time": int(idx.timestamp()), "open": convert_price(float(row["Open"]), mode, usdinr), "high": convert_price(float(row["High"]), mode, usdinr), "low": convert_price(float(row["Low"]), mode, usdinr), "close": convert_price(float(row["Close"]), mode, usdinr), "volume": float(row.get("Volume", 100) or 100)}
            candles.append(spot_candle_to_option_candle(raw, opt_meta, idx.astimezone(IST), vix_pct) if opt_meta else raw)
        if candles: OHLC_HISTORY[sym] = candles
    except Exception:
        pass

def adaptive_analysis_score(sym: str, hist: list, live_c: dict, is_opt: bool, is_mcx: bool, vel_2m: float, greeks: dict = None) -> dict:
    bars = hist + [live_c]
    closes, ltp = [c["close"] for c in bars], live_c["close"]
    vix, pcr = SENTIMENT_CACHE.get("vix", 15.31), SENTIMENT_CACHE.get("pcr_nifty", 0.85)
    regime_name, w = get_vix_regime(vix)

    ema9, ema21 = round(compute_ema(closes[-9:], 9), 2), round(compute_ema(closes[-21:], 21), 2)
    rsi14, rsi_prev = compute_rsi(closes, 14), compute_rsi(closes[:-1], 14)
    atr14 = compute_atr(bars, 14)
    vwap = round(sum((c["high"] + c["low"] + c["close"]) / 3.0 for c in bars[-20:]) / min(20, len(bars)), 2)
    st_bias, htf_bias = compute_supertrend_bias(bars), aggregate_15m_trend(bars)
    pat_name, pat_dir = detect_chart_pattern(hist, live_c, vwap, vel_2m, is_opt)

    body = live_c["close"] - live_c["open"]
    strong_candle = (abs(body) / max(live_c["high"] - live_c["low"], 0.01)) >= (0.48 if vix < 13.5 else 0.40)
    spike_detected = (is_opt and vel_2m >= 4.5) or (not is_opt and abs(vel_2m) >= 0.45)

    min_atr = ltp * (0.05 if is_opt else (0.0038 if is_mcx else 0.0045))
    eff_atr = round(max(atr14, min_atr), 2)
    delta_ok = (0.30 <= abs(greeks.get("delta", 0.5)) <= 0.78) if (is_opt and greeks) else True

    news_sc, opt_meta = NEWS_CACHE["score"], parse_option_key(sym)
    is_pe = bool(opt_meta and opt_meta["opt_type"] == "PE")
    eff_news = -news_sc if is_pe else news_sc
    pcr_boost = (pcr <= 0.82) if is_pe else (pcr >= 1.02)

    bull_w = (w["htf"] if (htf_bias == "BULLISH" or spike_detected) else 0.0) + (w["ema"] if (ltp > ema9 and ema9 >= ema21 * 0.999) else 0.0) + (w["vwap"] if ltp >= vwap else 0.0) + (w["st"] if st_bias == "BULLISH" else 0.0) + (w["rsi"] if (52 <= rsi14 <= 86 and rsi14 >= rsi_prev - 1.0) else 0.0) + (w["pat"] if (pat_dir == "BULL" and (strong_candle or spike_detected)) else 0.0) + (w["flow"] if (eff_news >= 0 or pcr_boost or delta_ok) else 0.0)
    bear_w = (w["htf"] if (htf_bias == "BEARISH" or (spike_detected and vel_2m < 0)) else 0.0) + (w["ema"] if (ltp < ema9 and ema9 <= ema21 * 1.001) else 0.0) + (w["vwap"] if ltp <= vwap else 0.0) + (w["st"] if st_bias == "BEARISH" else 0.0) + (w["rsi"] if (14 <= rsi14 <= 48 and rsi14 <= rsi_prev + 1.0) else 0.0) + (w["pat"] if (pat_dir == "BEAR" and (strong_candle or spike_detected)) else 0.0) + (w["flow"] if (eff_news <= 0 or (not pcr_boost) or delta_ok) else 0.0)

    bull_sc, bear_sc = min(99, int(round(bull_w * 100))), min(99, int(round(bear_w * 100)))
    sl_mult = (2.5 if vix > 17.5 else 2.2) if is_opt else (2.0 if vix > 17.5 else 1.8)
    sl_dist = round(max(eff_atr * sl_mult, ltp * (0.14 if is_opt else 0.009)), 2)
    min_tgt = round(max(eff_atr * 2.0, ltp * (0.10 if is_opt else 0.011)), 2)

    return {
        "atr": eff_atr, "rsi": rsi14, "ema9": ema9, "ema21": ema21, "vwap": vwap,
        "supertrend": st_bias, "htf_trend": htf_bias, "vel_2m": vel_2m, "spike": spike_detected,
        "regime": regime_name, "score": max(bull_sc, bear_sc), "bull_score": bull_sc, "bear_score": bear_sc,
        "delta_ok": delta_ok, "pattern": f"[{regime_name.split('_')[0]}] {pat_name}", "body": body,
        "sl_dist": sl_dist, "t1_dist": min_tgt, "greeks": greeks or {},
    }

def evaluate_signal(sym: str, ltp: float, now_sec: int, ist_now: datetime, greeks: dict = None):
    is_mcx, is_opt = sym in MCX_SYMBOLS, sym.startswith("OPT|")
    vel_2m, bucket = record_tick_velocity(sym, ltp, now_sec), now_sec - (now_sec % 300)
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
    if not check_daily_risk_guard(ist_now): return candle, None
    if is_mcx and not is_mcx_evening_window(ist_now): return candle, None

    threshold = TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]
    if (now_sec - LAST_SIGNAL_TS.get(sym, 0)) < 360 or not nn["delta_ok"]: return candle, None

    sig = None
    if nn["bull_score"] >= threshold and nn["body"] >= 0:
        sig = {"symbol": sym, "segment": "MCX" if is_mcx else ("FNO" if is_opt else "EQ"), "name": format_display_name(sym), "action": "BUY", "price": ltp, "sl": round(max(1.0, ltp - nn["sl_dist"]), 2), "target": round(ltp + nn["t1_dist"], 2), "atr": nn["atr"], "rsi": nn["rsi"], "vwap": nn["vwap"], "supertrend": nn["supertrend"], "htf_trend": nn["htf_trend"], "vel_2m": vel_2m, "spike": nn["spike"], "score": nn["bull_score"], "pattern": nn["pattern"], "greeks": greeks or {}, "time": bucket}
        LAST_SIGNAL_TS[sym] = now_sec
    elif nn["bear_score"] >= threshold and nn["body"] <= 0 and not is_opt:
        sig = {"symbol": sym, "segment": "MCX" if is_mcx else "EQ", "name": format_display_name(sym), "action": "SHORT", "price": ltp, "sl": round(ltp + nn["sl_dist"], 2), "target": round(max(1.0, ltp - nn["t1_dist"]), 2), "atr": nn["atr"], "rsi": nn["rsi"], "vwap": nn["vwap"], "supertrend": nn["supertrend"], "htf_trend": nn["htf_trend"], "vel_2m": vel_2m, "spike": nn["spike"], "score": nn["bear_score"], "pattern": nn["pattern"], "greeks": {}, "time": bucket}
        LAST_SIGNAL_TS[sym] = now_sec
    return candle, sig

def build_telegram_card(sig: dict, time_str: str, title_prefix: str = "HKY-AI SIGNAL", sizing: dict = None) -> str:
    hdr = "⚡ F&O OPTIONS" if sig["segment"] == "FNO" else ("🪙 MCX COMMODITIES" if sig["segment"] == "MCX" else "📈 NSE EQUITY")
    g = sig.get("greeks") or {}
    g_line = f"📐 <b>Greeks:</b> Δ {g['delta']} | Θ {g['theta']}/d | IV {g['iv']}%\n" if "delta" in g else ""
    status_line = ""
    if sizing:
        status_line = (f"✅ <b>Status:</b> EXECUTED • Capital: ₹{int(sizing['req_cap']):,} (Avail: ₹{int(sizing['avail_cap']):,})\n" if sizing["approved"] else f"⚠️ <b>Status:</b> REJECTED ({sizing['reject_reason']}) • Shadow Tracking Active\n")
    return (
        f"🏛️ <b>{title_prefix} ({sig['score']}%)</b>\n━━━━━━━━━━━━━━━━━━\n"
        f"🔹 <b>Segment:</b> {hdr}\n📌 <b>Contract:</b> {sig['name']}\n"
        f"🟢 <b>Action:</b> {sig['action']} @ <b>₹{sig['price']}</b>\n{status_line}━━━━━━━━━━━━━━━━━━\n"
        f"🎯 <b>Min Target Milestone:</b> ₹{sig['target']} → <b>Unlimited Runner Trail</b>\n"
        f"🛡️ <b>Initial Stop-Loss:</b> ₹{sig['sl']}\n━━━━━━━━━━━━━━━━━━\n{g_line}"
        f"📊 <b>Tech:</b> 15m {sig['htf_trend']} | ST {sig['supertrend']} | VWAP ₹{sig['vwap']} | RSI {sig['rsi']}\n"
        f"🧠 <b>Pattern:</b> {sig['pattern']}\n🕒 {time_str}"
    )

def finalize_audit_entry(pos: dict, exit_px: float, pts: float, gain_pct: float, reason: str, ist_now: datetime):
    gross_inr, is_shadow = round(pts * pos.get("mult", 1), 2), bool(pos.get("is_shadow", False))
    if is_shadow:
        DAILY_RISK["shadow_pnl"] = round(DAILY_RISK["shadow_pnl"] + gross_inr, 2)
    else:
        DAILY_RISK["realized_pnl"] = round(DAILY_RISK["realized_pnl"] + gross_inr, 2)
        if DAILY_RISK["realized_pnl"] <= -abs(TG_CONFIG["daily_max_loss"]) and not DAILY_RISK["halted"]:
            DAILY_RISK["halted"], DAILY_RISK["halt_reason"] = True, f"Daily Max Loss Limit (-₹{abs(DAILY_RISK['realized_pnl']):,.0f}) Reached"
    CLOSED_AUDIT_LOG.insert(0, {"date": ist_now.strftime("%Y-%m-%d"), "time": ist_now.strftime("%I:%M %p"), "symbol": pos["symbol"], "segment": pos["segment"], "name": pos["name"], "action": pos["action"], "status": "REJECTED" if is_shadow else "EXECUTED", "reject_reason": pos.get("reject_reason", ""), "entry": pos["entry"], "exit": exit_px, "pts": pts, "gain_pct": gain_pct, "net_inr": gross_inr, "exit_reason": reason})
    if len(CLOSED_AUDIT_LOG) > 180: CLOSED_AUDIT_LOG.pop()
    persist_runtime_state()

async def manage_server_positions(prices: dict, signals: list):
    ist = get_ist_now()
    cur_min, today_str, time_str = ist.hour * 60 + ist.minute, ist.strftime("%Y-%m-%d"), ist.strftime("%I:%M %p IST")
    can_open = check_daily_risk_guard(ist)

    for sig in signals:
        sym = sig["symbol"]
        if not can_open or sym in SERVER_POSITIONS: continue
        is_mcx = sym in MCX_SYMBOLS
        if (is_mcx and not is_mcx_evening_window(ist)) or (not is_mcx and cur_min >= 15 * 60 + 10): continue
        sizing = evaluate_capital_and_sizing(sym, sig["segment"], sig["price"], ist)
        is_shadow = not sizing["approved"]
        order_res = {"status": "REJECTED_INSUFFICIENT_FUNDS"} if is_shadow else await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if sig["action"] == "BUY" else "SELL", sig["price"], sizing["qty"])
        SERVER_POSITIONS[sym] = {
            "symbol": sym, "segment": sig["segment"], "name": sig["name"], "action": sig["action"],
            "entry": sig["price"], "peak": sig["price"], "ltp": sig["price"], "entry_date": today_str, "entry_ts": int(time.time()),
            "qty": sizing["qty"], "mult": sizing["mult"], "capital_used": 0.0 if is_shadow else sizing["req_cap"],
            "required_cap": sizing["req_cap"], "avail_cap": sizing["avail_cap"], "is_shadow": is_shadow,
            "status": "REJECTED" if is_shadow else "EXECUTED", "reject_reason": sizing["reject_reason"],
            "sl": sig["sl"], "target": sig["target"], "atr": sig["atr"], "rsi": sig.get("rsi", 55),
            "score": sig.get("score", 76), "pattern": sig.get("pattern", "AI Signal"),
            "floor_stage": 0, "runner_mode": False, "sl_breaches": 0, "order_status": order_res.get("status", "PAPER"),
        }
        persist_runtime_state()
        hdr_title = "REJECTED (INSUFFICIENT FUNDS) — SHADOW" if is_shadow else ("HKY-AI BUY SIGNAL" if sig["action"] == "BUY" else "HKY-AI SHORT SIGNAL")
        await notify_telegram(build_telegram_card(sig, time_str, hdr_title, sizing))

    for sym in list(SERVER_POSITIONS.keys()):
        pos = SERVER_POSITIONS[sym]
        is_mcx, is_opt, is_short, is_shadow = sym in MCX_SYMBOLS, sym.startswith("OPT|"), pos["action"] == "SHORT", bool(pos.get("is_shadow", False))
        ltp = prices.get(sym, pos.get("ltp", pos["entry"]))
        pos["ltp"] = ltp
        pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
        gain_pct, tag_prefix = round((pts / max(pos["entry"], 0.1)) * 100.0, 2), ("[SHADOW] " if is_shadow else "")

        if ((not is_mcx) and (cur_min >= 15 * 60 + 15 or pos["entry_date"] != today_str)) or (is_mcx and (cur_min >= 23 * 60 + 40 or pos["entry_date"] != today_str)):
            if not is_shadow: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_short else "SELL", ltp, pos.get("qty", 1))
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            finalize_audit_entry(pos, ltp, pts, gain_pct, "PRE-CLOSE SQUARE-OFF", ist)
            await notify_telegram(f"🛡️ <b>{tag_prefix}EXIT — PRE-CLOSE SQUARE-OFF</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")
            continue
        if sym not in prices: continue

        pos["peak"] = min(pos["peak"], ltp) if is_short else max(pos["peak"], ltp)
        peak_pts, nn = abs(pos["peak"] - pos["entry"]), LATEST_METRICS.get(sym, {})
        peak_pct, vel_2m = (peak_pts / max(pos["entry"], 0.1)) * 100.0, nn.get("vel_2m", 0.0)
        be_th, fl1_th, fl1_lk, fl2_th, fl2_lk = (6.0, 9.5, 6.0, 14.0, 10.0) if is_opt else (0.65, 1.15, 0.70, 1.80, 1.25)

        if pos["floor_stage"] < 1 and gain_pct >= be_th:
            pos["floor_stage"], pos["sl_breaches"] = 1, 0
            be_buf = 0.004 if is_opt else 0.0005
            pos["sl"] = round(pos["entry"] * (1 - be_buf) if is_short else pos["entry"] * (1 + be_buf), 2)
            persist_runtime_state()
            await notify_telegram(f"🔒 <b>{tag_prefix}BREAKEVEN LOCKED</b>\n📌 <b>{pos['name']}</b> @ ₹{ltp} ({gain_pct:+.1f}%)\n🛡️ Protected SL: <b>₹{pos['sl']}</b>\n🕒 {time_str}")
        if pos["floor_stage"] < 2 and gain_pct >= fl1_th:
            pos["floor_stage"], pos["sl_breaches"] = 2, 0
            pos["sl"] = round(pos["entry"] * (1 - fl1_lk / 100.0) if is_short else pos["entry"] * (1 + fl1_lk / 100.0), 2)
            persist_runtime_state()
            await notify_telegram(f"📈 <b>{tag_prefix}MIN PROFIT FLOOR LOCKED (+{fl1_lk}%)</b>\n📌 <b>{pos['name']}</b> @ ₹{ltp} ({gain_pct:+.1f}%)\n🔒 Guaranteed Profit SL: <b>₹{pos['sl']}</b>\n🕒 {time_str}")
        if pos["floor_stage"] < 3 and gain_pct >= fl2_th:
            pos["floor_stage"], pos["runner_mode"], pos["sl_breaches"] = 3, True, 0
            pos["sl"] = round(pos["entry"] * (1 - fl2_lk / 100.0) if is_short else pos["entry"] * (1 + fl2_lk / 100.0), 2)
            persist_runtime_state()
            await notify_telegram(f"🚀 <b>{tag_prefix}UNLIMITED RUNNER ACTIVE (+{gain_pct:.1f}%)</b>\n📌 <b>{pos['name']}</b> @ <b>₹{ltp}</b>\n🔒 Profit Floor Locked (+{fl2_lk}%): <b>₹{pos['sl']}</b>\n🕒 {time_str}")

        if pos["runner_mode"]:
            if is_opt and peak_pct >= 90.0: new_sl = round(pos["entry"] + peak_pts * 0.82, 2)
            elif is_opt and peak_pct >= 45.0: new_sl = round(pos["entry"] + peak_pts * 0.72, 2)
            else:
                tf = 0.085 if (is_opt and vel_2m >= 4.0) else (0.06 if is_opt else 0.0075)
                new_sl = round(pos["peak"] * (1 + tf) if is_short else pos["peak"] * (1 - tf), 2)
            if (not is_short and new_sl > pos["sl"]) or (is_short and new_sl < pos["sl"]): pos["sl"] = new_sl

        trend_reversed = bool(nn and ((not is_short and nn.get("supertrend") == "BEARISH" and ltp < nn.get("vwap", ltp) and nn.get("bear_score", 0) >= 68) or (is_short and nn.get("supertrend") == "BULLISH" and ltp > nn.get("vwap", ltp) and nn.get("bull_score", 0) >= 68)))
        if trend_reversed:
            if not is_shadow: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_short else "SELL", ltp, pos.get("qty", 1))
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            finalize_audit_entry(pos, ltp, pts, gain_pct, "TREND REVERSAL", ist)
            await notify_telegram(f"🔄 <b>{tag_prefix}EXIT — TREND REVERSAL</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")
            continue

        if (not is_short and ltp <= pos["sl"]) or (is_short and ltp >= pos["sl"]):
            pos["sl_breaches"] += 1
            if pos["floor_stage"] > 0 or pos["sl_breaches"] >= 3:
                reason = "PROFIT BOOKED (RUNNER)" if pos["runner_mode"] else ("PROFIT BOOKED (FLOOR)" if pos["floor_stage"] >= 2 else ("BREAKEVEN EXIT" if pos["floor_stage"] == 1 else "STOP-LOSS EXIT"))
                if not is_shadow: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_short else "SELL", ltp, pos.get("qty", 1))
                del SERVER_POSITIONS[sym]
                LAST_SIGNAL_TS[sym] = int(time.time())
                finalize_audit_entry(pos, ltp, pts, gain_pct, reason, ist)
                await notify_telegram(f"{'✅' if pts >= 0 else '🛑'} <b>{tag_prefix}EXIT — {reason}</b>\n📌 <b>{pos['name']}</b>\n💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({pts:+.2f} pts / {gain_pct:+.1f}%)\n🕒 {time_str}")
        else:
            pos["sl_breaches"] = 0

def get_audit_summary() -> dict:
    exec_t = [t for t in CLOSED_AUDIT_LOG if t["status"] == "EXECUTED"]
    rej_t = [t for t in CLOSED_AUDIT_LOG if t["status"] == "REJECTED"]
    exec_pnl, rej_pnl = round(sum(t["net_inr"] for t in exec_t), 2), round(sum(t["net_inr"] for t in rej_t), 2)
    wins, total = sum(1 for t in CLOSED_AUDIT_LOG if t["net_inr"] > 0), len(CLOSED_AUDIT_LOG)
    days = max(1, len({t["date"] for t in CLOSED_AUDIT_LOG}))
    return {"executed_count": len(exec_t), "rejected_count": len(rej_t), "executed_pnl": exec_pnl, "rejected_shadow_pnl": rej_pnl, "combined_pnl": round(exec_pnl + rej_pnl, 2), "win_rate_pct": round((wins / total) * 100.0, 1) if total else 0.0, "avg_daily_executed": round(exec_pnl / days, 2), "avg_daily_combined": round((exec_pnl + rej_pnl) / days, 2), "days_tracked": days}

async def check_premarket_briefing(ist_now: datetime):
    global LAST_BRIEFING_DATE
    today = ist_now.strftime("%Y-%m-%d")
    if ist_now.weekday() < 5 and ist_now.hour == 9 and 0 <= ist_now.minute <= 10 and LAST_BRIEFING_DATE != today:
        LAST_BRIEFING_DATE = today
        s = await asyncio.to_thread(fetch_global_sentiment_sync)
        n = await asyncio.to_thread(fetch_live_news_sync)
        vix = s.get("vix", 15.31)
        reg, _ = get_vix_regime(vix)
        exp_pct = round(vix / math.sqrt(252.0), 2)
        await notify_telegram(
            f"🌅 <b>HKY-AI v22 PRE-MARKET BRIEFING ({today})</b>\n━━━━━━━━━━━━━━━━━━\n"
            f"🧠 <b>Active Regime:</b> {reg.replace('_', ' ')}\n"
            f"📊 <b>India VIX:</b> {vix}% (Est. Daily Move: ±{exp_pct}%)\n"
            f"🌐 <b>Global Macro:</b> {s['label']} | USD/INR ₹{s['usdinr']}\n"
            f"📰 <b>Top News ({n['bias']}):</b> {n['headline'][:90]}\n"
            f"📅 <b>Expiries:</b> NIFTY {get_active_expiry('NIFTY', ist_now)} • SENSEX {get_active_expiry('SENSEX', ist_now)}"
        )

async def run_scan_cycle(active_sym: str = ""):
    ist_now = get_ist_now()
    await check_premarket_briefing(ist_now)
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, False)
    sentiment = await asyncio.to_thread(fetch_global_sentiment_sync)
    news = await asyncio.to_thread(fetch_live_news_sync)
    movers_list = await asyncio.to_thread(scan_top_market_movers_sync)

    opt_a = parse_option_key(active_sym) if active_sym else None
    active_base = opt_a["underlying"] if opt_a else active_sym
    base_targets = list(dict.fromkeys(BG_BASE_INDICES + BG_MCX_LIST + MOVERS_CACHE["top_keys"] + ([active_base] if active_base else [])))
    open_bases = [s for s in base_targets if check_market_open(s)[0]]

    if not open_bases:
        if SERVER_POSITIONS: await manage_server_positions({}, [])
        return LATEST_SCAN_SNAPSHOT or None

    usdinr, vix_pct = sentiment["usdinr"], sentiment["vix"]
    prices = await asyncio.to_thread(fetch_batch_ltps_sync, open_bases, usdinr)
    now_sec, signals, candles = int(time.time()), [], {}

    for sym, px in list(prices.items()):
        if len(OHLC_HISTORY.get(sym, [])) < 16: await asyncio.to_thread(seed_symbol_history_sync, sym)
        candle, sig = evaluate_signal(sym, px, now_sec, ist_now)
        candles[sym] = candle
        if sig and sym not in {"NIFTY", "BANKNIFTY", "SENSEX"}: signals.append(sig)

    if active_sym.startswith("OPT|"): CUSTOM_WATCHED_OPTIONS.add(active_sym)
    opt_list = build_dynamic_atm_options(prices, ist_now)
    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_list) if GROWW_CONFIG["access_token"] else {}
    nse_lookups = {}
    for u in {parse_option_key(k)["underlying"] for k in opt_list if parse_option_key(k) and k not in groww_ltps}:
        nse_lookups.update(await asyncio.to_thread(fetch_nse_option_chain_ltps, u))
    feed_source = "GROWW LIVE" if groww_ltps else ("NSE LIVE" if nse_lookups else "LIVE STREAM")

    for opt_key in opt_list:
        opt_meta = parse_option_key(opt_key)
        if not opt_meta: continue
        if len(OHLC_HISTORY.get(opt_key, [])) < 16: await asyncio.to_thread(seed_symbol_history_sync, opt_key)
        u = opt_meta["underlying"]
        spot_px = prices.get(u) or prices.get(f"EQ_{u}", 1000.0)
        greeks = black76_greeks(spot_px, opt_meta["strike"], opt_meta["opt_type"], days_to_expiry(opt_meta["expiry"], ist_now), u, vix_pct)
        opt_ltp = groww_ltps.get(opt_key) or nse_lookups.get(opt_key) or greeks["price"]
        prices[opt_key] = opt_ltp
        opt_c, opt_sig = evaluate_signal(opt_key, opt_ltp, now_sec, ist_now, greeks)
        candles[opt_key] = opt_c
        if opt_sig: signals.append(opt_sig)

    await manage_server_positions(prices, signals)
    snap = {"type": "scan", "time": now_sec, "vix": vix_pct, "sentiment": sentiment, "news": news, "daily_risk": DAILY_RISK, "audit_summary": get_audit_summary(), "closed_audit": CLOSED_AUDIT_LOG[:60], "feed_source": feed_source, "mcx_window_active": is_mcx_evening_window(ist_now), "atm_options": opt_list[:10], "movers": movers_list, "prices": prices, "signals": signals, "server_positions": list(SERVER_POSITIONS.values()), "candles": candles, "metrics": LATEST_METRICS}
    LATEST_SCAN_SNAPSHOT.clear()
    LATEST_SCAN_SNAPSHOT.update(snap)
    return snap

async def background_autonomous_loop():
    while True:
        try:
            if not CONNECTED_CLIENTS: await run_scan_cycle()
        except Exception:
            pass
        await asyncio.sleep(4)

@app.on_event("startup")
async def startup_event():
    load_runtime_state()
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, True)
    asyncio.create_task(background_autonomous_loop())

@app.get("/health")
@app.get("/ping")
def health():
    ist = get_ist_now()
    reg, _ = get_vix_regime(SENTIMENT_CACHE.get("vix", 15.31))
    return {
        "status": "online", "mode": "HKY_AI_NEURAL_V22", "vix_regime": reg,
        "active_executed": sum(1 for p in SERVER_POSITIONS.values() if not p.get("is_shadow")),
        "active_rejected_shadow": sum(1 for p in SERVER_POSITIONS.values() if p.get("is_shadow")),
        "audit_summary": get_audit_summary(), "daily_risk": DAILY_RISK,
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/audit")
def get_dryrun_audit():
    return {"summary": get_audit_summary(), "open_positions": list(SERVER_POSITIONS.values()), "closed_trades": CLOSED_AUDIT_LOG[:120]}

@app.post("/killswitch/reset")
def reset_killswitch():
    DAILY_RISK.update({"halted": False, "halt_reason": "", "realized_pnl": 0.0, "shadow_pnl": 0.0})
    persist_runtime_state()
    return {"ok": True, "daily_risk": DAILY_RISK}

@app.get("/news")
async def get_live_news():
    return await asyncio.to_thread(fetch_live_news_sync)

@app.get("/chain")
async def get_option_chain(underlying: str = "NIFTY"):
    u, ist = underlying.upper().strip() or "NIFTY", get_ist_now()
    nse_ltps = await asyncio.to_thread(fetch_nse_option_chain_ltps, u) if not GROWW_CONFIG["access_token"] else {}
    exp = get_active_expiry(u, ist)
    lookup_key = u if u in ("NIFTY", "BANKNIFTY", "SENSEX", "FINNIFTY") else f"EQ_{u}"
    spot = LATEST_SCAN_SNAPSHOT.get("prices", {}).get(lookup_key) or (await asyncio.to_thread(fetch_batch_ltps_sync, [lookup_key], SENTIMENT_CACHE["usdinr"])).get(lookup_key, 1000.0)
    step, dte, vix = get_stock_strike_step(spot, u), days_to_expiry(exp, ist), SENTIMENT_CACHE["vix"]
    atm = int(round(spot / step) * step)
    strikes = [int(atm + i * step) for i in range(-4, 5) if (atm + i * step) > 0]
    opt_keys = [f"OPT|{u}|{exp}|{k}|{s}" for k in strikes for s in ("CE", "PE")]
    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_keys) if GROWW_CONFIG["access_token"] else {}
    rows, straddle = [], 0.0
    for k in strikes:
        ck, pk = f"OPT|{u}|{exp}|{k}|CE", f"OPT|{u}|{exp}|{k}|PE"
        cg, pg = black76_greeks(spot, k, "CE", dte, u, vix), black76_greeks(spot, k, "PE", dte, u, vix)
        cl, pl = groww_ltps.get(ck) or nse_ltps.get(ck) or cg["price"], groww_ltps.get(pk) or nse_ltps.get(pk) or pg["price"]
        if k == atm: straddle = round(cl + pl, 2)
        rows.append({"strike": k, "is_atm": k == atm, "ce": {"key": ck, "ltp": cl, **cg}, "pe": {"key": pk, "ltp": pl, **pg}})
    return {"underlying": u, "expiry": exp, "expiries": get_upcoming_expiries(u, ist, 4), "spot": round(spot, 2), "atm": atm, "lot_size": get_lot_size(u, ist), "atm_straddle": straddle, "expected_move_pct": round((straddle / max(spot, 1.0)) * 100.0, 2), "pcr": SENTIMENT_CACHE["pcr_nifty"], "vix": vix, "rows": rows}

@app.get("/pulse")
async def http_live_pulse(symbol: str = ""):
    if symbol.startswith("OPT|"): CUSTOM_WATCHED_OPTIONS.add(symbol)
    snap = await run_scan_cycle(symbol) if (not LATEST_SCAN_SNAPSHOT or time.time() - LATEST_SCAN_SNAPSHOT.get("time", 0) > 2.5) else LATEST_SCAN_SNAPSHOT
    return snap or {"type": "market_closed", "sentiment": SENTIMENT_CACHE, "news": NEWS_CACHE, "server_positions": list(SERVER_POSITIONS.values()), "audit_summary": get_audit_summary(), "closed_audit": CLOSED_AUDIT_LOG[:60]}

@app.post("/telegram/test")
async def test_telegram(cfg: ConfigPayload):
    if cfg.token.strip(): TG_CONFIG["token"] = cfg.token.strip()
    if cfg.chat_id.strip(): TG_CONFIG["chat_id"] = cfg.chat_id.strip()
    if cfg.min_score: TG_CONFIG["min_score"] = max(50, min(95, cfg.min_score))
    if cfg.mcx_min_score: TG_CONFIG["mcx_min_score"] = max(50, min(95, cfg.mcx_min_score))
    TG_CONFIG["mcx_after_close_only"] = bool(cfg.mcx_after_close_only)
    if cfg.capital > 0: TG_CONFIG["capital"] = cfg.capital
    if cfg.max_trade_cap > 0: TG_CONFIG["max_trade_cap"] = cfg.max_trade_cap
    TG_CONFIG["fno_pct"], TG_CONFIG["eq_pct"], TG_CONFIG["mcx_pct"] = cfg.fno_pct, cfg.eq_pct, cfg.mcx_pct
    if cfg.daily_max_loss > 0: TG_CONFIG["daily_max_loss"] = cfg.daily_max_loss
    TG_CONFIG["live_orders"] = bool(cfg.live_orders)
    if cfg.groww_token.strip(): GROWW_CONFIG["access_token"] = cfg.groww_token.strip()
    if cfg.groww_totp_token.strip(): GROWW_CONFIG["totp_token"] = cfg.groww_totp_token.strip()
    if cfg.groww_totp_secret.strip(): GROWW_CONFIG["totp_secret"] = cfg.groww_totp_secret.strip()
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, True)
    ist = get_ist_now()
    reg, _ = get_vix_regime(SENTIMENT_CACHE.get("vix", 15.31))
    return await asyncio.to_thread(send_telegram_sync, f"🏛️ <b>HKY-AI v22 NEURAL ENGINE ONLINE</b>\n🧠 Regime: {reg.replace('_', ' ')} | VIX {SENTIMENT_CACHE['vix']}%\n📅 Expiries: NIFTY ({get_active_expiry('NIFTY', ist)}) • SENSEX ({get_active_expiry('SENSEX', ist)})\n🕒 {ist.strftime('%d %b %Y, %I:%M %p IST')}")

@app.get("/history")
def get_history(symbol: str = "", interval: str = "5m"):
    try:
        if not symbol: symbol = f"OPT|NIFTY|{get_active_expiry('NIFTY', get_ist_now())}|25650|CE"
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
                    if tg.get("fno_pct") is not None: TG_CONFIG["fno_pct"] = float(tg["fno_pct"])
                    if tg.get("eq_pct") is not None: TG_CONFIG["eq_pct"] = float(tg["eq_pct"])
                    if tg.get("mcx_pct") is not None: TG_CONFIG["mcx_pct"] = float(tg["mcx_pct"])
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
                await asyncio.sleep(2.5)
            else:
                await asyncio.sleep(4)
    except WebSocketDisconnect:
        pass
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        listener.cancel()
