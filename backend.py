import os, time, json, math, calendar, urllib.request, urllib.parse, http.cookiejar, xml.etree.ElementTree as ET, asyncio
from datetime import datetime, timezone, timedelta, date
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

try:
    import pyotp
except ImportError:
    pyotp = None

app = FastAPI(title="HKY-AI v29 Sniper — Hybrid Angel One Live Data + Groww Execution Engine")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
STATE_FILE = "/tmp/hky_ai_v27_state.json"
ANGEL_TOKEN_CACHE_FILE = "/tmp/hky_angel_tokens.json"

MAX_CONCURRENT_TRADES = 2
MAX_DAILY_TRADES = 8
SYMBOL_COOLDOWN_SEC = 1200  # 20-minute cooldown per symbol

MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDGUINEA", "SILVERMIC", "ALUMINI"}
NSE_FNO_UNIVERSE = [
    "RELIANCE","TCS","HDFCBANK","ICICIBANK","INFY","SBIN","BEL","HAL","RVNL","ADANIPORTS",
    "ADANIENT","BAJAJ-AUTO","M&M","TATAMOTORS","LT","AXISBANK","KOTAKBANK","SUNPHARMA",
    "POWERGRID","NTPC","TATASTEEL","JSWENERGY","BHEL","TRENT","INDIGO","DLF","POLYCAB",
    "PERSISTENT","COFORGE","TECHM","ASIANPAINT","TITAN","BAJFINANCE","IRFC","SWIGGY","ZOMATO"
]
BG_BASE_INDICES = ["NIFTY", "BANKNIFTY", "SENSEX"]
BG_MCX_LIST = ["CRUDEOILM", "NATGASMINI", "GOLDGUINEA", "SILVERMIC", "ALUMINI"]
SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0), "BANKNIFTY": ("^NSEBANK", 1.0), "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"), "NATGASMINI": ("NG=F", "INR"),
    "GOLDGUINEA": ("GC=F", "GOLD8G"), "SILVERMIC": ("SI=F", "SILVER1KG"), "ALUMINI": ("ALI=F", "ALUM1KG")
}
LOT_SIZES = {
    "NIFTY":65,"BANKNIFTY":30,"SENSEX":20,"FINNIFTY":60,"MIDCPNIFTY":120,"RELIANCE":500,"TCS":225,
    "HDFCBANK":650,"ICICIBANK":700,"INFY":400,"SBIN":750,"BEL":1425,"HAL":150,"RVNL":1925,
    "ADANIPORTS":475,"ADANIENT":309,"BAJAJ-AUTO":75,"M&M":200,"TATAMOTORS":550,"LT":175,
    "AXISBANK":625,"KOTAKBANK":400,"SUNPHARMA":350,"POWERGRID":1900,"NTPC":1500,"TATASTEEL":5500,
    "BHEL":2625,"TRENT":100,"INDIGO":150,"DLF":825,"ASIANPAINT":250,"TITAN":175,"BAJFINANCE":750,
    "IRFC":5425,"PERSISTENT":250,"COFORGE":150,"POLYCAB":125,"TECHM":600,"JSWENERGY":750
}
MCX_MARGINS = {"CRUDEOILM":25000,"NATGASMINI":14500,"GOLDGUINEA":11000,"SILVERMIC":21000,"ALUMINI":24000}
MCX_MULTIPLIERS = {"CRUDEOILM":10,"NATGASMINI":250,"GOLDGUINEA":1,"SILVERMIC":1,"ALUMINI":1000}
STRIKE_STEPS = {"NIFTY":50,"BANKNIFTY":100,"SENSEX":100,"FINNIFTY":50,"MIDCPNIFTY":25}
FIXED_ANNUAL_HOLIDAYS = {(1,26),(5,1),(8,15),(10,2),(12,25)}
DATED_HOLIDAYS = {
    "2026-12-25","2027-01-26","2027-03-08","2027-03-22","2027-03-26","2027-04-14",
    "2027-04-15","2027-05-01","2027-08-15","2027-10-02","2027-10-29","2027-11-15","2027-12-25"
}

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "84")),
    "mcx_min_score": int(os.getenv("MCX_CONFLUENCE_SCORE", "80")),
    "mcx_after_close_only": True,
    "capital": float(os.getenv("TRADING_CAPITAL", "100000")),
    "max_trade_cap": float(os.getenv("MAX_TRADE_CAP", "25000")),
    "fno_pct": 50.0, "eq_pct": 25.0, "mcx_pct": 25.0,
    "daily_max_loss": float(os.getenv("DAILY_MAX_LOSS", "3500")),
    "live_orders": os.getenv("GROWW_LIVE_ORDERS", "false").lower() == "true",
    "strict_broker_live": True
}

ANGEL_CONFIG = {
    "api_key": os.getenv("ANGEL_API_KEY", "").strip(),
    "client_id": os.getenv("ANGEL_CLIENT_ID", "").strip(),
    "mpin": os.getenv("ANGEL_MPIN", "").strip(),
    "totp_secret": os.getenv("ANGEL_TOTP_SECRET", "").strip(),
    "jwt_token": "",
    "refresh_token": "",
    "feed_token": "",
    "login_date": "",
    "last_error": "",
    "connected": False
}

GROWW_CONFIG = {
    "access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip(),
    "totp_token": os.getenv("GROWW_TOTP_TOKEN", "").strip(),
    "totp_secret": os.getenv("GROWW_TOTP_SECRET", "").strip(),
    "token_minted_date": ""
}

ANGEL_INDEX_TOKENS = {
    "NIFTY": ("NSE", "99926000"),
    "BANKNIFTY": ("NSE", "99926009"),
    "SENSEX": ("BSE", "99919000")
}
ANGEL_SCRIP_MAP = {"date": "", "by_key": {}, "by_exch_token": {}, "loading": False}

DAILY_RISK = {
    "date": "", "realized_pnl": 0.0, "live_unrealized": 0.0, "shadow_pnl": 0.0,
    "charges_paid": 0.0, "trades_taken": 0, "loss_streak": 0,
    "cooldown_until": 0, "halted": False, "halt_reason": ""
}
CLOSED_AUDIT_LOG = []
SENTIMENT_CACHE = {"updated_at":0.0,"score":0,"label":"NEUTRAL","vix":15.0,"usdinr":93.0,"crude":90.0,"pcr_nifty":0.90,"vol_pcr_nifty":1.0}
NEWS_CACHE = {"updated_at":0.0,"score":0,"bias":"NEUTRAL","headline":"Monitoring live market feeds","items":[]}
HISTORY_CACHE = {}
HISTORY_CACHE_TTL = 55.0
LAST_GOOD_PRICES, LAST_GOOD_VOLUMES, LAST_FETCH_TS = {}, {}, 0.0
NSE_CHAIN_CACHE, NSE_VOL_CACHE, NSE_EXPIRY_CACHE = {}, {}, {}
MOVERS_CACHE = {"updated_at":0.0,"list":[],"top_keys":["EQ_BEL","EQ_TCS","EQ_ADANIPORTS","EQ_RELIANCE"]}
CUSTOM_WATCHED_OPTIONS = set()
CANDLE_BUFFERS, OHLC_HISTORY, LAST_SIGNAL_TS, SERVER_POSITIONS, LATEST_METRICS, LATEST_SCAN_SNAPSHOT = {}, {}, {}, {}, {}, {}
PRICE_TAPE, CONNECTED_CLIENTS = {}, set()
BULL_NEWS_WORDS = ("rally","surge","jump","soar","breakout","rate cut","upgrade","buy","record high","inflow","fii buy","rebound","bullish","strong earnings")
BEAR_NEWS_WORDS = ("crash","slump","plunge","sell-off","selloff","tumble","rate hike","downgrade","fii sell","outflow","war","conflict","inflation spike","bearish","weak")


class ConfigPayload(BaseModel):
    token: str = ""
    chat_id: str = ""
    min_score: int = 84
    mcx_min_score: int = 80
    mcx_after_close_only: bool = True
    angel_api_key: str = ""
    angel_client_id: str = ""
    angel_mpin: str = ""
    angel_totp_secret: str = ""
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


def get_lot_size(u: str, dt: datetime = None):
    u, dt = u.upper(), dt or get_ist_now()
    return (25 if dt.year >= 2027 else 20) if u == "SENSEX" else LOT_SIZES.get(u, 250)


def persist_runtime_state():
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump({
                "positions": SERVER_POSITIONS,
                "daily_risk": DAILY_RISK,
                "closed_audit": CLOSED_AUDIT_LOG[:180],
                "angel_creds": {
                    "api_key": ANGEL_CONFIG["api_key"],
                    "client_id": ANGEL_CONFIG["client_id"],
                    "mpin": ANGEL_CONFIG["mpin"],
                    "totp_secret": ANGEL_CONFIG["totp_secret"]
                }
            }, f)
    except Exception:
        pass


def load_runtime_state():
    try:
        if os.path.exists(STATE_FILE):
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                d = json.load(f)
                if isinstance(d.get("positions"), dict):
                    SERVER_POSITIONS.update(d["positions"])
                if isinstance(d.get("daily_risk"), dict):
                    DAILY_RISK.update(d["daily_risk"])
                if isinstance(d.get("closed_audit"), list):
                    CLOSED_AUDIT_LOG.clear()
                    CLOSED_AUDIT_LOG.extend(d["closed_audit"][:180])
                ac = d.get("angel_creds")
                if isinstance(ac, dict):
                    for k in ("api_key", "client_id", "mpin", "totp_secret"):
                        if ac.get(k) and not ANGEL_CONFIG[k]:
                            ANGEL_CONFIG[k] = str(ac[k]).strip()
    except Exception:
        pass


def get_live_unrealized_pnl(prices: dict = None) -> float:
    total = 0.0
    for sym, pos in SERVER_POSITIONS.items():
        if pos.get("is_shadow"):
            continue
        ltp = (prices.get(sym) if prices else None) or pos.get("ltp", pos["entry"])
        pts = (pos["entry"] - ltp) if pos["action"] == "SHORT" else (ltp - pos["entry"])
        total += pts * pos.get("mult", 1)
    return round(total, 2)


def get_active_executed_count() -> int:
    return sum(1 for p in SERVER_POSITIONS.values() if not p.get("is_shadow"))


def check_daily_risk_guard(ist_now: datetime, prices: dict = None) -> bool:
    today = ist_now.strftime("%Y-%m-%d")
    if DAILY_RISK["date"] != today:
        DAILY_RISK.update({
            "date": today, "realized_pnl": 0.0, "live_unrealized": 0.0, "shadow_pnl": 0.0,
            "charges_paid": 0.0, "trades_taken": 0, "loss_streak": 0,
            "cooldown_until": 0, "halted": False, "halt_reason": ""
        })
        persist_runtime_state()
    live_unrl = get_live_unrealized_pnl(prices)
    DAILY_RISK["live_unrealized"] = live_unrl
    combined_today = round(DAILY_RISK["realized_pnl"] + live_unrl, 2)
    if combined_today <= -abs(TG_CONFIG["daily_max_loss"]):
        DAILY_RISK["halted"] = True
        DAILY_RISK["halt_reason"] = f"Live Drawdown Guard (₹{combined_today:,.0f})"
        persist_runtime_state()
        return False
    if DAILY_RISK.get("trades_taken", 0) >= MAX_DAILY_TRADES:
        return False
    if get_active_executed_count() >= MAX_CONCURRENT_TRADES:
        return False
    if time.time() < DAILY_RISK.get("cooldown_until", 0):
        return False
    return not DAILY_RISK["halted"]


# ---------------- ANGEL ONE SMARTAPI (ZERO-DEPENDENCY REST + TOTP + CANDLES) ----------------
def angel_headers(include_auth: bool = True) -> dict:
    h = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-UserType": "USER",
        "X-SourceID": "WEB",
        "X-ClientLocalIP": "127.0.0.1",
        "X-ClientPublicIP": "127.0.0.1",
        "X-MACAddress": "00:00:00:00:00:00",
        "X-PrivateKey": ANGEL_CONFIG["api_key"]
    }
    if include_auth and ANGEL_CONFIG["jwt_token"]:
        tok = ANGEL_CONFIG["jwt_token"]
        h["Authorization"] = tok if tok.startswith("Bearer ") else f"Bearer {tok}"
    return h


def angel_login_sync(force: bool = False) -> dict:
    ak, cid, mpin, tsec = ANGEL_CONFIG["api_key"], ANGEL_CONFIG["client_id"], ANGEL_CONFIG["mpin"], ANGEL_CONFIG["totp_secret"]
    if not (ak and cid and mpin and tsec):
        ANGEL_CONFIG["connected"] = False
        ANGEL_CONFIG["last_error"] = "Angel One credentials not set"
        return {"ok": False, "error": ANGEL_CONFIG["last_error"]}
    if pyotp is None:
        ANGEL_CONFIG["connected"] = False
        ANGEL_CONFIG["last_error"] = "pyotp not installed"
        return {"ok": False, "error": ANGEL_CONFIG["last_error"]}
    today = get_ist_now().strftime("%Y-%m-%d")
    if not force and ANGEL_CONFIG["jwt_token"] and ANGEL_CONFIG["login_date"] == today:
        ANGEL_CONFIG["connected"] = True
        return {"ok": True, "cached": True}
    try:
        totp_code = pyotp.TOTP(tsec.replace(" ", "")).now()
        payload = json.dumps({"clientcode": cid, "password": mpin, "totp": totp_code}).encode("utf-8")
        req = urllib.request.Request(
            "https://apiconnect.angelone.in/rest/auth/angelbroking/user/v1/loginByPassword",
            data=payload, headers=angel_headers(include_auth=False), method="POST"
        )
        with urllib.request.urlopen(req, timeout=8) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if body.get("status") and isinstance(body.get("data"), dict) and body["data"].get("jwtToken"):
            ANGEL_CONFIG["jwt_token"] = body["data"]["jwtToken"]
            ANGEL_CONFIG["refresh_token"] = body["data"].get("refreshToken", "")
            ANGEL_CONFIG["feed_token"] = body["data"].get("feedToken", "")
            ANGEL_CONFIG["login_date"] = today
            ANGEL_CONFIG["connected"] = True
            ANGEL_CONFIG["last_error"] = ""
            return {"ok": True, "message": "Angel One SmartAPI Connected"}
        ANGEL_CONFIG["connected"] = False
        ANGEL_CONFIG["last_error"] = body.get("message") or body.get("errorcode") or "Login failed"
        return {"ok": False, "error": ANGEL_CONFIG["last_error"]}
    except Exception as e:
        ANGEL_CONFIG["connected"] = False
        ANGEL_CONFIG["last_error"] = str(e)
        return {"ok": False, "error": str(e)}


def to_angel_option_tsym(om: dict) -> str:
    exp_compact = om["expiry"].replace(" ", "").upper()
    return f"{om['underlying'].upper()}{exp_compact}{int(om['strike'])}{om['opt_type'].upper()}"


def load_angel_scrip_master_sync(force: bool = False):
    today = get_ist_now().strftime("%Y-%m-%d")
    if not force and ANGEL_SCRIP_MAP["date"] == today and ANGEL_SCRIP_MAP["by_key"]:
        return
    if ANGEL_SCRIP_MAP["loading"]:
        return
    if not force and os.path.exists(ANGEL_TOKEN_CACHE_FILE):
        try:
            with open(ANGEL_TOKEN_CACHE_FILE, "r", encoding="utf-8") as f:
                c = json.load(f)
            if c.get("date") == today and c.get("by_key"):
                ANGEL_SCRIP_MAP["date"] = today
                ANGEL_SCRIP_MAP["by_key"] = c["by_key"]
                ANGEL_SCRIP_MAP["by_exch_token"] = c["by_exch_token"]
                return
        except Exception:
            pass
    ANGEL_SCRIP_MAP["loading"] = True
    try:
        raw_bytes = None
        for url in (
            "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
            "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
        ):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Accept-Encoding": "identity"})
                with urllib.request.urlopen(req, timeout=20) as resp:
                    raw_bytes = resp.read()
                if raw_bytes and len(raw_bytes) > 1000000:
                    break
            except Exception:
                continue
        if not raw_bytes:
            return
        items = json.loads(raw_bytes.decode("utf-8"))
        by_key = dict(ANGEL_INDEX_TOKENS)
        eq_set = set(NSE_FNO_UNIVERSE)
        mcx_best = {}
        opt_underlyings = {"NIFTY", "BANKNIFTY", "SENSEX"} | eq_set
        for it in items:
            exch = it.get("exch_seg", "")
            tok = str(it.get("token", ""))
            sym = str(it.get("symbol", "")).upper()
            name = str(it.get("name", "")).upper()
            itype = str(it.get("instrumenttype", "")).upper()
            if not tok or not sym:
                continue
            if exch == "NSE" and sym.endswith("-EQ"):
                base = sym[:-3]
                if base in eq_set:
                    by_key[f"EQ_{base}"] = ("NSE", tok)
            elif exch in ("NFO", "BFO") and itype in ("OPTIDX", "OPTSTK") and name in opt_underlyings:
                exp_raw = str(it.get("expiry", "")).upper()
                try:
                    exp_dt = datetime.strptime(exp_raw, "%d%b%Y")
                    exp_tag = exp_dt.strftime("%d %b %y").upper()
                    strike_v = int(round(float(it.get("strike", 0)) / 100.0))
                    otype = "CE" if sym.endswith("CE") else ("PE" if sym.endswith("PE") else "")
                    if otype and strike_v > 0:
                        opt_k = f"OPT|{name}|{exp_tag}|{strike_v}|{otype}"
                        by_key[opt_k] = (exch, tok)
                except Exception:
                    pass
            elif exch == "MCX" and itype == "FUTCOM" and name in MCX_SYMBOLS:
                exp_raw = str(it.get("expiry", "")).upper()
                try:
                    exp_dt = datetime.strptime(exp_raw, "%d%b%Y").date()
                    if exp_dt >= get_ist_now().date():
                        prev = mcx_best.get(name)
                        if prev is None or exp_dt < prev[0]:
                            mcx_best[name] = (exp_dt, tok)
                except Exception:
                    pass
        for mname, (_, mtok) in mcx_best.items():
            by_key[mname] = ("MCX", mtok)
        by_exch_token = {f"{ex}:{tk}": k for k, (ex, tk) in by_key.items()}
        ANGEL_SCRIP_MAP["date"] = today
        ANGEL_SCRIP_MAP["by_key"] = by_key
        ANGEL_SCRIP_MAP["by_exch_token"] = by_exch_token
        try:
            with open(ANGEL_TOKEN_CACHE_FILE, "w", encoding="utf-8") as f:
                json.dump({"date": today, "by_key": by_key, "by_exch_token": by_exch_token}, f)
        except Exception:
            pass
    except Exception:
        pass
    finally:
        ANGEL_SCRIP_MAP["loading"] = False


def angel_search_token_sync(key: str):
    if not ANGEL_CONFIG["jwt_token"]:
        return None
    exch, query = "", ""
    om = parse_option_key(key)
    if om:
        exch = "BFO" if om["underlying"] in ("SENSEX", "BANKEX") else "NFO"
        query = to_angel_option_tsym(om)
    elif key.startswith("EQ_"):
        exch, query = "NSE", f"{key[3:]}-EQ"
    elif key in MCX_SYMBOLS:
        exch, query = "MCX", key
    else:
        return None
    try:
        req = urllib.request.Request(
            "https://apiconnect.angelone.in/rest/secure/angelbroking/order/v1/searchScrip",
            data=json.dumps({"exchange": exch, "searchscrip": query}).encode("utf-8"),
            headers=angel_headers(True), method="POST"
        )
        with urllib.request.urlopen(req, timeout=4) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        rows = body.get("data") or []
        for r in rows:
            ts = str(r.get("tradingsymbol", "")).upper()
            tk = str(r.get("symboltoken", ""))
            if not tk:
                continue
            if (om and ts == query) or (key.startswith("EQ_") and ts == query) or (key in MCX_SYMBOLS and ts.startswith(key) and ts.endswith("FUT")):
                ANGEL_SCRIP_MAP["by_key"][key] = (exch, tk)
                ANGEL_SCRIP_MAP["by_exch_token"][f"{exch}:{tk}"] = key
                return (exch, tk)
    except Exception:
        pass
    return None


def fetch_angel_live_ltps_sync(keys: list) -> dict:
    if not ANGEL_CONFIG["api_key"] or not keys:
        return {}
    if not ANGEL_CONFIG["jwt_token"] or ANGEL_CONFIG["login_date"] != get_ist_now().strftime("%Y-%m-%d"):
        res = angel_login_sync(False)
        if not res.get("ok"):
            return {}
    if not ANGEL_SCRIP_MAP["by_key"]:
        load_angel_scrip_master_sync(False)

    exch_tokens = {}
    token_to_keys = {}
    for k in keys:
        pair = ANGEL_SCRIP_MAP["by_key"].get(k) or ANGEL_INDEX_TOKENS.get(k)
        if not pair and len(keys) <= 25:
            pair = angel_search_token_sync(k)
        if pair:
            exch, tok = pair
            exch_tokens.setdefault(exch, [])
            if tok not in exch_tokens[exch]:
                exch_tokens[exch].append(tok)
            token_to_keys.setdefault(f"{exch}:{tok}", []).append(k)

    if not exch_tokens:
        return {}

    out = {}
    flat = [(ex, tk) for ex, tks in exch_tokens.items() for tk in tks]
    for i in range(0, len(flat), 45):
        chunk = flat[i:i+45]
        payload_ex = {}
        for ex, tk in chunk:
            payload_ex.setdefault(ex, []).append(tk)
        try:
            req = urllib.request.Request(
                "https://apiconnect.angelone.in/rest/secure/angelbroking/market/v1/quote/",
                data=json.dumps({"mode": "FULL", "exchangeTokens": payload_ex}).encode("utf-8"),
                headers=angel_headers(True), method="POST"
            )
            with urllib.request.urlopen(req, timeout=4.5) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            if body.get("errorcode") in ("AG8001", "AG8002"):
                angel_login_sync(True)
                continue
            fetched = (body.get("data") or {}).get("fetched") or []
            for row in fetched:
                ex = row.get("exchange", "")
                tk = str(row.get("symbolToken", ""))
                ltp = float(row.get("ltp") or 0.0)
                tvol = float(row.get("tradeVolume") or 0.0)
                if ltp > 0:
                    for orig_k in token_to_keys.get(f"{ex}:{tk}", []):
                        out[orig_k] = round(ltp, 2)
                        if tvol > 0:
                            LAST_GOOD_VOLUMES[orig_k] = tvol
        except Exception:
            continue
    return out


def fetch_angel_candles_sync(key: str, interval: str = "5m") -> list:
    if not ANGEL_CONFIG["connected"] or not ANGEL_CONFIG["jwt_token"]:
        return []
    if not ANGEL_SCRIP_MAP["by_key"]:
        load_angel_scrip_master_sync(False)
    pair = ANGEL_SCRIP_MAP["by_key"].get(key) or ANGEL_INDEX_TOKENS.get(key) or angel_search_token_sync(key)
    if not pair:
        return []
    exch, tok = pair
    iv_map = {"1m": "ONE_MINUTE", "2m": "THREE_MINUTE", "5m": "FIVE_MINUTE", "15m": "FIFTEEN_MINUTE", "1h": "ONE_HOUR"}
    a_iv = iv_map.get(interval, "FIVE_MINUTE")
    end_dt = get_ist_now()
    days_back = 4 if interval in ("1m", "2m") else (10 if interval == "5m" else 20)
    start_dt = end_dt - timedelta(days=days_back)
    payload = {
        "exchange": exch,
        "symboltoken": tok,
        "interval": a_iv,
        "fromdate": start_dt.strftime("%Y-%m-%d %H:%M"),
        "todate": end_dt.strftime("%Y-%m-%d %H:%M")
    }
    try:
        req = urllib.request.Request(
            "https://apiconnect.angelone.in/rest/secure/angelbroking/historical/v1/getCandleData",
            data=json.dumps(payload).encode("utf-8"),
            headers=angel_headers(True), method="POST"
        )
        with urllib.request.urlopen(req, timeout=4.0) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if not body.get("status") or not isinstance(body.get("data"), list):
            return []
        candles = []
        for row in body["data"]:
            if not isinstance(row, list) or len(row) < 6:
                continue
            dt_obj = datetime.fromisoformat(str(row[0]).replace("Z", "+00:00"))
            candles.append({
                "time": int(dt_obj.timestamp()),
                "open": round(float(row[1]), 2),
                "high": round(float(row[2]), 2),
                "low": round(float(row[3]), 2),
                "close": round(float(row[4]), 2),
                "volume": int(float(row[5] or 0))
            })
        return candles[-140:]
    except Exception:
        return []


# ---------------- GROWW EXECUTION (FREE TRIAL ORDERS API) ----------------
def refresh_groww_totp_token_sync(force: bool = False) -> str:
    tt, ts = GROWW_CONFIG["totp_token"], GROWW_CONFIG["totp_secret"]
    if not tt or not ts or pyotp is None:
        return GROWW_CONFIG["access_token"]
    today = get_ist_now().strftime("%Y-%m-%d")
    if not force and GROWW_CONFIG["access_token"] and GROWW_CONFIG["token_minted_date"] == today:
        return GROWW_CONFIG["access_token"]
    try:
        req = urllib.request.Request(
            "https://api.groww.in/v1/token/api/access",
            data=json.dumps({"key_type":"totp","totp":pyotp.TOTP(ts).now()}).encode("utf-8"),
            headers={"Authorization":f"Bearer {tt}","Content-Type":"application/json","Accept":"application/json"}
        )
        with urllib.request.urlopen(req, timeout=6) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            tok = body.get("token") or body.get("payload",{}).get("token","")
            if tok:
                GROWW_CONFIG["access_token"], GROWW_CONFIG["token_minted_date"] = tok.strip(), today
    except Exception:
        pass
    return GROWW_CONFIG["access_token"]


def is_trading_holiday(d: date):
    return d.weekday() >= 5 or (d.month, d.day) in FIXED_ANNUAL_HOLIDAYS or d.isoformat() in DATED_HOLIDAYS

def adjust_for_holiday(d: date):
    cur = d
    for _ in range(7):
        if not is_trading_holiday(cur):
            return cur
        cur -= timedelta(days=1)
    return cur

def last_weekday_of_month(y: int, m: int, wd: int):
    d = date(y, m, calendar.monthrange(y, m)[1])
    return adjust_for_holiday(d - timedelta(days=(d.weekday() - wd) % 7))

def get_upcoming_expiries(u: str, ref_dt: datetime, count: int = 4):
    u, live_list = u.upper(), NSE_EXPIRY_CACHE.get(u.upper(), [])
    if live_list:
        valid = [e for e in live_list if datetime.strptime(e,"%d %b %y").date() > ref_dt.date() or (datetime.strptime(e,"%d %b %y").date() == ref_dt.date() and (ref_dt.hour < 15 or (ref_dt.hour == 15 and ref_dt.minute < 30)))]
        if valid:
            return valid[:count]
    res, cur = [], ref_dt.date()
    past_close = ref_dt.hour > 15 or (ref_dt.hour == 15 and ref_dt.minute >= 30)
    if u in ("NIFTY", "SENSEX"):
        cand = cur + timedelta(days=((3 if u == "SENSEX" else 1) - cur.weekday()) % 7)
        for _ in range(count + 2):
            adj = adjust_for_holiday(cand)
            if adj > cur or (adj == cur and not past_close):
                s = adj.strftime("%d %b %y").upper()
                if s not in res:
                    res.append(s)
            cand += timedelta(days=7)
            if len(res) >= count:
                break
    else:
        y, m = cur.year, cur.month
        for _ in range(count + 2):
            adj = last_weekday_of_month(y, m, 3 if u == "BANKEX" else 1)
            if adj > cur or (adj == cur and not past_close):
                s = adj.strftime("%d %b %y").upper()
                if s not in res:
                    res.append(s)
            m += 1
            if m > 12:
                m, y = 1, y + 1
            if len(res) >= count:
                break
    return res

def get_active_expiry(u: str, ref_dt: datetime):
    exps = get_upcoming_expiries(u, ref_dt, 1)
    return exps[0] if exps else ref_dt.strftime("%d %b %y").upper()

def get_mcx_active_expiry(sym: str, ref_dt: datetime):
    y, m = ref_dt.year, ref_dt.month
    if sym == "SILVERMIC":
        tm = next((cm for cm in [2,4,6,8,11] if cm > m or (cm == m and ref_dt.day <= 22)), 2)
        ty = y + (1 if tm < m else 0)
        return adjust_for_holiday(date(ty, tm, min(26, calendar.monthrange(ty, tm)[1])))
    if ref_dt.day > (15 if sym == "CRUDEOILM" else 24):
        m += 1
        if m > 12:
            m, y = 1, y + 1
    td = 18 if sym == "CRUDEOILM" else (27 if sym == "NATGASMINI" else calendar.monthrange(y, m)[1])
    return adjust_for_holiday(date(y, m, min(td, calendar.monthrange(y, m)[1])))

def get_stock_strike_step(spot: float, u: str):
    u = u.upper()
    return float(STRIKE_STEPS[u]) if u in STRIKE_STEPS else (5.0 if spot < 300 else (10.0 if spot < 600 else (20.0 if spot < 1500 else (50.0 if spot < 3500 else 100.0))))

def is_mcx_evening_window(ist_dt: datetime):
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (15*60+30) <= mins <= (23*60+35) if TG_CONFIG["mcx_after_close_only"] else (9*60) <= mins <= (23*60+35)

def days_to_expiry(exp_str: str, ref_dt: datetime):
    try:
        return max((datetime.strptime(exp_str.strip(),"%d %b %y").replace(hour=15,minute=30,tzinfo=IST) - ref_dt).total_seconds()/86400.0, 0.05)
    except Exception:
        return 2.0

def build_dynamic_atm_options(prices: dict, ist_now: datetime):
    auto_opts, cur_min = [], ist_now.hour * 60 + ist_now.minute
    for idx_sym, def_px in (("NIFTY",25960.0),("SENSEX",84500.0),("BANKNIFTY",64200.0)):
        spot = prices.get(idx_sym, def_px)
        step = get_stock_strike_step(spot, idx_sym)
        atm, exp = int(round(spot / step) * step), get_active_expiry(idx_sym, ist_now)
        auto_opts.extend([f"OPT|{idx_sym}|{exp}|{atm}|CE", f"OPT|{idx_sym}|{exp}|{atm}|PE"])
        if idx_sym in ("NIFTY","SENSEX") and days_to_expiry(exp, ist_now) <= 1.0 and cur_min >= (10*60+15):
            auto_opts.extend([
                f"OPT|{idx_sym}|{exp}|{int(atm+2*step)}|CE", f"OPT|{idx_sym}|{exp}|{int(atm+3*step)}|CE",
                f"OPT|{idx_sym}|{exp}|{int(atm-2*step)}|PE", f"OPT|{idx_sym}|{exp}|{int(atm-3*step)}|PE"
            ])
    for eq_key in MOVERS_CACHE["top_keys"][:2]:
        stk, spot = eq_key.replace("EQ_",""), prices.get(eq_key)
        if spot and spot > 0:
            step = get_stock_strike_step(spot, stk)
            atm, exp = int(round(spot / step) * step), get_active_expiry(stk, ist_now)
            auto_opts.extend([f"OPT|{stk}|{exp}|{atm}|CE", f"OPT|{stk}|{exp}|{atm}|PE"])
    for pk in list(SERVER_POSITIONS.keys()):
        if pk.startswith("OPT|") and pk not in auto_opts:
            auto_opts.append(pk)
    return list(dict.fromkeys(auto_opts + list(CUSTOM_WATCHED_OPTIONS)))

def send_telegram_sync(html_text: str, token: str = "", chat_id: str = ""):
    tok, cid = (token or TG_CONFIG["token"]).strip(), (chat_id or TG_CONFIG["chat_id"]).strip()
    if not tok or not cid:
        return {"ok": False, "error": "Missing Telegram credentials"}
    try:
        req = urllib.request.Request(
            f"https://api.telegram.org/bot{tok}/sendMessage",
            data=json.dumps({"chat_id":cid,"text":html_text,"parse_mode":"HTML","disable_web_page_preview":True}).encode("utf-8"),
            headers={"Content-Type":"application/json"}
        )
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
    p = key.split("|")
    return {"underlying":p[1],"expiry":p[2],"strike":float(p[3]),"opt_type":p[4].upper()} if len(p) == 5 else None

def format_display_name(key: str):
    opt = parse_option_key(key)
    if opt:
        return f"{opt['underlying']} {int(opt['strike'])} {opt['opt_type']} ({opt['expiry']})"
    if key in MCX_SYMBOLS:
        return f"MCX: {key} {get_mcx_active_expiry(key, get_ist_now()).strftime('%d %b %y').upper()} FUT"
    return key.replace("EQ_","NSE: ")

def to_groww_symbol(opt_meta: dict):
    exch = "BSE" if opt_meta["underlying"] in ("SENSEX","BANKEX") else "NSE"
    return f"{exch}_{opt_meta['underlying']}{opt_meta['expiry'].replace(' ','').upper()}{int(opt_meta['strike'])}{opt_meta['opt_type']}"

def evaluate_capital_and_sizing(sym: str, seg: str, price: float, ist_now: datetime, sl_dist: float = 0.0, is_otm_lotto: bool = False):
    net_acc = max(1000.0, TG_CONFIG["capital"] + DAILY_RISK["realized_pnl"])
    pct_map = {"FNO":TG_CONFIG["fno_pct"],"EQ":TG_CONFIG["eq_pct"],"MCX":TG_CONFIG["mcx_pct"]}
    seg_pool = net_acc * (pct_map.get(seg, 25.0) / 100.0)
    total_used = sum(p.get("capital_used",0.0) for p in SERVER_POSITIONS.values() if not p.get("is_shadow"))
    seg_used = sum(p.get("capital_used",0.0) for p in SERVER_POSITIONS.values() if not p.get("is_shadow") and p.get("segment") == seg)
    free_seg = round(max(0.0, min(max(0.0, net_acc - total_used), seg_pool - seg_used)), 2)
    max_risk_per_trade = max(1000.0, abs(TG_CONFIG["daily_max_loss"]) * 0.42)  # Cap single-trade risk (~₹1,470 on ₹3,500 limit)

    if seg == "FNO":
        opt = parse_option_key(sym); lot = get_lot_size(opt["underlying"], ist_now) if opt else 65
        unit_cost = round(price * lot, 2)
        budget = min(max(4500.0 if is_otm_lotto else TG_CONFIG["max_trade_cap"], unit_cost), free_seg)
        lots = max(1, int(budget // max(unit_cost, 1.0))) if free_seg >= unit_cost else 1
        if sl_dist > 0 and (sl_dist * lot) > 0:
            risk_lots = max(1, int(max_risk_per_trade // (sl_dist * lot)))
            lots = min(lots, risk_lots)
        req_cap, qty, mult = round(unit_cost * lots, 2), lots * lot, lots * lot
    elif seg == "MCX":
        unit_cost = float(MCX_MARGINS.get(sym, 20000))
        budget = min(max(TG_CONFIG["max_trade_cap"], unit_cost), free_seg)
        lots = max(1, int(budget // max(unit_cost, 1.0))) if free_seg >= unit_cost else 1
        req_cap, qty, mult = round(unit_cost * lots, 2), lots, MCX_MULTIPLIERS.get(sym, 1) * lots
    else:
        qty = max(1, int(min(TG_CONFIG["max_trade_cap"], max(free_seg, price)) // max(price, 1.0)))
        if sl_dist > 0:
            qty = min(qty, max(1, int(max_risk_per_trade // sl_dist)))
        req_cap, mult = round(price * qty, 2), qty
    approved = (free_seg + 1.0) >= req_cap
    return {"approved":approved,"req_cap":req_cap,"avail_cap":free_seg,"qty":qty,"mult":mult,"reject_reason":"" if approved else f"Insufficient funds: Required ₹{int(req_cap):,} • Available ₹{int(free_seg):,}"}

def estimate_indian_charges(entry: float, exit_px: float, mult: int, seg: str) -> float:
    turnover = (entry + exit_px) * max(1, mult)
    slippage = turnover * 0.0005
    if seg == "FNO":
        brok, stt = 40.0, exit_px * max(1, mult) * 0.00125
    elif seg == "MCX":
        brok, stt = 40.0, turnover * 0.0004
    else:
        brok, stt = min(40.0, turnover * 0.0006), turnover * 0.00025
    exch_gst = turnover * 0.00035
    return round(brok + stt + exch_gst + slippage, 2)

def place_groww_order_sync(sym: str, action: str, price: float, qty: int):
    if not TG_CONFIG["live_orders"] or not GROWW_CONFIG["access_token"]:
        return {"mode":"PAPER","status":"EXECUTED_PAPER"}
    opt = parse_option_key(sym)
    if opt:
        exchange, segment, product, t_sym = ("BSE" if opt["underlying"] in ("SENSEX","BANKEX") else "NSE"), "FNO", "NRML", f"{opt['underlying']}{opt['expiry'].replace(' ','').upper()}{int(opt['strike'])}{opt['opt_type']}"
    elif sym in MCX_SYMBOLS:
        return {"mode":"PAPER","status":"MCX_PAPER_ONLY"}
    else:
        exchange, segment, product, t_sym = "NSE", "CASH", "MIS", sym.replace("EQ_","")
    body = {"trading_symbol":t_sym,"quantity":int(qty),"price":round(price*(1.004 if action=="BUY" else 0.996),1),"validity":"DAY","exchange":exchange,"segment":segment,"product":product,"order_type":"LIMIT","transaction_type":action,"order_reference_id":f"HKY-{int(time.time())}"}
    try:
        req = urllib.request.Request("https://api.groww.in/v1/order/create", data=json.dumps(body).encode("utf-8"), headers={"Authorization":f"Bearer {GROWW_CONFIG['access_token']}","Content-Type":"application/json","X-API-VERSION":"1.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return {"status":"FAILURE","error":str(e)}

def fetch_live_news_sync():
    now = time.time()
    if now - NEWS_CACHE["updated_at"] < 45:
        return NEWS_CACHE
    items, total = [], 0
    for url in ("https://www.livemint.com/rss/markets","https://news.google.com/rss/search?q=Nifty+OR+Sensex+OR+RBI+OR+MCX+India&hl=en-IN&gl=IN&ceid=IN:en"):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent":"Mozilla/5.0"}), timeout=4) as resp:
                for it in ET.fromstring(resp.read()).findall(".//item")[:6]:
                    title = (it.findtext("title") or "").strip()
                    if not title:
                        continue
                    low = title.lower()
                    sc = (sum(1 for w in BULL_NEWS_WORDS if w in low) - sum(1 for w in BEAR_NEWS_WORDS if w in low)) * 15
                    total += sc; items.append({"title":title[:110],"impact":sc})
        except Exception:
            continue
    if items:
        cl = max(-100, min(100, total))
        NEWS_CACHE.update({"updated_at":now,"score":cl,"bias":"BULLISH" if cl>=15 else ("BEARISH" if cl<=-15 else "NEUTRAL"),"headline":items[0]["title"],"items":items[:8]})
    return NEWS_CACHE

def fetch_groww_live_ltps(opt_keys: list):
    tok = GROWW_CONFIG["access_token"]
    if not tok or not opt_keys:
        return {}
    sym_map = {to_groww_symbol(parse_option_key(k)): k for k in opt_keys if parse_option_key(k)}
    if not sym_map:
        return {}
    try:
        with urllib.request.urlopen(urllib.request.Request(f"https://api.groww.in/v1/live-data/ltp?segment=FNO&exchange_symbols={urllib.parse.quote(','.join(sym_map.keys()))}", headers={"Authorization":f"Bearer {tok}","Accept":"application/json","X-API-VERSION":"1.0"}), timeout=3.5) as resp:
            pl = json.loads(resp.read().decode("utf-8")).get("payload",{})
            return {orig: round(float(pl[g]), 2) for g, orig in sym_map.items() if g in pl and float(pl[g]) > 0}
    except Exception:
        return {}

def norm_cdf(x: float): return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))
def norm_pdf(x: float): return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def black76_greeks(spot: float, strike: float, opt_type: str, dte: float, u: str, vix_pct: float = 15.0):
    if spot <= 0 or strike <= 0:
        return {"price":10.0,"delta":0.5,"gamma":0.001,"theta":-8.0,"vega":5.0,"iv":14.0}
    T, r = max(dte, 0.05) / 365.0, 0.065
    F = spot * math.exp((r - (0.011 if u in ("NIFTY","SENSEX","BANKNIFTY","FINNIFTY") else 0.006)) * T)
    iv = max(0.08, min(1.30, (vix_pct/100.0) * (1.0 if u in ("NIFTY","SENSEX") else (1.06 if u=="BANKNIFTY" else 1.65)) * (1.02 if dte<=1.5 else 0.92)))
    st_t, vst = math.sqrt(T), iv * math.sqrt(T)
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vst; d2, disc, pdf = d1 - vst, math.exp(-r * T), norm_pdf(d1)
    if opt_type == "CE":
        pr, dl = disc * (F * norm_cdf(d1) - strike * norm_cdf(d2)), disc * norm_cdf(d1)
    else:
        pr, dl = disc * (strike * norm_cdf(-d2) - F * norm_cdf(-d1)), -disc * norm_cdf(-d1)
    return {"price":round(max(pr,1.0),2),"delta":round(dl,2),"gamma":round((disc*pdf)/max(F*vst,1e-6),5),"theta":round(-(F*disc*pdf*iv)/max(2.0*st_t*365.0,1e-6),2),"vega":round((F*disc*pdf*st_t)/100.0,2),"iv":round(iv*100.0,1)}

def spot_candle_to_option_candle(sc: dict, om: dict, ref_dt: datetime, vix_pct: float):
    dte, k, t, u = days_to_expiry(om["expiry"], ref_dt), om["strike"], om["opt_type"], om["underlying"]
    o, c = black76_greeks(sc["open"],k,t,dte,u,vix_pct)["price"], black76_greeks(sc["close"],k,t,dte,u,vix_pct)["price"]
    h, l = black76_greeks(sc["high"],k,t,dte,u,vix_pct)["price"], black76_greeks(sc["low"],k,t,dte,u,vix_pct)["price"]
    return {"time":sc["time"],"open":o,"high":round(max(o,c,h,l),2),"low":round(min(o,c,h,l),2),"close":c,"volume":sc.get("volume",100)}

def is_within_session(ist_dt: datetime, is_mcx: bool):
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    return (9*60) <= mins <= (23*60+55) if is_mcx else (9*60+15) <= mins <= (15*60+30)

def check_market_open(sym: str):
    opt = parse_option_key(sym); is_mcx = (opt["underlying"] if opt else sym.replace("EQ_","")) in MCX_SYMBOLS
    return (True, "MCX LIVE" if is_mcx else "NSE/BSE LIVE") if is_within_session(get_ist_now(), is_mcx) else (False, "MCX CLOSED" if is_mcx else "NSE/BSE CLOSED")

def resolve_symbol(key: str):
    opt = parse_option_key(key); clean = opt["underlying"] if opt else key.replace("EQ_","")
    return SYMBOL_MAP.get(clean, (f"{clean}.NS", 1.0))

def convert_price(val: float, mode, usdinr: float):
    if mode == "INR": return round(val * usdinr, 2)
    if mode == "GOLD8G": return round((val / 31.1035) * 8 * usdinr, 2)
    if mode == "SILVER1KG": return round((val / 31.1035) * 1000 * usdinr, 2)
    if mode == "ALUM1KG": return round((val / 1000.0) * usdinr, 2)
    return round(val, 2)

def fetch_batch_ltps_sync(symbols: list, usdinr: float):
    global LAST_FETCH_TS
    if not symbols:
        return {}, {}
    now = time.time()
    if (now - LAST_FETCH_TS < 3.0) and LAST_GOOD_PRICES and all(s in LAST_GOOD_PRICES for s in symbols):
        return {s:LAST_GOOD_PRICES[s] for s in symbols}, {s:LAST_GOOD_VOLUMES.get(s,100.0) for s in symbols}
    yf_to_orig = {}
    for sym in symbols:
        ys, md = resolve_symbol(sym); yf_to_orig.setdefault(ys, []).append((sym, md))
    tickers = list(yf_to_orig.keys())
    prices, volumes = {s:LAST_GOOD_PRICES[s] for s in symbols if s in LAST_GOOD_PRICES}, {s:LAST_GOOD_VOLUMES.get(s,100.0) for s in symbols}
    try:
        df = yf.download(tickers, period="1d", interval="1m", group_by="ticker", progress=False, threads=True)
        for ys, maps in yf_to_orig.items():
            raw, rvol = None, 0.0
            try:
                sub = df if len(tickers) == 1 else df[ys]
                s = sub["Close"].dropna()
                if len(s) > 0: raw = float(s.iloc[-1])
                if "Volume" in sub and len(sub["Volume"].dropna()) > 0: rvol = float(sub["Volume"].dropna().iloc[-1])
            except Exception: pass
            if not raw or raw <= 0:
                try: raw = float(yf.Ticker(ys).fast_info["lastPrice"])
                except Exception: raw = None
            if raw and raw > 0:
                for orig, md in maps:
                    prices[orig] = LAST_GOOD_PRICES[orig] = round(raw, 2) if md == 1.0 else convert_price(raw, md, usdinr)
                    if rvol > 0: volumes[orig] = LAST_GOOD_VOLUMES[orig] = rvol
        LAST_FETCH_TS = now
    except Exception:
        pass
    return prices, volumes

def fetch_global_sentiment_sync():
    now = time.time()
    if now - SENTIMENT_CACHE["updated_at"] < 30:
        return SENTIMENT_CACHE
    try:
        df = yf.download(["^INDIAVIX","INR=X","BZ=F","ES=F","^N225"], period="2d", interval="1d", group_by="ticker", progress=False, threads=True)
        def lc(t):
            s = df[t]["Close"].dropna()
            if len(s) >= 2: v, p = float(s.iloc[-1]), float(s.iloc[-2]); return round(v,2), round(((v-p)/p)*100.0,2) if p>0 else 0.0
            return (round(float(s.iloc[-1]),2), 0.0) if len(s)==1 else (None, 0.0)
        vix, _ = lc("^INDIAVIX"); inr, ic = lc("INR=X"); crd, cc = lc("BZ=F"); _, sc_p = lc("ES=F"); _, nc_p = lc("^N225")
        if vix and 7.0 <= vix <= 60.0: SENTIMENT_CACHE["vix"] = vix
        if inr and inr > 60: SENTIMENT_CACHE["usdinr"] = inr
        if crd and crd > 20: SENTIMENT_CACHE["crude"] = crd
        sc = int(max(-100, min(100, round(sc_p*22 + nc_p*14 - cc*10 - ic*18))))
        SENTIMENT_CACHE.update({"score":sc,"label":f"{'BULLISH' if sc>=18 else ('BEARISH' if sc<=-18 else 'NEUTRAL')} ({sc:+d})","updated_at":now})
    except Exception:
        pass
    return SENTIMENT_CACHE

def scan_top_market_movers_sync():
    now = time.time()
    if MOVERS_CACHE["list"] and (now - MOVERS_CACHE["updated_at"] < 25):
        return MOVERS_CACHE["list"]
    try:
        df = yf.download([f"{s}.NS" for s in NSE_FNO_UNIVERSE], period="2d", interval="1d", group_by="ticker", progress=False, threads=True)
        movers = []
        for sym in NSE_FNO_UNIVERSE:
            try:
                sub = df[f"{sym}.NS"]["Close"].dropna()
                if len(sub) >= 2:
                    pc, ltp = float(sub.iloc[-2]), float(sub.iloc[-1])
                    chg = round(((ltp-pc)/pc)*100.0, 2) if pc>0 else 0.0
                    movers.append({"symbol":sym,"key":f"EQ_{sym}","ltp":round(ltp,2),"chg_pct":chg,"abs_move":abs(chg)})
            except Exception:
                continue
        if movers:
            movers.sort(key=lambda x: x["abs_move"], reverse=True)
            MOVERS_CACHE.update({"list":movers[:12],"top_keys":[m["key"] for m in movers[:6]],"updated_at":now})
    except Exception:
        pass
    return MOVERS_CACHE["list"]

def compute_ema(vals, p: int):
    if not vals: return 0.0
    k, e = 2.0/(p+1), vals[0]
    for v in vals[1:]: e = v*k + e*(1.0-k)
    return e

def compute_rsi(closes, p: int = 14):
    if len(closes) < p+1: return 55.0
    d = [closes[i]-closes[i-1] for i in range(1,len(closes))]
    ag, al = sum(max(x,0.0) for x in d[:p])/p, sum(max(-x,0.0) for x in d[:p])/p
    for x in d[p:]: ag = (ag*(p-1)+max(x,0.0))/p; al = (al*(p-1)+max(-x,0.0))/p
    return 100.0 if al==0 else round(100.0-(100.0/(1.0+ag/al)), 1)

def compute_atr(candles, p: int = 14):
    if len(candles) < 2: return 1.0
    trs = [max(candles[i]["high"]-candles[i]["low"], abs(candles[i]["high"]-candles[i-1]["close"]), abs(candles[i]["low"]-candles[i-1]["close"])) for i in range(1,len(candles))]
    return round(sum(trs[-p:])/len(trs[-p:]), 2)

def compute_adx(candles, p: int = 14) -> float:
    if len(candles) < p + 2: return 20.0
    pdm, mdm, trs = [], [], []
    for i in range(1, len(candles)):
        up, dn = candles[i]["high"] - candles[i-1]["high"], candles[i-1]["low"] - candles[i]["low"]
        pdm.append(up if (up > dn and up > 0) else 0.0)
        mdm.append(dn if (dn > up and dn > 0) else 0.0)
        trs.append(max(candles[i]["high"]-candles[i]["low"], abs(candles[i]["high"]-candles[i-1]["close"]), abs(candles[i]["low"]-candles[i-1]["close"])))
    atr_s = sum(trs[-p:]) or 1e-6
    pdi, mdi = 100.0 * (sum(pdm[-p:]) / atr_s), 100.0 * (sum(mdm[-p:]) / atr_s)
    return round(100.0 * abs(pdi - mdi) / max(pdi + mdi, 1e-6), 1)

def compute_volume_dynamics(bars: list):
    if len(bars) < 8: return {"vol_ratio":1.0,"exhaustion":False,"vol_surge":False,"obv_bias":"NEUTRAL"}
    vols = [max(float(b.get("volume",0) or 0), 1.0) for b in bars]
    vr = round((sum(vols[-2:])/2.0)/max(sum(vols[-14:-2])/max(1,len(vols[-14:-2])), 1.0), 2)
    obv = [0.0]
    for i in range(1,len(bars)): obv.append(obv[-1] + (vols[i] if bars[i]["close"]>bars[i-1]["close"] else (-vols[i] if bars[i]["close"]<bars[i-1]["close"] else 0.0)))
    sl = obv[-1]-obv[-5] if len(obv)>=5 else 0.0
    exh = (bars[-1]["close"]>=max(b["high"] for b in bars[-10:-1])*0.999 or bars[-1]["close"]<=min(b["low"] for b in bars[-10:-1])*1.001) and (vr<0.68)
    return {"vol_ratio":vr,"exhaustion":exh,"vol_surge":vr>=1.30,"obv_bias":"BULLISH" if sl>0 else ("BEARISH" if sl<0 else "NEUTRAL")}

def compute_sr_and_roadmap(bars: list, ltp: float) -> dict:
    if len(bars) < 6:
        return {"s1":round(ltp*0.992,2),"s2":round(ltp*0.985,2),"r1":round(ltp*1.008,2),"r2":round(ltp*1.015,2),"orb_high":round(ltp*1.003,2),"orb_low":round(ltp*0.997,2),"bias":"RANGE","roadmap":"Building S/R structure from live candles."}
    highs = [b["high"] for b in bars]
    lows = [b["low"] for b in bars]
    sw_h, sw_l = [], []
    for i in range(2, len(bars) - 2):
        if highs[i] >= max(highs[i-2:i]) and highs[i] >= max(highs[i+1:i+3]):
            sw_h.append(highs[i])
        if lows[i] <= min(lows[i-2:i]) and lows[i] <= min(lows[i+1:i+3]):
            sw_l.append(lows[i])
    r_cand = sorted([x for x in sw_h if x > ltp] or [max(highs[-20:])])
    s_cand = sorted([x for x in sw_l if x < ltp] or [min(lows[-20:])], reverse=True)
    r1 = round(r_cand[0], 2)
    r2 = round(r_cand[1] if len(r_cand) > 1 else max(highs), 2)
    s1 = round(s_cand[0], 2)
    s2 = round(s_cand[1] if len(s_cand) > 1 else min(lows), 2)
    orb_slice = bars[:3]
    orb_h = round(max(b["high"] for b in orb_slice), 2)
    orb_l = round(min(b["low"] for b in orb_slice), 2)
    if ltp >= r1 * 0.999:
        bias = "BULLISH BREAKOUT"
        roadmap = f"Holding above R1 ₹{r1} opens upside to R2 ₹{r2}; retest of ₹{r1} is key support."
    elif ltp <= s1 * 1.001:
        bias = "BEARISH BREAKDOWN"
        roadmap = f"Sustained below S1 ₹{s1} targets S2 ₹{s2}; reclaim of ₹{s1} invalidates short."
    else:
        bias = "RANGE / PIVOT"
        roadmap = f"Watch breakout above R1 ₹{r1} (→ ₹{r2}) or breakdown below S1 ₹{s1} (→ ₹{s2})."
    return {"s1":s1,"s2":s2,"r1":r1,"r2":r2,"orb_high":orb_h,"orb_low":orb_l,"bias":bias,"roadmap":roadmap}

def aggregate_tf_trend(b5: list, mult: int) -> str:
    if len(b5) < mult * 4: return "NEUTRAL"
    agg = [{"open":ch[0]["open"],"close":ch[-1]["close"]} for ch in (b5[i:i+mult] for i in range(0,len(b5),mult)) if ch]
    if len(agg) < 4: return "NEUTRAL"
    e9 = compute_ema([x["close"] for x in agg[-9:]], 9)
    return "BULLISH" if agg[-1]["close"]>e9 and agg[-1]["close"]>=agg[-1]["open"] else ("BEARISH" if agg[-1]["close"]<e9 and agg[-1]["close"]<=agg[-1]["open"] else "SIDEWAYS")

def compute_supertrend_bias(candles, p: int = 7):
    if len(candles) < p+2: return "NEUTRAL"
    atr, hl2 = compute_atr(candles, p), (candles[-1]["high"]+candles[-1]["low"])/2.0
    cn, cp = candles[-1]["close"], candles[-2]["close"]
    if cn > hl2 + 0.12*atr and cn >= cp: return "BULLISH"
    if cn < hl2 - 0.12*atr and cn <= cp: return "BEARISH"
    return "BULLISH" if cn > compute_ema([x["close"] for x in candles[-9:]], 9) else "BEARISH"

def record_tick_velocity(sym: str, ltp: float, now_sec: int):
    tape = PRICE_TAPE.setdefault(sym, []); tape.append((now_sec, ltp))
    while tape and tape[0][0] < now_sec - 125: tape.pop(0)
    return round(((ltp - tape[0][1]) / max(tape[0][1], 0.1)) * 100.0, 2) if len(tape) >= 2 else 0.0

def seed_symbol_history_sync(sym: str):
    if len(OHLC_HISTORY.get(sym,[])) >= 20:
        return
    if ANGEL_CONFIG["connected"]:
        ang_cs = fetch_angel_candles_sync(sym, "5m")
        if len(ang_cs) >= 16:
            OHLC_HISTORY[sym] = ang_cs[-65:]
            return
    try:
        om, (ys, md) = parse_option_key(sym), resolve_symbol(sym)
        df = yf.Ticker(ys).history(period="5d", interval="5m")
        if df.empty:
            return
        inr, vx, cs = SENTIMENT_CACHE["usdinr"], SENTIMENT_CACHE["vix"], []
        for idx, r in df.tail(65).iterrows():
            vv = float(r.get("Volume",0) or 0) or LAST_GOOD_VOLUMES.get(sym, 150.0)
            raw = {"time":int(idx.timestamp()),"open":convert_price(float(r["Open"]),md,inr),"high":convert_price(float(r["High"]),md,inr),"low":convert_price(float(r["Low"]),md,inr),"close":convert_price(float(r["Close"]),md,inr),"volume":vv}
            cs.append(spot_candle_to_option_candle(raw, om, idx.astimezone(IST), vx) if om else raw)
        if cs:
            OHLC_HISTORY[sym] = cs
    except Exception:
        pass

def spot_confirms_option(sym: str) -> bool:
    om = parse_option_key(sym)
    if not om:
        return True
    u = om["underlying"]
    u_key = u if u in ("NIFTY", "BANKNIFTY", "SENSEX") else f"EQ_{u}"
    um = LATEST_METRICS.get(u_key)
    if not um:
        return True
    if om["opt_type"] == "CE":
        return (um.get("bull_score", 0) >= um.get("bear_score", 0)) and um.get("supertrend") != "BEARISH" and um.get("htf_trend") != "BEARISH"
    return (um.get("bear_score", 0) >= um.get("bull_score", 0)) and um.get("supertrend") != "BULLISH" and um.get("htf_trend") != "BULLISH"

def adaptive_analysis_score(sym: str, hist: list, live_c: dict, is_opt: bool, is_mcx: bool, vel_2m: float, ist_now: datetime, greeks: dict = None):
    bars = hist + [live_c]; closes, ltp = [c["close"] for c in bars], live_c["close"]
    e9, e21 = round(compute_ema(closes[-9:],9),2), round(compute_ema(closes[-21:],21),2)
    r14 = compute_rsi(closes,14)
    atr, adx = compute_atr(bars,14), compute_adx(bars,14)
    vwap = round(sum((c["high"]+c["low"]+c["close"])/3.0 for c in bars[-20:])/min(20,len(bars)), 2)
    st_b, htf15, htf1h = compute_supertrend_bias(bars), aggregate_tf_trend(bars, 3), aggregate_tf_trend(bars, 12)
    vd = compute_volume_dynamics(bars)
    sr = compute_sr_and_roadmap(bars, ltp)

    sup_lvl, res_lvl = sr["s1"], sr["r1"]
    near_support = (sup_lvl <= ltp <= sup_lvl + 1.1 * atr) and (live_c["close"] > live_c["open"])
    near_resistance = (res_lvl - 1.1 * atr <= ltp <= res_lvl) and (live_c["close"] < live_c["open"])
    res_breakout = (ltp > res_lvl or ltp > sr["orb_high"]) and vd["vol_surge"]
    sup_breakdown = (ltp < sup_lvl or ltp < sr["orb_low"]) and vd["vol_surge"]

    body = live_c["close"] - live_c["open"]
    spike = (is_opt and vel_2m >= 5.0) or (not is_opt and abs(vel_2m) >= 0.55)
    om = parse_option_key(sym)
    is_otm = bool(om and days_to_expiry(om["expiry"], ist_now) <= 1.0 and 10.0 <= ltp <= 45.0 and abs((greeks or {}).get("delta", 0.5)) < 0.30)
    dok = True if is_otm else ((0.35 <= abs(greeks.get("delta", 0.5)) <= 0.78) if (is_opt and greeks) else True)

    macro_sc = SENTIMENT_CACHE.get("score", 0) + (NEWS_CACHE.get("score", 0) // 2)
    pcr = SENTIMENT_CACHE.get("pcr_nifty", 0.90)
    bull_veto = (macro_sc <= -30) and (ltp < vwap)
    bear_veto = (macro_sc >= 30) and (ltp > vwap)
    trend_ok = (adx >= 24.0) or ((near_support or near_resistance) and vd["vol_surge"]) or spike

    bw = (0.20 if (htf15=="BULLISH" and htf1h!="BEARISH") else 0.0) + (0.16 if (ltp>e9 and e9>=e21) else 0.0) + (0.16 if ltp>=vwap else 0.0) + (0.12 if st_b=="BULLISH" else 0.0) + (0.14 if (near_support or res_breakout) else 0.0) + (0.12 if (vd["vol_surge"] or vd["obv_bias"]=="BULLISH") else 0.0) + (0.10 if (52<=r14<=78 and pcr>=0.82 and dok) else 0.0)
    sw = (0.20 if (htf15=="BEARISH" and htf1h!="BULLISH") else 0.0) + (0.16 if (ltp<e9 and e9<=e21) else 0.0) + (0.16 if ltp<=vwap else 0.0) + (0.12 if st_b=="BEARISH" else 0.0) + (0.14 if (near_resistance or sup_breakdown) else 0.0) + (0.12 if (vd["vol_surge"] or vd["obv_bias"]=="BEARISH") else 0.0) + (0.10 if (22<=r14<=48 and dok) else 0.0)

    if vd["exhaustion"] or not trend_ok:
        bw *= 0.55; sw *= 0.55
    if bull_veto: bw *= 0.55
    if bear_veto: sw *= 0.55

    bsc, ssc = min(99, int(round(bw*100))), min(99, int(round(sw*100)))
    eatr = round(max(atr, ltp*(0.045 if is_opt else 0.004)), 2)
    # Tighter SL + Asymmetric 2:1 Target for v29 Sniper
    sl_d = round(min(ltp*(0.11 if is_opt else 0.009), max(eatr*(1.35 if is_opt else 1.25), ltp*(0.08 if is_opt else 0.006))), 2)
    t1_d = round(max(sl_d * 1.9, ltp*(0.18 if is_opt else 0.014)), 2)
    setup_tag = "Support Bounce" if near_support else ("Resistance/ORB Breakout" if res_breakout else ("Resistance Reject" if near_resistance else ("Support/ORB Breakdown" if sup_breakdown else "Sniper MTF")))
    pat = f"{'[OTM] ' if is_otm else ''}[ADX {adx} • Vol {vd['vol_ratio']}x] {setup_tag}"

    return {"atr":eatr,"adx":adx,"rsi":r14,"vwap":vwap,"supertrend":st_b,"htf_trend":htf15,"htf1h":htf1h,"vel_2m":vel_2m,"vol_ratio":vd["vol_ratio"],"vol_exhaustion":vd["exhaustion"],"obv_bias":vd["obv_bias"],"sr":sr,"score":max(bsc,ssc),"bull_score":bsc,"bear_score":ssc,"delta_ok":dok,"is_otm_lotto":is_otm,"pattern":pat,"body":body,"sl_dist":sl_d,"t1_dist":t1_d,"greeks":greeks or {}}

def evaluate_signal(sym: str, ltp: float, vol: float, now_sec: int, ist_now: datetime, greeks: dict = None, price_source: str = "", prices: dict = None):
    is_mcx, is_opt = sym in MCX_SYMBOLS, sym.startswith("OPT|")
    vel_2m, bucket = record_tick_velocity(sym, ltp, now_sec), now_sec - (now_sec % 300)
    prev_c, eff_vol = CANDLE_BUFFERS.get(sym), max(float(vol or 0), 1.0)
    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = OHLC_HISTORY.setdefault(sym, []); hist.append(dict(prev_c))
            if len(hist) > 65: hist.pop(0)
        candle = {"symbol":sym,"time":bucket,"open":ltp,"high":ltp,"low":ltp,"close":ltp,"volume":eff_vol}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"], prev_c["low"], prev_c["close"] = max(prev_c["high"],ltp), min(prev_c["low"],ltp), ltp
        prev_c["volume"] = max(prev_c.get("volume",1.0), eff_vol) if eff_vol>10 else (prev_c.get("volume",100.0)+20.0)
        candle = prev_c
    hist = OHLC_HISTORY.get(sym, [])
    if len(hist) < 16:
        return candle, None
    nn = adaptive_analysis_score(sym, hist, candle, is_opt, is_mcx, vel_2m, ist_now, greeks)
    LATEST_METRICS[sym] = nn
    if not check_daily_risk_guard(ist_now, prices):
        return candle, None
    cur_min = ist_now.hour * 60 + ist_now.minute
    if not is_mcx and (cur_min < (9*60+30) or cur_min >= (14*60+45)):
        return candle, None
    if is_mcx and not is_mcx_evening_window(ist_now):
        return candle, None
    if is_opt and ltp < 15.0:
        return candle, None
    if is_opt and not spot_confirms_option(sym):
        return candle, None
    if nn["is_otm_lotto"] and cur_min >= (13*60+30) and nn["adx"] < 30.0:
        return candle, None
    th = TG_CONFIG["mcx_min_score"] if is_mcx else TG_CONFIG["min_score"]
    if not is_mcx and (12*60+15) <= cur_min <= (13*60+45):
        th = min(94, th + 5)
    if (now_sec - LAST_SIGNAL_TS.get(sym, 0)) < SYMBOL_COOLDOWN_SEC or not nn["delta_ok"] or nn["vol_exhaustion"] or nn["adx"] < 24.0:
        return candle, None
    sig = None
    if nn["bull_score"] >= th and nn["body"] > 0:
        sig = {"symbol":sym,"segment":"MCX" if is_mcx else ("FNO" if is_opt else "EQ"),"name":format_display_name(sym),"action":"BUY","price":ltp,"price_source":price_source,"sl":round(max(1.0,ltp-nn["sl_dist"]),2),"target":round(ltp+nn["t1_dist"],2),"sl_dist":nn["sl_dist"],"atr":nn["atr"],"rsi":nn["rsi"],"vwap":nn["vwap"],"supertrend":nn["supertrend"],"htf_trend":nn["htf_trend"],"vel_2m":vel_2m,"vol_ratio":nn["vol_ratio"],"obv_bias":nn["obv_bias"],"sr":nn["sr"],"score":nn["bull_score"],"is_otm_lotto":nn["is_otm_lotto"],"pattern":nn["pattern"],"greeks":greeks or {},"time":bucket}
        LAST_SIGNAL_TS[sym] = now_sec
    elif nn["bear_score"] >= th and nn["body"] < 0 and not is_opt:
        sig = {"symbol":sym,"segment":"MCX" if is_mcx else "EQ","name":format_display_name(sym),"action":"SHORT","price":ltp,"price_source":price_source,"sl":round(ltp+nn["sl_dist"],2),"target":round(max(1.0,ltp-nn["t1_dist"]),2),"sl_dist":nn["sl_dist"],"atr":nn["atr"],"rsi":nn["rsi"],"vwap":nn["vwap"],"supertrend":nn["supertrend"],"htf_trend":nn["htf_trend"],"vel_2m":vel_2m,"vol_ratio":nn["vol_ratio"],"obv_bias":nn["obv_bias"],"sr":nn["sr"],"score":nn["bear_score"],"is_otm_lotto":False,"pattern":nn["pattern"],"greeks":{},"time":bucket}
        LAST_SIGNAL_TS[sym] = now_sec
    return candle, sig

def build_telegram_card(sig: dict, time_str: str, prefix: str = "HKY-AI v29 SNIPER", sizing: dict = None):
    hdr = "⚡ F&O OPTIONS" if sig["segment"]=="FNO" else ("🪙 MCX COMMODITIES" if sig["segment"]=="MCX" else "📈 NSE EQUITY")
    sl_txt = (f"✅ <b>EXECUTED</b> • ₹{int(sizing['req_cap']):,} ({DAILY_RISK.get('trades_taken',0)}/{MAX_DAILY_TRADES})\n" if sizing["approved"] else f"⚠️ <b>REJECTED</b> ({sizing['reject_reason']})\n") if sizing else ""
    src_txt = f"📡 Feed: <b>{sig.get('price_source','ANGEL LIVE')}</b>\n"
    sr = sig.get("sr") or {}
    sr_txt = f"🧱 S1 ₹{sr.get('s1','—')} | R1 ₹{sr.get('r1','—')}\n" if sr else ""
    return f"🏛️ <b>{prefix} ({sig['score']}%)</b>\n🔹 {hdr}\n📌 {sig['name']}\n🟢 {sig['action']} @ <b>₹{sig['price']}</b>\n{src_txt}{sl_txt}🎯 Tgt ₹{sig['target']} • 🛡️ SL ₹{sig['sl']}\n{sr_txt}🧠 {sig['pattern']}\n🕒 {time_str}"

def finalize_audit_entry(pos: dict, exit_px: float, pts: float, gain_pct: float, reason: str, ist_now: datetime):
    mult = pos.get("mult", 1)
    gross = round(pts * mult, 2)
    shd = bool(pos.get("is_shadow", False))
    charges = 0.0 if shd else estimate_indian_charges(pos["entry"], exit_px, mult, pos.get("segment", "EQ"))
    net_val = round(gross - charges, 2)
    if shd:
        DAILY_RISK["shadow_pnl"] = round(DAILY_RISK["shadow_pnl"] + gross, 2)
    else:
        DAILY_RISK["charges_paid"] = round(DAILY_RISK.get("charges_paid", 0.0) + charges, 2)
        DAILY_RISK["realized_pnl"] = round(DAILY_RISK["realized_pnl"] + net_val, 2)
        DAILY_RISK["loss_streak"] = 0 if net_val > 0 else (DAILY_RISK.get("loss_streak", 0) + 1)
        if DAILY_RISK["realized_pnl"] < 0 and DAILY_RISK["loss_streak"] == 2:
            DAILY_RISK["cooldown_until"] = int(time.time()) + 2700
        if DAILY_RISK["realized_pnl"] <= -abs(TG_CONFIG["daily_max_loss"]) or (DAILY_RISK["realized_pnl"] < 0 and DAILY_RISK["loss_streak"] >= 3):
            DAILY_RISK["halted"], DAILY_RISK["halt_reason"] = True, f"Risk Guard (₹{DAILY_RISK['realized_pnl']:,.0f})"
    CLOSED_AUDIT_LOG.insert(0, {
        "date": ist_now.strftime("%Y-%m-%d"),
        "time": ist_now.strftime("%I:%M:%S %p"),
        "entry_time": pos.get("exec_time_ist", ""),
        "exit_time": ist_now.strftime("%I:%M:%S %p IST"),
        "entry_ts": int(pos.get("entry_ts", int(time.time()))),
        "exit_ts": int(time.time()),
        "price_source": pos.get("price_source", "ANGEL LIVE"),
        "symbol": pos["symbol"], "segment": pos["segment"], "name": pos["name"],
        "action": pos["action"], "status": "REJECTED" if shd else "EXECUTED",
        "reject_reason": pos.get("reject_reason", ""), "entry": pos["entry"], "exit": exit_px,
        "pts": pts, "gain_pct": gain_pct, "gross_inr": gross, "charges": charges, "net_inr": net_val,
        "mfe": round(float(pos.get("mfe", 0.0)), 2), "mae": round(float(pos.get("mae", 0.0)), 2),
        "exit_reason": reason
    })
    if len(CLOSED_AUDIT_LOG) > 180:
        CLOSED_AUDIT_LOG.pop()
    persist_runtime_state()

async def manage_server_positions(prices: dict, signals: list):
    ist = get_ist_now(); cur_min, today_str, time_str = ist.hour*60+ist.minute, ist.strftime("%Y-%m-%d"), ist.strftime("%I:%M:%S %p IST")
    for sig in signals:
        sym = sig["symbol"]
        if not check_daily_risk_guard(ist, prices) or sym in SERVER_POSITIONS:
            continue
        is_mcx = sym in MCX_SYMBOLS
        if (is_mcx and not is_mcx_evening_window(ist)) or (not is_mcx and (cur_min < 9*60+30 or cur_min >= 14*60+45)):
            continue
        sizing = evaluate_capital_and_sizing(sym, sig["segment"], sig["price"], ist, float(sig.get("sl_dist", 0.0)), bool(sig.get("is_otm_lotto")))
        is_shd = not sizing["approved"]
        order_res = {"status":"REJECTED_INSUFFICIENT_FUNDS"} if is_shd else await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if sig["action"]=="BUY" else "SELL", sig["price"], sizing["qty"])
        if not is_shd:
            DAILY_RISK["trades_taken"] = int(DAILY_RISK.get("trades_taken", 0)) + 1
        SERVER_POSITIONS[sym] = {
            "symbol":sym,"segment":sig["segment"],"name":sig["name"],"action":sig["action"],
            "entry":sig["price"],"peak":sig["price"],"ltp":sig["price"],"entry_date":today_str,
            "entry_ts":int(time.time()),"exec_time_ist":time_str,"price_source":sig.get("price_source","ANGEL LIVE"),
            "qty":sizing["qty"],"mult":sizing["mult"],"capital_used":0.0 if is_shd else sizing["req_cap"],
            "required_cap":sizing["req_cap"],"avail_cap":sizing["avail_cap"],"is_shadow":is_shd,
            "status":"REJECTED" if is_shd else "EXECUTED","reject_reason":sizing["reject_reason"],
            "sl":sig["sl"],"target":sig["target"],"atr":sig["atr"],"rsi":sig.get("rsi",55),
            "score":sig.get("score",84),"pattern":sig.get("pattern","Sniper Signal"),
            "mfe":0.0,"mae":0.0,"floor_stage":0,"runner_mode":False,"order_status":order_res.get("status","PAPER")
        }
        persist_runtime_state()
        await notify_telegram(build_telegram_card(sig, time_str, "REJECTED — SHADOW" if is_shd else f"HKY-AI v29 {sig['action']}", sizing))

    for sym in list(SERVER_POSITIONS.keys()):
        pos = SERVER_POSITIONS[sym]
        is_mcx, is_opt, is_sh, is_shd = sym in MCX_SYMBOLS, sym.startswith("OPT|"), pos["action"]=="SHORT", bool(pos.get("is_shadow", False))
        ltp = prices.get(sym, pos.get("ltp", pos["entry"])); pos["ltp"] = ltp
        pts = round((pos["entry"]-ltp) if is_sh else (ltp-pos["entry"]), 2)
        upnl = round(pts * pos.get("mult", 1), 2)
        pos["mfe"] = round(max(float(pos.get("mfe", upnl)), upnl), 2)
        pos["mae"] = round(min(float(pos.get("mae", upnl)), upnl), 2)
        gpct, tpfx = round((pts/max(pos["entry"],0.1))*100.0, 2), ("[SHADOW] " if is_shd else "")

        if ((not is_mcx) and (cur_min >= 15*60+15 or pos["entry_date"] != today_str)) or (is_mcx and (cur_min >= 23*60+40 or pos["entry_date"] != today_str)):
            if not is_shd: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_sh else "SELL", ltp, pos.get("qty",1))
            del SERVER_POSITIONS[sym]; finalize_audit_entry(pos, ltp, pts, gpct, "PRE-CLOSE SQUARE-OFF", ist)
            await notify_telegram(f"🛡️ <b>{tpfx}PRE-CLOSE EXIT</b> • {pos['name']} ₹{pos['entry']}→₹{ltp} ({pts:+.2f}) • MFE ₹{pos['mfe']} / MAE ₹{pos['mae']} • {time_str}")
            continue
        if sym not in prices:
            continue

        pos["peak"] = min(pos["peak"], ltp) if is_sh else max(pos["peak"], ltp)
        ppts, nn = abs(pos["peak"]-pos["entry"]), LATEST_METRICS.get(sym, {}); ppct = (ppts/max(pos["entry"],0.1))*100.0
        be_th, fl1_th, fl1_lk, fl2_th, fl2_lk = (6.0,12.0,7.0,18.0,12.0) if is_opt else (0.55,1.10,0.65,1.75,1.20)
        if pos["floor_stage"] < 1 and gpct >= be_th: pos["floor_stage"], pos["sl"] = 1, round(pos["entry"]*(0.996 if is_sh else 1.004), 2); persist_runtime_state()
        if pos["floor_stage"] < 2 and gpct >= fl1_th: pos["floor_stage"], pos["sl"] = 2, round(pos["entry"]*(1-fl1_lk/100.0 if is_sh else 1+fl1_lk/100.0), 2); persist_runtime_state()
        if pos["floor_stage"] < 3 and gpct >= fl2_th: pos["floor_stage"], pos["runner_mode"], pos["sl"] = 3, True, round(pos["entry"]*(1-fl2_lk/100.0 if is_sh else 1+fl2_lk/100.0), 2); persist_runtime_state()
        if pos["runner_mode"]:
            nsl = round(pos["entry"]+ppts*0.85, 2) if (is_opt and ppct>=80.0) else (round(pos["entry"]+ppts*0.75, 2) if (is_opt and ppct>=35.0) else round(pos["peak"]*(1+(0.06 if is_opt else 0.007) if is_sh else 1-(0.06 if is_opt else 0.007)), 2))
            if (not is_sh and nsl > pos["sl"]) or (is_sh and nsl < pos["sl"]): pos["sl"] = nsl

        # INSTANT STOP-LOSS / PROFIT FLOOR EXIT (Zero 3-tick lag)
        if (not is_sh and ltp <= pos["sl"]) or (is_sh and ltp >= pos["sl"]):
            rsn = "PROFIT BOOKED (RUNNER)" if pos["runner_mode"] else ("PROFIT BOOKED (FLOOR)" if pos["floor_stage"]>=2 else ("BREAKEVEN EXIT" if pos["floor_stage"]==1 else "STOP-LOSS EXIT"))
            if not is_shd: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_sh else "SELL", ltp, pos.get("qty",1))
            del SERVER_POSITIONS[sym]; finalize_audit_entry(pos, ltp, pts, gpct, rsn, ist)
            await notify_telegram(f"{'✅' if pts>=0 else '❌'} <b>{tpfx}{rsn}</b> • {pos['name']} ₹{pos['entry']}→₹{ltp} ({pts:+.2f}) • {time_str}")
            continue

        rev = bool(nn and ((not is_sh and nn.get("htf_trend")=="BEARISH" and nn.get("supertrend")=="BEARISH" and ltp < nn.get("vwap",ltp)) or (is_sh and nn.get("htf_trend")=="BULLISH" and nn.get("supertrend")=="BULLISH" and ltp > nn.get("vwap",ltp))))
        if rev:
            if not is_shd: await asyncio.to_thread(place_groww_order_sync, sym, "BUY" if is_sh else "SELL", ltp, pos.get("qty",1))
            del SERVER_POSITIONS[sym]; finalize_audit_entry(pos, ltp, pts, gpct, "15M TREND REVERSAL", ist)
            await notify_telegram(f"🔄 <b>{tpfx}TREND REVERSAL EXIT</b> • {pos['name']} ₹{pos['entry']}→₹{ltp} ({pts:+.2f}) • {time_str}")

def get_audit_summary():
    et, rt = [t for t in CLOSED_AUDIT_LOG if t["status"]=="EXECUTED"], [t for t in CLOSED_AUDIT_LOG if t["status"]=="REJECTED"]
    ep, rp = round(sum(t["net_inr"] for t in et), 2), round(sum(t["net_inr"] for t in rt), 2)
    w, tot = sum(1 for t in CLOSED_AUDIT_LOG if t["net_inr"]>0), len(CLOSED_AUDIT_LOG)
    return {"executed_count":len(et),"rejected_count":len(rt),"executed_pnl":ep,"rejected_shadow_pnl":rp,"combined_pnl":round(ep+rp,2),"win_rate_pct":round((w/tot)*100.0,1) if tot else 0.0,"days_tracked":max(1,len({t["date"] for t in CLOSED_AUDIT_LOG}))}

async def run_scan_cycle(active_sym: str = ""):
    ist_now = get_ist_now()
    if ANGEL_CONFIG["api_key"] and ANGEL_CONFIG["client_id"]:
        await asyncio.to_thread(angel_login_sync, False)
        if ANGEL_CONFIG["connected"] and not ANGEL_SCRIP_MAP["by_key"]:
            await asyncio.to_thread(load_angel_scrip_master_sync, False)
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, False)

    sentiment = await asyncio.to_thread(fetch_global_sentiment_sync)
    news = await asyncio.to_thread(fetch_live_news_sync)
    movers_list = await asyncio.to_thread(scan_top_market_movers_sync)

    oa = parse_option_key(active_sym) if active_sym else None
    active_base = (f"EQ_{oa['underlying']}" if oa and oa["underlying"] not in ("NIFTY","BANKNIFTY","SENSEX") else oa["underlying"]) if oa else active_sym
    pos_bases = [(po["underlying"] if po["underlying"] in ("NIFTY","BANKNIFTY","SENSEX") else f"EQ_{po['underlying']}") if po else pk for pk, po in ((k, parse_option_key(k)) for k in SERVER_POSITIONS.keys())]
    base_targets = list(dict.fromkeys(BG_BASE_INDICES + BG_MCX_LIST + MOVERS_CACHE["top_keys"] + pos_bases + ["EQ_RELIANCE","EQ_HDFCBANK","EQ_ICICIBANK","EQ_INFY","EQ_TCS","EQ_SBIN"] + ([active_base] if active_base else [])))
    open_bases = [s for s in base_targets if check_market_open(s)[0]]

    if not open_bases:
        if SERVER_POSITIONS:
            await manage_server_positions({}, [])
        return LATEST_SCAN_SNAPSHOT or None

    yf_prices, volumes = await asyncio.to_thread(fetch_batch_ltps_sync, open_bases, sentiment["usdinr"])
    angel_base_ltps = await asyncio.to_thread(fetch_angel_live_ltps_sync, open_bases) if ANGEL_CONFIG["connected"] else {}
    prices = dict(yf_prices)
    prices.update(angel_base_ltps)

    now_sec, signals, candles = int(time.time()), [], {}
    for sym, px in list(prices.items()):
        if len(OHLC_HISTORY.get(sym,[])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, sym)
        is_live_base = sym in angel_base_ltps and angel_base_ltps[sym] > 0
        vol_v = LAST_GOOD_VOLUMES.get(sym, volumes.get(sym, 100.0))
        cndl, sig = evaluate_signal(sym, px, vol_v, now_sec, ist_now, None, "ANGEL LIVE" if is_live_base else "DELAYED", prices)
        candles[sym] = cndl
        if sig and is_live_base and sym not in {"NIFTY","BANKNIFTY","SENSEX"}:
            signals.append(sig)

    if active_sym.startswith("OPT|"):
        CUSTOM_WATCHED_OPTIONS.add(active_sym)
    opt_list = build_dynamic_atm_options(prices, ist_now)
    angel_opt_ltps = await asyncio.to_thread(fetch_angel_live_ltps_sync, opt_list) if ANGEL_CONFIG["connected"] else {}
    groww_opt_ltps = await asyncio.to_thread(fetch_groww_live_ltps, [k for k in opt_list if k not in angel_opt_ltps]) if GROWW_CONFIG["access_token"] else {}

    if angel_base_ltps or angel_opt_ltps:
        feed_src = "ANGEL LIVE"
    elif groww_opt_ltps:
        feed_src = "GROWW LIVE"
    else:
        feed_src = "ANGEL LOGIN NEEDED (LOCKED)"

    for ok in opt_list:
        om = parse_option_key(ok)
        if not om:
            continue
        if len(OHLC_HISTORY.get(ok,[])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, ok)
        u = om["underlying"]; spx = prices.get(u) or prices.get(f"EQ_{u}", 1000.0)
        grk = black76_greeks(spx, om["strike"], om["opt_type"], days_to_expiry(om["expiry"], ist_now), u, sentiment["vix"])
        if ok in angel_opt_ltps and angel_opt_ltps[ok] > 0:
            oltp, p_src, is_broker_live = angel_opt_ltps[ok], "ANGEL LIVE", True
        elif ok in groww_opt_ltps and groww_opt_ltps[ok] > 0:
            oltp, p_src, is_broker_live = groww_opt_ltps[ok], "GROWW LIVE", True
        else:
            oltp, p_src, is_broker_live = grk["price"], "ESTIMATE", False
        prices[ok] = oltp
        oc, osig = evaluate_signal(ok, oltp, LAST_GOOD_VOLUMES.get(ok, volumes.get(u, 100.0)), now_sec, ist_now, grk, p_src, prices)
        candles[ok] = oc
        if osig and is_broker_live:
            signals.append(osig)

    # Sort signals by highest confluence score so only the top A+ setups take the limited slots
    signals.sort(key=lambda s: s.get("score", 0), reverse=True)
    await manage_server_positions(prices, signals)
    snap = {
        "type":"scan","time":now_sec,"vix":sentiment["vix"],"sentiment":sentiment,"news":news,
        "daily_risk":DAILY_RISK,"audit_summary":get_audit_summary(),"closed_audit":CLOSED_AUDIT_LOG[:60],
        "feed_source":feed_src,"angel_connected":ANGEL_CONFIG["connected"],"angel_error":ANGEL_CONFIG["last_error"],
        "mcx_window_active":is_mcx_evening_window(ist_now),"atm_options":opt_list[:14],
        "movers":movers_list,"prices":prices,"signals":signals,"server_positions":list(SERVER_POSITIONS.values()),
        "candles":candles,"metrics":LATEST_METRICS
    }
    LATEST_SCAN_SNAPSHOT.clear(); LATEST_SCAN_SNAPSHOT.update(snap)
    return snap

async def background_autonomous_loop():
    while True:
        try:
            if not CONNECTED_CLIENTS:
                await run_scan_cycle()
        except Exception:
            pass
        await asyncio.sleep(4)

@app.on_event("startup")
async def startup_event():
    load_runtime_state()
    if ANGEL_CONFIG["api_key"] and ANGEL_CONFIG["client_id"]:
        res = await asyncio.to_thread(angel_login_sync, True)
        if res.get("ok"):
            asyncio.create_task(asyncio.to_thread(load_angel_scrip_master_sync, False))
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, True)
    asyncio.create_task(background_autonomous_loop())

@app.get("/health")
@app.get("/ping")
def health():
    return {
        "status":"online","mode":"HKY_AI_PRO_V29_SNIPER",
        "angel_connected":ANGEL_CONFIG["connected"],"angel_tokens_loaded":len(ANGEL_SCRIP_MAP["by_key"]),
        "angel_error":ANGEL_CONFIG["last_error"],
        "groww_ready":bool(GROWW_CONFIG["access_token"]),
        "active_executed":get_active_executed_count(),
        "active_rejected_shadow":sum(1 for p in SERVER_POSITIONS.values() if p.get("is_shadow")),
        "daily_risk":DAILY_RISK,"ist_time":get_ist_now().strftime("%Y-%m-%d %H:%M:%S IST")
    }

@app.get("/audit")
def get_dryrun_audit():
    return {"summary":get_audit_summary(),"open_positions":list(SERVER_POSITIONS.values()),"closed_trades":CLOSED_AUDIT_LOG[:120]}

@app.post("/killswitch/reset")
def reset_killswitch():
    DAILY_RISK.update({"halted":False,"halt_reason":"","realized_pnl":0.0,"live_unrealized":0.0,"shadow_pnl":0.0,"charges_paid":0.0,"trades_taken":0,"loss_streak":0,"cooldown_until":0})
    persist_runtime_state()
    return {"ok":True,"daily_risk":DAILY_RISK}

@app.get("/news")
async def get_live_news():
    return await asyncio.to_thread(fetch_live_news_sync)

@app.get("/chain")
async def get_option_chain(underlying: str = "NIFTY"):
    u, ist = underlying.upper().strip() or "NIFTY", get_ist_now()
    exp = get_active_expiry(u, ist); lk = u if u in ("NIFTY","BANKNIFTY","SENSEX","FINNIFTY") else f"EQ_{u}"
    spot = LATEST_SCAN_SNAPSHOT.get("prices",{}).get(lk) or (await asyncio.to_thread(fetch_batch_ltps_sync,[lk],SENTIMENT_CACHE["usdinr"]))[0].get(lk, 1000.0)
    step, dte, vix = get_stock_strike_step(spot, u), days_to_expiry(exp, ist), SENTIMENT_CACHE["vix"]
    atm = int(round(spot/step)*step); strikes = [int(atm+i*step) for i in range(-4,5) if (atm+i*step)>0]
    okeys = [f"OPT|{u}|{exp}|{k}|{s}" for k in strikes for s in ("CE","PE")]
    altps = await asyncio.to_thread(fetch_angel_live_ltps_sync, okeys) if ANGEL_CONFIG["connected"] else {}
    gltps = await asyncio.to_thread(fetch_groww_live_ltps, [k for k in okeys if k not in altps]) if GROWW_CONFIG["access_token"] else {}
    rows = []
    for k in strikes:
        ck, pk = f"OPT|{u}|{exp}|{k}|CE", f"OPT|{u}|{exp}|{k}|PE"
        cg, pg = black76_greeks(spot,k,"CE",dte,u,vix), black76_greeks(spot,k,"PE",dte,u,vix)
        rows.append({
            "strike":k,"is_atm":k==atm,
            "ce":{"key":ck,"ltp":altps.get(ck) or gltps.get(ck) or cg["price"],"live":ck in altps or ck in gltps,**cg},
            "pe":{"key":pk,"ltp":altps.get(pk) or gltps.get(pk) or pg["price"],"live":pk in altps or pk in gltps,**pg}
        })
    return {"underlying":u,"expiry":exp,"spot":round(spot,2),"atm":atm,"lot_size":get_lot_size(u,ist),"feed":"ANGEL LIVE" if altps else ("GROWW LIVE" if gltps else "ESTIMATE"),"rows":rows}

@app.get("/pulse")
async def http_live_pulse(symbol: str = ""):
    if symbol.startswith("OPT|"):
        CUSTOM_WATCHED_OPTIONS.add(symbol)
    snap = await run_scan_cycle(symbol) if (not LATEST_SCAN_SNAPSHOT or time.time() - LATEST_SCAN_SNAPSHOT.get("time",0) > 2.5) else LATEST_SCAN_SNAPSHOT
    return snap or {"type":"market_closed","feed_source":"ANGEL LIVE" if ANGEL_CONFIG["connected"] else "ANGEL LOGIN NEEDED (LOCKED)","angel_connected":ANGEL_CONFIG["connected"],"sentiment":SENTIMENT_CACHE,"news":NEWS_CACHE,"server_positions":list(SERVER_POSITIONS.values()),"audit_summary":get_audit_summary(),"closed_audit":CLOSED_AUDIT_LOG[:60]}

@app.post("/telegram/test")
async def test_telegram(cfg: ConfigPayload):
    for k, v in [("token",cfg.token.strip()),("chat_id",cfg.chat_id.strip())]:
        if v: TG_CONFIG[k] = v
    if cfg.min_score: TG_CONFIG["min_score"] = max(50, min(95, cfg.min_score))
    if cfg.mcx_min_score: TG_CONFIG["mcx_min_score"] = max(50, min(95, cfg.mcx_min_score))
    TG_CONFIG["mcx_after_close_only"] = bool(cfg.mcx_after_close_only)
    if cfg.capital > 0: TG_CONFIG["capital"] = cfg.capital
    if cfg.max_trade_cap > 0: TG_CONFIG["max_trade_cap"] = cfg.max_trade_cap
    TG_CONFIG["fno_pct"], TG_CONFIG["eq_pct"], TG_CONFIG["mcx_pct"] = cfg.fno_pct, cfg.eq_pct, cfg.mcx_pct
    if cfg.daily_max_loss > 0: TG_CONFIG["daily_max_loss"] = cfg.daily_max_loss

    if cfg.angel_api_key.strip(): ANGEL_CONFIG["api_key"] = cfg.angel_api_key.strip()
    if cfg.angel_client_id.strip(): ANGEL_CONFIG["client_id"] = cfg.angel_client_id.strip()
    if cfg.angel_mpin.strip(): ANGEL_CONFIG["mpin"] = cfg.angel_mpin.strip()
    if cfg.angel_totp_secret.strip(): ANGEL_CONFIG["totp_secret"] = cfg.angel_totp_secret.strip()

    if cfg.groww_token.strip(): GROWW_CONFIG["access_token"] = cfg.groww_token.strip()
    if cfg.groww_totp_token.strip(): GROWW_CONFIG["totp_token"] = cfg.groww_totp_token.strip()
    if cfg.groww_totp_secret.strip(): GROWW_CONFIG["totp_secret"] = cfg.groww_totp_secret.strip()

    angel_res = {"ok": False, "error": "Not configured"}
    if ANGEL_CONFIG["api_key"] and ANGEL_CONFIG["client_id"] and ANGEL_CONFIG["mpin"] and ANGEL_CONFIG["totp_secret"]:
        angel_res = await asyncio.to_thread(angel_login_sync, True)
        if angel_res.get("ok"):
            asyncio.create_task(asyncio.to_thread(load_angel_scrip_master_sync, False))
    if GROWW_CONFIG["totp_token"] and GROWW_CONFIG["totp_secret"]:
        await asyncio.to_thread(refresh_groww_totp_token_sync, True)
    persist_runtime_state()

    astatus = "✅ Angel One LIVE" if angel_res.get("ok") else f"⏳ Angel One: {angel_res.get('error','Pending')}"
    tg_res = await asyncio.to_thread(send_telegram_sync, f"🏛️ <b>HKY-AI v29 SNIPER ONLINE</b>\n📡 {astatus}\n🛡️ Max {MAX_CONCURRENT_TRADES} Open • Max {MAX_DAILY_TRADES}/Day • Instant SL\n🕒 {get_ist_now().strftime('%I:%M:%S %p IST')}")
    return {"ok": bool(tg_res.get("ok") or angel_res.get("ok")), "telegram": tg_res, "angel": angel_res}

@app.get("/history")
def get_history(symbol: str = "", interval: str = "5m"):
    try:
        if not symbol:
            symbol = f"OPT|NIFTY|{get_active_expiry('NIFTY',get_ist_now())}|25950|CE"
        viv = interval if interval in ["1m","2m","5m","15m","1h"] else "5m"
        cache_k = f"{symbol}_{viv}"
        now_t = time.time()
        cached_item = HISTORY_CACHE.get(cache_k)
        if cached_item and (now_t - cached_item["ts"] < HISTORY_CACHE_TTL):
            res = dict(cached_item["payload"])
            res["sentiment"] = SENTIMENT_CACHE
            res["news"] = NEWS_CACHE
            res["cached"] = True
            return res

        om = parse_option_key(symbol); is_mcx = (om["underlying"] if om else symbol.replace("EQ_","")) in MCX_SYMBOLS
        vx = SENTIMENT_CACHE["vix"]
        cs = fetch_angel_candles_sync(symbol, viv) if ANGEL_CONFIG["connected"] else []
        if len(cs) < 8:
            ys, md = resolve_symbol(symbol)
            df = yf.Ticker(ys).history(period="5d" if viv in ["1m","2m"] else "1mo", interval=viv)
            inr, cs = SENTIMENT_CACHE["usdinr"], []
            for idx, r in df.iterrows():
                idt = idx.astimezone(IST)
                if not is_within_session(idt, is_mcx):
                    continue
                vv = float(r.get("Volume",0) or 0) or LAST_GOOD_VOLUMES.get(symbol, 150.0)
                raw = {"time":int(idx.timestamp()),"open":convert_price(float(r["Open"]),md,inr),"high":convert_price(float(r["High"]),md,inr),"low":convert_price(float(r["Low"]),md,inr),"close":convert_price(float(r["Close"]),md,inr),"volume":vv}
                cs.append(spot_candle_to_option_candle(raw, om, idt, vx) if om else raw)
        if len(cs) >= 16:
            OHLC_HISTORY[symbol] = cs[-55:]
            LATEST_METRICS[symbol] = adaptive_analysis_score(symbol, cs[-35:-1], cs[-1], bool(om), is_mcx, 0.0, get_ist_now())
        is_o, st_m = check_market_open(symbol)
        payload = {
            "symbol":symbol,"market_open":is_o,"status":st_m,"india_vix":vx,
            "sentiment":SENTIMENT_CACHE,"news":NEWS_CACHE,
            "metrics":LATEST_METRICS.get(symbol,{}),"candles":cs[-120:],"cached":False
        }
        if cs:
            if len(HISTORY_CACHE) > 80:
                HISTORY_CACHE.clear()
            HISTORY_CACHE[cache_k] = {"ts": now_t, "payload": payload}
        return payload
    except Exception as e:
        return {"symbol":symbol,"candles":[],"error":str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept(); CONNECTED_CLIENTS.add(websocket); state = {"symbol": ""}
    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
                    if msg["symbol"].startswith("OPT|"):
                        CUSTOM_WATCHED_OPTIONS.add(msg["symbol"])
                if isinstance(msg.get("options"), list):
                    for o in msg["options"]:
                        if o.startswith("OPT|"):
                            CUSTOM_WATCHED_OPTIONS.add(o)
                if isinstance(msg.get("telegram"), dict):
                    tg = msg["telegram"]
                    for k in ("token","chat_id"):
                        if tg.get(k): TG_CONFIG[k] = str(tg[k]).strip()
                    for k in ("min_score","mcx_min_score"):
                        if tg.get(k): TG_CONFIG[k] = int(tg[k])
                    if "mcx_after_close_only" in tg: TG_CONFIG["mcx_after_close_only"] = bool(tg["mcx_after_close_only"])
                    for k in ("capital","max_trade_cap","fno_pct","eq_pct","mcx_pct","daily_max_loss"):
                        if tg.get(k) is not None: TG_CONFIG[k] = float(tg[k])
                    if tg.get("angel_api_key"): ANGEL_CONFIG["api_key"] = str(tg["angel_api_key"]).strip()
                    if tg.get("angel_client_id"): ANGEL_CONFIG["client_id"] = str(tg["angel_client_id"]).strip()
                    if tg.get("angel_mpin"): ANGEL_CONFIG["mpin"] = str(tg["angel_mpin"]).strip()
                    if tg.get("angel_totp_secret"): ANGEL_CONFIG["totp_secret"] = str(tg["angel_totp_secret"]).strip()
                    if tg.get("groww_token"): GROWW_CONFIG["access_token"] = str(tg["groww_token"]).strip()
                    if tg.get("groww_totp_token"): GROWW_CONFIG["totp_token"] = str(tg["groww_totp_token"]).strip()
                    if tg.get("groww_totp_secret"): GROWW_CONFIG["totp_secret"] = str(tg["groww_totp_secret"]).strip()
        except Exception:
            pass
    listener = asyncio.create_task(listen_client())
    try:
        while True:
            asym = state["symbol"]
            if asym and not check_market_open(asym)[0]:
                await websocket.send_json({"type":"market_closed","status":check_market_open(asym)[1],"symbol":asym,"sentiment":SENTIMENT_CACHE,"news":NEWS_CACHE})
            batch = await run_scan_cycle(asym)
            if batch:
                if asym and asym in batch.get("candles",{}):
                    await websocket.send_json({"type":"tick",**batch["candles"][asym]})
                await websocket.send_json(batch); await asyncio.sleep(2.5)
            else:
                await asyncio.sleep(4)
    except WebSocketDisconnect:
        pass
    finally:
        CONNECTED_CLIENTS.discard(websocket); listener.cancel()
