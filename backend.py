import os
import json
import time
import math
import asyncio
import urllib.request
import urllib.parse
import urllib.error
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

try:
    import pyotp
    HAS_PYOTP = True
except Exception:
    pyotp = None
    HAS_PYOTP = False

IST = timezone(timedelta(hours=5, minutes=30))
STATE_FILE = "/tmp/hky_ai_v28_state.json"
SCRIP_CACHE_FILE = "/tmp/angel_scrip_master.json"
SCRIP_MASTER_URL = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
ANGEL_BASE = "https://apiconnect.angelone.in"

app = FastAPI(title="HKY-AI PRO V28 HYBRID", version="28.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def now_ist() -> datetime:
    return datetime.now(IST)


def ist_str(dt: Optional[datetime] = None) -> str:
    d = dt or now_ist()
    return d.strftime("%Y-%m-%d %H:%M:%S IST")


def hms_ist(dt: Optional[datetime] = None) -> str:
    d = dt or now_ist()
    return d.strftime("%H:%M:%S IST")


def date_ist(dt: Optional[datetime] = None) -> str:
    d = dt or now_ist()
    return d.strftime("%Y-%m-%d")


def is_market_open_ist(segment: str, dt: Optional[datetime] = None) -> bool:
    d = dt or now_ist()
    if d.weekday() >= 5:
        return False
    mins = d.hour * 60 + d.minute
    seg = (segment or "").upper()
    if seg in ("FNO", "FO", "F&O", "EQUITY", "EQ", "NSE", "BSE", "NFO", "BFO"):
        return (9 * 60 + 15) <= mins <= (15 * 60 + 30)
    if seg in ("MCX", "COMMODITY"):
        return (9 * 60) <= mins <= (23 * 60 + 45)
    return (9 * 60) <= mins <= (23 * 60 + 45)


def default_state() -> Dict[str, Any]:
    return {
        "version": "HKY_AI_PRO_V28_HYBRID",
        "updated_at": ist_str(),
        "angel": {
            "api_key": "",
            "client_id": "",
            "mpin": "",
            "totp_secret": "",
            "jwt_token": "",
            "feed_token": "",
            "refresh_token": "",
            "connected": False,
            "last_login_date": "",
            "last_error": "",
            "tokens_loaded": 0,
        },
        "telegram": {
            "bot_token": "",
            "chat_id": "",
        },
        "groww": {
            "access_token": "",
            "totp_token": "",
            "totp_secret": "",
            "dry_run_only": True,
        },
        "config": {
            "total_capital": 100000.0,
            "max_single_trade": 25000.0,
            "daily_max_loss": 3500.0,
            "fno_pct": 50.0,
            "equity_pct": 25.0,
            "mcx_pct": 25.0,
            "min_score_fno_eq": 76.0,
            "min_score_mcx": 74.0,
            "nse_exit_hhmm": "15:15",
            "mcx_exit_hhmm": "23:40",
            "mcx_after_nse_close": True,
            "slippage_bps": 8.0,
        },
        "daily_risk": {
            "date": date_ist(),
            "realized_pnl": 0.0,
            "gross_pnl": 0.0,
            "charges_paid": 0.0,
            "shadow_pnl": 0.0,
            "loss_streak": 0,
            "cooldown_until": 0.0,
            "halted": False,
            "halt_reason": "",
        },
        "positions": [],
        "closed_trades": [],
        "shadow_trades": [],
        "calls": [],
        "candles_cache": {},
        "last_quote_poll": 0.0,
        "last_scan_time": 0.0,
    }


def load_state() -> Dict[str, Any]:
    st = default_state()
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                raw = json.load(f)
            if isinstance(raw, dict):
                for k in ("angel", "telegram", "groww", "config", "daily_risk"):
                    if isinstance(raw.get(k), dict):
                        st[k].update(raw[k])
                for k in ("positions", "closed_trades", "shadow_trades", "calls", "candles_cache"):
                    if k in raw and isinstance(raw[k], (list, dict)):
                        st[k] = raw[k]
        except Exception:
            pass
    reset_daily_risk_if_needed(st)
    return st


def save_state(st: Dict[str, Any]) -> None:
    st["updated_at"] = ist_str()
    tmp_path = STATE_FILE + ".tmp"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(st, f, ensure_ascii=False)
        os.replace(tmp_path, STATE_FILE)
    except Exception:
        pass


def reset_daily_risk_if_needed(st: Dict[str, Any]) -> None:
    today = date_ist()
    dr = st.setdefault("daily_risk", {})
    if dr.get("date") != today:
        st["daily_risk"] = {
            "date": today,
            "realized_pnl": 0.0,
            "gross_pnl": 0.0,
            "charges_paid": 0.0,
            "shadow_pnl": 0.0,
            "loss_streak": 0,
            "cooldown_until": 0.0,
            "halted": False,
            "halt_reason": "",
        }


def http_json_request(
    url: str,
    method: str = "GET",
    payload: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: int = 15,
) -> Tuple[int, Any, str]:
    req_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json",
        "User-Agent": "Mozilla/5.0 HKY-AI-PRO/28.0",
        "X-UserType": "USER",
        "X-SourceID": "WEB",
        "X-ClientLocalIP": "127.0.0.1",
        "X-ClientPublicIP": "127.0.0.1",
        "X-MACAddress": "00-00-00-00-00-00",
    }
    if headers:
        req_headers.update(headers)
    data_bytes = None
    if payload is not None:
        data_bytes = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data_bytes, headers=req_headers, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            code = resp.getcode() or 200
            raw_txt = resp.read().decode("utf-8", errors="replace")
            try:
                return code, json.loads(raw_txt), raw_txt
            except Exception:
                return code, None, raw_txt
    except urllib.error.HTTPError as e:
        raw_txt = e.read().decode("utf-8", errors="replace") if e.fp else str(e)
        try:
            return e.code, json.loads(raw_txt), raw_txt
        except Exception:
            return e.code, None, raw_txt
    except Exception as e:
        return 0, None, str(e)


SCRIP_INDEX: Dict[str, Dict[str, Any]] = {}


def index_scrip_rows(rows: List[Dict[str, Any]]) -> int:
    global SCRIP_INDEX
    idx: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        exch = str(r.get("exch_seg", "")).upper().strip()
        sym = str(r.get("symbol", "")).upper().strip()
        name = str(r.get("name", "")).upper().strip()
        tok = str(r.get("token", "")).strip()
        inst = str(r.get("instrumenttype", "")).upper().strip()
        if not exch or not tok:
            continue
        entry = {
            "exchange": exch,
            "symbol": sym,
            "name": name,
            "token": tok,
            "instrument": inst,
            "lotsize": int(float(r.get("lotsize") or 1)),
            "expiry": str(r.get("expiry", "")).strip(),
        }
        if sym:
            idx[f"{exch}:{sym}"] = entry
        if name and exch in ("NSE", "BSE", "MCX"):
            idx.setdefault(f"{exch}:NAME:{name}", entry)
    SCRIP_INDEX = idx
    return len(idx)


def ensure_scrip_master(st: Dict[str, Any], force_refresh: bool = False) -> int:
    global SCRIP_INDEX
    if SCRIP_INDEX and not force_refresh:
        return len(SCRIP_INDEX)
    if not force_refresh and os.path.exists(SCRIP_CACHE_FILE):
        try:
            age = time.time() - os.path.getmtime(SCRIP_CACHE_FILE)
            if age < 86400:
                with open(SCRIP_CACHE_FILE, "r", encoding="utf-8") as f:
                    rows = json.load(f)
                if isinstance(rows, list) and rows:
                    cnt = index_scrip_rows(rows)
                    st["angel"]["tokens_loaded"] = cnt
                    return cnt
        except Exception:
            pass
    try:
        req = urllib.request.Request(
            SCRIP_MASTER_URL,
            headers={"User-Agent": "Mozilla/5.0 HKY-AI-PRO/28.0"},
        )
        with urllib.request.urlopen(req, timeout=25) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
        rows = json.loads(raw)
        if isinstance(rows, list) and rows:
            with open(SCRIP_CACHE_FILE, "w", encoding="utf-8") as f:
                json.dump(rows, f)
            cnt = index_scrip_rows(rows)
            st["angel"]["tokens_loaded"] = cnt
            return cnt
    except Exception as e:
        st["angel"]["last_error"] = f"Scrip master download failed: {e}"
    return len(SCRIP_INDEX)


def resolve_token(st: Dict[str, Any], symbol: str, segment: str) -> Optional[Dict[str, Any]]:
    ensure_scrip_master(st)
    s = (symbol or "").upper().strip()
    seg = (segment or "").upper().strip()

    candidates: List[str] = []
    if seg in ("MCX", "COMMODITY"):
        candidates = [
            f"MCX:{s}",
            f"MCX:NAME:{s}",
        ]
    elif seg in ("FNO", "FO", "F&O", "NFO", "BFO"):
        if "SENSEX" in s:
            candidates = [f"BFO:{s}", f"BSE:{s}"]
        else:
            candidates = [f"NFO:{s}", f"NSE:{s}"]
    else:
        eq_sym = s if s.endswith("-EQ") else f"{s}-EQ"
        candidates = [
            f"NSE:{eq_sym}",
            f"NSE:{s}",
            f"NSE:NAME:{s}",
            f"BSE:{s}",
            f"BSE:NAME:{s}",
        ]

    for c in candidates:
        if c in SCRIP_INDEX:
            return SCRIP_INDEX[c]

    # Prefix/substring fallback for futures/options or commodities
    target_exchs = ["MCX"] if seg in ("MCX", "COMMODITY") else (
        ["BFO", "BSE", "NFO", "NSE"] if seg in ("FNO", "FO", "F&O", "NFO", "BFO") else ["NSE", "BSE"]
    )
    clean_root = s.replace("-EQ", "")
    for item in SCRIP_INDEX.values():
        if item["exchange"] in target_exchs:
            if clean_root and (item["symbol"].startswith(clean_root) or item["name"] == clean_root):
                return item
    return None


def angel_headers(st: Dict[str, Any]) -> Dict[str, str]:
    ang = st["angel"]
    jwt = ang.get("jwt_token", "")
    auth_val = jwt if jwt.lower().startswith("bearer ") else (f"Bearer {jwt}" if jwt else "")
    return {
        "Authorization": auth_val,
        "X-PrivateKey": ang.get("api_key", ""),
        "X-UserType": "USER",
        "X-SourceID": "WEB",
        "X-ClientLocalIP": "127.0.0.1",
        "X-ClientPublicIP": "127.0.0.1",
        "X-MACAddress": "00-00-00-00-00-00",
    }


def login_angel_smartapi(st: Dict[str, Any], force: bool = False) -> Tuple[bool, str]:
    ang = st["angel"]
    api_key = (ang.get("api_key") or "").strip()
    client_id = (ang.get("client_id") or "").strip().upper()
    mpin = (ang.get("mpin") or "").strip()
    totp_secret = (ang.get("totp_secret") or "").strip().replace(" ", "")

    ang["client_id"] = client_id
    ang["api_key"] = api_key
    ang["totp_secret"] = totp_secret

    if not all([api_key, client_id, mpin, totp_secret]):
        ang["connected"] = False
        ang["last_error"] = "Missing API Key, Client ID, MPIN, or TOTP Secret"
        return False, ang["last_error"]

    if not HAS_PYOTP or pyotp is None:
        ang["connected"] = False
        ang["last_error"] = "pyotp not installed"
        return False, ang["last_error"]

    if not force and ang.get("connected") and ang.get("jwt_token") and ang.get("last_login_date") == date_ist():
        ensure_scrip_master(st)
        return True, "ANGEL LIVE session active"

    try:
        totp_code = pyotp.TOTP(totp_secret).now()
    except Exception as e:
        ang["connected"] = False
        ang["last_error"] = f"Invalid TOTP secret: {e}"
        return False, ang["last_error"]

    url = f"{ANGEL_BASE}/rest/auth/angelbroking/user/v1/loginByPassword"
    payload = {
        "clientcode": client_id,
        "password": mpin,
        "totp": totp_code,
    }
    headers = {
        "X-PrivateKey": api_key,
        "X-ClientCode": client_id,
    }
    code, body, raw_txt = http_json_request(url, method="POST", payload=payload, headers=headers, timeout=15)
    if isinstance(body, dict) and body.get("status") is True and isinstance(body.get("data"), dict):
        data = body["data"]
        jwt_tok = data.get("jwtToken") or data.get("jwt_token") or ""
        feed_tok = data.get("feedToken") or data.get("feed_token") or ""
        ref_tok = data.get("refreshToken") or data.get("refresh_token") or ""
        if jwt_tok:
            ang["jwt_token"] = jwt_tok
            ang["feed_token"] = feed_tok
            ang["refresh_token"] = ref_tok
            ang["connected"] = True
            ang["last_login_date"] = date_ist()
            ang["last_error"] = ""
            ensure_scrip_master(st)
            return True, "ANGEL LIVE connected"

    msg = ""
    if isinstance(body, dict):
        msg = body.get("message") or body.get("errorcode") or raw_txt[:180]
    else:
        msg = raw_txt[:180] or f"HTTP {code}"
    ang["connected"] = False
    ang["last_error"] = f"Angel login failed: {msg}"
    return False, ang["last_error"]


def interval_to_angel(tf: str) -> str:
    t = (tf or "5m").strip().lower()
    mapping = {
        "1m": "ONE_MINUTE",
        "3m": "THREE_MINUTE",
        "5m": "FIVE_MINUTE",
        "10m": "TEN_MINUTE",
        "15m": "FIFTEEN_MINUTE",
        "30m": "THIRTY_MINUTE",
        "1h": "ONE_HOUR",
        "60m": "ONE_HOUR",
        "1d": "ONE_DAY",
    }
    return mapping.get(t, "FIVE_MINUTE")


def fetch_angel_candles(
    st: Dict[str, Any],
    symbol: str,
    segment: str,
    timeframe: str = "5m",
    lookback_days: int = 5,
) -> Tuple[List[Dict[str, Any]], str]:
    ok, err = login_angel_smartapi(st)
    if not ok:
        return [], err

    meta = resolve_token(st, symbol, segment)
    if not meta:
        return [], f"Token not found for {symbol} ({segment})"

    end_dt = now_ist()
    start_dt = end_dt - timedelta(days=max(2, lookback_days))
    payload = {
        "exchange": meta["exchange"],
        "symboltoken": meta["token"],
        "interval": interval_to_angel(timeframe),
        "fromdate": start_dt.strftime("%Y-%m-%d %H:%M"),
        "todate": end_dt.strftime("%Y-%m-%d %H:%M"),
    }
    url = f"{ANGEL_BASE}/rest/secure/angelbroking/historical/v1/getCandleData"
    code, body, raw_txt = http_json_request(url, method="POST", payload=payload, headers=angel_headers(st), timeout=15)

    if code in (401, 403):
        ok2, err2 = login_angel_smartapi(st, force=True)
        if ok2:
            code, body, raw_txt = http_json_request(url, method="POST", payload=payload, headers=angel_headers(st), timeout=15)

    if not isinstance(body, dict) or body.get("status") is not True or not isinstance(body.get("data"), list):
        msg = body.get("message") if isinstance(body, dict) else (raw_txt[:140] or f"HTTP {code}")
        return [], f"Candle API error: {msg}"

    candles: List[Dict[str, Any]] = []
    for row in body["data"]:
        if not isinstance(row, list) or len(row) < 6:
            continue
        ts_raw = str(row[0])
        try:
            dt_parsed = datetime.fromisoformat(ts_raw.replace("Z", "+00:00")).astimezone(IST)
            ist_label = dt_parsed.strftime("%d %b %H:%M IST")
            unix_ts = int(dt_parsed.timestamp())
        except Exception:
            ist_label = ts_raw
            unix_ts = 0
        candles.append({
            "time": ist_label,
            "ts": unix_ts,
            "open": round(float(row[1]), 2),
            "high": round(float(row[2]), 2),
            "low": round(float(row[3]), 2),
            "close": round(float(row[4]), 2),
            "volume": int(float(row[5] or 0)),
            "source": "ANGEL LIVE",
        })

    return candles[-140:], "ANGEL LIVE"


def fetch_angel_quotes(st: Dict[str, Any], items: List[Dict[str, str]]) -> Dict[str, Dict[str, Any]]:
    results: Dict[str, Dict[str, Any]] = {}
    ok, _ = login_angel_smartapi(st)
    if not ok:
        return results

    grouped: Dict[str, List[str]] = {}
    token_to_keys: Dict[Tuple[str, str], List[str]] = {}

    for it in items:
        key = it["key"]
        meta = resolve_token(st, it["symbol"], it["segment"])
        if meta:
            exch = meta["exchange"]
            tok = meta["token"]
            grouped.setdefault(exch, [])
            if tok not in grouped[exch]:
                grouped[exch].append(tok)
            token_to_keys.setdefault((exch, tok), []).append(key)

    if not grouped:
        return results

    url = f"{ANGEL_BASE}/rest/secure/angelbroking/market/v1/quote/"
    payload = {
        "mode": "FULL",
        "exchangeTokens": {exch: toks[:45] for exch, toks in grouped.items()},
    }
    code, body, _ = http_json_request(url, method="POST", payload=payload, headers=angel_headers(st), timeout=15)
    if code in (401, 403):
        ok2, _ = login_angel_smartapi(st, force=True)
        if ok2:
            code, body, _ = http_json_request(url, method="POST", payload=payload, headers=angel_headers(st), timeout=15)

    fetched_list = []
    if isinstance(body, dict) and body.get("status") is True and isinstance(body.get("data"), dict):
        fetched_list = body["data"].get("fetched") or []

    for q in fetched_list:
        if not isinstance(q, dict):
            continue
        exch = str(q.get("exchange", "")).upper().strip()
        tok = str(q.get("symbolToken", "")).strip()
        ltp = float(q.get("ltp") or 0.0)
        if ltp <= 0:
            continue
        for key in token_to_keys.get((exch, tok), []):
            results[key] = {
                "ltp": round(ltp, 2),
                "open": round(float(q.get("open") or ltp), 2),
                "high": round(float(q.get("high") or ltp), 2),
                "low": round(float(q.get("low") or ltp), 2),
                "close": round(float(q.get("close") or ltp), 2),
                "volume": int(float(q.get("tradeVolume") or 0)),
                "source": "ANGEL LIVE",
                "ts": hms_ist(),
            }

    return results


def compute_ema(values: List[float], period: int) -> List[float]:
    if not values:
        return []
    k = 2.0 / (period + 1.0)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


def compute_atr(candles: List[Dict[str, Any]], period: int = 14) -> float:
    if len(candles) < 2:
        return 0.0
    trs: List[float] = []
    for i in range(1, len(candles)):
        h = candles[i]["high"]
        l = candles[i]["low"]
        prev_c = candles[i - 1]["close"]
        tr = max(h - l, abs(h - prev_c), abs(l - prev_c))
        trs.append(tr)
    window = trs[-period:]
    return sum(window) / len(window) if window else 0.0


def compute_adx_approx(candles: List[Dict[str, Any]], period: int = 14) -> float:
    if len(candles) < period + 2:
        return 20.0
    plus_dm: List[float] = []
    minus_dm: List[float] = []
    trs: List[float] = []
    for i in range(1, len(candles)):
        up = candles[i]["high"] - candles[i - 1]["high"]
        down = candles[i - 1]["low"] - candles[i]["low"]
        pdm = up if (up > down and up > 0) else 0.0
        mdm = down if (down > up and down > 0) else 0.0
        tr = max(
            candles[i]["high"] - candles[i]["low"],
            abs(candles[i]["high"] - candles[i - 1]["close"]),
            abs(candles[i]["low"] - candles[i - 1]["close"]),
        )
        plus_dm.append(pdm)
        minus_dm.append(mdm)
        trs.append(max(tr, 1e-6))

    atr_sum = sum(trs[-period:])
    pdi = 100.0 * (sum(plus_dm[-period:]) / atr_sum)
    mdi = 100.0 * (sum(minus_dm[-period:]) / atr_sum)
    denom = max(pdi + mdi, 1e-6)
    dx = 100.0 * abs(pdi - mdi) / denom
    return round(min(65.0, max(10.0, dx * 1.15)), 1)


def build_sr_and_outlook(candles: List[Dict[str, Any]], ltp: float) -> Dict[str, Any]:
    if not candles:
        return {
            "support_1": round(ltp * 0.992, 2),
            "support_2": round(ltp * 0.985, 2),
            "resistance_1": round(ltp * 1.008, 2),
            "resistance_2": round(ltp * 1.015, 2),
            "orb_high": round(ltp * 1.004, 2),
            "orb_low": round(ltp * 0.996, 2),
            "next_session_bias": "NEUTRAL / RANGE",
            "roadmap": "Awaiting ANGEL LIVE candle series for session structure.",
        }

    highs = [c["high"] for c in candles]
    lows = [c["low"] for c in candles]
    swing_highs: List[float] = []
    swing_lows: List[float] = []

    for i in range(2, len(candles) - 2):
        if highs[i] >= max(highs[i - 2 : i]) and highs[i] >= max(highs[i + 1 : i + 3]):
            swing_highs.append(highs[i])
        if lows[i] <= min(lows[i - 2 : i]) and lows[i] <= min(lows[i + 1 : i + 3]):
            swing_lows.append(lows[i])

    res_candidates = sorted([h for h in swing_highs if h > ltp] or [max(highs[-25:])])
    sup_candidates = sorted([l for l in swing_lows if l < ltp] or [min(lows[-25:])], reverse=True)

    r1 = round(res_candidates[0] if res_candidates else max(highs[-15:]), 2)
    r2 = round(res_candidates[1] if len(res_candidates) > 1 else max(highs), 2)
    s1 = round(sup_candidates[0] if sup_candidates else min(lows[-15:]), 2)
    s2 = round(sup_candidates[1] if len(sup_candidates) > 1 else min(lows), 2)

    orb_slice = candles[:3] if len(candles) >= 3 else candles
    orb_high = round(max(c["high"] for c in orb_slice), 2)
    orb_low = round(min(c["low"] for c in orb_slice), 2)

    if ltp >= r1:
        bias = "BULLISH BREAKOUT"
        roadmap = f"Holding above R1 ({r1}) opens path toward R2 ({r2}); pullback to {r1} is key retest support."
    elif ltp <= s1:
        bias = "BEARISH BREAKDOWN"
        roadmap = f"Sustained trade below S1 ({s1}) targets S2 ({s2}); reclaim of {s1} signals short-covering bounce."
    else:
        bias = "RANGE / PIVOT BATTLE"
        roadmap = f"Watch breakout above Resistance R1 ({r1}) or breakdown below Support S1 ({s1}); mid-range entries require higher confluence."

    return {
        "support_1": s1,
        "support_2": s2,
        "resistance_1": r1,
        "resistance_2": r2,
        "orb_high": orb_high,
        "orb_low": orb_low,
        "next_session_bias": bias,
        "roadmap": roadmap,
    }


def estimate_charges(entry_price: float, exit_price: float, qty: int, segment: str, slippage_bps: float = 8.0) -> Tuple[float, float]:
    turnover = (entry_price + exit_price) * max(1, qty)
    slippage_cost = turnover * (slippage_bps / 10000.0)
    seg = (segment or "").upper()
    if seg in ("FNO", "FO", "F&O", "NFO", "BFO"):
        brokerage = 40.0
        stt_est = exit_price * max(1, qty) * 0.00125
    elif seg in ("MCX", "COMMODITY"):
        brokerage = 40.0
        stt_est = turnover * 0.0005
    else:
        brokerage = min(40.0, turnover * 0.0006)
        stt_est = turnover * 0.001
    exch_gst = turnover * 0.00035
    total_charges = round(brokerage + stt_est + exch_gst + slippage_cost, 2)
    return total_charges, round(slippage_cost, 2)


def analyze_instrument(st: Dict[str, Any], item: Dict[str, Any], candles: List[Dict[str, Any]], quote: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    sym = item["symbol"]
    seg = item["segment"]
    ltp = float((quote or {}).get("ltp") or (candles[-1]["close"] if candles else 0.0))
    vol = int((quote or {}).get("volume") or (candles[-1]["volume"] if candles else 0))
    source = "ANGEL LIVE" if (quote and quote.get("source") == "ANGEL LIVE") or (candles and candles[-1].get("source") == "ANGEL LIVE") else "UNVERIFIED"

    closes = [c["close"] for c in candles] if candles else ([ltp] if ltp > 0 else [])
    ema9 = compute_ema(closes, 9)
    ema21 = compute_ema(closes, 21)
    adx = compute_adx_approx(candles, 14)
    atr = compute_atr(candles, 14)
    if atr <= 0 and ltp > 0:
        atr = round(ltp * 0.006, 2)

    sr = build_sr_and_outlook(candles, ltp)

    side = "BUY"
    score = 52.0
    if len(ema9) >= 2 and len(ema21) >= 2:
        if ema9[-1] >= ema21[-1]:
            side = "BUY"
            score += 14.0
        else:
            side = "SHORT"
            score += 14.0

    if adx >= 22.0:
        score += 10.0
    if ltp >= sr["resistance_1"] and side == "BUY":
        score += 7.0
    elif ltp <= sr["support_1"] and side == "SHORT":
        score += 7.0

    vols = [c["volume"] for c in candles[-10:] if c.get("volume", 0) > 0]
    avg_vol = (sum(vols) / len(vols)) if vols else 0
    if avg_vol > 0 and vol >= avg_vol * 1.15:
        score += 5.0

    score = round(min(94.0, max(45.0, score)), 1)

    if side == "BUY":
        sl = round(max(0.05, ltp - 1.2 * atr), 2)
        tgt = round(ltp + 2.0 * atr, 2)
    else:
        sl = round(ltp + 1.2 * atr, 2)
        tgt = round(max(0.05, ltp - 2.0 * atr), 2)

    return {
        "key": item["key"],
        "symbol": sym,
        "name": item.get("name", sym),
        "segment": seg,
        "ltp": round(ltp, 2),
        "volume": vol,
        "adx": adx,
        "atr": round(atr, 2),
        "side": side,
        "confluence": score,
        "entry": round(ltp, 2),
        "sl": sl,
        "tgt": tgt,
        "source": source,
        "sr": sr,
        "updated_ist": hms_ist(),
    }


def send_telegram_alert(st: Dict[str, Any], text: str) -> None:
    tg = st.get("telegram") or {}
    bot_token = (tg.get("bot_token") or "").strip()
    chat_id = (tg.get("chat_id") or "").strip()
    if not bot_token or not chat_id:
        return
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {"chat_id": chat_id, "text": text, "parse_mode": "HTML"}
    http_json_request(url, method="POST", payload=payload, timeout=8)


def watchlist_items() -> List[Dict[str, str]]:
    return [
        {"key": "FNO:NIFTY", "symbol": "NIFTY", "name": "Nifty 50", "segment": "FNO"},
        {"key": "FNO:BANKNIFTY", "symbol": "BANKNIFTY", "name": "Bank Nifty", "segment": "FNO"},
        {"key": "FNO:SENSEX", "symbol": "SENSEX", "name": "Sensex", "segment": "FNO"},
        {"key": "EQ:RELIANCE", "symbol": "RELIANCE", "name": "Reliance Ind", "segment": "EQUITY"},
        {"key": "EQ:HDFCBANK", "symbol": "HDFCBANK", "name": "HDFC Bank", "segment": "EQUITY"},
        {"key": "EQ:INFY", "symbol": "INFY", "name": "Infosys", "segment": "EQUITY"},
        {"key": "EQ:ICICIBANK", "symbol": "ICICIBANK", "name": "ICICI Bank", "segment": "EQUITY"},
        {"key": "EQ:TCS", "symbol": "TCS", "name": "TCS", "segment": "EQUITY"},
        {"key": "MCX:GOLDM", "symbol": "GOLDM", "name": "MCX Gold Mini", "segment": "MCX"},
        {"key": "MCX:CRUDEOILM", "symbol": "CRUDEOILM", "name": "MCX Crude Oil Mini", "segment": "MCX"},
        {"key": "MCX:SILVERM", "symbol": "SILVERM", "name": "MCX Silver Mini", "segment": "MCX"},
    ]


def compute_gross_pnl(pos: Dict[str, Any], ltp: float) -> float:
    entry = float(pos.get("entry") or 0.0)
    qty = int(pos.get("qty") or 1)
    side = (pos.get("side") or "BUY").upper()
    if entry <= 0 or ltp <= 0:
        return 0.0
    if side == "BUY":
        return round((ltp - entry) * qty, 2)
    return round((entry - ltp) * qty, 2)


def update_positions_and_shadows(st: Dict[str, Any], analyses: List[Dict[str, Any]]) -> None:
    reset_daily_risk_if_needed(st)
    cfg = st["config"]
    dr = st["daily_risk"]
    by_key = {a["key"]: a for a in analyses}
    slip_bps = float(cfg.get("slippage_bps") or 8.0)

    # 1. Update open executed dry-run positions (strictly ANGEL LIVE)
    still_open: List[Dict[str, Any]] = []
    for pos in st.get("positions", []):
        a = by_key.get(pos["key"])
        if not a or a.get("source") != "ANGEL LIVE" or float(a.get("ltp") or 0.0) <= 0:
            still_open.append(pos)
            continue

        ltp = float(a["ltp"])
        gross = compute_gross_pnl(pos, ltp)
        pos["ltp"] = ltp
        pos["gross_pnl"] = gross
        pos["mfe"] = round(max(float(pos.get("mfe") or gross), gross), 2)
        pos["mae"] = round(min(float(pos.get("mae") or gross), gross), 2)
        pos["last_tick_ist"] = hms_ist()

        side = pos.get("side", "BUY")
        sl = float(pos.get("sl") or 0.0)
        tgt = float(pos.get("tgt") or 0.0)

        exit_reason = ""
        if side == "BUY":
            if sl > 0 and ltp <= sl:
                exit_reason = "SL HIT (ANGEL LIVE)"
            elif tgt > 0 and ltp >= tgt:
                exit_reason = "TGT HIT (ANGEL LIVE)"
        else:
            if sl > 0 and ltp >= sl:
                exit_reason = "SL HIT (ANGEL LIVE)"
            elif tgt > 0 and ltp <= tgt:
                exit_reason = "TGT HIT (ANGEL LIVE)"

        # Scheduled IST auto-exit
        d_now = now_ist()
        hhmm = f"{d_now.hour:02d}:{d_now.minute:02d}"
        seg = pos.get("segment", "EQUITY")
        if not exit_reason and seg in ("FNO", "EQUITY") and hhmm >= cfg.get("nse_exit_hhmm", "15:15"):
            exit_reason = f"AUTO EXIT {cfg.get('nse_exit_hhmm', '15:15')} IST"
        elif not exit_reason and seg == "MCX" and hhmm >= cfg.get("mcx_exit_hhmm", "23:40"):
            exit_reason = f"AUTO EXIT {cfg.get('mcx_exit_hhmm', '23:40')} IST"

        if exit_reason:
            charges, _ = estimate_charges(float(pos["entry"]), ltp, int(pos["qty"]), seg, slip_bps)
            net_pnl = round(gross - charges, 2)
            closed_rec = {
                **pos,
                "exit_price": ltp,
                "exit_ist": hms_ist(),
                "gross_pnl": gross,
                "charges": charges,
                "net_pnl": net_pnl,
                "exit_reason": exit_reason,
                "source": "ANGEL LIVE",
            }
            st.setdefault("closed_trades", []).insert(0, closed_rec)
            st["closed_trades"] = st["closed_trades"][:250]
            dr["gross_pnl"] = round(float(dr.get("gross_pnl") or 0.0) + gross, 2)
            dr["charges_paid"] = round(float(dr.get("charges_paid") or 0.0) + charges, 2)
            dr["realized_pnl"] = round(float(dr.get("realized_pnl") or 0.0) + net_pnl, 2)
            if net_pnl < 0:
                dr["loss_streak"] = int(dr.get("loss_streak") or 0) + 1
                if dr["loss_streak"] >= 3:
                    dr["cooldown_until"] = time.time() + 900
            else:
                dr["loss_streak"] = 0

            if abs(float(dr["realized_pnl"])) >= float(cfg.get("daily_max_loss") or 3500.0) and float(dr["realized_pnl"]) < 0:
                dr["halted"] = True
                dr["halt_reason"] = f"Daily Max Loss ₹{cfg.get('daily_max_loss')} hit"

            send_telegram_alert(
                st,
                f"<b>HKY-AI V28 EXIT ({seg})</b>\n"
                f"Symbol: <code>{pos['symbol']}</code> ({side})\n"
                f"Entry: <b>{pos['entry']}</b> @ {pos.get('entry_ist','')}\n"
                f"Exit: <b>{ltp}</b> @ {closed_rec['exit_ist']}\n"
                f"Gross: ₹{gross} | Charges: ₹{charges} | <b>Net: ₹{net_pnl}</b>\n"
                f"MFE: ₹{pos['mfe']} | MAE: ₹{pos['mae']}\n"
                f"Reason: {exit_reason} [ANGEL LIVE]",
            )
        else:
            still_open.append(pos)

    st["positions"] = still_open

    # 2. Update shadow trades on ANGEL LIVE LTPs
    updated_shadows: List[Dict[str, Any]] = []
    for sh in st.get("shadow_trades", []):
        a = by_key.get(sh["key"])
        if a and a.get("source") == "ANGEL LIVE" and float(a.get("ltp") or 0.0) > 0:
            ltp = float(a["ltp"])
            gross = compute_gross_pnl(sh, ltp)
            sh["ltp"] = ltp
            sh["shadow_pnl"] = gross
            sh["mfe"] = round(max(float(sh.get("mfe") or gross), gross), 2)
            sh["mae"] = round(min(float(sh.get("mae") or gross), gross), 2)
            sh["updated_ist"] = hms_ist()
        updated_shadows.append(sh)
    st["shadow_trades"] = updated_shadows[:150]

    # 3. Evaluate new signals strictly when ANGEL LIVE is active
    open_keys = {p["key"] for p in st["positions"]}
    for a in analyses:
        if a.get("source") != "ANGEL LIVE" or float(a.get("ltp") or 0.0) <= 0:
            continue
        seg = a["segment"]
        if not is_market_open_ist(seg):
            continue
        if seg == "MCX" and cfg.get("mcx_after_nse_close") and is_market_open_ist("EQUITY"):
            continue

        min_score = float(cfg.get("min_score_mcx") or 74.0) if seg == "MCX" else float(cfg.get("min_score_fno_eq") or 76.0)
        if a["confluence"] < min_score:
            continue

        if a["key"] in open_keys:
            continue

        if dr.get("halted") or time.time() < float(dr.get("cooldown_until") or 0.0):
            # Log as shadow signal while risk guard/cooldown is active
            shadow_rec = {
                "id": f"SH-{int(time.time()*1000)}-{a['symbol']}",
                "key": a["key"],
                "symbol": a["symbol"],
                "segment": seg,
                "side": a["side"],
                "entry": a["entry"],
                "ltp": a["ltp"],
                "sl": a["sl"],
                "tgt": a["tgt"],
                "confluence": a["confluence"],
                "adx": a["adx"],
                "sr": a["sr"],
                "shadow_pnl": 0.0,
                "mfe": 0.0,
                "mae": 0.0,
                "reason": dr.get("halt_reason") or "Cooldown / Guard Active",
                "entry_ist": hms_ist(),
                "updated_ist": hms_ist(),
                "source": "ANGEL LIVE",
            }
            st.setdefault("shadow_trades", []).insert(0, shadow_rec)
            continue

        alloc_cap = float(cfg.get("max_single_trade") or 25000.0)
        qty = max(1, int(alloc_cap // max(a["entry"], 1.0)))
        if seg == "FNO":
            qty = max(1, min(qty, 75))

        new_pos = {
            "id": f"TRD-{int(time.time()*1000)}-{a['symbol']}",
            "key": a["key"],
            "symbol": a["symbol"],
            "name": a["name"],
            "segment": seg,
            "side": a["side"],
            "qty": qty,
            "entry": a["entry"],
            "ltp": a["ltp"],
            "sl": a["sl"],
            "tgt": a["tgt"],
            "confluence": a["confluence"],
            "adx": a["adx"],
            "sr": a["sr"],
            "gross_pnl": 0.0,
            "mfe": 0.0,
            "mae": 0.0,
            "entry_ist": hms_ist(),
            "last_tick_ist": hms_ist(),
            "mode": "DRY_RUN_GROWW_LOCKED",
            "source": "ANGEL LIVE",
        }
        st["positions"].append(new_pos)
        open_keys.add(a["key"])

        call_rec = {
            "id": new_pos["id"],
            "symbol": a["symbol"],
            "segment": seg,
            "side": a["side"],
            "entry": a["entry"],
            "tgt": a["tgt"],
            "sl": a["sl"],
            "confluence": a["confluence"],
            "adx": a["adx"],
            "sr": a["sr"],
            "time_ist": hms_ist(),
            "source": "ANGEL LIVE",
        }
        st.setdefault("calls", []).insert(0, call_rec)
        st["calls"] = st["calls"][:80]

        send_telegram_alert(
            st,
            f"<b>HKY-AI V28 {a['side']} ({seg})</b>\n"
            f"Symbol: <code>{a['symbol']}</code> | Score: <b>{a['confluence']}%</b> | ADX: {a['adx']}\n"
            f"Entry: <b>{a['entry']}</b> | TGT: <b>{a['tgt']}</b> | SL: <b>{a['sl']}</b>\n"
            f"S1/R1: {a['sr']['support_1']} / {a['sr']['resistance_1']}\n"
            f"Time: {hms_ist()} [ANGEL LIVE | DRY-RUN]",
        )


def run_market_cycle(st: Dict[str, Any], force_candles: bool = False) -> Dict[str, Any]:
    reset_daily_risk_if_needed(st)
    items = watchlist_items()
    quotes = fetch_angel_quotes(st, items)

    analyses: List[Dict[str, Any]] = []
    should_fetch_candles = force_candles or (time.time() - float(st.get("last_scan_time") or 0.0) >= 60.0)

    for it in items:
        key = it["key"]
        q = quotes.get(key)
        cached_candles = st.get("candles_cache", {}).get(f"{key}:5m") or []
        candles = cached_candles
        if should_fetch_candles and st["angel"].get("connected"):
            fetched, _ = fetch_angel_candles(st, it["symbol"], it["segment"], "5m", lookback_days=5)
            if fetched:
                candles = fetched
                st.setdefault("candles_cache", {})[f"{key}:5m"] = fetched
        a = analyze_instrument(st, it, candles, q)
        analyses.append(a)

    if should_fetch_candles:
        st["last_scan_time"] = time.time()
    st["last_quote_poll"] = time.time()

    update_positions_and_shadows(st, analyses)
    save_state(st)

    return {
        "analyses": analyses,
        "sr_roadmap": {a["key"]: {"symbol": a["symbol"], "segment": a["segment"], "ltp": a["ltp"], "source": a["source"], **a["sr"]} for a in analyses},
    }


@app.get("/ping")
async def ping() -> Dict[str, Any]:
    st = load_state()
    return {
        "ok": True,
        "mode": "HKY_AI_PRO_V28_HYBRID",
        "ist_time": ist_str(),
    }


@app.get("/health")
async def health() -> Dict[str, Any]:
    st = load_state()
    ang = st.get("angel") or {}
    grw = st.get("groww") or {}
    groww_ready = bool((grw.get("access_token") or grw.get("totp_token") or "").strip())
    return {
        "status": "online",
        "mode": "HKY_AI_PRO_V28_HYBRID",
        "angel_connected": bool(ang.get("connected")),
        "angel_tokens_loaded": int(ang.get("tokens_loaded") or 0),
        "angel_error": ang.get("last_error") or "",
        "groww_ready": groww_ready,
        "groww_dry_run_only": True,
        "active_executed": len(st.get("positions") or []),
        "active_rejected_shadow": len(st.get("shadow_trades") or []),
        "daily_risk": st.get("daily_risk") or {},
        "ist_time": ist_str(),
    }


@app.post("/api/sync-keys")
async def sync_keys(request: Request) -> JSONResponse:
    body = await request.json()
    if not isinstance(body, dict):
        return JSONResponse({"ok": False, "error": "Invalid payload"}, status_code=400)

    st = load_state()
    ang = st["angel"]
    tg = st["telegram"]
    grw = st["groww"]

    if "angel_api_key" in body:
        ang["api_key"] = str(body.get("angel_api_key") or "").strip()
    if "angel_client_id" in body:
        ang["client_id"] = str(body.get("angel_client_id") or "").strip().upper()
    if "angel_mpin" in body:
        ang["mpin"] = str(body.get("angel_mpin") or "").strip()
    if "angel_totp_secret" in body:
        ang["totp_secret"] = str(body.get("angel_totp_secret") or "").strip().replace(" ", "")

    if "telegram_bot_token" in body:
        tg["bot_token"] = str(body.get("telegram_bot_token") or "").strip()
    if "telegram_chat_id" in body:
        tg["chat_id"] = str(body.get("telegram_chat_id") or "").strip()

    if "groww_access_token" in body:
        grw["access_token"] = str(body.get("groww_access_token") or "").strip()
    if "groww_totp_token" in body:
        grw["totp_token"] = str(body.get("groww_totp_token") or "").strip()
    if "groww_totp_secret" in body:
        grw["totp_secret"] = str(body.get("groww_totp_secret") or "").strip()
    grw["dry_run_only"] = True

    connected, msg = login_angel_smartapi(st, force=True)
    if connected:
        run_market_cycle(st, force_candles=True)
    else:
        save_state(st)

    return JSONResponse({
        "ok": True,
        "angel_connected": connected,
        "angel_tokens_loaded": int(ang.get("tokens_loaded") or 0),
        "angel_error": ang.get("last_error") or "",
        "message": msg,
        "ist_time": ist_str(),
    })


@app.post("/api/config")
async def update_config(request: Request) -> JSONResponse:
    body = await request.json()
    if not isinstance(body, dict):
        return JSONResponse({"ok": False, "error": "Invalid config"}, status_code=400)
    st = load_state()
    cfg = st["config"]
    for k in (
        "total_capital",
        "max_single_trade",
        "daily_max_loss",
        "fno_pct",
        "equity_pct",
        "mcx_pct",
        "min_score_fno_eq",
        "min_score_mcx",
        "slippage_bps",
    ):
        if k in body and body[k] is not None:
            try:
                cfg[k] = float(body[k])
            except Exception:
                pass
    for k in ("nse_exit_hhmm", "mcx_exit_hhmm"):
        if k in body and body[k]:
            cfg[k] = str(body[k]).strip()
    if "mcx_after_nse_close" in body:
        cfg["mcx_after_nse_close"] = bool(body["mcx_after_nse_close"])

    if body.get("reset_kill_switch"):
        st["daily_risk"]["halted"] = False
        st["daily_risk"]["halt_reason"] = ""
        st["daily_risk"]["loss_streak"] = 0
        st["daily_risk"]["cooldown_until"] = 0.0

    save_state(st)
    return JSONResponse({"ok": True, "config": cfg, "daily_risk": st["daily_risk"], "ist_time": ist_str()})


@app.post("/api/reset-ledger")
async def reset_ledger() -> JSONResponse:
    st = load_state()
    st["positions"] = []
    st["closed_trades"] = []
    st["shadow_trades"] = []
    st["calls"] = []
    st["daily_risk"] = {
        "date": date_ist(),
        "realized_pnl": 0.0,
        "gross_pnl": 0.0,
        "charges_paid": 0.0,
        "shadow_pnl": 0.0,
        "loss_streak": 0,
        "cooldown_until": 0.0,
        "halted": False,
        "halt_reason": "",
    }
    save_state(st)
    return JSONResponse({"ok": True, "ist_time": ist_str()})


@app.get("/api/candles")
async def get_candles(
    symbol: str,
    segment: str = "EQUITY",
    timeframe: str = "5m",
    days: int = 5,
) -> JSONResponse:
    st = load_state()
    cache_key = f"{segment.upper()}:{symbol.upper()}:{timeframe.lower()}"
    candles, status_msg = fetch_angel_candles(st, symbol, segment, timeframe, lookback_days=days)
    if candles:
        st.setdefault("candles_cache", {})[cache_key] = candles
        save_state(st)
    else:
        candles = st.get("candles_cache", {}).get(cache_key) or []
    ltp = candles[-1]["close"] if candles else 0.0
    sr = build_sr_and_outlook(candles, ltp)
    return JSONResponse({
        "ok": True,
        "symbol": symbol.upper(),
        "segment": segment.upper(),
        "timeframe": timeframe.lower(),
        "source": "ANGEL LIVE" if (candles and candles[-1].get("source") == "ANGEL LIVE") else "UNVERIFIED",
        "status": status_msg,
        "candles": candles,
        "sr": sr,
        "ist_time": ist_str(),
    })


@app.get("/api/snapshot")
async def snapshot() -> JSONResponse:
    st = load_state()
    cycle = run_market_cycle(st, force_candles=False)
    return JSONResponse({
        "ok": True,
        "mode": "HKY_AI_PRO_V28_HYBRID",
        "ist_time": ist_str(),
        "angel_connected": bool(st["angel"].get("connected")),
        "angel_error": st["angel"].get("last_error") or "",
        "config": st["config"],
        "daily_risk": st["daily_risk"],
        "analyses": cycle["analyses"],
        "sr_roadmap": cycle["sr_roadmap"],
        "positions": st["positions"],
        "closed_trades": st["closed_trades"],
        "shadow_trades": st["shadow_trades"],
        "calls": st["calls"],
    })


@app.websocket("/ws/live")
async def ws_live(websocket: WebSocket) -> None:
    await websocket.accept()
    try:
        while True:
            st = load_state()
            cycle = run_market_cycle(st, force_candles=False)
            await websocket.send_json({
                "type": "TICK",
                "mode": "HKY_AI_PRO_V28_HYBRID",
                "ist_time": ist_str(),
                "angel_connected": bool(st["angel"].get("connected")),
                "angel_error": st["angel"].get("last_error") or "",
                "daily_risk": st["daily_risk"],
                "analyses": cycle["analyses"],
                "sr_roadmap": cycle["sr_roadmap"],
                "positions": st["positions"],
                "closed_trades": st["closed_trades"][:50],
                "shadow_trades": st["shadow_trades"][:50],
                "calls": st["calls"][:30],
            })
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        return
    except Exception:
        try:
            await websocket.close()
        except Exception:
            pass
