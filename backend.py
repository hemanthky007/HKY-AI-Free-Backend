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

app = FastAPI(title="HKY-AI Fully Automated Option & Multi-Market Scanner")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM"}

BG_FNO_WATCHLIST = [
    "OPT|NIFTY|08 DEC 26|25700|CE",
    "OPT|NIFTY|08 DEC 26|25600|PE",
    "OPT|SENSEX|03 DEC 26|84800|CE",
    "OPT|SENSEX|03 DEC 26|83400|CE",
    "OPT|BANKNIFTY|29 DEC 26|64100|CE",
]
BG_BASE_WATCHLIST = ["NIFTY", "BANKNIFTY", "SENSEX", "CRUDEOILM", "GOLDM", "SILVERM", "NATGASMINI"]

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0),
    "BANKNIFTY": ("^NSEBANK", 1.0),
    "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"),
    "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"),
    "SILVERM": ("SI=F", "SILVER1KG"),
}

TG_CONFIG = {
    "token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
    "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    "min_score": int(os.getenv("MIN_CONFLUENCE_SCORE", "80")),
}

# Optional Groww Trading API Access Token (set once in Render Environment Variables for exact Groww exchange LTPs)
GROWW_CONFIG = {
    "access_token": os.getenv("GROWW_ACCESS_TOKEN", "").strip(),
}

VIX_CACHE = {"value": 16.25, "updated_at": 0.0}
SPOT_MOVE_CACHE = {}
NSE_CHAIN_CACHE = {}          # Automated NSE option chain cache
CANDLE_BUFFERS = {}
OHLC_HISTORY = {}
LAST_SIGNAL_TS = {}
SERVER_POSITIONS = {}
LATEST_METRICS = {}

class TelegramPayload(BaseModel):
    token: str = ""
    chat_id: str = ""
    min_score: int = 80
    groww_token: str = ""

def get_ist_now():
    return datetime.now(IST)

def fetch_live_india_vix() -> float:
    now = time.time()
    if now - VIX_CACHE["updated_at"] < 60:
        return VIX_CACHE["value"]
    try:
        vix = float(yf.Ticker("^INDIAVIX").fast_info["lastPrice"])
        if 7.0 <= vix <= 60.0:
            VIX_CACHE["value"] = round(vix, 2)
            VIX_CACHE["updated_at"] = now
    except Exception:
        pass
    return VIX_CACHE["value"]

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
    return key.replace("EQ_", "NSE: ")

def to_groww_symbol(opt_meta: dict) -> str:
    """Converts option metadata to Groww trading symbol format (e.g. NSE_NIFTY08DEC2625700CE)."""
    exch = "BSE" if opt_meta["underlying"] == "SENSEX" else "NSE"
    exp_compact = opt_meta["expiry"].replace(" ", "").upper()
    strike_str = str(int(opt_meta["strike"]))
    return f"{exch}_{opt_meta['underlying']}{exp_compact}{strike_str}{opt_meta['opt_type']}"

def fetch_groww_live_ltps(opt_keys: list) -> dict:
    """Tier 1 Automated Feed: Fetches exact live exchange LTPs from Groww API if GROWW_ACCESS_TOKEN is set."""
    token = GROWW_CONFIG["access_token"]
    if not token or not opt_keys:
        return {}
    sym_map = {}
    for k in opt_keys:
        meta = parse_option_key(k)
        if meta:
            sym_map[to_groww_symbol(meta)] = k
    if not sym_map:
        return {}
    try:
        symbols_param = ",".join(sym_map.keys())
        url = f"https://api.groww.in/v1/live-data/ltp?segment=FNO&exchange_symbols={urllib.parse.quote(symbols_param)}"
        req = urllib.request.Request(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "X-API-VERSION": "1.0",
            },
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            payload = body.get("payload", body)
            out = {}
            for g_sym, orig_key in sym_map.items():
                if g_sym in payload and float(payload[g_sym]) > 0:
                    out[orig_key] = round(float(payload[g_sym]), 2)
            return out
    except Exception:
        return {}

def fetch_nse_option_chain_ltps(underlying: str) -> dict:
    """Tier 2 Automated Feed: Fetches live option chain LTPs directly from NSE India API."""
    if underlying not in ("NIFTY", "BANKNIFTY"):
        return {}
    now = time.time()
    cached = NSE_CHAIN_CACHE.get(underlying)
    if cached and (now - cached["ts"] < 15):
        return cached["data"]
    try:
        cj = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        headers = {
            "User-Agent": "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "en-US,en;q=0.9",
            "Referer": "https://www.nseindia.com/option-chain",
        }
        req_home = urllib.request.Request("https://www.nseindia.com/option-chain", headers=headers)
        opener.open(req_home, timeout=4).read()

        req_api = urllib.request.Request(
            f"https://www.nseindia.com/api/option-chain-indices?symbol={underlying}",
            headers=headers,
        )
        raw = json.loads(opener.open(req_api, timeout=5).read().decode("utf-8"))
        lookup = {}
        for row in raw.get("records", {}).get("data", []):
            exp_raw = row.get("expiryDate", "")  # e.g. "08-Dec-2026"
            try:
                dt = datetime.strptime(exp_raw, "%d-%b-%Y")
                exp_key = dt.strftime("%d %b %y").upper()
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
        return max((exp_dt - ref_dt).total_seconds() / 86400.0, 0.08)
    except Exception:
        return 2.0

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def compute_model_iv(spot: float, strike: float, dte_days: float, underlying: str, vix_pct: float, intraday_shock: float = 0.0) -> float:
    base_vix = (vix_pct / 100.0) * (1.06 if underlying == "BANKNIFTY" else 1.0)
    term_factor = 1.18 if dte_days <= 2.5 else (0.96 if dte_days <= 10 else 1.0)
    shock_boost = 1.0 + min(0.65, intraday_shock * 18.0)
    moneyness = (strike - spot) / max(spot, 1.0)
    smile_factor = max(0.85, min(1.40, 1.0 - 0.35 * moneyness + 3.2 * (moneyness ** 2)))
    return max(0.08, min(1.50, base_vix * term_factor * shock_boost * smile_factor))

def black76_option_price(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str, vix_pct: float = 16.25, intraday_shock: float = 0.0) -> float:
    """Tier 3 Automated Fallback: Black-76 Forward Option Pricer using live VIX & intraday volatility."""
    if spot <= 0 or strike <= 0:
        return 10.0
    T = max(dte_days, 0.08) / 365.0
    r = 0.065
    q = 0.011 if underlying in ("NIFTY", "SENSEX") else 0.008
    F = spot * math.exp((r - q) * T)
    iv = compute_model_iv(F, strike, dte_days, underlying, vix_pct, intraday_shock)
    vol_sqrt_t = iv * math.sqrt(T)
    d1 = (math.log(F / strike) + 0.5 * iv * iv * T) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t
    discount = math.exp(-r * T)
    val = discount * (F * norm_cdf(d1) - strike * norm_cdf(d2)) if opt_type == "CE" else discount * (strike * norm_cdf(-d2) - F * norm_cdf(-d1))
    return round(max(val, 1.0), 2)

def spot_candle_to_option_candle(spot_c: dict, opt_meta: dict, ref_dt: datetime, vix_pct: float, shock: float) -> dict:
    dte = days_to_expiry(opt_meta["expiry"], ref_dt)
    k, t, u = opt_meta["strike"], opt_meta["opt_type"], opt_meta["underlying"]
    o_opt = black76_option_price(spot_c["open"], k, t, dte, u, vix_pct, shock)
    c_opt = black76_option_price(spot_c["close"], k, t, dte, u, vix_pct, shock)
    h_opt = black76_option_price(spot_c["high"], k, t, dte, u, vix_pct, shock)
    l_opt = black76_option_price(spot_c["low"], k, t, dte, u, vix_pct, shock)
    pts = [o_opt, c_opt, h_opt, l_opt]
    return {"time": spot_c["time"], "open": o_opt, "high": round(max(pts), 2), "low": round(min(pts), 2), "close": c_opt}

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
        return True, ("MCX LIVE (09:00–23:55 IST)" if is_mcx else "NSE/BSE F&O LIVE (09:15–15:30 IST)")
    return False, ("MCX CLOSED (09:00–23:55 IST)" if is_mcx else "NSE/BSE F&O CLOSED (09:15–15:30 IST)")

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
    return round(val, 2)

def fetch_single_ltp(key: str, usdinr: float) -> float:
    yf_sym, mode = resolve_symbol(key)
    fi = yf.Ticker(yf_sym).fast_info
    price = float(fi["lastPrice"])
    prev_close = float(fi.get("previousClose") or price)
    if prev_close > 0:
        SPOT_MOVE_CACHE[key] = abs(price - prev_close) / prev_close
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
        return 50.0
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
    rs = avg_gain / avg_loss
    return round(100.0 - (100.0 / (1.0 + rs)), 1)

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
        usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"]) if mode != 1.0 else 1.0
        vix_pct = fetch_live_india_vix() if opt_meta else 16.25
        shock = SPOT_MOVE_CACHE.get(opt_meta["underlying"], 0.012) if opt_meta else 0.0

        candles = []
        for idx, row in df.tail(35).iterrows():
            ist_dt = idx.astimezone(IST)
            raw_c = {
                "time": int(idx.timestamp()),
                "open": convert_price(float(row["Open"]), mode, usdinr),
                "high": convert_price(float(row["High"]), mode, usdinr),
                "low": convert_price(float(row["Low"]), mode, usdinr),
                "close": convert_price(float(row["Close"]), mode, usdinr),
            }
            candles.append(spot_candle_to_option_candle(raw_c, opt_meta, ist_dt, vix_pct, shock) if opt_meta else raw_c)
        if candles:
            OHLC_HISTORY[sym] = candles
    except Exception:
        pass

def evaluate_atr_confluence(sym: str, ltp: float, now_sec: int):
    bucket = now_sec - (now_sec % 180)
    prev_c = CANDLE_BUFFERS.get(sym)
    signal = None

    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = OHLC_HISTORY.setdefault(sym, [])
            hist.append(dict(prev_c))
            if len(hist) > 60:
                hist.pop(0)

            if len(hist) >= 16:
                closes = [c["close"] for c in hist]
                ema9 = round(compute_ema(closes[-9:], 9), 2)
                ema21 = round(compute_ema(closes[-21:], 21), 2)
                rsi14 = compute_rsi(closes, 14)
                rsi_prev = compute_rsi(closes[:-1], 14)
                atr14 = compute_atr(hist, 14)
                atr_pct = round((atr14 / max(ltp, 1.0)) * 100, 2)

                is_opt = sym.startswith("OPT|")
                min_atr_pct = 0.65 if is_opt else 0.10
                volatility_ok = atr_pct >= min_atr_pct

                last_b = hist[-1]
                prev_b = hist[-2]
                body = last_b["close"] - last_b["open"]
                lower_wick = min(last_b["open"], last_b["close"]) - last_b["low"]
                upper_wick = last_b["high"] - max(last_b["open"], last_b["close"])

                pattern = "EMA9/21 Momentum Breakout"
                if lower_wick > abs(body) * 1.5 and body >= 0:
                    pattern = "Bullish Hammer @ Support"
                elif upper_wick > abs(body) * 1.5 and body <= 0:
                    pattern = "Shooting Star @ Resistance"
                elif last_b["close"] > last_b["open"] and prev_b["close"] < prev_b["open"] and last_b["close"] >= prev_b["open"]:
                    pattern = "Bullish Engulfing"
                elif last_b["close"] < last_b["open"] and prev_b["close"] > prev_b["open"] and last_b["close"] <= prev_b["open"]:
                    pattern = "Bearish Engulfing"

                bull_score = 0
                bear_score = 0
                if last_b["close"] > ema9:
                    bull_score += 25
                if ema9 >= ema21:
                    bull_score += 20
                if 54 <= rsi14 <= 67 and rsi14 > rsi_prev:
                    bull_score += 25
                if volatility_ok:
                    bull_score += 20
                if body > 0:
                    bull_score += 10

                if last_b["close"] < ema9:
                    bear_score += 25
                if ema9 <= ema21:
                    bear_score += 20
                if 33 <= rsi14 <= 46 and rsi14 < rsi_prev:
                    bear_score += 25
                if volatility_ok:
                    bear_score += 20
                if body < 0:
                    bear_score += 10

                trend_label = "SIDEWAYS (LOW ATR)" if not volatility_ok else ("BULLISH" if bull_score >= bear_score else "BEARISH")
                best_score = max(bull_score, bear_score)

                LATEST_METRICS[sym] = {
                    "atr": atr14,
                    "atr_pct": atr_pct,
                    "rsi": rsi14,
                    "ema9": ema9,
                    "ema21": ema21,
                    "score": best_score,
                    "trend": trend_label,
                    "sl_dist": round(atr14 * 1.2, 2),
                    "tgt_dist": round(atr14 * 2.2, 2),
                }

                cooldown_ok = (now_sec - LAST_SIGNAL_TS.get(sym, 0)) >= 900
                if cooldown_ok and volatility_ok:
                    if bull_score >= TG_CONFIG["min_score"] and body > 0:
                        atr_sl = round(max(1.0, ltp - atr14 * 1.2), 2)
                        atr_tgt = round(ltp + atr14 * 2.2, 2)
                        signal = {
                            "symbol": sym,
                            "name": format_display_name(sym),
                            "action": "BUY",
                            "price": ltp,
                            "sl": atr_sl,
                            "target": atr_tgt,
                            "atr": atr14,
                            "rsi": rsi14,
                            "score": bull_score,
                            "pattern": pattern,
                            "time": bucket,
                        }
                        LAST_SIGNAL_TS[sym] = now_sec
                    elif bear_score >= TG_CONFIG["min_score"] and body < 0 and not is_opt:
                        atr_sl = round(ltp + atr14 * 1.2, 2)
                        atr_tgt = round(max(1.0, ltp - atr14 * 2.2), 2)
                        signal = {
                            "symbol": sym,
                            "name": format_display_name(sym),
                            "action": "SHORT",
                            "price": ltp,
                            "sl": atr_sl,
                            "target": atr_tgt,
                            "atr": atr14,
                            "rsi": rsi14,
                            "score": bear_score,
                            "pattern": pattern,
                            "time": bucket,
                        }
                        LAST_SIGNAL_TS[sym] = now_sec

        candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"] = max(prev_c["high"], ltp)
        prev_c["low"] = min(prev_c["low"], ltp)
        prev_c["close"] = ltp
        candle = prev_c

    return candle, signal

async def manage_server_positions(prices: dict, signals: list):
    ist = get_ist_now()
    cur_min = ist.hour * 60 + ist.minute
    time_str = ist.strftime("%I:%M %p IST")

    for sig in signals:
        sym = sig["symbol"]
        if sym in SERVER_POSITIONS:
            continue
        is_mcx = sym in MCX_SYMBOLS
        if (is_mcx and cur_min >= 23 * 60 + 35) or (not is_mcx and cur_min >= 15 * 60 + 10):
            continue

        SERVER_POSITIONS[sym] = {
            "symbol": sym,
            "name": sig["name"],
            "action": sig["action"],
            "entry": sig["price"],
            "sl": sig["sl"],
            "target": sig["target"],
            "atr": sig["atr"],
            "trails": 0,
        }
        msg = (
            f"🚀 <b>HKY-AI SIGNAL ({sig['score']}% CONFLUENCE)</b>\n"
            f"📌 <b>{sig['name']}</b>\n"
            f"⚡ Action: <b>{sig['action']}</b> @ <b>₹{sig['price']}</b>\n"
            f"🎯 Target (2.2×ATR): <b>₹{sig['target']}</b>\n"
            f"🛡️ Stop-Loss (1.2×ATR): <b>₹{sig['sl']}</b>\n"
            f"📊 ATR(14): <b>{sig['atr']}</b> | RSI(14): <b>{sig['rsi']}</b>\n"
            f"🧠 Setup: {sig['pattern']}\n"
            f"🕒 {time_str}"
        )
        await notify_telegram(msg)

    for sym in list(SERVER_POSITIONS.keys()):
        pos = SERVER_POSITIONS[sym]
        ltp = prices.get(sym)
        if not ltp:
            continue
        is_mcx = sym in MCX_SYMBOLS
        is_short = pos["action"] == "SHORT"

        if (not is_mcx and 15 * 60 + 15 <= cur_min <= 15 * 60 + 30) or (is_mcx and 23 * 60 + 40 <= cur_min <= 23 * 60 + 55):
            pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(
                f"🛡️ <b>PRE-CLOSE AUTO-EXIT (ZERO PENALTY)</b>\n"
                f"📌 <b>{pos['name']}</b>\n"
                f"💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({'+' if pts >= 0 else ''}{pts} pts)\n"
                f"🕒 {time_str}"
            )
            continue

        if (not is_short and ltp >= pos["target"]) or (is_short and ltp <= pos["target"]):
            pos["trails"] += 1
            step = max(pos["atr"] * 0.9, ltp * 0.012)
            pos["sl"] = round(pos["target"] + step * 0.4 if is_short else pos["target"] - step * 0.4, 2)
            pos["target"] = round(ltp - step if is_short else ltp + step, 2)
            await notify_telegram(
                f"🔒 <b>TRAILING PROFIT LOCK #{pos['trails']}</b>\n"
                f"📌 <b>{pos['name']}</b> @ ₹{ltp}\n"
                f"🛡️ New Locked SL: <b>₹{pos['sl']}</b> | Next Tgt: <b>₹{pos['target']}</b>\n"
                f"🕒 {time_str}"
            )
        elif (not is_short and ltp <= pos["sl"]) or (is_short and ltp >= pos["sl"]):
            pts = round((pos["entry"] - ltp) if is_short else (ltp - pos["entry"]), 2)
            reason = "TRAILING PROFIT LOCKED" if pos["trails"] > 0 else "ATR STOP-LOSS HIT"
            del SERVER_POSITIONS[sym]
            LAST_SIGNAL_TS[sym] = int(time.time())
            await notify_telegram(
                f"{'✅' if pts >= 0 else '🛑'} <b>EXIT: {reason}</b>\n"
                f"📌 <b>{pos['name']}</b>\n"
                f"💵 Entry: ₹{pos['entry']} → Exit: <b>₹{ltp}</b> ({'+' if pts >= 0 else ''}{pts} pts)\n"
                f"🕒 {time_str}"
            )

WATCHED_OPTIONS = set(BG_FNO_WATCHLIST)
CONNECTED_CLIENTS = set()

async def run_scan_cycle(active_sym: str = "OPT|NIFTY|08 DEC 26|25700|CE"):
    base_targets = list(dict.fromkeys(BG_BASE_WATCHLIST + ([active_sym] if not active_sym.startswith("OPT|") else [])))
    open_bases = [s for s in base_targets if check_market_open(s)[0]]
    if not open_bases:
        return None

    needs_fx = any(s.replace("EQ_", "") in MCX_SYMBOLS for s in open_bases)
    usdinr = await asyncio.to_thread(lambda: float(yf.Ticker("INR=X").fast_info["lastPrice"])) if needs_fx else 1.0
    vix_pct = await asyncio.to_thread(fetch_live_india_vix)

    tasks = [asyncio.to_thread(fetch_single_ltp, sym, usdinr) for sym in open_bases]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    now_sec = int(time.time())
    ist_now = get_ist_now()
    prices = {}
    signals = []
    candles = {}

    for sym, res in zip(open_bases, results):
        if isinstance(res, Exception):
            continue
        prices[sym] = res
        if len(OHLC_HISTORY.get(sym, [])) < 16:
            await asyncio.to_thread(seed_symbol_history_sync, sym)
        candle, sig = evaluate_atr_confluence(sym, res, now_sec)
        candles[sym] = candle
        if sig and sym not in {"NIFTY", "BANKNIFTY", "SENSEX"}:
            signals.append(sig)

    # Automated 3-Tier Option LTP Resolution (Groww API -> NSE Live Option Chain -> Black-76 VIX)
    opt_list = list(WATCHED_OPTIONS)
    groww_ltps = await asyncio.to_thread(fetch_groww_live_ltps, opt_list) if GROWW_CONFIG["access_token"] else {}
    nse_nifty = await asyncio.to_thread(fetch_nse_option_chain_ltps, "NIFTY") if any("|NIFTY|" in k and k not in groww_ltps for k in opt_list) else {}
    nse_bnf = await asyncio.to_thread(fetch_nse_option_chain_ltps, "BANKNIFTY") if any("|BANKNIFTY|" in k and k not in groww_ltps for k in opt_list) else {}

    feed_source = "GROWW LIVE API" if groww_ltps else ("NSE LIVE CHAIN" if (nse_nifty or nse_bnf) else "AUTO BLACK-76 VIX")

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
            shock = SPOT_MOVE_CACHE.get(opt_meta["underlying"], 0.012)
            opt_ltp = black76_option_price(spot_ltp, opt_meta["strike"], opt_meta["opt_type"], dte, opt_meta["underlying"], vix_pct, shock)

        prices[opt_key] = opt_ltp
        opt_candle, opt_sig = evaluate_atr_confluence(opt_key, opt_ltp, now_sec)
        candles[opt_key] = opt_candle
        if opt_sig:
            signals.append(opt_sig)

    if prices:
        await manage_server_positions(prices, signals)

    return {
        "time": now_sec,
        "vix": vix_pct,
        "feed_source": feed_source,
        "shocks": SPOT_MOVE_CACHE,
        "prices": prices,
        "signals": signals,
        "candles": candles,
        "metrics": LATEST_METRICS,
    }

async def background_autonomous_loop():
    while True:
        try:
            if not CONNECTED_CLIENTS:
                await run_scan_cycle()
        except Exception:
            pass
        await asyncio.sleep(5)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(background_autonomous_loop())

@app.get("/health")
def health():
    ist = get_ist_now()
    return {
        "status": "online",
        "mode": "AUTOMATED_LIVE_OPTION_SCANNER",
        "groww_api_active": bool(GROWW_CONFIG["access_token"]),
        "india_vix": VIX_CACHE["value"],
        "telegram_configured": bool(TG_CONFIG["token"] and TG_CONFIG["chat_id"]),
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.post("/telegram/test")
async def test_telegram(cfg: TelegramPayload):
    if cfg.token.strip():
        TG_CONFIG["token"] = cfg.token.strip()
    if cfg.chat_id.strip():
        TG_CONFIG["chat_id"] = cfg.chat_id.strip()
    if cfg.min_score:
        TG_CONFIG["min_score"] = max(50, min(95, cfg.min_score))
    if cfg.groww_token.strip():
        GROWW_CONFIG["access_token"] = cfg.groww_token.strip()

    ist_str = get_ist_now().strftime("%d %b %Y, %I:%M %p IST")
    res = await asyncio.to_thread(
        send_telegram_sync,
        f"✅ <b>HKY-AI Prestige Automated Mode!</b>\n"
        f"📡 Feed: <b>{'Groww Live API' if GROWW_CONFIG['access_token'] else 'Automated NSE/VIX Engine'}</b>\n"
        f"🎯 Min Confluence: <b>{TG_CONFIG['min_score']}%</b> (15m Cooldown)\n"
        f"🕒 {ist_str}"
    )
    return res

@app.get("/history")
def get_history(symbol: str = "OPT|NIFTY|08 DEC 26|25700|CE", interval: str = "5m"):
    try:
        opt_meta = parse_option_key(symbol)
        clean = opt_meta["underlying"] if opt_meta else symbol.replace("EQ_", "")
        is_mcx = clean in MCX_SYMBOLS
        yf_sym, mode = resolve_symbol(symbol)
        valid_iv = interval if interval in ["1m", "2m", "5m", "15m", "1h"] else "5m"
        period = "5d" if valid_iv in ["1m", "2m"] else "1mo"
        df = yf.Ticker(yf_sym).history(period=period, interval=valid_iv)
        usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"]) if mode != 1.0 else 1.0
        vix_pct = fetch_live_india_vix() if opt_meta else 16.25
        shock = SPOT_MOVE_CACHE.get(clean, 0.012) if opt_meta else 0.0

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
            }
            candles.append(spot_candle_to_option_candle(raw_c, opt_meta, ist_dt, vix_pct, shock) if opt_meta else raw_c)

        if candles:
            OHLC_HISTORY[symbol] = candles[-50:]
            closes = [c["close"] for c in candles[-30:]]
            atr14 = compute_atr(candles[-20:], 14)
            rsi14 = compute_rsi(closes, 14)
            ema9 = round(compute_ema(closes[-9:], 9), 2)
            ema21 = round(compute_ema(closes[-21:], 21), 2)
            ltp = candles[-1]["close"]
            LATEST_METRICS[symbol] = {
                "atr": atr14,
                "atr_pct": round((atr14 / max(ltp, 1.0)) * 100, 2),
                "rsi": rsi14,
                "ema9": ema9,
                "ema21": ema21,
                "score": 82 if (ltp > ema9 >= ema21 or ltp < ema9 <= ema21) else 55,
                "trend": "BULLISH" if ltp > ema9 >= ema21 else ("BEARISH" if ltp < ema9 <= ema21 else "CONSOLIDATING"),
                "sl_dist": round(atr14 * 1.2, 2),
                "tgt_dist": round(atr14 * 2.2, 2),
            }

        is_open, status_msg = check_market_open(symbol)
        return {
            "symbol": symbol,
            "market_open": is_open,
            "status": status_msg,
            "india_vix": vix_pct,
            "shocks": SPOT_MOVE_CACHE,
            "metrics": LATEST_METRICS.get(symbol, {}),
            "candles": candles[-120:],
        }
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    CONNECTED_CLIENTS.add(websocket)
    state = {"symbol": "OPT|NIFTY|08 DEC 26|25700|CE"}

    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
                    if msg["symbol"].startswith("OPT|"):
                        WATCHED_OPTIONS.add(msg["symbol"])
                if "options" in msg and isinstance(msg["options"], list):
                    for o in msg["options"]:
                        if o.startswith("OPT|"):
                            WATCHED_OPTIONS.add(o)
                if "telegram" in msg and isinstance(msg["telegram"], dict):
                    tg = msg["telegram"]
                    if tg.get("token"):
                        TG_CONFIG["token"] = str(tg["token"]).strip()
                    if tg.get("chat_id"):
                        TG_CONFIG["chat_id"] = str(tg["chat_id"]).strip()
                    if tg.get("min_score"):
                        TG_CONFIG["min_score"] = int(tg["min_score"])
                    if tg.get("groww_token"):
                        GROWW_CONFIG["access_token"] = str(tg["groww_token"]).strip()
        except Exception:
            pass

    listener = asyncio.create_task(listen_client())
    try:
        while True:
            active_sym = state["symbol"]
            active_open, active_status = check_market_open(active_sym)
            if not active_open:
                await websocket.send_json({"type": "market_closed", "status": active_status, "symbol": active_sym})

            batch = await run_scan_cycle(active_sym)
            if batch:
                active_candle = batch["candles"].get(active_sym)
                if active_candle:
                    await websocket.send_json({"type": "tick", **active_candle})
                await websocket.send_json({
                    "type": "scan",
                    "time": batch["time"],
                    "vix": batch["vix"],
                    "feed_source": batch["feed_source"],
                    "shocks": batch["shocks"],
                    "prices": batch["prices"],
                    "signals": batch["signals"],
                    "metrics": batch["metrics"],
                })
                await asyncio.sleep(4)
            else:
                await asyncio.sleep(10)
    except WebSocketDisconnect:
        pass
    finally:
        CONNECTED_CLIENTS.discard(websocket)
        listener.cancel()
