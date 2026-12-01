import time
import json
import math
import asyncio
from datetime import datetime, timezone, timedelta
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI Option-Native & Multi-Market Scanner")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM"}

# Active F&O contracts scanned concurrently in the background
BG_FNO_WATCHLIST = [
    "OPT|NIFTY|08 DEC 26|25900|PE",
    "OPT|NIFTY|08 DEC 26|25900|CE",
    "OPT|BANKNIFTY|29 DEC 26|64300|CE",
    "OPT|BANKNIFTY|29 DEC 26|64300|PE",
    "OPT|SENSEX|03 DEC 26|84800|CE",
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

CANDLE_BUFFERS = {}
CLOSE_HISTORY = {}
LAST_SIGNAL_BUCKET = {}

def get_ist_now():
    return datetime.now(IST)

def parse_option_key(key: str):
    """Parses 'OPT|NIFTY|08 DEC 26|25900|PE' into dict, or returns None."""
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

def days_to_expiry(expiry_str: str, ref_dt: datetime) -> float:
    try:
        exp_dt = datetime.strptime(expiry_str.strip(), "%d %b %y").replace(hour=15, minute=30, tzinfo=IST)
        diff_days = (exp_dt - ref_dt).total_seconds() / 86400.0
        return max(diff_days, 0.15)
    except Exception:
        return 6.0

def black_scholes_price(spot: float, strike: float, opt_type: str, dte_days: float, underlying: str) -> float:
    """Computes realistic NSE index option premium in INR from spot, strike & DTE."""
    if spot <= 0 or strike <= 0:
        return 10.0
    T = max(dte_days, 0.15) / 365.0
    r = 0.065
    iv = 0.159 if underlying == "NIFTY" else (0.168 if underlying == "BANKNIFTY" else 0.155)
    vol_sqrt_t = iv * math.sqrt(T)

    d1 = (math.log(spot / strike) + (r + 0.5 * iv * iv) * T) / vol_sqrt_t
    d2 = d1 - vol_sqrt_t

    def norm_cdf(x: float) -> float:
        return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

    if opt_type == "CE":
        val = spot * norm_cdf(d1) - strike * math.exp(-r * T) * norm_cdf(d2)
    else:
        val = strike * math.exp(-r * T) * norm_cdf(-d2) - spot * norm_cdf(-d1)

    return round(max(val, 1.5), 2)

def spot_candle_to_option_candle(spot_c: dict, opt_meta: dict, ref_dt: datetime) -> dict:
    """Converts a spot OHLC candle into exact CE or PE option OHLC candle."""
    dte = days_to_expiry(opt_meta["expiry"], ref_dt)
    k = opt_meta["strike"]
    t = opt_meta["opt_type"]
    u = opt_meta["underlying"]

    o_opt = black_scholes_price(spot_c["open"], k, t, dte, u)
    c_opt = black_scholes_price(spot_c["close"], k, t, dte, u)
    h_from_spot_high = black_scholes_price(spot_c["high"], k, t, dte, u)
    l_from_spot_low = black_scholes_price(spot_c["low"], k, t, dte, u)

    all_pts = [o_opt, c_opt, h_from_spot_high, l_from_spot_low]
    return {
        "time": spot_c["time"],
        "open": o_opt,
        "high": round(max(all_pts), 2),
        "low": round(min(all_pts), 2),
        "close": c_opt,
    }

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
        return True, ("MCX LIVE (09:00–23:55 IST)" if is_mcx else "NSE F&O LIVE (09:15–15:30 IST)")
    return False, ("MCX CLOSED (09:00–23:55 IST)" if is_mcx else "NSE F&O CLOSED (09:15–15:30 IST)")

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
    price = float(yf.Ticker(yf_sym).fast_info["lastPrice"])
    if mode == 1.0:
        return round(price, 2)
    return convert_price(price, mode, usdinr)

def compute_ema(values, period: int) -> float:
    if not values:
        return 0.0
    k = 2 / (period + 1)
    ema = values[0]
    for v in values[1:]:
        ema = v * k + ema * (1 - k)
    return ema

def evaluate_symbol_tick(sym: str, ltp: float, now_sec: int):
    bucket = now_sec - (now_sec % 60)
    prev_c = CANDLE_BUFFERS.get(sym)
    signal = None

    if prev_c is None or prev_c["time"] != bucket:
        if prev_c is not None:
            hist = CLOSE_HISTORY.setdefault(sym, [])
            hist.append(prev_c["close"])
            if len(hist) > 40:
                hist.pop(0)

            if len(hist) >= 4 and LAST_SIGNAL_BUCKET.get(sym) != prev_c["time"]:
                ema9 = compute_ema(hist[-9:], 9)
                ema21 = compute_ema(hist[-21:], 21)
                body = prev_c["close"] - prev_c["open"]

                if prev_c["close"] > ema9 >= ema21 and body > 0:
                    pat = "Bullish Hammer @ EMA9" if (min(prev_c["open"], prev_c["close"]) - prev_c["low"]) > abs(body) * 1.4 else "9/21 EMA Bullish Breakout"
                    signal = {"symbol": sym, "action": "BUY", "price": ltp, "pattern": pat, "time": bucket}
                    LAST_SIGNAL_BUCKET[sym] = prev_c["time"]
                elif prev_c["close"] < ema9 <= ema21 and body < 0 and not sym.startswith("OPT|"):
                    pat = "Shooting Star @ Supply" if (prev_c["high"] - max(prev_c["open"], prev_c["close"])) > abs(body) * 1.4 else "9/21 EMA Bearish Breakdown"
                    signal = {"symbol": sym, "action": "SHORT", "price": ltp, "pattern": pat, "time": bucket}
                    LAST_SIGNAL_BUCKET[sym] = prev_c["time"]

        candle = {"symbol": sym, "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp}
        CANDLE_BUFFERS[sym] = candle
    else:
        prev_c["high"] = max(prev_c["high"], ltp)
        prev_c["low"] = min(prev_c["low"], ltp)
        prev_c["close"] = ltp
        candle = prev_c

    return candle, signal

@app.get("/health")
def health():
    ist = get_ist_now()
    return {
        "status": "online",
        "mode": "OPTION_NATIVE_MULTI_SCANNER",
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/history")
def get_history(symbol: str = "OPT|NIFTY|08 DEC 26|25900|PE", interval: str = "5m"):
    try:
        opt_meta = parse_option_key(symbol)
        clean = opt_meta["underlying"] if opt_meta else symbol.replace("EQ_", "")
        is_mcx = clean in MCX_SYMBOLS
        yf_sym, mode = resolve_symbol(symbol)
        valid_iv = interval if interval in ["1m", "2m", "5m", "15m", "1h"] else "5m"
        period = "5d" if valid_iv in ["1m", "2m"] else "1mo"
        df = yf.Ticker(yf_sym).history(period=period, interval=valid_iv)
        usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"]) if mode != 1.0 else 1.0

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
            if opt_meta:
                candles.append(spot_candle_to_option_candle(raw_c, opt_meta, ist_dt))
            else:
                candles.append(raw_c)

        if candles:
            CLOSE_HISTORY[symbol] = [c["close"] for c in candles[-30:]]

        is_open, status_msg = check_market_open(symbol)
        return {"symbol": symbol, "market_open": is_open, "status": status_msg, "candles": candles[-120:]}
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    state = {"symbol": "OPT|NIFTY|08 DEC 26|25900|PE", "watched_opts": list(BG_FNO_WATCHLIST)}

    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
                    if msg["symbol"].startswith("OPT|") and msg["symbol"] not in state["watched_opts"]:
                        state["watched_opts"].append(msg["symbol"])
                if "options" in msg and isinstance(msg["options"], list):
                    for o in msg["options"]:
                        if o.startswith("OPT|") and o not in state["watched_opts"]:
                            state["watched_opts"].append(o)
        except Exception:
            pass

    listener = asyncio.create_task(listen_client())
    try:
        while True:
            active_sym = state["symbol"]
            active_open, active_status = check_market_open(active_sym)
            if not active_open:
                await websocket.send_json({
                    "type": "market_closed",
                    "status": active_status,
                    "symbol": active_sym
                })

            base_targets = list(dict.fromkeys(BG_BASE_WATCHLIST + ([active_sym] if not active_sym.startswith("OPT|") else [])))
            open_bases = [s for s in base_targets if check_market_open(s)[0]]

            if open_bases:
                try:
                    needs_fx = any(s.replace("EQ_", "") in MCX_SYMBOLS for s in open_bases)
                    usdinr = await asyncio.to_thread(lambda: float(yf.Ticker("INR=X").fast_info["lastPrice"])) if needs_fx else 1.0

                    tasks = [asyncio.to_thread(fetch_single_ltp, sym, usdinr) for sym in open_bases]
                    results = await asyncio.gather(*tasks, return_exceptions=True)

                    now_sec = int(time.time())
                    ist_now = get_ist_now()
                    prices = {}
                    signals = []
                    active_candle = None

                    for sym, res in zip(open_bases, results):
                        if isinstance(res, Exception):
                            continue
                        prices[sym] = res
                        candle, sig = evaluate_symbol_tick(sym, res, now_sec)
                        if sig and not sym in {"NIFTY", "BANKNIFTY", "SENSEX"}:
                            signals.append(sig)
                        if sym == active_sym:
                            active_candle = candle

                    # Compute live prices & AI signals for every CE/PE option contract from live spot
                    for opt_key in state["watched_opts"]:
                        opt_meta = parse_option_key(opt_key)
                        if not opt_meta:
                            continue
                        spot_ltp = prices.get(opt_meta["underlying"])
                        if not spot_ltp:
                            continue
                        dte = days_to_expiry(opt_meta["expiry"], ist_now)
                        opt_ltp = black_scholes_price(spot_ltp, opt_meta["strike"], opt_meta["opt_type"], dte, opt_meta["underlying"])
                        prices[opt_key] = opt_ltp
                        opt_candle, opt_sig = evaluate_symbol_tick(opt_key, opt_ltp, now_sec)
                        if opt_sig:
                            signals.append(opt_sig)
                        if opt_key == active_sym:
                            active_candle = opt_candle

                    if active_candle:
                        await websocket.send_json({"type": "tick", **active_candle})

                    if prices:
                        await websocket.send_json({
                            "type": "scan",
                            "time": now_sec,
                            "prices": prices,
                            "signals": signals
                        })
                except Exception as e:
                    await websocket.send_json({"type": "error", "error": str(e)})
                await asyncio.sleep(4)
            else:
                await asyncio.sleep(10)
    except WebSocketDisconnect:
        listener.cancel()
