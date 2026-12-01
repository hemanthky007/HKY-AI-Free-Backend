import time
import json
import asyncio
from datetime import datetime, timezone, timedelta
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI Multi-Market Concurrent Scanner")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM"}
BG_WATCHLIST = ["NIFTY", "BANKNIFTY", "CRUDEOILM", "GOLDM", "SILVERM", "NATGASMINI", "EQ_RELIANCE", "EQ_BEL"]

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0),
    "BANKNIFTY": ("^NSEBANK", 1.0),
    "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"),
    "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"),
    "SILVERM": ("SI=F", "SILVER1KG"),
}

# Server-side rolling buffers for simultaneous multi-symbol pattern & EMA scanning
CANDLE_BUFFERS = {}
CLOSE_HISTORY = {}
LAST_SIGNAL_BUCKET = {}

def get_ist_now():
    return datetime.now(IST)

def is_within_session(ist_dt: datetime, is_mcx: bool) -> bool:
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    if is_mcx:
        # MCX Non-Agri Winter Schedule: 09:00 AM to 11:55 PM IST
        return (9 * 60) <= mins <= (23 * 60 + 55)
    # NSE Equity & F&O Schedule: 09:15 AM to 03:30 PM IST
    return (9 * 60 + 15) <= mins <= (15 * 60 + 30)

def check_market_open(symbol: str):
    ist = get_ist_now()
    clean = symbol.replace("EQ_", "")
    is_mcx = clean in MCX_SYMBOLS
    if is_within_session(ist, is_mcx):
        return True, ("MCX LIVE (09:00–23:55 IST)" if is_mcx else "NSE LIVE (09:15–15:30 IST)")
    return False, ("MCX CLOSED (09:00–23:55 IST)" if is_mcx else "NSE CLOSED (09:15–15:30 IST)")

def resolve_symbol(key: str):
    clean = key.replace("EQ_", "")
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
    """Updates 1m candle buffer for `sym` and returns (candle, optional_signal)."""
    bucket = now_sec - (now_sec % 60)
    prev_c = CANDLE_BUFFERS.get(sym)
    signal = None

    if prev_c is None or prev_c["time"] != bucket:
        # Previous 1m candle just closed — evaluate EMA + Candle setup
        if prev_c is not None:
            hist = CLOSE_HISTORY.setdefault(sym, [])
            hist.append(prev_c["close"])
            if len(hist) > 40:
                hist.pop(0)

            if len(hist) >= 5 and LAST_SIGNAL_BUCKET.get(sym) != prev_c["time"]:
                ema9 = compute_ema(hist[-9:], 9)
                ema21 = compute_ema(hist[-21:], 21)
                body = prev_c["close"] - prev_c["open"]
                rng = max(prev_c["high"] - prev_c["low"], 0.01)

                if prev_c["close"] > ema9 >= ema21 and body > 0:
                    pat = "Bullish Hammer @ EMA9" if (min(prev_c["open"], prev_c["close"]) - prev_c["low"]) > abs(body) * 1.5 else "9/21 EMA Bullish Breakout"
                    signal = {"symbol": sym, "action": "BUY", "price": ltp, "pattern": pat, "time": bucket}
                    LAST_SIGNAL_BUCKET[sym] = prev_c["time"]
                elif prev_c["close"] < ema9 <= ema21 and body < 0:
                    pat = "Shooting Star @ Supply" if (prev_c["high"] - max(prev_c["open"], prev_c["close"])) > abs(body) * 1.5 else "9/21 EMA Bearish Breakdown"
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
        "mode": "CONCURRENT_MULTI_SCANNER",
        "watchlist": BG_WATCHLIST,
        "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST"),
    }

@app.get("/history")
def get_history(symbol: str = "NIFTY", interval: str = "5m"):
    try:
        clean = symbol.replace("EQ_", "")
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
            candles.append({
                "time": int(idx.timestamp()),
                "open": convert_price(float(row["Open"]), mode, usdinr),
                "high": convert_price(float(row["High"]), mode, usdinr),
                "low": convert_price(float(row["Low"]), mode, usdinr),
                "close": convert_price(float(row["Close"]), mode, usdinr),
            })

        if candles:
            CLOSE_HISTORY[symbol] = [c["close"] for c in candles[-30:]]

        is_open, status_msg = check_market_open(symbol)
        return {"symbol": symbol, "market_open": is_open, "status": status_msg, "candles": candles[-120:]}
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    state = {"symbol": "NIFTY"}

    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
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

            # Determine all symbols currently open for simultaneous background scanning
            scan_targets = list(dict.fromkeys(BG_WATCHLIST + [active_sym]))
            open_targets = [s for s in scan_targets if check_market_open(s)[0]]

            if open_targets:
                try:
                    needs_fx = any(s.replace("EQ_", "") in MCX_SYMBOLS for s in open_targets)
                    usdinr = await asyncio.to_thread(lambda: float(yf.Ticker("INR=X").fast_info["lastPrice"])) if needs_fx else 1.0

                    tasks = [asyncio.to_thread(fetch_single_ltp, sym, usdinr) for sym in open_targets]
                    results = await asyncio.gather(*tasks, return_exceptions=True)

                    now_sec = int(time.time())
                    prices = {}
                    signals = []
                    active_candle = None

                    for sym, res in zip(open_targets, results):
                        if isinstance(res, Exception):
                            continue
                        prices[sym] = res
                        candle, sig = evaluate_symbol_tick(sym, res, now_sec)
                        if sig:
                            signals.append(sig)
                        if sym == active_sym:
                            active_candle = candle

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
