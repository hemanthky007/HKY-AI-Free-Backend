import time
import json
import asyncio
from datetime import datetime, timezone, timedelta
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI IST Market & History Feed")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

IST = timezone(timedelta(hours=5, minutes=30))
MCX_SYMBOLS = {"CRUDEOILM", "NATGASMINI", "GOLDM", "SILVERM"}

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0),
    "BANKNIFTY": ("^NSEBANK", 1.0),
    "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"),
    "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"),
    "SILVERM": ("SI=F", "SILVER1KG"),
}

def get_ist_now():
    return datetime.now(IST)

def is_within_session(ist_dt: datetime, is_mcx: bool) -> bool:
    if ist_dt.weekday() >= 5:
        return False
    mins = ist_dt.hour * 60 + ist_dt.minute
    if is_mcx:
        # MCX Non-Agri Winter Hours: 09:00 AM to 11:55 PM IST
        return (9 * 60) <= mins <= (23 * 60 + 55)
    # NSE Equity & F&O Hours: 09:15 AM to 03:30 PM IST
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

def fetch_price(key: str) -> float:
    yf_sym, mode = resolve_symbol(key)
    price = float(yf.Ticker(yf_sym).fast_info["lastPrice"])
    if mode == 1.0:
        return round(price, 2)
    usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"])
    return convert_price(price, mode, usdinr)

@app.get("/health")
def health():
    ist = get_ist_now()
    return {"status": "online", "ist_time": ist.strftime("%Y-%m-%d %H:%M:%S IST")}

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

        is_open, status_msg = check_market_open(symbol)
        return {"symbol": symbol, "market_open": is_open, "status": status_msg, "candles": candles[-120:]}
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    state = {"symbol": "NIFTY", "minute": None, "candle": None}

    async def listen_client():
        try:
            while True:
                msg = json.loads(await websocket.receive_text())
                if "symbol" in msg:
                    state["symbol"] = msg["symbol"]
                    state["minute"] = None
        except Exception:
            pass

    listener = asyncio.create_task(listen_client())
    try:
        while True:
            is_open, status_msg = check_market_open(state["symbol"])
            if not is_open:
                await websocket.send_json({"market_closed": True, "status": status_msg, "symbol": state["symbol"]})
                await asyncio.sleep(10)
                continue

            try:
                ltp = await asyncio.to_thread(fetch_price, state["symbol"])
                now = int(time.time())
                bucket = now - (now % 60)
                if state["minute"] != bucket:
                    state["minute"] = bucket
                    state["candle"] = {"symbol": state["symbol"], "time": bucket, "open": ltp, "high": ltp, "low": ltp, "close": ltp}
                else:
                    c = state["candle"]
                    c["high"] = max(c["high"], ltp)
                    c["low"] = min(c["low"], ltp)
                    c["close"] = ltp
                await websocket.send_json(state["candle"])
            except Exception as e:
                await websocket.send_json({"error": str(e)})
            await asyncio.sleep(3)
    except WebSocketDisconnect:
        listener.cancel()
