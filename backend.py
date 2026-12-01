import time
import json
import asyncio
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI Live & Historical Feed")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

SYMBOL_MAP = {
    "NIFTY": ("^NSEI", 1.0),
    "BANKNIFTY": ("^NSEBANK", 1.0),
    "SENSEX": ("^BSESN", 1.0),
    "CRUDEOILM": ("CL=F", "INR"),
    "NATGASMINI": ("NG=F", "INR"),
    "GOLDM": ("GC=F", "GOLD10G"),
    "SILVERM": ("SI=F", "SILVER1KG"),
}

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
    return {"status": "online", "mode": "REAL_LIVE_AND_HISTORY"}

@app.get("/history")
def get_history(symbol: str = "CRUDEOILM", interval: str = "5m"):
    """Fetch real intraday historical candles for after-hours study (post 3:30 PM / 11:30 PM)."""
    try:
        yf_sym, mode = resolve_symbol(symbol)
        valid_iv = interval if interval in ["1m", "2m", "5m", "15m", "1h"] else "5m"
        period = "1d" if valid_iv in ["1m", "2m"] else "5d"
        df = yf.Ticker(yf_sym).history(period=period, interval=valid_iv)
        usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"]) if mode != 1.0 else 1.0
        candles = []
        for idx, row in df.tail(100).iterrows():
            candles.append({
                "time": int(idx.timestamp()),
                "open": convert_price(float(row["Open"]), mode, usdinr),
                "high": convert_price(float(row["High"]), mode, usdinr),
                "low": convert_price(float(row["Low"]), mode, usdinr),
                "close": convert_price(float(row["Close"]), mode, usdinr),
            })
        return {"symbol": symbol, "candles": candles}
    except Exception as e:
        return {"symbol": symbol, "candles": [], "error": str(e)}

@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket):
    await websocket.accept()
    state = {"symbol": "CRUDEOILM", "minute": None, "candle": None}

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
