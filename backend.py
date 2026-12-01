import time
import json
import asyncio
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI Live Multi-Market Feed")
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

def fetch_price(key: str) -> float:
    clean = key.replace("EQ_", "")
    if clean in SYMBOL_MAP:
        yf_sym, mode = SYMBOL_MAP[clean]
    else:
        yf_sym, mode = f"{clean}.NS", 1.0

    price = float(yf.Ticker(yf_sym).fast_info["lastPrice"])
    if mode != 1.0:
        usdinr = float(yf.Ticker("INR=X").fast_info["lastPrice"])
        if mode == "INR":
            price = price * usdinr
        elif mode == "GOLD10G":
            price = (price / 31.1035) * 10 * usdinr
        elif mode == "SILVER1KG":
            price = (price / 31.1035) * 1000 * usdinr
    return round(price, 2)

@app.get("/health")
def health():
    return {"status": "online", "mode": "REAL_MARKET_FEED"}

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
