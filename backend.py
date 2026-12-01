import time
import asyncio
import yfinance as yf
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="HKY-AI Free Market Feed")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DEFAULT_SYMBOL = "^NSEI"


def get_free_ltp(symbol: str) -> float:
    ticker = yf.Ticker(symbol)
    price = ticker.fast_info.get("lastPrice")
    if price is None:
        hist = ticker.history(period="1d", interval="1m")
        price = float(hist["Close"].iloc[-1])
    return round(float(price), 2)


@app.get("/health")
def health():
    return {"status": "online", "mode": "FREE_PAPER_FEED", "symbol": DEFAULT_SYMBOL}


@app.get("/mcx")
def get_mcx_snapshot():
    try:
        import mcxlib
        df = mcxlib.get_market_watch()
        return df.head(10).to_dict(orient="records")
    except Exception as e:
        return {"error": f"MCX public snapshot unavailable: {e}"}


@app.websocket("/ws/live")
async def live_stream(websocket: WebSocket, symbol: str = DEFAULT_SYMBOL):
    await websocket.accept()
    current_minute = None
    candle = None

    try:
        while True:
            try:
                ltp = get_free_ltp(symbol)
            except Exception as e:
                await websocket.send_json({"error": str(e)})
                await asyncio.sleep(5)
                continue

            now = int(time.time())
            minute_bucket = now - (now % 60)

            if current_minute != minute_bucket:
                current_minute = minute_bucket
                candle = {
                    "time": minute_bucket,
                    "open": ltp,
                    "high": ltp,
                    "low": ltp,
                    "close": ltp,
                }
            else:
                candle["high"] = max(candle["high"], ltp)
                candle["low"] = min(candle["low"], ltp)
                candle["close"] = ltp

            await websocket.send_json(candle)
            await asyncio.sleep(3)

    except WebSocketDisconnect:
        print("Client disconnected.")
