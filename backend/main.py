import asyncio
import json
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync

SSID = os.environ.get("SSID_0")
ASSETS = ["AEDCNY_otc", "AUDCAD_otc", "AUDCHF_otc", "AUDJPY_otc"]
PERIOD = 15
N_CLOSED = 100
POLL_INTERVAL = 5

candle_store = {}
subscribers: list[WebSocket] = []

async def poll_assets():
    if not SSID:
        print("[poll] SSID_0 not set. Aborting.")
        return
    async with PocketOptionAsync(SSID) as client:
        await client.wait_for_assets()
        print(f"[poll] Connected. Polling {ASSETS} every {POLL_INTERVAL}s...")
        while True:
            try:
                feed = await client.candles_many(ASSETS, PERIOD, count=N_CLOSED)
                for symbol, candles in feed.items():
                    if not candles:
                        continue
                    converted = []
                    for c in candles[-N_CLOSED:]:
                        converted.append({
                            "time": int(c["time"]),
                            "open": float(c["open"]),
                            "high": float(c["high"]),
                            "low": float(c["low"]),
                            "close": float(c["close"]),
                        })
                    candle_store[symbol] = converted
                    msg = json.dumps({"symbol": symbol, "history": converted, "forming": None})
                    for ws in subscribers[:]:
                        try:
                            await ws.send_text(msg)
                        except Exception:
                            if ws in subscribers:
                                subscribers.remove(ws)
                print(f"[poll] Updated {len(candle_store)} assets.")
            except Exception as e:
                print(f"[poll] Error: {e!r}")
            await asyncio.sleep(POLL_INTERVAL)

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(poll_assets())
    print("[lifespan] Polling worker launched.")
    yield
    print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "assets": list(candle_store.keys())})

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    subscribers.append(ws)
    try:
        for symbol, history in candle_store.items():
            await ws.send_text(json.dumps({"symbol": symbol, "history": history, "forming": None}))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers:
            subscribers.remove(ws)

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
