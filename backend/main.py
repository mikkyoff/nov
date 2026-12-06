import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync
from BinaryOptionsToolsV2.config import Config

PERIOD = 15
N_CLOSED = 100

SSID = os.environ.get("SSID_0")
ASSETS = ["AEDCNY_otc", "AUDCAD_otc"]

DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
PROXY_PORT = 10001

candle_store = {}
subscribers: list[WebSocket] = []

async def stream_asset(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] stream started.")
    while True:
        try:
            sub = await client.subscribe_symbol_time_aligned(symbol, timedelta(seconds=PERIOD))
            async for candle in sub:
                formatted = {
                    "time": int(candle["timestamp"]),
                    "open": float(candle["open"]),
                    "high": float(candle["high"]),
                    "low": float(candle["low"]),
                    "close": float(candle["close"]),
                }
                if symbol not in candle_store:
                    candle_store[symbol] = []
                if candle.get("is_closed", False):
                    store = candle_store[symbol]
                    if store and store[-1]["time"] == formatted["time"]:
                        store[-1] = formatted
                    else:
                        store.append(formatted)
                        if len(store) > N_CLOSED:
                            store.pop(0)
                msg = json.dumps({"symbol": symbol, "history": candle_store.get(symbol, []), "forming": formatted if not candle.get("is_closed") else None})
                for ws in subscribers[:]:
                    try:
                        await ws.send_text(msg)
                    except Exception:
                        if ws in subscribers:
                            subscribers.remove(ws)
        except Exception as e:
            print(f"[{symbol}] stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def run_proxy_worker():
    if not SSID:
        print("[proxy] SSID_0 not set. Aborting.")
        return
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{PROXY_PORT}"
    config = Config(proxy=proxy_url)
    print(f"[proxy] Connecting via port {PROXY_PORT}...")
    async with PocketOptionAsync(SSID, config=config) as client:
        await client.wait_for_assets()
        print(f"[proxy] Connected. Streaming {ASSETS}...")
        tasks = [asyncio.create_task(stream_asset(client, a)) for a in ASSETS]
        await asyncio.gather(*tasks)

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(run_proxy_worker())
    print("[lifespan] Proxy worker launched.")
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
