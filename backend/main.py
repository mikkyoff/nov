import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync
from BinaryOptionsToolsV2.config import Config

PERIOD = 15
N_CLOSED = 100

SSID_A = os.environ.get("SSID_0A")
SSID_B = os.environ.get("SSID_0B")

# SSID A gets the two assets your frontend already has
ASSETS_A = ["AUDUSD_otc", "EURCHF_otc"]
# SSID B gets two new assets (we will add these to the frontend)
ASSETS_B = ["EURGBP_otc", "GBPUSD_otc"]

DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
PROXY_PORT = 10001

candle_store = {}
subscribers: list[WebSocket] = []

async def stream_live_ticks(client: PocketOptionAsync, symbol: str):
    """Builds the live, moving forming candle."""
    print(f"[{symbol}] tick stream started.")
    current_bucket = None
    forming = None
    while True:
        try:
            stream = await client.subscribe_symbol(symbol)
            async for tick in stream:
                now_ts = time.time()
                bucket_start = int(now_ts // PERIOD) * PERIOD
                price = float(tick.get("close", tick.get("price", 0.0)))
                if price == 0.0: continue
                
                if current_bucket is None or bucket_start > current_bucket:
                    current_bucket = bucket_start
                    forming = {"time": bucket_start, "open": price, "high": price, "low": price, "close": price}
                else:
                    forming["high"] = max(forming["high"], price)
                    forming["low"] = min(forming["low"], price)
                    forming["close"] = price

                msg = json.dumps({"symbol": symbol, "history": candle_store.get(symbol, []), "forming": forming})
                for ws in subscribers[:]:
                    try: await ws.send_text(msg)
                    except Exception:
                        if ws in subscribers: subscribers.remove(ws)
                await asyncio.sleep(0.05)
        except Exception as e:
            print(f"[{symbol}] tick stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def stream_aligned_candles(client: PocketOptionAsync, symbol: str):
    """Locks in the exact broker-aligned closed candles."""
    print(f"[{symbol}] aligned stream started.")
    while True:
        try:
            sub = await client.subscribe_symbol_time_aligned(symbol, timedelta(seconds=PERIOD))
            async for candle in sub:
                if candle.get("is_closed", False):
                    formatted = {
                        "time": int(candle["timestamp"]),
                        "open": float(candle["open"]),
                        "high": float(candle["high"]),
                        "low": float(candle["low"]),
                        "close": float(candle["close"]),
                    }
                    if symbol not in candle_store: candle_store[symbol] = []
                    store = candle_store[symbol]
                    if store and store[-1]["time"] == formatted["time"]:
                        store[-1] = formatted
                    else:
                        store.append(formatted)
                        if len(store) > N_CLOSED: store.pop(0)
                    
                    msg = json.dumps({"symbol": symbol, "history": store, "forming": None})
                    for ws in subscribers[:]:
                        try: await ws.send_text(msg)
                        except Exception:
                            if ws in subscribers: subscribers.remove(ws)
        except Exception as e:
            print(f"[{symbol}] aligned stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def run_ssid(ssid: str, assets: list[str], label: str):
    if not ssid:
        print(f"[{label}] SSID not set. Skipping.")
        return
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{PROXY_PORT}"
    config = Config(proxy=proxy_url)
    print(f"[{label}] Connecting via proxy port {PROXY_PORT}...")
    async with PocketOptionAsync(ssid, config=config) as client:
        await client.wait_for_assets()
        print(f"[{label}] Connected. Streaming {assets}...")
        tasks = []
        for a in assets:
            tasks.append(asyncio.create_task(stream_live_ticks(client, a)))
            tasks.append(asyncio.create_task(stream_aligned_candles(client, a)))
        await asyncio.gather(*tasks)

@asynccontextmanager
async def lifespan(app: FastAPI):
    asyncio.create_task(run_ssid(SSID_A, ASSETS_A, "SSID_0A"))
    asyncio.create_task(run_ssid(SSID_B, ASSETS_B, "SSID_0B"))
    print("[lifespan] Test 4: 2 SSIDs on 1 proxy launched.")
    yield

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
        while True: await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers: subscribers.remove(ws)

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
