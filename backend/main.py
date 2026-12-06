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

print("[startup] Library imported.")

DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
TEST_PORT = 10001
TEST_PROXY = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{TEST_PORT}"

async def test_one_worker():
    ssid = os.environ.get("SSID_0A")
    if not ssid:
        print("[worker] SSID_0A not set. Aborting.")
        return

    print(f"[worker] Attempting connection via proxy {TEST_PORT}...")
    try:
        config = Config(proxy=TEST_PROXY)
        
        # Wrap the connection in a 30-second timeout to force a failure
        async def connect_and_stream():
            async with PocketOptionAsync(ssid, config=config) as client:
                print("[worker] Client connected. Waiting for assets...")
                await client.wait_for_assets()
                print("[worker] Assets loaded. Subscribing to AUDUSD_otc...")
                sub = await client.subscribe_symbol_time_aligned(
                    "AUDUSD_otc", timedelta(seconds=15)
                )
                async for candle in sub:
                    print(f"[worker] Candle: {candle.get('timestamp')} is_closed={candle.get('is_closed')}")
        
        await asyncio.wait_for(connect_and_stream(), timeout=30.0)
    
    except asyncio.TimeoutError:
        print("[worker] TIMED OUT after 30 seconds. Connection is hanging.")
    except Exception as e:
        print(f"[worker] Error: {e!r}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[lifespan] Starting single worker test.")
    asyncio.create_task(test_one_worker())
    yield
    print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "mode": "single-worker-test"})

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
