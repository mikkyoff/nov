import asyncio
import json
import os
import subprocess
import httpx
import time
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync
from BinaryOptionsToolsV2.config import Config

# --- CONFIGURATION ---
PERIOD = 15
N_CLOSED = 100

# Store data for all 40 assets
candle_store = {}
subscribers: list[WebSocket] = []

# Decodo Proxy Configuration
DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
DECODO_PORTS = [10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008, 10009, 10010]

# Mapping: proxy index -> Semaphore(2)
proxy_semaphores = {i: asyncio.Semaphore(2) for i in range(len(DECODO_PORTS))}

# Asset pool provided by user
ALL_ASSETS = [
    "AEDCNY_otc", "AUDCAD_otc", "AUDCHF_otc", "AUDJPY_otc", "AUDNZD_otc", "AUDUSD_otc",
    "BHDCNY_otc", "CADCHF_otc", "CADJPY_otc", "CHFJPY_otc", "CHFNOK_otc", "EURCHF_otc",
    "EURGBP_otc", "EURHUF_otc", "EURJPY_otc", "EURNZD_otc", "EURRUB_otc", "EURTRY_otc",
    "EURUSD_otc", "GBPAUD_otc", "GBPJPY_otc", "GBPUSD_otc", "IRRUSD_otc", "JODCNY_otc",
    "LBPUSD_otc", "MADUSD_otc", "NZDJPY_otc", "NZDUSD_otc", "OMRCNY_otc", "QARCNY_otc",
    "SARCNY_otc", "SYPUSD_otc", "TNDUSD_otc", "USDARS_otc", "USDBDT_otc", "USDBRL_otc",
    "USDCAD_otc", "USDCHF_otc", "USDCLP_otc", "USDCNH_otc", "USDCOP_otc", "USDDZD_otc",
    "USDEGP_otc", "USDIDR_otc", "USDINR_otc", "USDJPY_otc", "USDMXN_otc", "USDMYR_otc",
    "USDPHP_otc", "USDPKR_otc", "USDRUB_otc", "USDSGD_otc", "USDTHB_otc", "USDVND_otc",
    "YERUSD_otc", "NGNUSD_otc"
]

# Generate 20 distinct pairs of assets (40 assets total)
# We just take the first 40 from the list and chunk them into pairs.
# You can shuffle these if you want randomness every deploy.
ASSET_PAIRS = [ALL_ASSETS[i:i+2] for i in range(0, 40, 2)]

async def stream_asset(client: PocketOptionAsync, symbol: str):
    """Streams a single asset and builds live candles."""
    print(f"[{symbol}] stream started.")
    current_bucket = None
    forming_candle = None

    while True:
        try:
            subscription = await client.subscribe_symbol_time_aligned(
                symbol, timedelta(seconds=PERIOD)
            )
            
            async for candle in subscription:
                formatted_candle = {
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
                    if store and store[-1]["time"] == formatted_candle["time"]:
                        store[-1] = formatted_candle
                    else:
                        store.append(formatted_candle)
                        if len(store) > N_CLOSED:
                            store.pop(0)
                
                # Broadcast to frontend if anyone is listening
                msg = json.dumps({
                    "symbol": symbol, 
                    "history": candle_store.get(symbol, []),
                    "forming": formatted_candle if not candle.get("is_closed") else None
                })
                for ws in subscribers[:]:
                    try:
                        await ws.send_text(msg)
                    except Exception:
                        if ws in subscribers:
                            subscribers.remove(ws)
                        
        except Exception as e:
            print(f"[{symbol}] stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def ssid_worker(proxy_idx: int, ssid: str, assets: list[str]):
    """Handles one SSID, connecting via the specified proxy, and streams its assets."""
    sem = proxy_semaphores[proxy_idx]
    port = DECODO_PORTS[proxy_idx]
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{port}"
    
    async with sem:
        print(f"[Proxy {port}] Acquired slot for SSID: {ssid[:15]}...")
        try:
            # Configure the proxy in the library
            config = Config(proxy=proxy_url)
            
            async with PocketOptionAsync(ssid, config=config) as client:
                await client.wait_for_assets()
                
                # Create a task for each asset assigned to this SSID
                tasks = [asyncio.create_task(stream_asset(client, asset)) for asset in assets]
                
                # Keep running until cancelled
                await asyncio.gather(*tasks)
                
        except Exception as e:
            print(f"[Proxy {port}] SSID {ssid[:10]} failed: {e}")
        finally:
            print(f"[Proxy {port}] Released slot for SSID: {ssid[:15]}...")

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[lifespan] Starting massive proxy test...")
    
    tasks = []
    # We have 10 proxies, 2 SSIDs per proxy (A and B) = 20 SSIDs
    for i in range(len(DECODO_PORTS)):
        proxy_idx = i
        
        # We assume each proxy has 2 SSIDs stored in env vars
        # e.g., SSID_0A, SSID_0B, SSID_1A, SSID_1B...
        for suffix in ["A", "B"]:
            env_key = f"SSID_{i}{suffix}"
            ssid = os.environ.get(env_key)
            
            if not ssid:
                print(f"Missing env var {env_key}. Skipping.")
                continue
                
            # Pick the next pair of assets from the ASSET_PAIRS list
            pair_index = (i * 2) + (0 if suffix == "A" else 1)
            assets = ASSET_PAIRS[pair_index]
            
            print(f"Assigning {env_key} (Proxy {DECODO_PORTS[proxy_idx]}) -> Assets: {assets}")
            
            task = asyncio.create_task(ssid_worker(proxy_idx, ssid, assets))
            tasks.append(task)
    
    print(f"[lifespan] Launched {len(tasks)} SSID workers.")
    yield
    
    for t in tasks:
        t.cancel()
    print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({
        "status": "ok", 
        "active_assets": len(candle_store),
        "symbols": list(candle_store.keys())
    })

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    subscribers.append(ws)
    try:
        # Send whatever we have in memory immediately
        for symbol, history in candle_store.items():
            await ws.send_text(json.dumps({
                "symbol": symbol, 
                "history": history,
                "forming": None
            }))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers:
            subscribers.remove(ws)

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
