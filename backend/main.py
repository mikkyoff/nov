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

candle_store = {}
subscribers: list[WebSocket] = []

# Store proxy geo info so /health can display it
proxy_geo_info = {}

DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
DECODO_PORTS = [10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008, 10009, 10010]

proxy_semaphores = {i: asyncio.Semaphore(2) for i in range(len(DECODO_PORTS))}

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

ASSET_PAIRS = [ALL_ASSETS[i:i+2] for i in range(0, 40, 2)]

async def check_proxy_location(proxy_url: str, ssid_label: str, port: int):
    """Hits ipinfo.io through the proxy to verify location."""
    try:
        # Using httpx to make a request through the proxy
        async with httpx.AsyncClient(proxies=proxy_url, timeout=15.0) as client:
            resp = await client.get("https://ipinfo.io/json")
            data = resp.json()
            
            geo = {
                "ip": data.get("ip"),
                "city": data.get("city"),
                "region": data.get("region"),
                "country": data.get("country"),
                "org": data.get("org"),
                "port": port,
                "ssid_label": ssid_label
            }
            
            print(f"[GEO TEST] {ssid_label} on port {port} -> {geo['city']}, {geo['region']}, {geo['country']} ({geo['ip']}) | ISP: {geo['org']}")
            return geo
    except Exception as e:
        print(f"[GEO TEST] Failed for {ssid_label} on port {port}: {e}")
        return {"error": str(e), "port": port, "ssid_label": ssid_label}

async def stream_asset(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] stream started.")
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

async def ssid_worker(proxy_idx: int, ssid: str, assets: list[str], ssid_label: str):
    sem = proxy_semaphores[proxy_idx]
    port = DECODO_PORTS[proxy_idx]
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{port}"
    
    async with sem:
        print(f"[Proxy {port}] Acquired slot for {ssid_label}...")
        
        # 1. Verify the proxy location before connecting to PocketOption
        geo = await check_proxy_location(proxy_url, ssid_label, port)
        proxy_geo_info[ssid_label] = geo
        
        try:
            config = Config(proxy=proxy_url)
            
            async with PocketOptionAsync(ssid, config=config) as client:
                await client.wait_for_assets()
                print(f"[Proxy {port}] {ssid_label} connected to PocketOption. Streaming {assets}...")
                
                tasks = [asyncio.create_task(stream_asset(client, asset)) for asset in assets]
                await asyncio.gather(*tasks)
                
        except Exception as e:
            print(f"[Proxy {port}] {ssid_label} failed: {e}")
        finally:
            print(f"[Proxy {port}] Released slot for {ssid_label}...")

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[lifespan] Starting proxy test with geo verification...")
    
    tasks = []
    for i in range(len(DECODO_PORTS)):
        for suffix in ["A", "B"]:
            env_key = f"SSID_{i}{suffix}"
            ssid = os.environ.get(env_key)
            
            if not ssid:
                print(f"Missing env var {env_key}. Skipping.")
                continue
                
            pair_index = (i * 2) + (0 if suffix == "A" else 1)
            assets = ASSET_PAIRS[pair_index]
            
            print(f"Assigning {env_key} (Proxy {DECODO_PORTS[i]}) -> Assets: {assets}")
            
            task = asyncio.create_task(ssid_worker(i, ssid, assets, env_key))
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
        "symbols": list(candle_store.keys()),
        "proxy_locations": proxy_geo_info
    })

@app.get("/proxy-locations")
async def proxy_locations():
    """Returns the exact city/IP info for each SSID's proxy connection."""
    return JSONResponse(content=proxy_geo_info)

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    subscribers.append(ws)
    try:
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
