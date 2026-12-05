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

SSID = os.environ.get("POCKET_OPTION_SSID")
SYMBOLS = ["AUDUSD_otc", "EURCHF_otc"]
PERIOD = 900
N_CLOSED = 100

candle_store = {s: [] for s in SYMBOLS}
subscribers: list[WebSocket] = []

async def stream_live_ticks(client: PocketOptionAsync, symbol: str):
    """Subscribes to raw ticks to build the live, moving forming candle."""
    print(f"[{symbol}] starting live tick stream (forming candle)...")
    
    current_bucket = None
    forming_candle = None

    while True:
        try:
            stream = await client.subscribe_symbol(symbol)
            
            async for tick in stream:
                # Use local time to bucket the ticks into 15s chunks
                now_ts = time.time()
                bucket_start = int(now_ts // PERIOD) * PERIOD
                
                price = float(tick.get("close", tick.get("price", 0.0)))
                if price == 0.0:
                    continue
                
                if current_bucket is None or bucket_start > current_bucket:
                    current_bucket = bucket_start
                    forming_candle = {
                        "time": bucket_start,
                        "open": price, "high": price, "low": price, "close": price
                    }
                else:
                    forming_candle["high"] = max(forming_candle["high"], price)
                    forming_candle["low"] = min(forming_candle["low"], price)
                    forming_candle["close"] = price

                # Broadcast the live forming candle to the frontend
                msg = json.dumps({
                    "symbol": symbol, 
                    "history": candle_store[symbol],
                    "forming": forming_candle
                })
                for ws in subscribers[:]:
                    try:
                        await ws.send_text(msg)
                    except Exception:
                        if ws in subscribers:
                            subscribers.remove(ws)
                            
                await asyncio.sleep(0.01)
                
        except Exception as e:
            print(f"[{symbol}] tick stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def stream_aligned_candles(client: PocketOptionAsync, symbol: str):
    """Subscribes to the time-aligned stream to lock in exact closed candles."""
    print(f"[{symbol}] starting broker-aligned stream (closed candles)...")
    
    while True:
        try:
            subscription = await client.subscribe_symbol_time_aligned(
                symbol, 
                timedelta(seconds=PERIOD)
            )
            
            async for candle in subscription:
                if candle.get("is_closed", False):
                    formatted_candle = {
                        "time": int(candle["timestamp"]),
                        "open": float(candle["open"]),
                        "high": float(candle["high"]),
                        "low": float(candle["low"]),
                        "close": float(candle["close"]),
                    }

                    store = candle_store[symbol]
                    if store and store[-1]["time"] == formatted_candle["time"]:
                        store[-1] = formatted_candle
                    else:
                        store.append(formatted_candle)
                        if len(store) > N_CLOSED:
                            store.pop(0)
                    
                    # Broadcast the newly locked history
                    msg = json.dumps({
                        "symbol": symbol, 
                        "history": store,
                        "forming": None
                    })
                    for ws in subscribers[:]:
                        try:
                            await ws.send_text(msg)
                        except Exception:
                            if ws in subscribers:
                                subscribers.remove(ws)

        except Exception as e:
            print(f"[{symbol}] aligned stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

@asynccontextmanager
async def lifespan(app: FastAPI):
    if not SSID:
        raise RuntimeError("POCKET_OPTION_SSID environment variable is not set")
    
    async with PocketOptionAsync(SSID) as client:
        print("[lifespan] Connected. Waiting for assets to load...")
        
        try:
            await client.wait_for_assets()
        except Exception as e:
            print(f"[lifespan] wait_for_assets warning: {e}")
            
        tasks = []
        for s in SYMBOLS:
            # Start both streams for each symbol concurrently
            tasks.append(asyncio.create_task(stream_live_ticks(client, s)))
            tasks.append(asyncio.create_task(stream_aligned_candles(client, s)))
            
        print("[lifespan] live and aligned streams started")
        
        yield
        
        for t in tasks:
            t.cancel()
        print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({
        "status": "ok", 
        "symbols": {s: len(candle_store[s]) for s in SYMBOLS}
    })

@app.get("/ip-info")
async def ip_info():
    try:
        async with httpx.AsyncClient() as client_http:
            resp = await client_http.get("https://ipinfo.io/json", timeout=10.0)
            return JSONResponse(content=resp.json())
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)

@app.get("/speedtest")
async def run_speedtest():
    try:
        result = subprocess.run(
            ["speedtest-cli", "--json"], 
            capture_output=True, 
            text=True, 
            timeout=60
        )
        if result.returncode != 0:
            return JSONResponse(content={"error": "Speedtest failed", "details": result.stderr}, status_code=500)
        
        data = json.loads(result.stdout)
        return JSONResponse(content={
            "download_mbps": round(data["download"] / 1_000_000, 2),
            "upload_mbps": round(data["upload"] / 1_000_000, 2),
            "ping_ms": data["ping"],
            "isp": data["client"].get("isp", "Unknown"),
            "ip": data["client"].get("ip", "Unknown")
        })
    except subprocess.TimeoutExpired:
        return JSONResponse(content={"error": "Speedtest timed out"}, status_code=504)
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)

@app.get("/ping-pocket")
async def ping_pocket():
    hosts = ["api-eu.po.market", "api-us-south.po.market", "api-msk.po.market"]
    results = {}
    for host in hosts:
        try:
            start = time.time()
            sock = socket.create_connection((host, 443), timeout=5)
            end = time.time()
            sock.close()
            results[host] = round((end - start) * 1000, 2)
        except Exception as e:
            results[host] = f"Failed: {e}"
    return JSONResponse(content=results)

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    subscribers.append(ws)
    try:
        for symbol in SYMBOLS:
            await ws.send_text(json.dumps({
                "symbol": symbol, 
                "history": candle_store[symbol],
                "forming": None
            }))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers:
            subscribers.remove(ws)

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
