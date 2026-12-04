import asyncio
import json
import os
import subprocess
import httpx
import time
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync

SSID = os.environ.get("POCKET_OPTION_SSID")
SYMBOLS = ["AUDUSD_otc", "EURCHF_otc"]
PERIOD = 15            # 15-second candles
N_CLOSED = 100

candle_store = {s: [] for s in SYMBOLS}
subscribers: list[WebSocket] = []

async def stream_aligned_candles(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] starting broker-aligned 15s stream...")
    
    try:
        # Using the developer's recommended method for exact alignment
        # This yields dictionary objects with 'timestamp', 'open', 'high', 'low', 'close', 'is_closed'
        async for candle in client.subscribe_ticks(symbol, interval=PERIOD, aligned=True):
            
            # The library provides the exact epoch timestamp and OHLC data
            formatted_candle = {
                "time": int(candle["timestamp"]),
                "open": float(candle["open"]),
                "high": float(candle["high"]),
                "low": float(candle["low"]),
                "close": float(candle["close"]),
            }

            store = candle_store[symbol]
            
            # If the candle is closed, we lock it into our history
            if candle.get("is_closed", False):
                if store and store[-1]["time"] == formatted_candle["time"]:
                    store[-1] = formatted_candle
                else:
                    store.append(formatted_candle)
                    if len(store) > N_CLOSED:
                        store.pop(0)
            
            # Broadcast to frontend (send history and the forming candle)
            msg = json.dumps({
                "symbol": symbol, 
                "history": store,
                "forming": formatted_candle if not candle.get("is_closed") else None
            })
            
            for ws in subscribers[:]:
                try:
                    await ws.send_text(msg)
                except Exception:
                    if ws in subscribers:
                        subscribers.remove(ws)

    except Exception as e:
        print(f"[{symbol}] stream error: {e!r}. Reconnecting in 5 seconds...")
        await asyncio.sleep(5)
        # Recursive call to restart the stream on error
        asyncio.create_task(stream_aligned_candles(client, symbol))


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
            
        tasks = [asyncio.create_task(stream_aligned_candles(client, s)) for s in SYMBOLS]
        print("[lifespan] broker-aligned streams started")
        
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
