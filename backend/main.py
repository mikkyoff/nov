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
from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync

SSID = os.environ.get("POCKET_OPTION_SSID")
SYMBOLS = ["EURHUF_otc", "EURUSD_otc"]
PERIOD = 60            # 1-minute timeframe
N_CLOSED = 100         # Pull 100 closed candles
CANDLE_IT = 10         # Fetch in chunks of 10

candle_store = {s: [] for s in SYMBOLS}
subscribers: list[WebSocket] = []

async def fetch_historical_candles(client: PocketOptionAsync, symbol: str):
    """Uses the exact pagination sequence from 1000candles.py"""
    print(f"[{symbol}] fetching {N_CLOSED} historical candles via get_candles_advanced...")
    try:
        # 1. Subscribe to the asset to trigger the history endpoint
        await client.subscribe_symbol(symbol)
        await asyncio.sleep(3) # Wait for the broker to register the sub

        # 2. Get server time
        server_time = await client.get_server_time()
        if isinstance(server_time, datetime):
            server_time = server_time.timestamp()
        if server_time > 1e11:
            server_time /= 1000.0

        total_candles = []
        loops = (N_CLOSED // CANDLE_IT) + 1

        # 3. Loop backwards in chunks
        for _ in range(loops):
            server_time -= CANDLE_IT * PERIOD
            if server_time < 0:
                break
            
            candles = await client.get_candles_advanced(symbol, PERIOD, CANDLE_IT * PERIOD, int(server_time))
            print(f"[{symbol}] Got {len(candles) if candles else 0} candles in chunk")
            
            if candles:
                total_candles = candles + total_candles

        # 4. Format and keep the last 100
        formatted = []
        for c in total_candles[-N_CLOSED:]:
            t = c.get("time")
            if isinstance(t, str):
                dt = datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
                epoch = int(dt.timestamp())
            else:
                epoch = int(t)
                
            formatted.append({
                "time": epoch,
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"]),
            })
            
        if formatted:
            candle_store[symbol] = formatted
            print(f"[{symbol}] Successfully loaded {len(formatted)} historical closed candles.")
        else:
            print(f"[{symbol}] No historical candles returned.")

    except Exception as e:
        print(f"[{symbol}] Historical fetch error: {e!r}")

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
            
        # Fetch the historical candles
        await asyncio.gather(*[fetch_historical_candles(client, s) for s in SYMBOLS])
        
        print("[lifespan] Startup complete. No live streams running.")
        
        yield
        
        print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    detail = {}
    for s in SYMBOLS:
        c = candle_store[s]
        detail[s] = {
            "count": len(c),
            "first_epoch": c[0]["time"] if c else None,
            "last_epoch": c[-1]["time"] if c else None,
            "last_close": c[-1]["close"] if c else None,
        }
    return JSONResponse({"status": "ok", "symbols": detail})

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
        # Send whatever we have in memory immediately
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
