import asyncio
import json
import os
import subprocess
import httpx
import time
import socket
from contextlib import asynccontextmanager
from datetime import datetime, timezone

import pandas as pd
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync

SSID = os.environ.get("POCKET_OPTION_SSID")
SYMBOLS = ["EURHUF_otc", "EURUSD_otc"]
N_CLOSED = 98          # Pull the last 98 candles

candle_store = {s: [] for s in SYMBOLS}
subscribers: list[WebSocket] = []

async def fetch_historical_candles(client: PocketOptionAsync, symbol: str):
    """Uses the pandas resampling logic from getdatatest.txt"""
    print(f"[{symbol}] fetching {N_CLOSED} historical candles via tick resampling...")
    try:
        # 1. Fetch raw ticks (count=65 is what the script used)
        # We request extra to ensure we have enough to build 98 one-minute candles
        rows = await client.get_candles(symbol, 1, 8000) # 8000 seconds lookback
        
        if not rows:
            print(f"[{symbol}] get_candles returned no ticks.")
            return

        # 2. Prepare DataFrame
        df = pd.DataFrame(rows)
        df.columns = [c.strip().lower() for c in df.columns]
        df['time'] = pd.to_datetime(df['time'])
        df.set_index('time', inplace=True)

        # 3. Convert to 1-Minute Candles (Exactly as the script does)
        ohlc = df['price'].resample('1min').agg({
            'open': 'first',
            'high': 'max',
            'low': 'min',
            'close': 'last',
            'count': 'count'
        })

        # Drop unreliable candles with too few ticks
        ohlc = ohlc[ohlc['count'] >= 3]

        # Drop incomplete first and last minute
        if not df.index.min().second == 0:
            ohlc = ohlc[ohlc.index != df.index.min().floor('min')]
        if not df.index.max().second >= 59:
            ohlc = ohlc[ohlc.index != df.index.max().floor('min')]

        # 4. Format for Lightweight Charts
        ohlc = ohlc.tail(N_CLOSED)
        
        formatted = []
        for ts, row in ohlc.iterrows():
            formatted.append({
                "time": int(ts.timestamp()),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
            })

        if formatted:
            candle_store[symbol] = formatted
            print(f"[{symbol}] Successfully loaded {len(formatted)} closed candles.")
            
            # Broadcast the history immediately
            msg = json.dumps({"symbol": symbol, "history": candle_store[symbol], "forming": None})
            for ws in subscribers[:]:
                try:
                    await ws.send_text(msg)
                except Exception:
                    if ws in subscribers:
                        subscribers.remove(ws)
        else:
            print(f"[{symbol}] No valid candles generated after resampling.")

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
