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
PERIOD = 300            # 5-minute candles (300 seconds)
N_CLOSED = 98

candle_store = {s: [] for s in SYMBOLS}
subscribers: list[WebSocket] = []

# We will store the client globally so the /time-check endpoint can access it
client_instance = None
server_time_offset = 0.0

async def sync_server_time(client: PocketOptionAsync):
    global server_time_offset
    try:
        server_time = await client.get_server_time()
        if isinstance(server_time, (int, float)):
            server_ts = float(server_time)
        elif isinstance(server_time, datetime):
            server_ts = server_time.timestamp()
        else:
            server_ts = float(str(server_time))
        if server_ts > 1e11:
            server_ts /= 1000.0
        local_ts = time.time()
        offset = server_ts - local_ts
        if abs(offset) > 43200:
            server_time_offset = 0.0
        else:
            server_time_offset = offset
            print(f"[TimeSync] Offset calculated: {server_time_offset:.3f} seconds")
    except Exception as e:
        print(f"[TimeSync] Failed to sync server time: {e}")

async def stream_candles(client: PocketOptionAsync, symbol: str):
    print(f"[{symbol}] starting get_candles_live stream for 5m candles...")
    try:
        async for closed_candles, forming_candle in client.get_candles_live(
            symbol, period=PERIOD, hours=48.0, max_rows=N_CLOSED
        ):
            if closed_candles:
                converted = []
                for c in closed_candles[-N_CLOSED:]:
                    t = c.get("time")
                    if isinstance(t, str):
                        dt = datetime.fromisoformat(t.replace("Z", "+00:00"))
                        epoch = int(dt.timestamp())
                    else:
                        epoch = int(t)
                    converted.append({
                        "time": epoch,
                        "open": float(c["open"]),
                        "high": float(c["high"]),
                        "low": float(c["low"]),
                        "close": float(c["close"]),
                    })
                candle_store[symbol] = converted

            msg = json.dumps({
                "symbol": symbol,
                "history": candle_store[symbol],
                "forming": forming_candle,
            })
            for ws in subscribers[:]:
                try:
                    await ws.send_text(msg)
                except Exception:
                    if ws in subscribers:
                        subscribers.remove(ws)

            await asyncio.sleep(0.1)

    except Exception as e:
        print(f"[{symbol}] stream error: {e!r}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global client_instance
    if not SSID:
        raise RuntimeError("POCKET_OPTION_SSID environment variable is not set")

    async with PocketOptionAsync(SSID) as client:
        client_instance = client
        print("[lifespan] Connected. Waiting for assets...")
        try:
            await client.wait_for_assets()
        except Exception as e:
            print(f"[lifespan] wait_for_assets warning: {e}")

        await sync_server_time(client)

        tasks = [asyncio.create_task(stream_candles(client, s)) for s in SYMBOLS]
        print("[lifespan] streams started")
        yield
        for t in tasks:
            t.cancel()
        print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/time-check")
async def time_check():
    """Diagnostic endpoint to compare broker time vs local server time."""
    if client_instance is None:
        return JSONResponse({"error": "Client not connected yet"}, status_code=503)
    
    try:
        # 1. Get Broker Time
        broker_time = await client_instance.get_server_time()
        if isinstance(broker_time, datetime):
            broker_ts = broker_time.timestamp()
        elif isinstance(broker_time, (int, float)):
            broker_ts = float(broker_time)
        else:
            broker_ts = float(str(broker_time))
        
        if broker_ts > 1e11:
            broker_ts /= 1000.0

        # 2. Get Local (Railway) Time
        local_ts = time.time()

        # 3. Calculate Difference
        diff = broker_ts - local_ts

        return JSONResponse({
            "broker_epoch": broker_ts,
            "broker_utc": datetime.fromtimestamp(broker_ts, tz=timezone.utc).isoformat(),
            "local_epoch": local_ts,
            "local_utc": datetime.fromtimestamp(local_ts, tz=timezone.utc).isoformat(),
            "difference_seconds": round(diff, 3),
            "verdict": "Broker is AHEAD" if diff > 0 else "Broker is BEHIND",
            "note": "If difference is around 7200s (2 hours), the library's internal UTC correction is not being applied correctly."
        })
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)

@app.get("/health")
async def health():
    return JSONResponse({
        "status": "ok",
        "time_offset": round(server_time_offset, 3),
        "symbols": {s: len(candle_store[s]) for s in SYMBOLS},
    })

@app.get("/ip-info")
async def ip_info():
    try:
        async with httpx.AsyncClient() as c:
            r = await c.get("https://ipinfo.io/json", timeout=10.0)
            return JSONResponse(content=r.json())
    except Exception as e:
        return JSONResponse(content={"error": str(e)}, status_code=500)

@app.get("/ping-pocket")
async def ping_pocket():
    hosts = ["api-eu.po.market", "api-us-south.po.market", "api-msk.po.market"]
    results = {}
    for host in hosts:
        try:
            start = time.time()
            s = socket.create_connection((host, 443), timeout=5)
            end = time.time()
            s.close()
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
                "forming": None,
            }))
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        if ws in subscribers:
            subscribers.remove(ws)

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
