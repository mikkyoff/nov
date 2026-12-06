import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
import time

import httpx  # <-- added for the egress check

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from BinaryOptionsToolsV2 import PocketOptionAsync
from BinaryOptionsToolsV2.config import Config

PERIOD = 15
N_CLOSED = 100

DECODO_USER = "spgrhs0170"
DECODO_PASS = "oq9ie0GowL6fSf8qO+"
DECODO_HOST = "dc.decodo.com"
DECODO_PORTS = [10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008]

SSIDS = [os.environ.get(f"SSID_{i}") for i in range(8)]

ASSET_PAIRS = [
    ["AUDUSD_otc", "EURCHF_otc"],
    ["EURGBP_otc", "GBPUSD_otc"],
    ["USDJPY_otc", "USDCAD_otc"],
    ["NZDUSD_otc", "AUDJPY_otc"],
    ["AUDCAD_otc", "AUDCHF_otc"],
    ["EURJPY_otc", "EURNZD_otc"],
    ["CADJPY_otc", "CHFJPY_otc"],
    ["EURHUF_otc", "EURTRY_otc"],
]

candle_store = {}
subscribers: list[WebSocket] = []

async def stream_live_ticks(client: PocketOptionAsync, symbol: str):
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
                if price == 0.0:
                    continue
                if current_bucket is None or bucket_start > current_bucket:
                    current_bucket = bucket_start
                    forming = {"time": bucket_start, "open": price, "high": price, "low": price, "close": price}
                else:
                    forming["high"] = max(forming["high"], price)
                    forming["low"] = min(forming["low"], price)
                    forming["close"] = price
                msg = json.dumps({"symbol": symbol, "history": candle_store.get(symbol, []), "forming": forming})
                for ws in subscribers[:]:
                    try:
                        await ws.send_text(msg)
                    except Exception:
                        if ws in subscribers:
                            subscribers.remove(ws)
                await asyncio.sleep(0.05)
        except Exception as e:
            print(f"[{symbol}] tick stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def stream_aligned_candles(client: PocketOptionAsync, symbol: str):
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
                    if symbol not in candle_store:
                        candle_store[symbol] = []
                    store = candle_store[symbol]
                    if store and store[-1]["time"] == formatted["time"]:
                        store[-1] = formatted
                    else:
                        store.append(formatted)
                        if len(store) > N_CLOSED:
                            store.pop(0)
                    msg = json.dumps({"symbol": symbol, "history": store, "forming": None})
                    for ws in subscribers[:]:
                        try:
                            await ws.send_text(msg)
                        except Exception:
                            if ws in subscribers:
                                subscribers.remove(ws)
        except Exception as e:
            print(f"[{symbol}] aligned stream error: {e!r}. Reconnecting in 5s...")
            await asyncio.sleep(5)

async def run_ssid(proxy_idx: int, ssid: str, assets: list[str], label: str, delay: int):
    await asyncio.sleep(delay)
    if not ssid:
        print(f"[{label}] SSID not set. Skipping.")
        return
    port = DECODO_PORTS[proxy_idx]
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:{port}"
    config = Config(proxy=proxy_url)
    print(f"[{label}] Connecting via proxy port {port}...")
    try:
        async with PocketOptionAsync(ssid, config=config) as client:
            await client.wait_for_assets()
            print(f"[{label}] Connected. Streaming {assets}...")
            tasks = []
            for a in assets:
                tasks.append(asyncio.create_task(stream_live_ticks(client, a)))
                tasks.append(asyncio.create_task(stream_aligned_candles(client, a)))
            await asyncio.gather(*tasks)
    except Exception as e:
        print(f"[{label}] connection failed: {e!r}")

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[lifespan] Test 6: 8 SSIDs on 8 proxy IPs launching...")
    for i in range(8):
        asyncio.create_task(run_ssid(i, SSIDS[i], ASSET_PAIRS[i], f"SSID_{i}", delay=i * 5))
    yield

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "assets": list(candle_store.keys()), "count": len(candle_store)})

@app.get("/egress-check")
async def egress_check():
    """Prove whether Decodo is actually routing traffic from this container."""
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:10001"
    result = {}

    # Direct from Railway
    try:
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
            result["direct"] = r.json()
    except Exception as e:
        result["direct"] = {"error": str(e)}

    # Through Decodo proxy
    try:
        async with httpx.AsyncClient(proxy=proxy_url, timeout=10.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
            result["proxied"] = r.json()
    except Exception as e:
        result["proxied"] = {"error": str(e)}

    direct_ip = result.get("direct", {}).get("ip")
    proxied_ip = result.get("proxied", {}).get("ip")

    if proxied_ip is None:
        result["verdict"] = "PROXY FAILED — could not reach api.ipify.org through Decodo"
    elif direct_ip == proxied_ip:
        result["verdict"] = "PROXY IGNORED — both requests exited from the same IP (Railway). Decodo is not being used."
    else:
        result["verdict"] = "PROXY WORKS — direct and proxied IPs differ, so Decodo is routing traffic."

    return JSONResponse(content=result)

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
