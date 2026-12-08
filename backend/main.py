import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import timedelta
import time
import httpx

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
DECODO_PORTS = [10001, 10002, 10003, 10004, 10005, 10006, 10007, 10008, 10009, 10010]

# This instance reads SSID_0 through SSID_9
SSIDS = [os.environ.get(f"SSID_{i}") for i in range(10)]

INSTANCE_ID = os.environ.get("INSTANCE_ID", "A").upper()

# All 40 valid assets, split into pairs
ALL_PAIRS = [
    ["ETHUSD_otc", "LINK_otc"], ["SOL-USD_otc", "MATIC_otc"],
    ["TON-USD_otc", "TRX-USD_otc"], ["LTCUSD_otc", "DOGE_otc"],
    ["AVAX_otc", "BITB_otc"], ["BNB-USD_otc", "BTCUSD_otc"],
    ["DOTUSD_otc", "ADA-USD_otc"], ["AMD_otc", "COIN_otc"],
    ["PLTR_otc", "GME_otc"], ["MARA_otc", "VIX_otc"],
    ["AAPL_otc", "AXP_otc"], ["BA_otc", "CSCO_otc"],
    ["FB_otc", "XOM_otc"], ["INTC_otc", "JNJ_otc"],
    ["MCD_otc", "MSFT_otc"], ["PFE_otc", "TSLA_otc"],
    ["AMZN_otc", "BABA_otc"], ["CITI_otc", "TWITTER_otc"],
    ["VISA_otc", "NFLX_otc"], ["FDX_otc", "AUS200_otc"]
]

# Instance A gets the first 10 pairs, Instance B gets the last 10 pairs
if INSTANCE_ID == "A":
    ASSET_PAIRS = ALL_PAIRS[:10]
else:
    ASSET_PAIRS = ALL_PAIRS[10:]

# Pre-populate the store for this instance's assets
candle_store = {asset: [] for pair in ASSET_PAIRS for asset in pair}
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
            print(f"[{symbol}] tick stream error: {e!r}. Backing off 15s...")
            await asyncio.sleep(15)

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
            print(f"[{symbol}] aligned stream error: {e!r}. Backing off 15s...")
            await asyncio.sleep(15)

async def run_ssid(proxy_idx: int, ssid: str, assets: list[str], label: str, delay: int):
    await asyncio.sleep(delay)
    if not ssid:
        print(f"[{label}] SSID not set. Skipping.")
        return
    port = DECODO_PORTS[proxy_idx % len(DECODO_PORTS)]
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
    print(f"[lifespan] Instance {INSTANCE_ID}: launching {len(ASSET_PAIRS)} SSID pairs (10s stagger)...")
    for i in range(len(ASSET_PAIRS)):
        asyncio.create_task(run_ssid(i, SSIDS[i], ASSET_PAIRS[i], f"{INSTANCE_ID}_SSID_{i}", delay=i * 10))
    yield

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    active = [k for k, v in candle_store.items() if v]
    return JSONResponse({"status": "ok", "instance": INSTANCE_ID, "assets": active, "count": len(active)})

@app.get("/egress-check")
async def egress_check():
    proxy_url = f"http://{DECODO_USER}:{DECODO_PASS}@{DECODO_HOST}:10001"
    result = {}
    try:
        async with httpx.AsyncClient(timeout=10.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
            result["direct"] = r.json()
    except Exception as e:
        result["direct"] = {"error": str(e)}
    try:
        async with httpx.AsyncClient(proxy=proxy_url, timeout=10.0) as c:
            r = await c.get("https://api.ipify.org?format=json")
            result["proxied"] = r.json()
    except Exception as e:
        result["proxied"] = {"error": str(e)}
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
