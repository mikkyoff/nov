import asyncio
import json
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

# We are NOT importing BinaryOptionsToolsV2 in this diagnostic version.

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("[lifespan] Diagnostic startup beginning.")
    # We are doing NOTHING here, just yielding immediately.
    yield
    print("[lifespan] shutdown")

app = FastAPI(lifespan=lifespan)

@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "message": "Diagnostic mode"})

@app.get("/proxy-locations")
async def proxy_locations():
    return JSONResponse(content={"message": "Diagnostic mode"})

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass

app.mount("/", StaticFiles(directory="frontend", html=True), name="static")
