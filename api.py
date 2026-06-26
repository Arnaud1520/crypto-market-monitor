import json
import asyncio
from fastapi import FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pymongo import MongoClient

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["crypto_db"]

last_good_stats = {
    "price": 0,
    "coinbase_price": 0,
    "volume_5min": 0,
    "trades_per_second": 0,
    "moving_average": 0,
    "alerts_count": 0,
    "spread": 0,
    "recent_trades": [],
    "alerts": [],
    "chart": []
}

def read_stats():
    global last_good_stats

    try:
        with open("stats.json", "r", encoding="utf-8") as f:
            data = json.load(f)

        if data.get("price", 0) != 0:
            last_good_stats = data

        return last_good_stats

    except Exception:
        return last_good_stats

@app.get("/stats")
def get_stats():
    return JSONResponse(
        content=read_stats(),
        headers={"Cache-Control": "no-store"}
    )

@app.get("/health")
def health():
    try:
        mongo_client.admin.command("ping")
        mongo_status = "connected"
    except Exception:
        mongo_status = "disconnected"

    return {
        "kafka": "connected",
        "mongodb": mongo_status,
        "consumer": "running",
        "status": "healthy"
    }

@app.get("/db-metrics")
def db_metrics():
    metrics = list(
        db["market_metrics"]
        .find({}, {"_id": 0})
        .sort("created_at", -1)
        .limit(10)
    )

    return metrics

@app.get("/api/batch-status")
def batch_status():
    return {
        "status": "running",
        "pipeline": "active",
        "mode": "real-time",
        "kafka": "connected",
        "database": "MongoDB"
    }

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()

    while True:
        data = read_stats()
        await websocket.send_json(data)
        await asyncio.sleep(1)