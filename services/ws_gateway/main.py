"""
services/ws_gateway/main.py

FastAPI WebSocket gateway for real-time risk event broadcasting.
Consumes: enriched-risk
Broadcasts to: Connected WebSocket clients
"""

import json
import os
import asyncio
import threading
from typing import List, Set

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from confluent_kafka import Consumer, KafkaException

from shared.logging_config import get_logger

# Project root for imports
import sys
sys.path.insert(0, "/app")
from config.topics import ENRICHED_RISK

logger = get_logger("ws-gateway")
app = FastAPI(title="SentinelX WebSocket Gateway")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

class ConnectionManager:
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)
        logger.info(f"New client connected. Total clients: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            logger.info(f"Client disconnected. Total clients: {len(self.active_connections)}")

    async def broadcast(self, message: str):
        if not self.active_connections:
            return
        
        # Broadcast to all active connections
        disconnected = set()
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception:
                disconnected.add(connection)
        
        for conn in disconnected:
            self.disconnect(conn)

manager = ConnectionManager()

def kafka_worker(loop):
    """Background thread to consume Kafka messages and queue them for broadcast."""
    consumer = Consumer({
        "bootstrap.servers":  BOOTSTRAP,
        "group.id":           "sentinelx-ws-gateway",
        "auto.offset.reset":  "latest",
        "enable.auto.commit": True,
    })
    
    consumer.subscribe([ENRICHED_RISK])
    logger.info(f"Kafka worker subscribed to {ENRICHED_RISK}")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                logger.error(f"Kafka worker error: {msg.error()}")
                continue

            try:
                data = json.loads(msg.value().decode("utf-8"))
                
                # Transform to requested payload shape
                payload = {
                    "event_id":        data.get("article_id") or data.get("post_id"),
                    "crisis_type":     data.get("crisis_type", "unknown"),
                    "severity":        data.get("alert_level", "LOW"),
                    "risk_score":      data.get("risk_score", 0.0),
                    "locations":       data.get("locations", []),
                    "summary":         data.get("summary", ""),
                    "source_count":    data.get("source_count", 1),
                    "misinfo_flagged": data.get("misinfo_flagged", False),
                    "lat":             data.get("lat"),
                    "lng":             data.get("lng"),
                    "timestamp":       data.get("published_at") or data.get("ingested_at")
                }
                
                # Schedule broadcast in the main loop
                asyncio.run_coroutine_threadsafe(
                    manager.broadcast(json.dumps(payload)), loop
                )
            except Exception as e:
                logger.error(f"Error processing Kafka message: {e}")
    finally:
        consumer.close()

@app.on_event("startup")
async def startup_event():
    loop = asyncio.get_event_loop()
    thread = threading.Thread(target=kafka_worker, args=(loop,), daemon=True)
    thread.start()
    logger.info("Kafka consumer thread started")

@app.get("/health")
async def health():
    return {"status": "ok", "clients": len(manager.active_connections)}

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            # Keep connection alive
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket error: {e}")
        manager.disconnect(websocket)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
