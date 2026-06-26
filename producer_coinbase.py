import json
import time
import websocket
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "crypto.trades.raw"

def on_open(ws):
    subscribe_message = {
        "type": "subscribe",
        "product_ids": ["BTC-USD"],
        "channels": ["matches"]
    }
    ws.send(json.dumps(subscribe_message))
    print("Subscribed to Coinbase BTC-USD")

def on_message(ws, message):
    data = json.loads(message)

    if data.get("type") != "match":
        return

    trade = {
        "exchange": "Coinbase",
        "symbol": "BTC-USD",
        "price": float(data["price"]),
        "quantity": float(data["size"]),
        "timestamp": int(time.time() * 1000)
    }

    producer.send(TOPIC, trade)
    print("Coinbase:", trade)

def on_error(ws, error):
    print("Coinbase error:", error)

socket = "wss://ws-feed.exchange.coinbase.com"

ws = websocket.WebSocketApp(
    socket,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error
)

print("Coinbase producer started...")
ws.run_forever()