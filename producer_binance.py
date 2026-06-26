import json
import websocket
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "crypto.trades.raw"

def on_message(ws, message):
    data = json.loads(message)

    trade = {
        "exchange": "Binance",
        "symbol": "BTC/USDT",
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "timestamp": int(data["T"])
    }

    producer.send(TOPIC, trade)
    print("Binance:", trade)

def on_error(ws, error):
    print("Binance error:", error)

socket = "wss://stream.binance.com:9443/ws/btcusdt@trade"

ws = websocket.WebSocketApp(
    socket,
    on_message=on_message,
    on_error=on_error
)

print("Binance producer started...")
ws.run_forever()