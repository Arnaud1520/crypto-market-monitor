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
        "timestamp": data["T"]
    }

    producer.send(TOPIC, trade)
    print(trade)

def on_error(ws, error):
    print("Erreur:", error)

def on_close(ws, close_status_code, close_msg):
    print("Connexion fermée")

socket = "wss://stream.binance.com:9443/ws/btcusdt@trade"

ws = websocket.WebSocketApp(
    socket,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

print("Producer Binance démarré...")
ws.run_forever()