import json
import time
from collections import deque
from kafka import KafkaConsumer

consumer = KafkaConsumer(
    "crypto.trades.raw",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="analytics-group"
)

prices = deque(maxlen=100)
trades = deque()
alerts = []
latest_stats = {
    "price": 0,
    "volume_5min": 0,
    "trades_per_second": 0,
    "moving_average": 0,
    "alerts_count": 0,
    "recent_trades": []
}

last_second = int(time.time())
trade_count = 0

print("Consumer analytics démarré...")

for msg in consumer:
    trade = msg.value
    now = time.time()

    price = trade["price"]
    quantity = trade["quantity"]

    prices.append(price)
    trades.append({
        "price": price,
        "quantity": quantity,
        "time": now,
        "exchange": trade["exchange"],
        "symbol": trade["symbol"]
    })

    while trades and now - trades[0]["time"] > 300:
        trades.popleft()

    volume_5min = sum(t["price"] * t["quantity"] for t in trades)
    moving_average = sum(prices) / len(prices)

    trade_count += 1
    current_second = int(now)

    if current_second != last_second:
        latest_stats["trades_per_second"] = trade_count
        trade_count = 0
        last_second = current_second

    if quantity > 1:
        alert = {
            "type": "Volume anormal",
            "message": f"Gros trade détecté: {quantity} BTC à ${price}",
            "time": time.strftime("%H:%M:%S")
        }
        alerts.append(alert)
        print("ALERTE:", alert)

    latest_stats.update({
        "price": price,
        "volume_5min": volume_5min,
        "moving_average": moving_average,
        "alerts_count": len(alerts),
        "recent_trades": list(trades)[-10:],
        "alerts": alerts[-5:]
    })

    with open("stats.json", "w") as f:
        json.dump(latest_stats, f)