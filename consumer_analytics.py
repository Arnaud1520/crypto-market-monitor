import json
import time
from collections import deque
from kafka import KafkaConsumer
from pymongo import MongoClient

TOPIC = "crypto.trades.raw"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="analytics-group-mongo"
)

mongo_client = MongoClient("mongodb://localhost:27017/")
db = mongo_client["crypto_db"]

trades_collection = db["trades"]
alerts_collection = db["alerts"]
metrics_collection = db["market_metrics"]

trades = deque()
prices = deque(maxlen=100)
alerts = []

latest_stats = {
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

last_second = int(time.time())
trade_count = 0

binance_price = 0
coinbase_price = 0
previous_price = 0

last_volume_alert_time = 0
last_spread_alert_time = 0
last_spike_alert_time = 0
last_metrics_insert_time = 0

print("Analytics consumer MongoDB started...")

for msg in consumer:

    trade = msg.value
    now = time.time()

    exchange = trade["exchange"]
    symbol = trade["symbol"]
    price = float(trade["price"])
    quantity = float(trade["quantity"])
    timestamp = int(trade["timestamp"])

    # save trade in mongodb
    trade_doc = {
        "exchange": exchange,
        "symbol": symbol,
        "price": price,
        "quantity": quantity,
        "timestamp": timestamp,
        "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
    }

    trades_collection.insert_one(trade_doc.copy())

    if exchange == "Binance":
        binance_price = price

    if exchange == "Coinbase":
        coinbase_price = price

    prices.append(price)

    trades.append({
        "exchange": exchange,
        "symbol": symbol,
        "price": price,
        "quantity": quantity,
        "time": now
    })

    while trades and now - trades[0]["time"] > 300:
        trades.popleft()

    # metrics
    volume_5min_raw = sum(t["price"] * t["quantity"] for t in trades)
    volume_5min = round(volume_5min_raw / 1_000_000, 2)

    moving_average = sum(prices) / len(prices)

    trade_count += 1
    current_second = int(now)

    if current_second != last_second:
        trades_per_second = trade_count
        trade_count = 0
        last_second = current_second
    else:
        trades_per_second = latest_stats.get("trades_per_second", 0)

    # alert volume
    if quantity > 5 and now - last_volume_alert_time > 10:

        alert = {
            "type": "Volume anormal",
            "message": f"{exchange}: gros trade {quantity:.4f} BTC à ${price:.2f}",
            "time": time.strftime("%H:%M:%S")
        }

        alerts.append(alert.copy())
        alerts_collection.insert_one(alert.copy())

        last_volume_alert_time = now

    # alert price spike
    if previous_price != 0:

        if abs(price - previous_price) > 20 and now - last_spike_alert_time > 10:

            alert = {
                "type": "Variation rapide",
                "message": f"{exchange}: variation de ${abs(price - previous_price):.2f}",
                "time": time.strftime("%H:%M:%S")
            }

            alerts.append(alert.copy())
            alerts_collection.insert_one(alert.copy())

            last_spike_alert_time = now

    previous_price = price

    spread = 0

    # spread alert
    if binance_price and coinbase_price:

        spread = abs(binance_price - coinbase_price)

        if spread > 100 and now - last_spread_alert_time > 15:

            alert = {
                "type": "Spread Binance/Coinbase",
                "message": f"Écart détecté: ${spread:.2f}",
                "time": time.strftime("%H:%M:%S")
            }

            alerts.append(alert.copy())
            alerts_collection.insert_one(alert.copy())

            last_spread_alert_time = now

    # chart only binance
    binance_chart = [
        t for t in list(trades)[-100:]
        if t["exchange"] == "Binance"
    ][-30:]

    latest_stats = {
        "price": binance_price or price,
        "coinbase_price": coinbase_price,
        "volume_5min": volume_5min,
        "trades_per_second": trades_per_second,
        "moving_average": moving_average,
        "alerts_count": len(alerts),
        "spread": round(spread, 2),
        "recent_trades": list(trades)[-8:],
        "alerts": alerts[-5:],
        "chart": binance_chart
    }

    # save metrics every 5 sec
    if now - last_metrics_insert_time > 5:

        metrics_collection.insert_one({
            "btc_price": latest_stats["price"],
            "coinbase_price": latest_stats["coinbase_price"],
            "volume_5min": latest_stats["volume_5min"],
            "trades_per_second": latest_stats["trades_per_second"],
            "spread": latest_stats["spread"],
            "created_at": time.strftime("%Y-%m-%d %H:%M:%S")
        })

        last_metrics_insert_time = now

    print("UPDATE STATS:", latest_stats["price"], latest_stats["trades_per_second"])

    # remove _id if mongodb added one accidentally
    try:

        safe_stats = latest_stats.copy()

        safe_stats["alerts"] = [
            {k: v for k, v in a.items() if k != "_id"}
            for a in safe_stats["alerts"]
        ]

        with open("stats.json", "w", encoding="utf-8") as f:
            json.dump(safe_stats, f)
            f.flush()

    except Exception as e:
        print("Erreur écriture stats:", e)