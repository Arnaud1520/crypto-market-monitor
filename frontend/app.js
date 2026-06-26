const socket = new WebSocket("ws://localhost:8000/ws");

let previousPrice = 0;

const ctx = document.getElementById("priceChart");

const chart = new Chart(ctx, {
  type: "line",
  data: {
    labels: [],
    datasets: [
      {
        label: "Prix BTC",
        data: [],
        borderWidth: 2,
        tension: 0.35
      },
      {
        label: "Moyenne mobile",
        data: [],
        borderWidth: 2,
        tension: 0.35
      }
    ]
  },
  options: {
    responsive: true,
    animation: false,
    scales: {
      x: {
        ticks: {
          color: "#8b949e"
        }
      },
      y: {
        beginAtZero: false,
        ticks: {
          color: "#8b949e"
        }
      }
    },
    plugins: {
      legend: {
        labels: {
          color: "#d9e2ec"
        }
      }
    }
  }
});

function calculateMovingAverage(prices, windowSize = 5) {
  return prices.map((_, index, arr) => {
    const start = Math.max(0, index - windowSize + 1);
    const subset = arr.slice(start, index + 1);

    return subset.reduce((a, b) => a + b, 0) / subset.length;
  });
}

socket.onmessage = function(event) {
  const data = JSON.parse(event.data);

  const price = Number(data.price || 0);
  const coinbasePrice = Number(data.coinbase_price || 0);
  const spread = Number(data.spread || 0);
  const volume = Number(data.volume_5min || 0);

  const priceElement = document.getElementById("price");
  const topBtc = document.getElementById("top-btc");

  // prix principal
  priceElement.innerText = "$" + price.toFixed(2);

  // ticker haut
  topBtc.innerText = "$" + price.toFixed(2);

  // couleur dynamique
  if (previousPrice !== 0) {
    const diff = price - previousPrice;

    let color = "white";

    if (Math.abs(diff) < 0.5) {
      color = "white";
    }
    else if (diff > 0) {
      color = "#3fb950";
    }
    else {
      color = "#ff4d4d";
    }

    priceElement.style.color = color;
    topBtc.style.color = color;
  }

  previousPrice = price;

  document.getElementById("top-coinbase").innerText =
    "$" + coinbasePrice.toFixed(2);

  document.getElementById("top-spread").innerText =
    "$" + spread.toFixed(2);

  document.getElementById("volume").innerText =
    "$" + volume.toFixed(2) + "M";

  document.getElementById("tps").innerText =
    data.trades_per_second || 0;

  document.getElementById("alerts-count").innerText =
    data.alerts_count || 0;

  const volumeSmall = document.getElementById("volume-small");
  if (volumeSmall) {
    volumeSmall.innerText = "$" + volume.toFixed(2) + "M";
  }

  const volumeBar = document.getElementById("volume-bar");
  if (volumeBar) {
    volumeBar.value = Math.min(volume, 100);
  }

  // graph
  const chartData = data.chart || [];
  const prices = chartData.map(t => Number(t.price));
  const movingAverage = calculateMovingAverage(prices);

  chart.data.labels = chartData.map((_, i) => i + 1);
  chart.data.datasets[0].data = prices;
  chart.data.datasets[1].data = movingAverage;

  // stabiliser axe Y
  if (prices.length > 0) {
  const min = Math.min(...prices);
  const max = Math.max(...prices);
  const range = max - min;

  const padding = Math.max(range * 0.3, 0.02);

  chart.options.scales.y.min = min - padding;
  chart.options.scales.y.max = max + padding;
}

  chart.update();

  // trades récents
  const tradesList = document.getElementById("trades");
  tradesList.innerHTML = "";

  [...(data.recent_trades || [])]
    .reverse()
    .forEach(trade => {

      const li = document.createElement("li");

      li.innerHTML = `
        <b>$${Number(trade.price).toFixed(2)}</b>
        <br>
        ${trade.exchange} · ${trade.symbol}
        <br>
        <small>${Number(trade.quantity).toFixed(8)} BTC</small>
      `;

      tradesList.appendChild(li);
    });

  // alertes
  const alertsList = document.getElementById("alerts");
  alertsList.innerHTML = "";

  [...(data.alerts || [])]
    .reverse()
    .forEach(alert => {

      const li = document.createElement("li");

      li.innerHTML = `
        <b>${alert.type}</b>
        <br>
        ${alert.message}
        <br>
        <small>${alert.time}</small>
      `;

      alertsList.appendChild(li);
    });

  // pipeline health
  const kafka = document.getElementById("kafka-status");
  const db = document.getElementById("db-status");
  const consumer = document.getElementById("consumer-status");

  if (kafka) kafka.innerText = "● actif";
  if (db) db.innerText = "● connecté";
  if (consumer) consumer.innerText = "● running";
};