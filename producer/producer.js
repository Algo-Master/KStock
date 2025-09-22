// producer.js
import kafka from "../kafka-client.js";
import WebSocket from "ws"; // WebSockets for event driven realtime updates
require("dotenv").config(); // Loads variables from .env into process.env

// --- Configuration ---
const TOPIC_NAME = "raw_stock_prices";
const FINNHUB_API_KEY = process.env.FINNHUB_API_KEY;
const STOCKS_TO_TRACK = ["AAPL", "BINANCE:BTCUSDT", "MSFT"];

// Producer object is initialized in global scope for it is lightweight and should be accessible
// to all the functions in this script. Its a good design principle.
const producer = kafka.producer();
const socket = new WebSocket(`wss://ws.finnhub.io?token=${FINNHUB_API_KEY}`);

// 1. Connection opened -> Subscribe to symbols
socket.on("open", async () => {
  console.log("WebSocket connection opened.");
  // Connection to kafka service takes time and resources so we connect to it and publish only
  // if we are getting the data from our API service.
  await producer.connect();
  console.log("Kafka Producer connected.");

  STOCKS_TO_TRACK.forEach((symbol) => {
    socket.send(JSON.stringify({ type: "subscribe", symbol: symbol }));
    console.log(`Subscribed to ${symbol}`);
  });
});

// 2. Listen for messages from WebSocket
socket.on("message", async (event) => {
  const message = JSON.parse(event.toString());

  // Check if it's a trade update
  if (message.type === "trade" && message.data) {
    // A single message can contain multiple trades
    for (const trade of message.data) {
      console.log(`Received trade for ${trade.s}: $${trade.p}`);

      try {
        await producer.send({
          topic: TOPIC_NAME,
          messages: [{ value: JSON.stringify(trade) }],
        });
      } catch (error) {
        console.error(`Failed to send message for ${trade.s} to Kafka:`, error);
      }
    }
  }
});

// 3. Handle connection close and errors
// Usecases are like the finnhub servers went down/crashed OR u had a network outage!!
socket.on("close", () => {
  console.log("WebSocket connection closed.");
});

socket.on("error", (error) => {
  console.error("WebSocket error:", error);
});

// Graceful shutdown
const shutdown = async () => {
  console.log("Disconnecting producer and closing WebSocket...");
  if (socket.readyState === WebSocket.OPEN) {
    socket.close();
  }
  await producer.disconnect();
  process.exit(0);
};

// When u kill the process or terminate it by using Ctrl+C
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
