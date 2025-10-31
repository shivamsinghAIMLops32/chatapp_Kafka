import express from "express";
import { config } from "dotenv";
import { Server } from "socket.io";
import { createServer } from "http";
import socketHandler from "./socket";
import {
  connectProducer,
  disconnectProducer,
  sendMessage,
  getProducerStatus,
} from "./kafka/producer";
import {
  consumeMessages,
  disconnectConsumer,
  getConsumerStatus,
} from "./kafka/consumer";
import swaggerUi from "swagger-ui-express";
import { readFileSync } from "fs";
import { join } from "path";

config();
const app = express();
const server = createServer(app);
export const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
});

const port = process.env.PORT || 3000;

// attach socket handlers
socketHandler(io);

// parse JSON bodies for HTTP endpoints
app.use(express.json());

// Health check endpoint
app.get("/api/health", (_req, res) => {
  const producerStatus = getProducerStatus();
  const consumerStatus = getConsumerStatus();

  const healthy =
    producerStatus.connected &&
    consumerStatus.connected &&
    consumerStatus.running;

  res.status(healthy ? 200 : 503).json({
    status: healthy ? "healthy" : "degraded",
    services: {
      producer: producerStatus,
      consumer: consumerStatus,
    },
    timestamp: new Date().toISOString(),
  });
});

// HTTP endpoint to produce a message to Kafka
app.post("/api/send", async (req, res) => {
  try {
    const { groupId, sender, text } = req.body;
    if (!groupId || !sender || !text) {
      return res
        .status(400)
        .json({ error: "groupId, sender and text are required" });
    }

    const producerStatus = getProducerStatus();
    if (!producerStatus.connected) {
      return res.status(503).json({ error: "Kafka producer not connected" });
    }

    await sendMessage("chat-messages", { groupId, sender, text });
    return res.status(200).json({ status: "ok", message: "Message sent" });
  } catch (err) {
    console.error("[API] Error in /api/send:", err);
    return res.status(500).json({
      error: "Failed to send message",
      details: err instanceof Error ? err.message : "Unknown error",
    });
  }
});

// serve Swagger UI for the OpenAPI spec at /docs
try {
  const specPath = join(__dirname, "openapi.json");
  const specRaw = readFileSync(specPath, { encoding: "utf-8" });
  const spec = JSON.parse(specRaw);
  app.use("/docs", swaggerUi.serve, swaggerUi.setup(spec));
  app.get("/openapi.json", (_req, res) => res.json(spec));
  console.log("[Server] Swagger UI available at /docs");
} catch (err) {
  console.warn("[Server] Could not mount Swagger UI (/docs):", err);
}

async function start() {
  try {
    console.log("\n🚀 Starting Chat Kafka Backend...\n");

    // Step 1: Connect Kafka Producer
    console.log("Step 1: Connecting Kafka Producer...");
    await connectProducer();

    // Step 2: Start Kafka Consumer
    console.log("Step 2: Starting Kafka Consumer...");
    await consumeMessages(io, "chat-messages");

    // Step 3: Start HTTP Server
    console.log("Step 3: Starting HTTP Server...");
    server.listen(port, () => {
      console.log(`\n✓ Server running on port ${port}`);
      console.log(`✓ Health check: http://localhost:${port}/api/health`);
      console.log(`✓ API docs: http://localhost:${port}/docs\n`);
    });
  } catch (err) {
    console.error("\n✗ Failed to start server:", err);
    console.error("\n⚠ Please ensure:");
    console.error("  1. Kafka broker is running on localhost:9092");
    console.error("  2. Zookeeper is running (if required)");
    console.error("  3. Network connectivity is available\n");
    process.exit(1);
  }
}

start();

// Graceful shutdown
async function gracefulShutdown(signal: string) {
  console.log(`\n${signal} received. Starting graceful shutdown...`);

  try {
    console.log("Disconnecting Kafka Producer...");
    await disconnectProducer();

    console.log("Disconnecting Kafka Consumer...");
    await disconnectConsumer();

    console.log("Closing HTTP server...");
    server.close(() => {
      console.log("✓ Server closed successfully");
      process.exit(0);
    });

    // Force exit after 10 seconds
    setTimeout(() => {
      console.error("✗ Forced shutdown after timeout");
      process.exit(1);
    }, 10000);
  } catch (err) {
    console.error("Error during shutdown:", err);
    process.exit(1);
  }
}

process.on("SIGINT", () => gracefulShutdown("SIGINT"));
process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
