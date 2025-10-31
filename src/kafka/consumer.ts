import type { TopicMessages } from "../types/kafkaMessage.type";
import kafka from "../config/kafkaClient";
import { v4 as uuid } from "uuid";
import type { Server } from "socket.io";

const uniqueGroupId = `consumer-${uuid()}`;
const consumer = kafka.consumer({
  groupId: uniqueGroupId,
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  retry: {
    initialRetryTime: 300,
    retries: 10,
    maxRetryTime: 30000,
  },
});

let isConnected = false;
let isRunning = false;

// Event handlers
function setupConsumerEventHandlers(): void {
  consumer.on("consumer.connect", () => {
    console.log("[Consumer] ✓ Connected to Kafka broker");
    isConnected = true;
  });

  consumer.on("consumer.disconnect", () => {
    console.warn("[Consumer] ⚠ Disconnected from Kafka broker");
    isConnected = false;
    isRunning = false;
  });

  consumer.on("consumer.crash", (event) => {
    console.error("[Consumer] ✗ Crashed:", event.payload.error);
    isConnected = false;
    isRunning = false;
  });

  consumer.on("consumer.network.request_timeout", (payload) => {
    console.error("[Consumer] ✗ Network request timeout:", payload);
  });
}

export async function consumeMessages(
  io: Server,
  topic: string
): Promise<void> {
  if (isRunning) {
    console.log("[Consumer] Already running");
    return;
  }

  try {
    console.log(`[Consumer] Connecting with group ID: ${uniqueGroupId}`);
    await consumer.connect();
    isConnected = true;

    console.log(`[Consumer] Subscribing to topic: ${topic}`);
    await consumer.subscribe({ topic, fromBeginning: false });

    console.log("[Consumer] Starting to consume messages...");
    await consumer.run({
      autoCommit: true,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        try {
          const prefix = `${topic}[${partition} | ${message.offset}]`;
          const parsedMessage = message.value
            ? (JSON.parse(message.value.toString()) as TopicMessages)
            : null;

          console.log(`[Consumer] ${prefix} Received:`, parsedMessage);

          if (!parsedMessage) {
            console.warn(`[Consumer] ${prefix} Invalid message payload`);
            return;
          }

          const { groupId, sender, text } = parsedMessage;

          // Emit to Socket.IO clients
          io.to(groupId).emit("newMessage", {
            sender,
            text,
            timestamp: message.timestamp,
          });

          // Call heartbeat to prevent session timeout
          await heartbeat();
        } catch (error) {
          console.error("[Consumer] Error processing message:", error);
        }
      },
    });

    isRunning = true;
    console.log("[Consumer] ✓ Running successfully");
  } catch (error) {
    console.error("[Consumer] ✗ Failed to start:", error);
    isConnected = false;
    isRunning = false;
    throw error;
  }
}

export async function disconnectConsumer(): Promise<void> {
  if (!isConnected) {
    console.log("[Consumer] Already disconnected");
    return;
  }

  try {
    await consumer.disconnect();
    isConnected = false;
    isRunning = false;
    console.log("[Consumer] ✓ Disconnected successfully");
  } catch (error) {
    console.error("[Consumer] ✗ Error during disconnect:", error);
    isConnected = false;
    isRunning = false;
    throw error;
  }
}

export function getConsumerStatus(): { connected: boolean; running: boolean } {
  return { connected: isConnected, running: isRunning };
}

// Initialize event handlers
setupConsumerEventHandlers();
