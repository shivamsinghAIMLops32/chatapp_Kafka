import kafka from "../config/kafkaClient";
import type { TopicMessages } from "../types/kafkaMessage.type";
import { Partitioners } from "kafkajs";

// Configuration constants
const MAX_CONNECTION_RETRIES = 5;
const BASE_RETRY_DELAY_MS = 2000;
const MAX_RETRY_DELAY_MS = 30000;
const RECONNECT_INTERVAL_MS = 5000;

// Producer instance with legacy partitioner
const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
  maxInFlightRequests: 5,
  retry: {
    initialRetryTime: 300,
    retries: 8,
  },
});

// Connection state management
class ProducerState {
  private connected = false;
  private connecting = false;
  private retryCount = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;

  isConnected(): boolean {
    return this.connected;
  }

  isConnecting(): boolean {
    return this.connecting;
  }

  setConnecting(status: boolean): void {
    this.connecting = status;
  }

  setConnected(status: boolean): void {
    this.connected = status;
    this.connecting = false;
    if (status) {
      this.retryCount = 0;
      this.clearReconnectTimer();
    }
  }

  incrementRetry(): number {
    return ++this.retryCount;
  }

  resetRetries(): void {
    this.retryCount = 0;
  }

  scheduleReconnect(callback: () => void): void {
    this.clearReconnectTimer();
    this.reconnectTimer = setTimeout(callback, RECONNECT_INTERVAL_MS);
  }

  clearReconnectTimer(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}

const state = new ProducerState();

// Utility functions
function calculateRetryDelay(attempt: number): number {
  return Math.min(
    BASE_RETRY_DELAY_MS * Math.pow(2, attempt),
    MAX_RETRY_DELAY_MS
  );
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// Event handlers
function setupProducerEventHandlers(): void {
  producer.on("producer.connect", () => {
    console.log("[Producer] ✓ Connected to Kafka broker");
    state.setConnected(true);
  });

  producer.on("producer.disconnect", () => {
    console.warn("[Producer] ⚠ Disconnected from Kafka broker");
    state.setConnected(false);
    // Schedule automatic reconnection
    state.scheduleReconnect(() => {
      console.log("[Producer] Attempting automatic reconnection...");
      connectProducer().catch((err) =>
        console.error("[Producer] Auto-reconnect failed:", err)
      );
    });
  });

  producer.on("producer.network.request_timeout", (payload) => {
    console.error("[Producer] ✗ Network request timeout:", payload);
  });
}

// Core functions
export async function connectProducer(): Promise<void> {
  if (state.isConnected()) {
    console.log("[Producer] Already connected");
    return;
  }

  if (state.isConnecting()) {
    console.log("[Producer] Connection in progress...");
    return;
  }

  state.setConnecting(true);

  try {
    console.log("[Producer] Connecting to Kafka broker...");
    await producer.connect();
    state.setConnected(true);
    console.log("[Producer] ✓ Connected successfully");
  } catch (error) {
    const attempt = state.incrementRetry();
    console.error(
      `[Producer] ✗ Connection failed (attempt ${attempt}/${MAX_CONNECTION_RETRIES}):`,
      error instanceof Error ? error.message : error
    );

    state.setConnecting(false);

    if (attempt < MAX_CONNECTION_RETRIES) {
      const delay = calculateRetryDelay(attempt);
      console.log(`[Producer] Retrying in ${delay}ms...`);
      await sleep(delay);
      return connectProducer();
    }

    state.setConnected(false);
    throw new Error(
      `[Producer] Failed to connect after ${MAX_CONNECTION_RETRIES} attempts. Please check if Kafka broker is running.`
    );
  }
}

export async function sendMessage(
  topic: string,
  message: TopicMessages
): Promise<void> {
  if (!state.isConnected()) {
    console.warn("[Producer] Not connected, attempting to reconnect...");
    try {
      await connectProducer();
    } catch (error) {
      throw new Error(
        `[Producer] Cannot send message: ${
          error instanceof Error ? error.message : "Connection failed"
        }`
      );
    }
  }

  try {
    await producer.send({
      topic,
      messages: [{ value: JSON.stringify(message) }],
      timeout: 30000,
    });
    console.log(`[Producer] ✓ Message sent to topic "${topic}"`);
  } catch (error) {
    console.error("[Producer] ✗ Failed to send message:", error);
    state.setConnected(false);
    throw error;
  }
}

export async function disconnectProducer(): Promise<void> {
  state.clearReconnectTimer();

  if (!state.isConnected()) {
    console.log("[Producer] Already disconnected");
    return;
  }

  try {
    await producer.disconnect();
    state.setConnected(false);
    console.log("[Producer] ✓ Disconnected successfully");
  } catch (error) {
    console.error("[Producer] ✗ Error during disconnect:", error);
    state.setConnected(false);
    throw error;
  }
}

export function getProducerStatus(): {
  connected: boolean;
  connecting: boolean;
} {
  return {
    connected: state.isConnected(),
    connecting: state.isConnecting(),
  };
}

// Initialize event handlers
setupProducerEventHandlers();
