import { Kafka, logLevel } from "kafkajs";

const kafka = new Kafka({
  clientId: "chat-service",
  brokers: ["localhost:9092"],
  connectionTimeout: 10000,
  requestTimeout: 30000,
  retry: {
    initialRetryTime: 300,
    retries: 10,
    maxRetryTime: 30000,
    multiplier: 2,
  },
  logLevel: logLevel.INFO,
});

export default kafka;
