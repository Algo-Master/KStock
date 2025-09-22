// kafka-client.js
import { Kafka } from "kafkajs";

const kafka = new Kafka({
  clientId: "KStock",
  brokers: ["localhost:9092"],
});

export default kafka;
