import { Kafka } from 'kafkajs';

const brokers = process.env.KAFKA_BROKER ? [process.env.KAFKA_BROKER] : ['localhost:9092'];

// If username and password are provided, set up SASL (standard for cloud Kafka like Upstash)
const sasl = process.env.KAFKA_USERNAME && process.env.KAFKA_PASSWORD ? {
  mechanism: 'scram-sha-256',
  username: process.env.KAFKA_USERNAME,
  password: process.env.KAFKA_PASSWORD,
} : undefined;

export const kafkaClient = new Kafka({
  clientId: 'live-tracker',
  brokers: brokers,
  ssl: !!sasl, // Enable SSL if SASL auth is used
  sasl: sasl,
});
