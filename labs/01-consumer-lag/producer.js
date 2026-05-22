import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'order-producer',
  brokers: ['localhost:9092'],
});

const admin = kafka.admin();
const producer = kafka.producer();
const TOPIC = 'test-topic';
const MESSAGE_COUNT = 10_000;

async function run() {
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic: TOPIC, numPartitions: 1, replicationFactor: 1 }],
    waitForLeaders: true,
  });
  await admin.disconnect();

  await producer.connect();
  console.log(`[Producer] Connected. Sending ${MESSAGE_COUNT} messages to "${TOPIC}"...`);

  const start = Date.now();

  const messages = Array.from({ length: MESSAGE_COUNT }, (_, i) => ({
    key: String(i + 1),
    value: `Order #${i + 1}`,
  }));

  // Send in a single batch for maximum throughput
  await producer.send({
    topic: TOPIC,
    messages,
  });

  const elapsed = ((Date.now() - start) / 1000).toFixed(2);
  console.log(`[Producer] Done. Sent ${MESSAGE_COUNT} messages in ${elapsed}s`);

  await producer.disconnect();
}

run().catch((err) => {
  console.error('[Producer] Fatal error:', err);
  process.exit(1);
});
