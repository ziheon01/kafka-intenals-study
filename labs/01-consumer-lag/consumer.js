import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'order-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'order-group' });
const TOPIC = 'test-topic';

// Simulated processing delay (50–100 ms) to visualise the lag
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  console.log(`[Consumer] Connected. Waiting for messages on "${TOPIC}"...`);
  console.log('[Consumer] Artificial delay per message: 50–100 ms\n');

  let processed = 0;

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const delay = Math.floor(Math.random() * 51) + 50; // 50–100 ms
      await sleep(delay);

      processed += 1;
      console.log(
        `[Consumer] #${String(processed).padStart(5, '0')} | ` +
          `partition=${partition} offset=${message.offset} | ` +
          `value="${message.value.toString()}" | ` +
          `delay=${delay}ms`
      );
    },
  });
}

run().catch((err) => {
  console.error('[Consumer] Fatal error:', err);
  process.exit(1);
});
