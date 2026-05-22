import { Kafka } from 'kafkajs';

const kafka = new Kafka({
  clientId: 'order-consumer',
  brokers: ['localhost:9092'],
});

const consumer = kafka.consumer({ groupId: 'order-processor-group' });
const TOPIC = 'test-topic';
const CONSUMER_ID = `Consumer-${process.pid}`;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: true });

  console.log(`[${CONSUMER_ID}] Connected. Group: order-processor-group | Topic: ${TOPIC}`);

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const delay = Math.floor(Math.random() * 51) + 50;
      await sleep(delay);

      console.log(
        `[${CONSUMER_ID}] PARTITION=${partition} | offset=${message.offset} | ` +
          `value="${message.value.toString()}" | delay=${delay}ms`
      );
    },
  });
}

consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
  console.log(`[${CONSUMER_ID}] Rebalance complete. Assigned partitions: ${
    payload.memberAssignment[TOPIC]?.join(', ') ?? 'none'
  }`);
});

run().catch((err) => {
  console.error(`[${CONSUMER_ID}] Fatal error:`, err);
  process.exit(1);
});
