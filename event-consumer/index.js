require('dotenv').config();
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID,
  brokers:  process.env.KAFKA_BROKERS.split(','),
  retry: { initialRetryTime: 100, retries: 8 },
});

// ─────────────────────────────────────────────────────────────────────────────
// CONSUMER CONFIG
//
// minBytes: 1  ← KEY CHANGE from 1024
//   Tells the broker: "send me whatever you have, even 1 byte".
//   The broker responds to every fetch immediately, even for a single message.
//
//   Why we had 1024 before (and why it caused the problem):
//     minBytes=1024 means the broker WAITS until 1KB is buffered before
//     sending the fetch response. A single small API event (~150 bytes) would
//     sit there for up to maxWaitTimeInMs (500ms) before being delivered.
//     In high-throughput production (millions of messages/sec) you'd use a
//     higher value to reduce network round-trips. For low/medium throughput,
//     1 is the right default so consumers react immediately.
//
// maxWaitTimeInMs: 500
//   Still capped at 500ms. If minBytes=1 is satisfied instantly (it always
//   is with any message), this cap is never hit anyway.
//
// sessionTimeout / heartbeatInterval — unchanged, still production-grade.
// ─────────────────────────────────────────────────────────────────────────────
const consumer = kafka.consumer({
  groupId:              process.env.KAFKA_GROUP_ID,
  sessionTimeout:       30000,
  heartbeatInterval:    3000,
  maxBytesPerPartition: 1 * 1024 * 1024,
  minBytes:             1,      // respond immediately — no accumulation wait
  maxBytes:             10 * 1024 * 1024,
  maxWaitTimeInMs:      500,
});

const TOPICS = {
  USER:  'user-events',
  ORDER: 'order-events',
};

function handleUserEvent(payload) {
  const { userId, action, data } = payload;
  console.log(`   → [user-events]  userId=${userId}  action=${action}  data=${JSON.stringify(data)}`);
}

function handleOrderEvent(payload) {
  const { orderId, action, data } = payload;
  console.log(`   → [order-events] orderId=${orderId}  action=${action}  data=${JSON.stringify(data)}`);
}

async function run() {
  await consumer.connect();
  console.log('✅ Consumer connected');

  // ── GROUP_JOIN event ────────────────────────────────────────────────────────
  // This fires when the broker finishes assigning partitions to this consumer.
  // ONLY after this point is the consumer actually polling for messages.
  // This is the "ready" signal — publish events AFTER you see this log line.
  //
  // Why this matters:
  //   consumer.connect() + consumer.subscribe() + consumer.run() are async
  //   setup steps. The broker-side group join (partition assignment) happens
  //   AFTER run() is called and takes 1-4 seconds. Before the join completes,
  //   the consumer is connected but NOT yet assigned any partitions — it will
  //   miss messages published during this window.
  consumer.on(consumer.events.GROUP_JOIN, ({ payload: { groupId, memberId, memberAssignment } }) => {
    const assigned = Object.entries(memberAssignment)
      .map(([topic, partitions]) => `${topic}[${partitions}]`)
      .join('  ');
    console.log(`\n🟢 READY — group joined, partitions assigned`);
    console.log(`   groupId    : ${groupId}`);
    console.log(`   memberId   : ${memberId}`);
    console.log(`   assignment : ${assigned}`);
    console.log(`   Publish events now — consumer is polling\n`);
  });

  // ── REBALANCE event ─────────────────────────────────────────────────────────
  // Fires when a second consumer joins the same group and Kafka redistributes
  // partitions. During rebalance, consumption pauses briefly.
  consumer.on(consumer.events.REBALANCING, () => {
    console.log('⚠️  Rebalancing — partition assignment is changing...');
  });

  await consumer.subscribe({ topics: [TOPICS.USER, TOPICS.ORDER], fromBeginning: true });
  console.log(`📌 Subscribed to: ${TOPICS.USER}, ${TOPICS.ORDER}`);
  console.log(`   Waiting for group join to complete...\n`);

  await consumer.run({
    eachBatchAutoResolve: false,
    autoCommit: false,

    eachBatch: async ({
      batch,
      resolveOffset,
      heartbeat,
      commitOffsetsIfNecessary,
      isRunning,
      isStale,
    }) => {
      const { topic, partition, messages } = batch;

      // One batch = one topic + one partition, always.
      const handler = topic === TOPICS.USER ? handleUserEvent : handleOrderEvent;

      console.log('═'.repeat(60));
      console.log(`📦 Batch arrived`);
      console.log(`   topic     : ${topic}`);
      console.log(`   partition : ${partition}`);
      console.log(`   messages  : ${messages.length}`);
      console.log(`   offsets   : ${messages[0]?.offset} → ${messages[messages.length - 1]?.offset}`);

      for (const message of messages) {
        if (!isRunning() || isStale()) {
          console.log(`   ⚠ Stopped early — isRunning=${isRunning()} isStale=${isStale()}`);
          break;
        }

        const key     = message.key?.toString();
        const payload = JSON.parse(message.value.toString());

        console.log(`   offset=${message.offset}  key=${key}`);

        // ── Error handling inside the loop ──────────────────────────────────
        // If handler throws, we log and skip this message rather than crashing
        // the entire consumer. In production you'd send failed messages to a
        // Dead Letter Queue (DLQ) topic instead of just logging.
        try {
          handler(payload);
        } catch (err) {
          console.error(`   ❌ Failed to process offset=${message.offset} key=${key}:`, err.message);
          // Still resolve the offset so the batch can commit and move forward.
          // Remove this resolveOffset if you want to retry the message instead.
        }

        resolveOffset(message.offset);
        await heartbeat();
      }

      await commitOffsetsIfNecessary();
      console.log(`   ✔ committed offsets for ${topic}[${partition}]\n`);
    },
  });
}

const shutdown = async () => {
  console.log('\n🛑 Shutting down consumer...');
  await consumer.disconnect();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

run().catch(err => { console.error('❌ Consumer startup error:', err); process.exit(1); });
