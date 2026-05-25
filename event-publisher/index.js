require('dotenv').config();
const express = require('express');
const { Kafka, CompressionTypes } = require('kafkajs');

// ─────────────────────────────────────────────────────────────────────────────
// KAFKA CLIENT
//
// brokers is read from the KAFKA_BROKERS environment variable.
// Locally: loaded from .env  →  localhost:9092,localhost:9094
// Production: injected by the platform (Kubernetes, ECS, etc.) — no .env file.
//
// The comma-separated string is split into an array here.
// The client uses this list only for the initial metadata fetch (bootstrap).
// After that it connects directly to partition leaders — not this list.
// ─────────────────────────────────────────────────────────────────────────────
const kafka = new Kafka({
  clientId: process.env.KAFKA_CLIENT_ID,
  brokers:  process.env.KAFKA_BROKERS.split(','),
  retry: {
    initialRetryTime: 100,
    retries: 8,
  },
});

// ─────────────────────────────────────────────────────────────────────────────
// PRODUCER — production config
//
// acks: -1 (aka "all")
//   The broker only acknowledges AFTER the leader AND every in-sync replica
//   has written the message to disk. If the leader crashes immediately after
//   writing but before replication, the follower that becomes leader still has
//   the message → zero data loss.
//   acks=0 (fire-and-forget) and acks=1 (leader only) can both lose messages.
//
// idempotent: true
//   The broker assigns this producer a unique PID + per-partition sequence
//   number. On a retry, the broker detects the duplicate sequence and drops it.
//   Without this, a network timeout + retry → duplicate message in the topic.
//   Requires acks=-1 and maxInFlightRequests ≤ 5.
//
// maxInFlightRequests: 5
//   Max number of unacknowledged send requests in flight at once.
//   Higher = more throughput, but with idempotent=true the max Kafka allows
//   is 5 (to guarantee ordering guarantees hold during retries).
// ─────────────────────────────────────────────────────────────────────────────
const producer = kafka.producer({
  acks: -1,
  idempotent: true,
  maxInFlightRequests: 5,
});

const TOPICS = {
  USER:  'user-events',
  ORDER: 'order-events',
};

const app = express();
app.use(express.json());

// ─────────────────────────────────────────────────────────────────────────────
// HELPER — build Kafka messages from raw event objects
// ─────────────────────────────────────────────────────────────────────────────
function toKafkaMessages(events, keyField) {
  return events.map(event => ({
    key:   String(event[keyField]),
    value: JSON.stringify({ ...event, timestamp: new Date().toISOString() }),
  }));
}

// ─────────────────────────────────────────────────────────────────────────────
// GET /health
// ─────────────────────────────────────────────────────────────────────────────
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'event-publisher', topics: Object.values(TOPICS) });
});

// ─────────────────────────────────────────────────────────────────────────────
// POST /publish/user
//
// Accepts a SINGLE event or an ARRAY of events.
//
//   Single:  { "userId": "u-1", "action": "LOGIN", "data": {} }
//   Batch:   [{ "userId": "u-1", ... }, { "userId": "u-2", ... }]
//
// All messages are sent in ONE network call with GZIP compression.
// This is how production services work — accumulate a batch, flush once.
//
// Compression:
//   The producer compresses the entire batch before sending to the broker.
//   The broker stores it compressed. The consumer decompresses on fetch.
//   Net result: less network I/O and less disk on the broker.
//   GZIP is built into kafkajs (no extra package). Snappy/LZ4 need a plugin.
// ─────────────────────────────────────────────────────────────────────────────
app.post('/publish/user', async (req, res) => {
  const events = Array.isArray(req.body) ? req.body : [req.body];

  for (const e of events) {
    if (!e.userId || !e.action) {
      return res.status(400).json({ error: 'Each event needs userId and action' });
    }
  }

  const messages = toKafkaMessages(events, 'userId');

  await producer.send({
    topic: TOPICS.USER,
    messages,
    compression: CompressionTypes.GZIP,
  });

  console.log(`📤 [user-events]  batch=${messages.length}  keys=${messages.map(m => m.key)}`);
  res.status(201).json({ published: true, topic: TOPICS.USER, count: messages.length });
});

// ─────────────────────────────────────────────────────────────────────────────
// POST /publish/order
//
// Same pattern as /publish/user but for order lifecycle events.
//
//   Single:  { "orderId": "ord-1", "action": "ORDER_SHIPPED", "data": {} }
//   Batch:   [{ "orderId": "ord-1", ... }, { "orderId": "ord-2", ... }]
// ─────────────────────────────────────────────────────────────────────────────
app.post('/publish/order', async (req, res) => {
  const events = Array.isArray(req.body) ? req.body : [req.body];

  for (const e of events) {
    if (!e.orderId || !e.action) {
      return res.status(400).json({ error: 'Each event needs orderId and action' });
    }
  }

  const messages = toKafkaMessages(events, 'orderId');

  await producer.send({
    topic: TOPICS.ORDER,
    messages,
    compression: CompressionTypes.GZIP,
  });

  console.log(`📤 [order-events] batch=${messages.length}  keys=${messages.map(m => m.key)}`);
  res.status(201).json({ published: true, topic: TOPICS.ORDER, count: messages.length });
});

// ─────────────────────────────────────────────────────────────────────────────
// POST /publish/batch
//
// Sends to MULTIPLE topics in a SINGLE network round-trip using sendBatch().
// Use this when one API call needs to emit events to several topics atomically.
//
// Body:
//   {
//     "userEvents":  [{ "userId": "u-1", "action": "LOGIN" }],
//     "orderEvents": [{ "orderId": "ord-1", "action": "ORDER_CREATED" }]
//   }
//
// sendBatch() vs send():
//   send()      → one topic per call, one network request per call
//   sendBatch() → multiple topics in one call, ONE network request total
//                 More efficient when you always need to write to several topics together.
// ─────────────────────────────────────────────────────────────────────────────
app.post('/publish/batch', async (req, res) => {
  const { userEvents = [], orderEvents = [] } = req.body;

  if (userEvents.length === 0 && orderEvents.length === 0) {
    return res.status(400).json({ error: 'Provide at least one of userEvents or orderEvents' });
  }

  const topicMessages = [];

  if (userEvents.length > 0) {
    topicMessages.push({
      topic:       TOPICS.USER,
      messages:    toKafkaMessages(userEvents, 'userId'),
      compression: CompressionTypes.GZIP,
    });
  }

  if (orderEvents.length > 0) {
    topicMessages.push({
      topic:       TOPICS.ORDER,
      messages:    toKafkaMessages(orderEvents, 'orderId'),
      compression: CompressionTypes.GZIP,
    });
  }

  await producer.sendBatch({ topicMessages });

  console.log(`📤 [sendBatch] user=${userEvents.length} order=${orderEvents.length} → 1 network call`);
  res.status(201).json({
    published: true,
    userEvents:  userEvents.length,
    orderEvents: orderEvents.length,
  });
});

// ─────────────────────────────────────────────────────────────────────────────
// STARTUP
// ─────────────────────────────────────────────────────────────────────────────
async function start() {
  await producer.connect();
  console.log('✅ Kafka producer connected (acks=-1, idempotent=true)\n');

  const PORT = process.env.PORT || 3001;
  app.listen(PORT, () => {
    console.log(`🚀 Publisher service → http://localhost:${PORT}`);
    console.log(`   POST /publish/user   { userId, action, data } or [...]`);
    console.log(`   POST /publish/order  { orderId, action, data } or [...]`);
    console.log(`   POST /publish/batch  { userEvents:[...], orderEvents:[...] }`);
    console.log(`   GET  /health\n`);
  });
}

const shutdown = async () => {
  console.log('\n🛑 Shutting down publisher...');
  await producer.disconnect();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

start().catch(err => { console.error('❌ Startup error:', err); process.exit(1); });
