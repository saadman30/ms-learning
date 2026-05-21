#!/usr/bin/env node
/**
 * Publish a raw event to RabbitMQ (for duplicate-event experiments).
 * Usage: node scripts/publish-event.js <routingKey> '<json body>'
 */
const amqp = require('amqplib');

const routingKey = process.argv[2];
const body = process.argv[3];

if (!routingKey || !body) {
  console.error('Usage: node scripts/publish-event.js <routingKey> \'<json>\'');
  process.exit(1);
}

const url =
  process.env.RABBITMQ_URL ||
  `amqp://${process.env.RABBITMQ_USER || 'guest'}:${process.env.RABBITMQ_PASSWORD || 'guest'}@${process.env.RABBITMQ_HOST || 'localhost'}:${process.env.RABBITMQ_PORT || '5672'}`;

async function main() {
  const conn = await amqp.connect(url);
  const ch = await conn.createChannel();
  await ch.assertExchange('learning.events', 'topic', { durable: true });
  ch.publish('learning.events', routingKey, Buffer.from(body), {
    persistent: true,
    contentType: 'application/json',
  });
  console.log(`Published to learning.events [${routingKey}]`);
  await ch.close();
  await conn.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
