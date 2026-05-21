import amqp, { Channel, ChannelModel } from 'amqplib';
import { declareTopology } from './rabbitmq-topology';

let connection: ChannelModel | null = null;

export function getRabbitUrl(): string {
  return (
    process.env.RABBITMQ_URL ||
    `amqp://${process.env.RABBITMQ_USER || 'guest'}:${process.env.RABBITMQ_PASSWORD || 'guest'}@${process.env.RABBITMQ_HOST || 'localhost'}:${process.env.RABBITMQ_PORT || '5672'}`
  );
}

export async function connectRabbit(
  maxAttempts = 30,
  delayMs = 2000,
): Promise<ChannelModel> {
  if (connection) return connection;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      connection = await amqp.connect(getRabbitUrl());
      connection.on('close', () => {
        connection = null;
      });
      connection.on('error', () => {
        connection = null;
      });
      return connection;
    } catch (err) {
      if (attempt === maxAttempts) throw err;
      await new Promise((r) => setTimeout(r, delayMs));
    }
  }

  throw new Error('Failed to connect to RabbitMQ');
}

export async function createChannel(
  setupTopology = true,
): Promise<Channel> {
  const conn = await connectRabbit();
  const channel = await conn.createChannel();
  await channel.prefetch(
    parseInt(process.env.RABBITMQ_PREFETCH || '10', 10),
  );
  if (setupTopology) {
    await declareTopology(channel);
  }
  return channel;
}

export async function closeRabbit(): Promise<void> {
  if (connection) {
    await connection.close();
    connection = null;
  }
}
