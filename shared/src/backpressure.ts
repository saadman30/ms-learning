import { Channel } from 'amqplib';
import { getQueueDepth } from './event-consumer';

export interface BackpressureConfig {
  mainQueue: string;
  retryQueue: string;
  maxDepth?: number;
  throttleDelayMs?: number;
}

export class BackpressureMonitor {
  private paused = false;
  private lastDepth = 0;
  private throttleActivations = 0;

  constructor(private readonly config: BackpressureConfig) {}

  async evaluate(channel: Channel): Promise<{
    paused: boolean;
    mainDepth: number;
    retryDepth: number;
    throttleDelayMs: number;
  }> {
    const maxDepth = this.config.maxDepth ?? parseInt(
      process.env.BACKPRESSURE_MAX_QUEUE_DEPTH || '100',
      10,
    );
    const throttleDelayMs = this.config.throttleDelayMs ?? parseInt(
      process.env.BACKPRESSURE_THROTTLE_MS || '500',
      10,
    );

    const mainDepth = await getQueueDepth(channel, this.config.mainQueue);
    const retryDepth = await getQueueDepth(channel, this.config.retryQueue);
    this.lastDepth = mainDepth + retryDepth;

    if (this.lastDepth >= maxDepth) {
      this.paused = true;
      this.throttleActivations++;
      return {
        paused: true,
        mainDepth,
        retryDepth,
        throttleDelayMs,
      };
    }

    this.paused = false;
    return {
      paused: false,
      mainDepth,
      retryDepth,
      throttleDelayMs: 0,
    };
  }

  snapshot() {
    return {
      paused: this.paused,
      combined_depth: this.lastDepth,
      throttle_activations: this.throttleActivations,
      max_depth: this.config.maxDepth ?? parseInt(
        process.env.BACKPRESSURE_MAX_QUEUE_DEPTH || '100',
        10,
      ),
    };
  }
}
