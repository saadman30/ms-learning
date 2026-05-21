export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  name: string;
  failureThreshold?: number;
  successThreshold?: number;
  openDurationMs?: number;
}

export class CircuitBreaker {
  private state: CircuitState = 'CLOSED';
  private failures = 0;
  private successes = 0;
  private openedAt = 0;

  constructor(private readonly options: CircuitBreakerOptions) {}

  get name(): string {
    return this.options.name;
  }

  getState(): CircuitState {
    if (this.state === 'OPEN') {
      const openMs = this.options.openDurationMs ?? 10_000;
      if (Date.now() - this.openedAt >= openMs) {
        this.state = 'HALF_OPEN';
        this.successes = 0;
      }
    }
    return this.state;
  }

  snapshot() {
    return {
      name: this.options.name,
      state: this.getState(),
      failures: this.failures,
      successes: this.successes,
    };
  }

  async execute<T>(fn: () => Promise<T>): Promise<T> {
    const state = this.getState();

    if (state === 'OPEN') {
      throw new Error(`Circuit breaker OPEN: ${this.options.name}`);
    }

    try {
      const result = await fn();
      this.onSuccess();
      return result;
    } catch (err) {
      this.onFailure();
      throw err;
    }
  }

  private onSuccess(): void {
    if (this.state === 'HALF_OPEN') {
      this.successes++;
      const threshold = this.options.successThreshold ?? 2;
      if (this.successes >= threshold) {
        this.state = 'CLOSED';
        this.failures = 0;
        this.successes = 0;
      }
      return;
    }
    this.failures = 0;
  }

  private onFailure(): void {
    const threshold = this.options.failureThreshold ?? 5;

    if (this.state === 'HALF_OPEN') {
      this.trip();
      return;
    }

    this.failures++;
    if (this.failures >= threshold) {
      this.trip();
    }
  }

  private trip(): void {
    this.state = 'OPEN';
    this.openedAt = Date.now();
    this.failures = 0;
    this.successes = 0;
  }

  reset(): void {
    this.state = 'CLOSED';
    this.failures = 0;
    this.successes = 0;
    this.openedAt = 0;
  }
}
