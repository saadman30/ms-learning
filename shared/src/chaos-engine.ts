export interface ChaosConfig {
  requestFailureRate: number;
  dbLatencySpikeMs: number;
  rabbitPublishDelayMs: number;
  inventoryDown: boolean;
  workerCrashRate: number;
}

const DEFAULT: ChaosConfig = {
  requestFailureRate: 0,
  dbLatencySpikeMs: 0,
  rabbitPublishDelayMs: 0,
  inventoryDown: false,
  workerCrashRate: 0,
};

let runtime: ChaosConfig = { ...DEFAULT };

function parseRate(value: string | undefined, fallback: number): number {
  if (!value) return fallback;
  const n = parseFloat(value);
  return Number.isFinite(n) ? Math.min(1, Math.max(0, n)) : fallback;
}

export function loadChaosFromEnv(): void {
  runtime = {
    requestFailureRate: parseRate(
      process.env.CHAOS_REQUEST_FAILURE_RATE,
      process.env.SIMULATE_RANDOM_FAILURE === 'true' ? 0.3 : 0,
    ),
    dbLatencySpikeMs: parseInt(process.env.CHAOS_DB_LATENCY_MS || '0', 10),
    rabbitPublishDelayMs: parseInt(
      process.env.CHAOS_RABBIT_PUBLISH_DELAY_MS || '0',
      10,
    ),
    inventoryDown: process.env.CHAOS_INVENTORY_DOWN === 'true',
    workerCrashRate: parseRate(process.env.CHAOS_WORKER_CRASH_RATE, 0),
  };
}

export function getChaosConfig(): ChaosConfig {
  return { ...runtime };
}

export function setChaosConfig(partial: Partial<ChaosConfig>): ChaosConfig {
  runtime = { ...runtime, ...partial };
  return getChaosConfig();
}

export function resetChaosConfig(): ChaosConfig {
  runtime = { ...DEFAULT };
  return getChaosConfig();
}

export async function maybeInjectRequestFailure(): Promise<void> {
  if (runtime.requestFailureRate > 0 && Math.random() < runtime.requestFailureRate) {
    throw new Error(
      `Chaos: simulated request failure (${Math.round(runtime.requestFailureRate * 100)}% rate)`,
    );
  }
}

export async function maybeInjectDbLatency(): Promise<void> {
  if (runtime.dbLatencySpikeMs > 0 && Math.random() < 0.5) {
    await new Promise((r) => setTimeout(r, runtime.dbLatencySpikeMs));
  }
}

export async function maybeInjectRabbitDelay(): Promise<void> {
  if (runtime.rabbitPublishDelayMs > 0) {
    await new Promise((r) => setTimeout(r, runtime.rabbitPublishDelayMs));
  }
}

export function shouldSimulateWorkerCrash(): boolean {
  return runtime.workerCrashRate > 0 && Math.random() < runtime.workerCrashRate;
}

export function isInventoryChaosDown(): boolean {
  return runtime.inventoryDown;
}
