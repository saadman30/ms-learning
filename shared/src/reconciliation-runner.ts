import { Pool } from 'pg';
import { StructuredLogger } from './structured-logger';

export interface ReconciliationResult {
  job: string;
  fixed: number;
  scanned: number;
}

export type ReconciliationJob = () => Promise<ReconciliationResult>;

export class ReconciliationRunner {
  private timer: NodeJS.Timeout | null = null;

  constructor(
    private readonly pool: Pool,
    private readonly logger: StructuredLogger,
    private readonly jobs: ReconciliationJob[],
    private readonly intervalMs = parseInt(
      process.env.RECONCILIATION_INTERVAL_MS || '30000',
      10,
    ),
  ) {}

  start(): void {
    if (this.timer) return;
    this.timer = setInterval(() => {
      void this.runAll();
    }, this.intervalMs);
    this.logger.log('Reconciliation runner started', {
      status: 'started',
      intervalMs: this.intervalMs,
      jobs: this.jobs.length,
    });
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async runAll(): Promise<ReconciliationResult[]> {
    const results: ReconciliationResult[] = [];
    for (const job of this.jobs) {
      try {
        const result = await job();
        results.push(result);
        if (result.fixed > 0) {
          this.logger.warn('Reconciliation fixed inconsistencies', {
            status: 'reconciled',
            job: result.job,
            fixed: result.fixed,
            scanned: result.scanned,
          });
        }
      } catch (err) {
        this.logger.error('Reconciliation job failed', {
          status: 'reconciliation_error',
          error: (err as Error).message,
        });
      }
    }
    return results;
  }
}
