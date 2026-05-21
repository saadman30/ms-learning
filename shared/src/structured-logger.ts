export interface LogContext {
  serviceName: string;
  eventId?: string;
  correlationId?: string;
  traceId?: string;
  status?: string;
  latencyMs?: number;
  [key: string]: unknown;
}

export class StructuredLogger {
  constructor(private readonly serviceName: string) {}

  log(message: string, ctx: Omit<LogContext, 'serviceName'> = {}) {
    console.log(
      JSON.stringify({
        level: 'info',
        message,
        serviceName: this.serviceName,
        timestamp: new Date().toISOString(),
        ...ctx,
      }),
    );
  }

  warn(message: string, ctx: Omit<LogContext, 'serviceName'> = {}) {
    console.warn(
      JSON.stringify({
        level: 'warn',
        message,
        serviceName: this.serviceName,
        timestamp: new Date().toISOString(),
        ...ctx,
      }),
    );
  }

  error(message: string, ctx: Omit<LogContext, 'serviceName'> = {}) {
    console.error(
      JSON.stringify({
        level: 'error',
        message,
        serviceName: this.serviceName,
        timestamp: new Date().toISOString(),
        ...ctx,
      }),
    );
  }
}
