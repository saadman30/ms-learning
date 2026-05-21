import { Injectable, NestMiddleware } from '@nestjs/common';
import { Request, Response, NextFunction } from 'express';
import { randomUUID } from 'crypto';

export const CORRELATION_HEADER = 'x-correlation-id';
export const TRACE_HEADER = 'x-trace-id';

@Injectable()
export class TracingMiddleware implements NestMiddleware {
  use(req: Request, res: Response, next: NextFunction) {
    const correlationId =
      typeof req.headers[CORRELATION_HEADER] === 'string' &&
      req.headers[CORRELATION_HEADER].length > 0
        ? req.headers[CORRELATION_HEADER]
        : randomUUID();

    const traceId =
      typeof req.headers[TRACE_HEADER] === 'string' &&
      req.headers[TRACE_HEADER].length > 0
        ? req.headers[TRACE_HEADER]
        : randomUUID();

    const extended = req as Request & {
      correlationId: string;
      traceId: string;
    };
    extended.correlationId = correlationId;
    extended.traceId = traceId;

    res.setHeader(CORRELATION_HEADER, correlationId);
    res.setHeader(TRACE_HEADER, traceId);
    next();
  }
}

export function getCorrelationId(req: Request): string {
  return (
    (req as Request & { correlationId?: string }).correlationId ?? randomUUID()
  );
}

export function getTraceId(req: Request): string {
  return (req as Request & { traceId?: string }).traceId ?? randomUUID();
}

export function tracingHeaders(req: Request): Record<string, string> {
  return {
    [CORRELATION_HEADER]: getCorrelationId(req),
    [TRACE_HEADER]: getTraceId(req),
  };
}
