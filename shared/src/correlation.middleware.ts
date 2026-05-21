import { Injectable, NestMiddleware } from '@nestjs/common';
import { Request, Response, NextFunction } from 'express';
import { randomUUID } from 'crypto';

export const CORRELATION_HEADER = 'x-correlation-id';

@Injectable()
export class CorrelationMiddleware implements NestMiddleware {
  use(req: Request, res: Response, next: NextFunction) {
    const incoming = req.headers[CORRELATION_HEADER];
    const correlationId =
      typeof incoming === 'string' && incoming.length > 0
        ? incoming
        : randomUUID();

    (req as Request & { correlationId: string }).correlationId =
      correlationId;
    res.setHeader(CORRELATION_HEADER, correlationId);
    next();
  }
}

export function getCorrelationId(req: Request): string {
  return (
    (req as Request & { correlationId?: string }).correlationId ??
    randomUUID()
  );
}
