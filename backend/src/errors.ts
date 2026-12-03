import type { Request, Response, NextFunction } from 'express';
import crypto from 'node:crypto';

export class ApiError extends Error {
  public readonly status: number;
  public readonly code: string;
  public readonly extra?: Record<string, unknown>;

  constructor(status: number, code: string, message: string, extra?: Record<string, unknown>) {
    super(message);
    this.status = status;
    this.code = code;
    this.extra = extra;
  }
}

declare global {
  namespace Express {
    interface Request {
      requestId: string;
      user?: {
        userId: string;
        username: string;
        role: 'admin' | 'viewer';
        sessionId: string;
      };
    }
  }
}

export function requestIdMiddleware(req: Request, res: Response, next: NextFunction): void {
  const headerId = req.header('x-request-id');
  req.requestId = headerId && headerId.trim() ? headerId.trim() : crypto.randomUUID();
  res.setHeader('x-request-id', req.requestId);
  next();
}

export function errorHandler(err: unknown, req: Request, res: Response, _next: NextFunction): void {
  const requestId = req.requestId || crypto.randomUUID();

  if (err instanceof ApiError) {
    res.status(err.status).json({
      error: {
        code: err.code,
        message: err.message,
        requestId,
        ...(err.extra || {}),
      },
    });
    return;
  }

  // Express JSON body parse error
  if (err && typeof err === 'object' && 'type' in err && (err as { type?: string }).type === 'entity.parse.failed') {
    res.status(400).json({
      error: {
        code: 'VALIDATION_ERROR',
        message: 'Invalid JSON request body',
        requestId,
      },
    });
    return;
  }

  console.error(`[error] requestId=${requestId}`, err);
  res.status(500).json({
    error: {
      code: 'INTERNAL_ERROR',
      message: err instanceof Error ? err.message : 'Internal server error',
      requestId,
    },
  });
}

export function toIsoOrNull(val: Date | string | null | undefined): string | null {
  if (!val) return null;
  if (val instanceof Date) return val.toISOString();
  return new Date(val).toISOString();
}
