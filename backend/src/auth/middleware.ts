import type { Request, Response, NextFunction } from 'express';
import { ApiError } from '../errors.js';
import type { AuthService } from './authService.js';

export function createAuthMiddleware(authService: AuthService) {
  const requireAuth = async (req: Request, _res: Response, next: NextFunction): Promise<void> => {
    try {
      const authHeader = req.header('authorization') || '';
      const match = authHeader.match(/^Bearer\s+(.+)$/i);
      if (!match) {
        throw new ApiError(401, 'UNAUTHORIZED', 'Missing Bearer access token');
      }
      req.user = await authService.verifyAccessToken(match[1].trim());
      next();
    } catch (err) {
      next(err);
    }
  };

  const requireAdmin = (req: Request, _res: Response, next: NextFunction): void => {
    if (!req.user) {
      return next(new ApiError(401, 'UNAUTHORIZED', 'Authentication required'));
    }
    if (req.user.role !== 'admin') {
      return next(new ApiError(403, 'FORBIDDEN', 'Admin role required for write operations'));
    }
    next();
  };

  return { requireAuth, requireAdmin };
}
