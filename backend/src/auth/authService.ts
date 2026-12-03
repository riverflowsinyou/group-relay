import crypto from 'node:crypto';
import jwt from 'jsonwebtoken';
import type pg from 'pg';
import { ApiError } from '../errors.js';
import { verifyPassword, withTransaction } from '../db/pool.js';

export const ACCESS_TOKEN_TTL_SECONDS = 15 * 60; // 15 minutes
export const REFRESH_TOKEN_TTL_SECONDS = 7 * 24 * 60 * 60; // 7 days
export const REFRESH_COOKIE_NAME = 'refresh_token';

export interface AccessTokenPayload {
  sub: string;
  username: string;
  role: 'admin' | 'viewer';
  sid: string;
  jti: string;
}

function sha256(raw: string): string {
  return crypto.createHash('sha256').update(raw).digest('hex');
}

export class AuthService {
  constructor(
    private readonly pool: pg.Pool,
    private readonly jwtSecret: string
  ) {}

  private signAccessToken(user: { id: string; username: string; role: 'admin' | 'viewer' }, sessionId: string): string {
    const payload: AccessTokenPayload = {
      sub: user.id,
      username: user.username,
      role: user.role,
      sid: sessionId,
      jti: crypto.randomUUID(),
    };
    return jwt.sign(payload, this.jwtSecret, { expiresIn: ACCESS_TOKEN_TTL_SECONDS });
  }

  public async login(username: string, password: string): Promise<{
    accessToken: string;
    refreshToken: string;
    user: { id: string; username: string; role: 'admin' | 'viewer' };
  }> {
    const userRes = await this.pool.query<{
      id: string;
      username: string;
      password_hash: string;
      role: 'admin' | 'viewer';
    }>('SELECT id, username, password_hash, role FROM users WHERE username = $1', [username]);

    const user = userRes.rows[0];
    if (!user || !verifyPassword(password, user.password_hash)) {
      throw new ApiError(401, 'UNAUTHORIZED', 'Invalid username or password');
    }

    const sessionId = crypto.randomUUID();
    const refreshId = crypto.randomUUID();
    const rawRefreshToken = crypto.randomBytes(32).toString('hex');
    const tokenHash = sha256(rawRefreshToken);
    const expiresAt = new Date(Date.now() + REFRESH_TOKEN_TTL_SECONDS * 1000);

    await withTransaction(this.pool, async (client) => {
      await client.query(
        'INSERT INTO auth_sessions (id, user_id) VALUES ($1, $2)',
        [sessionId, user.id]
      );
      await client.query(
        `INSERT INTO refresh_tokens (id, session_id, token_hash, expires_at)
         VALUES ($1, $2, $3, $4)`,
        [refreshId, sessionId, tokenHash, expiresAt]
      );
    });

    const accessToken = this.signAccessToken(user, sessionId);
    return {
      accessToken,
      refreshToken: rawRefreshToken,
      user: { id: user.id, username: user.username, role: user.role },
    };
  }

  public async refresh(rawRefreshToken: string): Promise<{
    accessToken: string;
    refreshToken: string;
    user: { id: string; username: string; role: 'admin' | 'viewer' };
  }> {
    if (!rawRefreshToken) {
      throw new ApiError(401, 'UNAUTHORIZED', 'Missing refresh token');
    }

    const tokenHash = sha256(rawRefreshToken);

    return withTransaction(this.pool, async (client) => {
      const rtRes = await client.query<{
        id: string;
        session_id: string;
        replaced_by_id: string | null;
        revoked_at: Date | null;
        expires_at: Date;
      }>(
        `SELECT id, session_id, replaced_by_id, revoked_at, expires_at
         FROM refresh_tokens
         WHERE token_hash = $1
         FOR UPDATE`,
        [tokenHash]
      );

      const rt = rtRes.rows[0];
      if (!rt) {
        throw new ApiError(401, 'UNAUTHORIZED', 'Invalid refresh token');
      }

      // Lock session row to serialize concurrent refreshes/revocations
      const sessRes = await client.query<{
        id: string;
        user_id: string;
        revoked_at: Date | null;
      }>(
        'SELECT id, user_id, revoked_at FROM auth_sessions WHERE id = $1 FOR UPDATE',
        [rt.session_id]
      );
      const sess = sessRes.rows[0];
      if (!sess || sess.revoked_at) {
        throw new ApiError(401, 'UNAUTHORIZED', 'Session revoked');
      }

      // Reuse detection (B3): if token was already replaced or revoked, revoke the ENTIRE session!
      if (rt.replaced_by_id !== null || rt.revoked_at !== null) {
        await client.query('UPDATE auth_sessions SET revoked_at = NOW() WHERE id = $1', [sess.id]);
        await client.query(
          'UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, NOW()) WHERE session_id = $1',
          [sess.id]
        );
        // Commit revocation before returning 401!
        return null;
      }

      if (rt.expires_at.getTime() <= Date.now()) {
        throw new ApiError(401, 'UNAUTHORIZED', 'Refresh token expired');
      }

      const userRes = await client.query<{
        id: string;
        username: string;
        role: 'admin' | 'viewer';
      }>('SELECT id, username, role FROM users WHERE id = $1', [sess.user_id]);
      const user = userRes.rows[0];
      if (!user) {
        throw new ApiError(401, 'UNAUTHORIZED', 'User not found');
      }

      // Rotate refresh token
      const newRefreshId = crypto.randomUUID();
      const newRawRefresh = crypto.randomBytes(32).toString('hex');
      const newHash = sha256(newRawRefresh);
      const newExpiresAt = new Date(Date.now() + REFRESH_TOKEN_TTL_SECONDS * 1000);

      await client.query(
        `INSERT INTO refresh_tokens (id, session_id, token_hash, expires_at)
         VALUES ($1, $2, $3, $4)`,
        [newRefreshId, sess.id, newHash, newExpiresAt]
      );
      await client.query(
        'UPDATE refresh_tokens SET replaced_by_id = $1, revoked_at = NOW() WHERE id = $2',
        [newRefreshId, rt.id]
      );

      const accessToken = this.signAccessToken(user, sess.id);
      return {
        accessToken,
        refreshToken: newRawRefresh,
        user,
      };
    }).then((result) => {
      if (!result) {
        throw new ApiError(401, 'UNAUTHORIZED', 'Refresh token reuse detected; session revoked');
      }
      return result;
    });
  }

  public async logout(sessionId?: string, rawRefreshToken?: string): Promise<void> {
    await withTransaction(this.pool, async (client) => {
      let targetSessionId = sessionId;
      if (!targetSessionId && rawRefreshToken) {
        const res = await client.query<{ session_id: string }>(
          'SELECT session_id FROM refresh_tokens WHERE token_hash = $1',
          [sha256(rawRefreshToken)]
        );
        targetSessionId = res.rows[0]?.session_id;
      }
      if (targetSessionId) {
        await client.query(
          'UPDATE auth_sessions SET revoked_at = COALESCE(revoked_at, NOW()) WHERE id = $1',
          [targetSessionId]
        );
        await client.query(
          'UPDATE refresh_tokens SET revoked_at = COALESCE(revoked_at, NOW()) WHERE session_id = $1',
          [targetSessionId]
        );
      }
    });
  }

  public async verifyAccessToken(token: string): Promise<{
    userId: string;
    username: string;
    role: 'admin' | 'viewer';
    sessionId: string;
  }> {
    let payload: AccessTokenPayload;
    try {
      payload = jwt.verify(token, this.jwtSecret) as AccessTokenPayload;
    } catch {
      throw new ApiError(401, 'UNAUTHORIZED', 'Invalid or expired access token');
    }

    const sessRes = await this.pool.query<{ revoked_at: Date | null }>(
      'SELECT revoked_at FROM auth_sessions WHERE id = $1',
      [payload.sid]
    );
    const sess = sessRes.rows[0];
    if (!sess || sess.revoked_at !== null) {
      throw new ApiError(401, 'UNAUTHORIZED', 'Session has been revoked');
    }

    return {
      userId: payload.sub,
      username: payload.username,
      role: payload.role,
      sessionId: payload.sid,
    };
  }
}
