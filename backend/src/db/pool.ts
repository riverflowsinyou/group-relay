import pg from 'pg';
import crypto from 'node:crypto';

export function createPool(databaseUrl: string): pg.Pool {
  return new pg.Pool({
    connectionString: databaseUrl,
    max: Number(process.env.DB_POOL_MAX || 20),
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 5000,
  });
}

export async function withTransaction<T>(
  pool: pg.Pool,
  fn: (client: pg.PoolClient) => Promise<T>
): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // ignore rollback errors
    }
    throw err;
  } finally {
    client.release();
  }
}

export function hashPassword(password: string): string {
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${hash}`;
}

export function verifyPassword(password: string, stored: string): boolean {
  const [salt, keyHex] = stored.split(':');
  if (!salt || !keyHex) return false;
  const derived = crypto.scryptSync(password, salt, 64);
  const storedBuf = Buffer.from(keyHex, 'hex');
  if (derived.length !== storedBuf.length) return false;
  return crypto.timingSafeEqual(derived, storedBuf);
}

export const DEFAULT_ACCOUNTS = ['acc-1', 'acc-2', 'acc-3', 'acc-4', 'acc-5'] as const;

export async function seedDatabase(pool: pg.Pool): Promise<void> {
  await withTransaction(pool, async (client) => {
    // Seed admin and viewer users
    const users = [
      { id: '00000000-0000-4000-8000-000000000001', username: 'admin', password: 'admin', role: 'admin' },
      { id: '00000000-0000-4000-8000-000000000002', username: 'viewer', password: 'viewer', role: 'viewer' },
    ];
    for (const u of users) {
      await client.query(
        `INSERT INTO users (id, username, password_hash, role)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (username) DO NOTHING`,
        [u.id, u.username, hashPassword(u.password), u.role]
      );
    }

    // Seed initial idle accounts
    for (const accId of DEFAULT_ACCOUNTS) {
      await client.query(
        `INSERT INTO accounts (id, status, platform_user_id)
         VALUES ($1, 'idle', NULL)
         ON CONFLICT (id) DO NOTHING`,
        [accId]
      );
    }

    // Seed a default example sequence for convenient demo
    const demoSeqId = '00000000-0000-4000-8000-000000000101';
    const demoSteps = [
      {
        index: 1,
        accountRole: 'admin',
        text: '{event} 将于 {time} 开始，请提前准备',
        delaySeconds: 2,
      },
      {
        index: 2,
        accountRole: 'member',
        text: '提醒：{event} 的资料已上传到 {location}',
        delaySeconds: 2,
      },
    ];
    await client.query(
      `INSERT INTO sequences (id, name, steps)
       VALUES ($1, $2, $3::jsonb)
       ON CONFLICT (id) DO NOTHING`,
      [demoSeqId, '活动开场通知序列', JSON.stringify(demoSteps)]
    );
  });
}
