import { loadConfig } from '../config.js';
import { createPool } from './pool.js';
import { runMigrations } from './migrations.js';

async function main() {
  const cfg = loadConfig();
  const pool = createPool(cfg.databaseUrl);
  try {
    const version = await runMigrations(pool);
    console.log(`[migrate] database migrated to schema version ${version}`);
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error('[migrate] failed:', err);
  process.exit(1);
});
