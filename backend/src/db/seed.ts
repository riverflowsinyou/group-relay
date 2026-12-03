import { loadConfig } from '../config.js';
import { createPool, seedDatabase } from './pool.js';
import { runMigrations } from './migrations.js';

async function main() {
  const cfg = loadConfig();
  const pool = createPool(cfg.databaseUrl);
  try {
    await runMigrations(pool);
    await seedDatabase(pool);
    console.log('[seed] seeded users (admin/viewer), accounts (acc-1..acc-5), and demo sequence');
  } finally {
    await pool.end();
  }
}

main().catch((err) => {
  console.error('[seed] failed:', err);
  process.exit(1);
});
