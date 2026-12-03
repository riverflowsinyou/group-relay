import pg from 'pg';

export interface Migration {
  version: number;
  name: string;
  sql: string;
}

export const EXPECTED_SCHEMA_VERSION = 2;

export const MIGRATIONS: readonly Migration[] = [
  {
    version: 1,
    name: '001_initial_schema',
    sql: `
CREATE TABLE IF NOT EXISTS users (
  id UUID PRIMARY KEY,
  username TEXT UNIQUE NOT NULL,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL CHECK (role IN ('admin', 'viewer')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS auth_sessions (
  id UUID PRIMARY KEY,
  user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS refresh_tokens (
  id UUID PRIMARY KEY,
  session_id UUID NOT NULL REFERENCES auth_sessions(id) ON DELETE CASCADE,
  token_hash TEXT UNIQUE NOT NULL,
  replaced_by_id UUID REFERENCES refresh_tokens(id),
  revoked_at TIMESTAMPTZ,
  expires_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_refresh_tokens_session ON refresh_tokens (session_id);

CREATE TABLE IF NOT EXISTS accounts (
  id TEXT PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('idle', 'online', 'rate_limited', 'disconnected', 'suspended', 'session_expired')),
  platform_user_id TEXT UNIQUE,
  rate_limited_until TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS groups (
  id UUID PRIMARY KEY,
  gateway_group_id TEXT UNIQUE NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'unreachable', 'left')),
  creator_account_id TEXT NOT NULL REFERENCES accounts(id),
  agent_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  auto_kick_enabled BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS group_members (
  group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  platform_user_id TEXT NOT NULL,
  role TEXT NOT NULL CHECK (role IN ('creator', 'admin', 'member')),
  joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (group_id, account_id),
  UNIQUE (group_id, platform_user_id)
);

CREATE TABLE IF NOT EXISTS jobs (
  id UUID PRIMARY KEY,
  type TEXT NOT NULL CHECK (type IN ('create_group', 'leave_all')),
  group_id UUID REFERENCES groups(id) ON DELETE SET NULL,
  status TEXT NOT NULL CHECK (status IN ('running', 'finished', 'failed')),
  errors JSONB NOT NULL DEFAULT '[]'::jsonb,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS messages (
  id BIGSERIAL PRIMARY KEY,
  group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  msg_id TEXT,
  client_msg_id TEXT UNIQUE,
  account_id TEXT REFERENCES accounts(id),
  sender_platform_user_id TEXT NOT NULL,
  is_own BOOLEAN NOT NULL,
  text TEXT NOT NULL,
  sent_at TIMESTAMPTZ NOT NULL,
  delivery_status TEXT CHECK (delivery_status IS NULL OR delivery_status IN ('queued', 'accepted', 'sent', 'failed', 'unknown', 'cancelled')),
  fail_code TEXT,
  dispatch_state TEXT NOT NULL DEFAULT 'idle' CHECK (dispatch_state IN ('idle', 'pending', 'in_flight', 'done')),
  retry_count INT NOT NULL DEFAULT 0,
  send_attempted_at TIMESTAMPTZ,
  unknown_since TIMESTAMPTZ,
  media_url TEXT,
  local_file_path TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_group_msg_id
  ON messages (group_id, msg_id)
  WHERE msg_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_messages_timeline
  ON messages (group_id, sent_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_messages_outbound_queue
  ON messages (account_id, created_at ASC, id ASC)
  WHERE delivery_status = 'queued';

CREATE TABLE IF NOT EXISTS gateway_cursors (
  name TEXT PRIMARY KEY,
  last_event_id BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO gateway_cursors (name, last_event_id)
VALUES ('main', 0)
ON CONFLICT (name) DO NOTHING;

CREATE TABLE IF NOT EXISTS processed_gateway_events (
  event_id BIGINT PRIMARY KEY,
  event_type TEXT NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS failed_gateway_events (
  id BIGSERIAL PRIMARY KEY,
  event_id BIGINT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  error_message TEXT NOT NULL,
  resolved BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS agent_runs (
  id UUID PRIMARY KEY,
  group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  status TEXT NOT NULL CHECK (status IN ('running', 'finished', 'failed', 'blocked', 'cancelled')),
  end_reason TEXT CHECK (end_reason IS NULL OR end_reason IN ('final', 'budget_exhausted', 'wall_clock', 'protocol_errors', 'audit_blocked', 'cancelled')),
  summary TEXT,
  trigger_messages JSONB NOT NULL,
  messages_history JSONB NOT NULL,
  step_count INT NOT NULL DEFAULT 0,
  consecutive_protocol_errors INT NOT NULL DEFAULT 0,
  active_elapsed_ms INT NOT NULL DEFAULT 0,
  cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
  worker_id TEXT,
  lease_expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_runs_one_running_per_group
  ON agent_runs (group_id)
  WHERE status = 'running';

CREATE TABLE IF NOT EXISTS agent_run_steps (
  id BIGSERIAL PRIMARY KEY,
  run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  step_index INT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('tool_use', 'final', 'protocol_error')),
  tool_use_id TEXT,
  name TEXT,
  input JSONB,
  result_summary TEXT,
  is_error BOOLEAN NOT NULL DEFAULT FALSE,
  error_code TEXT,
  audit_verdict TEXT,
  raw_response TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_agent_run_steps_run ON agent_run_steps (run_id, step_index ASC, id ASC);

CREATE TABLE IF NOT EXISTS agent_pending_triggers (
  id BIGSERIAL PRIMARY KEY,
  group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  msg_id TEXT NOT NULL,
  sender_platform_user_id TEXT NOT NULL,
  text TEXT NOT NULL,
  sent_at TIMESTAMPTZ NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (group_id, msg_id)
);

CREATE TABLE IF NOT EXISTS agent_idempotency_keys (
  run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  idempotency_key TEXT NOT NULL,
  client_msg_id TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (run_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS agent_tool_executions (
  run_id UUID NOT NULL REFERENCES agent_runs(id) ON DELETE CASCADE,
  tool_use_id TEXT NOT NULL,
  tool_name TEXT NOT NULL,
  input JSONB NOT NULL,
  state TEXT NOT NULL CHECK (state IN ('received', 'audit_passed', 'executing', 'completed')),
  external_ref TEXT,
  audit_verdict TEXT,
  step_id BIGINT,
  result_json JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (run_id, tool_use_id)
);

CREATE TABLE IF NOT EXISTS sequences (
  id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  steps JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sequence_runs (
  id UUID PRIMARY KEY,
  group_id UUID NOT NULL REFERENCES groups(id) ON DELETE CASCADE,
  sequence_id UUID NOT NULL REFERENCES sequences(id),
  status TEXT NOT NULL CHECK (status IN ('running', 'finished', 'failed', 'stopped')),
  current_step_index INT NOT NULL,
  vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  step_vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_sequence_runs_one_running_per_group
  ON sequence_runs (group_id)
  WHERE status = 'running';

CREATE TABLE IF NOT EXISTS sequence_run_steps (
  id BIGSERIAL PRIMARY KEY,
  run_id UUID NOT NULL REFERENCES sequence_runs(id) ON DELETE CASCADE,
  step_index INT NOT NULL,
  account_role TEXT NOT NULL CHECK (account_role IN ('admin', 'member')),
  template_text TEXT NOT NULL,
  resolved_text TEXT NOT NULL,
  delay_seconds INT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'accepted', 'sent', 'skipped', 'failed')),
  scheduled_at TIMESTAMPTZ,
  sent_at TIMESTAMPTZ,
  client_msg_id TEXT,
  resolved_vars JSONB NOT NULL DEFAULT '{}'::jsonb,
  var_sources JSONB NOT NULL DEFAULT '{}'::jsonb,
  UNIQUE (run_id, step_index)
);

CREATE TABLE IF NOT EXISTS ws_events (
  seq BIGSERIAL PRIMARY KEY,
  type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`,
  },
  {
    version: 2,
    name: '002_production_concurrency_indexes',
    sql: `
-- Partial indexes to avoid full table scans on hot background reconciliation & scheduling queries at scale
CREATE INDEX IF NOT EXISTS idx_messages_unknown_reconcile
  ON messages (unknown_since ASC)
  WHERE delivery_status = 'unknown';

CREATE INDEX IF NOT EXISTS idx_messages_media_cleanup
  ON messages (sent_at ASC)
  WHERE local_file_path IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_accounts_rate_limited_due
  ON accounts (rate_limited_until ASC)
  WHERE status = 'rate_limited' AND rate_limited_until IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_sequence_steps_due
  ON sequence_run_steps (scheduled_at ASC, id ASC)
  WHERE status = 'pending' AND client_msg_id IS NULL AND scheduled_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_agent_runs_running_lease
  ON agent_runs (lease_expires_at ASC)
  WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_group_members_account
  ON group_members (account_id);

CREATE INDEX IF NOT EXISTS idx_ws_events_created_at
  ON ws_events (created_at);
`,
  },
];

export async function runMigrations(pool: pg.Pool): Promise<number> {
  const client = await pool.connect();
  try {
    await client.query(`
      CREATE TABLE IF NOT EXISTS schema_migrations (
        version INT PRIMARY KEY,
        name TEXT NOT NULL,
        applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      );
    `);

    const appliedRes = await client.query<{ version: number }>('SELECT version FROM schema_migrations');
    const appliedSet = new Set(appliedRes.rows.map((r) => r.version));

    for (const m of MIGRATIONS) {
      if (appliedSet.has(m.version)) continue;
      await client.query('BEGIN');
      try {
        await client.query(m.sql);
        await client.query('INSERT INTO schema_migrations (version, name) VALUES ($1, $2)', [
          m.version,
          m.name,
        ]);
        await client.query('COMMIT');
      } catch (err) {
        await client.query('ROLLBACK');
        throw err;
      }
    }

    const verRes = await client.query<{ version: number }>(
      'SELECT COALESCE(MAX(version), 0)::int AS version FROM schema_migrations'
    );
    return verRes.rows[0].version;
  } finally {
    client.release();
  }
}

export async function getCurrentSchemaVersion(pool: pg.Pool): Promise<number> {
  try {
    const res = await pool.query<{ version: number }>(
      'SELECT COALESCE(MAX(version), 0)::int AS version FROM schema_migrations'
    );
    return res.rows[0]?.version ?? 0;
  } catch (err: unknown) {
    // 42P01 = undefined_table (schema_migrations not created yet)
    if (err && typeof err === 'object' && 'code' in err && (err as { code?: string }).code === '42P01') {
      return 0;
    }
    throw err;
  }
}

export async function assertSchemaUpToDate(pool: pg.Pool): Promise<number> {
  const current = await getCurrentSchemaVersion(pool);
  if (current < EXPECTED_SCHEMA_VERSION) {
    throw new Error(
      `Database schema version (${current}) is behind expected version (${EXPECTED_SCHEMA_VERSION}). Refusing to start. Run migrations first.`
    );
  }
  return current;
}
