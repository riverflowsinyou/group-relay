import path from 'node:path';

export interface AppConfig {
  port: number;
  databaseUrl: string;
  gatewayUrl: string;
  agentUrl: string;
  jwtSecret: string;
  agentTurnTimeoutMs: number;
  agentAuditTimeoutMs: number;
  agentWallClockMs: number;
  groupJoinTimeoutMs: number;
  mediaDir: string;
  mediaRetentionDays: number;
  dataDir: string;
  corsOrigin: string | boolean;
}

export function loadConfig(overrides?: Partial<AppConfig>): AppConfig {
  return {
    port: Number(process.env.PORT || 3000),
    databaseUrl:
      process.env.DATABASE_URL || 'postgres://postgres:postgres@127.0.0.1:5432/group_relay',
    gatewayUrl: (process.env.GATEWAY_URL || 'http://127.0.0.1:4001').replace(/\/+$/, ''),
    agentUrl: (process.env.AGENT_URL || 'http://127.0.0.1:4002').replace(/\/+$/, ''),
    jwtSecret: process.env.JWT_SECRET || 'group-relay-dev-jwt-secret-change-me',
    agentTurnTimeoutMs: Number(process.env.AGENT_TURN_TIMEOUT_MS || 12000),
    agentAuditTimeoutMs: Number(process.env.AGENT_AUDIT_TIMEOUT_MS || 4000),
    agentWallClockMs: Number(process.env.AGENT_WALL_CLOCK_MS || 60000),
    groupJoinTimeoutMs: Number(process.env.GROUP_JOIN_TIMEOUT_MS || 10000),
    mediaDir: path.resolve(process.env.MEDIA_DIR || path.join(process.cwd(), 'media')),
    mediaRetentionDays: Number(process.env.MEDIA_RETENTION_DAYS || 30),
    dataDir: path.resolve(process.env.DATA_DIR || path.join(process.cwd(), 'data')),
    corsOrigin: process.env.CORS_ORIGIN || true,
    ...overrides,
  };
}
