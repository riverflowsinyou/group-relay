import http from 'node:http';
import path from 'node:path';
import fs from 'node:fs/promises';
import express, { type Request, type Response, type NextFunction } from 'express';
import cookieParser from 'cookie-parser';
import cors from 'cors';
import type pg from 'pg';
import type { AppConfig } from './config.js';
import { ApiError, errorHandler, requestIdMiddleware } from './errors.js';
import { createPool } from './db/pool.js';
import { assertSchemaUpToDate } from './db/migrations.js';
import {
  AuthService,
  REFRESH_COOKIE_NAME,
  REFRESH_TOKEN_TTL_SECONDS,
} from './auth/authService.js';
import { createAuthMiddleware } from './auth/middleware.js';
import { WsHub } from './ws/wsHub.js';
import { GatewayClient } from './gateway/gatewayClient.js';
import { AccountService } from './accounts/accountService.js';
import { MessageService } from './messages/messageService.js';
import { GatewaySseConsumer } from './gateway/sseConsumer.js';
import { GroupService } from './groups/groupService.js';
import { SequenceService } from './sequences/sequenceService.js';
import { AgentRunner } from './agent/agentRunner.js';

export interface BackendRuntime {
  app: express.Express;
  server: http.Server;
  pool: pg.Pool;
  schemaVersion: number;
  wsHub: WsHub;
  authService: AuthService;
  accountService: AccountService;
  messageService: MessageService;
  sseConsumer: GatewaySseConsumer;
  groupService: GroupService;
  sequenceService: SequenceService;
  agentRunner: AgentRunner;
  start: (port?: number) => Promise<number>;
  stop: () => Promise<void>;
}

function asyncRoute(fn: (req: Request, res: Response, next: NextFunction) => Promise<unknown>) {
  return (req: Request, res: Response, next: NextFunction): void => {
    void fn(req, res, next).catch(next);
  };
}

function paramStr(req: Request, key: string): string {
  const v = req.params[key];
  return Array.isArray(v) ? v[0] : v;
}

function setRefreshCookie(res: Response, token: string): void {
  res.cookie(REFRESH_COOKIE_NAME, token, {
    httpOnly: true,
    sameSite: 'lax',
    path: '/api/auth',
    maxAge: REFRESH_TOKEN_TTL_SECONDS * 1000,
  });
}

function clearRefreshCookie(res: Response): void {
  res.clearCookie(REFRESH_COOKIE_NAME, {
    httpOnly: true,
    sameSite: 'lax',
    path: '/api/auth',
  });
}

export async function createBackendRuntime(
  config: AppConfig,
  opts?: { pool?: pg.Pool }
): Promise<BackendRuntime> {
  const pool = opts?.pool ?? createPool(config.databaseUrl);
  const ownsPool = !opts?.pool;

  // A0: Refuse to start if DB schema is behind code
  const schemaVersion = await assertSchemaUpToDate(pool);

  const authService = new AuthService(pool, config.jwtSecret);
  const { requireAuth, requireAdmin } = createAuthMiddleware(authService);
  const wsHub = new WsHub(pool, authService);
  const gatewayClient = new GatewayClient(config.gatewayUrl);
  const accountService = new AccountService(pool, gatewayClient, wsHub);
  const messageService = new MessageService(
    pool,
    gatewayClient,
    accountService,
    wsHub,
    config.mediaDir,
    config.mediaRetentionDays
  );
  const sseConsumer = new GatewaySseConsumer(
    pool,
    config.gatewayUrl,
    accountService,
    messageService,
    wsHub,
    config.dataDir
  );
  const groupService = new GroupService(pool, gatewayClient, sseConsumer, config.groupJoinTimeoutMs);
  const sequenceService = new SequenceService(pool, messageService, accountService, wsHub);
  const agentRunner = new AgentRunner(
    pool,
    config.agentUrl,
    gatewayClient,
    accountService,
    messageService,
    wsHub,
    {
      turnTimeoutMs: config.agentTurnTimeoutMs,
      auditTimeoutMs: config.agentAuditTimeoutMs,
      wallClockMs: config.agentWallClockMs,
    }
  );

  const app = express();
  app.use(
    cors({
      origin: config.corsOrigin,
      credentials: true,
    })
  );
  app.use(cookieParser());
  app.use(express.json({ limit: '2mb' }));
  app.use(requestIdMiddleware);

  // Health
  app.get('/api/health', (_req, res) => {
    res.json({ ok: true, schemaVersion });
  });

  // Auth (A0, B3)
  app.post(
    '/api/auth/login',
    asyncRoute(async (req, res) => {
      const { username, password } = req.body || {};
      if (typeof username !== 'string' || typeof password !== 'string') {
        throw new ApiError(400, 'VALIDATION_ERROR', 'username and password are required');
      }
      const result = await authService.login(username, password);
      setRefreshCookie(res, result.refreshToken);
      res.json({ accessToken: result.accessToken, user: result.user });
    })
  );

  app.post(
    '/api/auth/refresh',
    asyncRoute(async (req, res) => {
      const rawRefresh = req.cookies?.[REFRESH_COOKIE_NAME] as string | undefined;
      try {
        const result = await authService.refresh(rawRefresh || '');
        setRefreshCookie(res, result.refreshToken);
        res.json({ accessToken: result.accessToken, user: result.user });
      } catch (err) {
        clearRefreshCookie(res);
        throw err;
      }
    })
  );

  app.post(
    '/api/auth/logout',
    asyncRoute(async (req, res) => {
      let sessionId: string | undefined;
      const authHeader = req.header('authorization') || '';
      const match = authHeader.match(/^Bearer\s+(.+)$/i);
      if (match) {
        try {
          const verified = await authService.verifyAccessToken(match[1].trim());
          sessionId = verified.sessionId;
        } catch {
          // ignore if token already expired/invalid
        }
      }
      const rawRefresh = req.cookies?.[REFRESH_COOKIE_NAME] as string | undefined;
      await authService.logout(sessionId, rawRefresh);
      clearRefreshCookie(res);
      res.json({ ok: true });
    })
  );

  app.get('/api/auth/me', requireAuth, (req, res) => {
    res.json({ user: req.user });
  });

  // Accounts (A1)
  app.get(
    '/api/accounts',
    requireAuth,
    asyncRoute(async (_req, res) => {
      const accounts = await accountService.listAccounts();
      res.json(accounts);
    })
  );

  app.post(
    '/api/accounts/:id/connect',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const result = await accountService.connectAccount(paramStr(req, 'id'));
      res.json(result);
    })
  );

  app.post(
    '/api/accounts/:id/transition',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const { to, expectedFrom } = req.body || {};
      const result = await accountService.manualTransition(paramStr(req, 'id'), to, expectedFrom);
      res.json(result);
    })
  );

  // Groups (A3, B2)
  app.post(
    '/api/groups',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const { creatorAccountId, memberAccountIds } = req.body || {};
      const result = await groupService.startCreateGroupJob(creatorAccountId, memberAccountIds);
      res.status(202).json(result);
    })
  );

  app.get(
    '/api/groups',
    requireAuth,
    asyncRoute(async (_req, res) => {
      const groups = await groupService.listGroups();
      res.json(groups);
    })
  );

  app.get(
    '/api/groups/:id',
    requireAuth,
    asyncRoute(async (req, res) => {
      const group = await groupService.getGroup(paramStr(req, 'id'));
      res.json(group);
    })
  );

  app.patch(
    '/api/groups/:id',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const { agentEnabled, autoKickEnabled } = req.body || {};
      if (agentEnabled !== undefined && typeof agentEnabled !== 'boolean') {
        throw new ApiError(400, 'VALIDATION_ERROR', 'agentEnabled must be a boolean');
      }
      if (autoKickEnabled !== undefined && typeof autoKickEnabled !== 'boolean') {
        throw new ApiError(400, 'VALIDATION_ERROR', 'autoKickEnabled must be a boolean');
      }
      const updated = await groupService.patchGroup(paramStr(req, 'id'), {
        agentEnabled,
        autoKickEnabled,
      });
      res.json(updated);
    })
  );

  app.post(
    '/api/groups/:id/send',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const { accountId, text } = req.body || {};
      if (typeof accountId !== 'string' || !accountId.trim()) {
        throw new ApiError(400, 'VALIDATION_ERROR', 'accountId is required');
      }
      if (typeof text !== 'string' || !text.trim()) {
        throw new ApiError(400, 'VALIDATION_ERROR', 'text is required');
      }
      const result = await messageService.enqueueOutboundMessage({
        groupId: paramStr(req, 'id'),
        accountId: accountId.trim(),
        text,
      });
      res.status(202).json(result);
    })
  );

  app.post(
    '/api/groups/:id/leave-all',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const result = await groupService.startLeaveAllJob(paramStr(req, 'id'));
      res.status(202).json(result);
    })
  );

  // Jobs
  app.get(
    '/api/jobs/:jobId',
    requireAuth,
    asyncRoute(async (req, res) => {
      const job = await groupService.getJob(paramStr(req, 'jobId'));
      res.json(job);
    })
  );

  // Messages timeline (A4)
  app.get(
    '/api/groups/:id/messages',
    requireAuth,
    asyncRoute(async (req, res) => {
      const before = typeof req.query.before === 'string' && req.query.before ? req.query.before : undefined;
      const limit = req.query.limit ? Number(req.query.limit) : 50;
      const result = await messageService.listMessages(paramStr(req, 'id'), before, limit);
      res.json(result);
    })
  );

  // Downloaded media files (C1)
  app.get(
    '/api/media/:groupId/:filename',
    requireAuth,
    asyncRoute(async (req, res) => {
      const groupId = path.basename(paramStr(req, 'groupId'));
      const filename = path.basename(paramStr(req, 'filename'));
      const fullPath = path.resolve(config.mediaDir, groupId, filename);
      if (!fullPath.startsWith(path.resolve(config.mediaDir) + path.sep)) {
        throw new ApiError(400, 'VALIDATION_ERROR', 'Invalid media path');
      }
      try {
        await fs.access(fullPath);
      } catch {
        throw new ApiError(404, 'MEDIA_NOT_FOUND', 'Media file not found');
      }
      res.sendFile(fullPath);
    })
  );

  // Agent Runs (A5)
  app.get(
    '/api/agent-runs/:id',
    requireAuth,
    asyncRoute(async (req, res) => {
      const run = await agentRunner.getAgentRun(paramStr(req, 'id'), true);
      res.json(run);
    })
  );

  app.get(
    '/api/groups/:id/agent-runs',
    requireAuth,
    asyncRoute(async (req, res) => {
      const runs = await agentRunner.listGroupAgentRuns(paramStr(req, 'id'));
      res.json(runs);
    })
  );

  // Sequences (B1)
  app.post(
    '/api/sequences',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const result = await sequenceService.createSequence(req.body || {});
      res.status(201).json(result);
    })
  );

  app.get(
    '/api/sequences',
    requireAuth,
    asyncRoute(async (_req, res) => {
      const sequences = await sequenceService.listSequences();
      res.json(sequences);
    })
  );

  app.post(
    '/api/sequences/:id/preview',
    requireAuth,
    asyncRoute(async (req, res) => {
      const { vars, stepVars } = req.body || {};
      const result = await sequenceService.previewSequenceRun(paramStr(req, 'id'), vars, stepVars);
      res.json(result);
    })
  );

  app.post(
    '/api/groups/:id/sequence-runs',
    requireAuth,
    requireAdmin,
    asyncRoute(async (req, res) => {
      const { sequenceId, vars, stepVars } = req.body || {};
      if (typeof sequenceId !== 'string' || !sequenceId.trim()) {
        throw new ApiError(400, 'VALIDATION_ERROR', 'sequenceId is required');
      }
      const result = await sequenceService.startSequenceRun(
        paramStr(req, 'id'),
        sequenceId.trim(),
        vars || {},
        stepVars || {}
      );
      res.status(201).json(result);
    })
  );

  app.get(
    '/api/groups/:id/sequence-runs',
    requireAuth,
    asyncRoute(async (req, res) => {
      const runs = await sequenceService.listGroupSequenceRuns(paramStr(req, 'id'));
      res.json(runs);
    })
  );

  app.get(
    '/api/sequence-runs/:id',
    requireAuth,
    asyncRoute(async (req, res) => {
      const run = await sequenceService.getSequenceRun(paramStr(req, 'id'));
      res.json(run);
    })
  );

  // 404 fallback
  app.use((_req, _res, next) => {
    next(new ApiError(404, 'NOT_FOUND', 'Endpoint not found'));
  });

  app.use(errorHandler);

  const server = http.createServer(app);
  wsHub.attach(server);

  const start = async (port = config.port): Promise<number> => {
    accountService.start();
    await messageService.start();
    await sequenceService.start();
    await agentRunner.start();
    sseConsumer.start();
    await groupService.start();

    return new Promise((resolve) => {
      server.listen(port, '127.0.0.1', () => {
        const addr = server.address();
        const actualPort = typeof addr === 'object' && addr ? addr.port : port;
        resolve(actualPort);
      });
    });
  };

  let runtimeStopped = false;
  const stop = async (): Promise<void> => {
    if (runtimeStopped) return;
    runtimeStopped = true;
    await agentRunner.stop();
    sequenceService.stop();
    sseConsumer.stop();
    messageService.stop();
    accountService.stop();
    await wsHub.close();
    await new Promise<void>((resolve) => server.close(() => resolve()));
    if (ownsPool) {
      await pool.end();
    }
  };

  return {
    app,
    server,
    pool,
    schemaVersion,
    wsHub,
    authService,
    accountService,
    messageService,
    sseConsumer,
    groupService,
    sequenceService,
    agentRunner,
    start,
    stop,
  };
}
