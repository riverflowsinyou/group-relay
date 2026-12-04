import crypto from 'node:crypto';
import type pg from 'pg';
import type { GroupMemberRole, GroupStatus, JobStatus } from '@group-relay/shared';
import { ApiError } from '../errors.js';
import { withTransaction } from '../db/pool.js';
import { GatewayClient, GatewayHttpError } from '../gateway/gatewayClient.js';
import type { GatewaySseConsumer } from '../gateway/sseConsumer.js';

export interface GroupDto {
  id: string;
  gatewayGroupId: string;
  status: GroupStatus;
  creatorAccountId: string;
  agentEnabled: boolean;
  autoKickEnabled: boolean;
  members: Array<{
    accountId: string;
    platformUserId: string;
    role: GroupMemberRole;
  }>;
  activeSequenceRunId: string | null;
  activeAgentRunId: string | null;
}

export interface JobDto {
  id: string;
  type: 'create_group' | 'leave_all';
  groupId: string | null;
  status: JobStatus;
  errors: Array<{ step: string; code: string }>;
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

export class GroupService {
  constructor(
    private readonly pool: pg.Pool,
    private readonly gateway: GatewayClient,
    private readonly sseConsumer: GatewaySseConsumer,
    private readonly joinTimeoutMs = 10000
  ) {}

  /**
   * Resume any running create_group or leave_all jobs interrupted by a process restart.
   */
  public async start(): Promise<void> {
    const runningJobs = await this.pool.query<{
      id: string;
      type: 'create_group' | 'leave_all';
      group_id: string | null;
      payload: Record<string, unknown>;
    }>("SELECT id, type, group_id, payload FROM jobs WHERE status = 'running' ORDER BY created_at ASC");

    for (const job of runningJobs.rows) {
      if (job.type === 'create_group') {
        const creatorAccountId = String(job.payload?.creatorAccountId || '');
        const memberAccountIds = Array.isArray(job.payload?.memberAccountIds)
          ? (job.payload.memberAccountIds as string[])
          : [];
        if (!creatorAccountId || memberAccountIds.length === 0) {
          await this.finishJob(job.id, job.group_id, [{ step: 'create', code: 'INVALID_JOB_PAYLOAD' }]);
          continue;
        }
        const allIds = [creatorAccountId, ...memberAccountIds];
        const accRes = await this.pool.query<{ id: string; platform_user_id: string | null }>(
          'SELECT id, platform_user_id FROM accounts WHERE id = ANY($1::text[])',
          [allIds]
        );
        const pMap = new Map<string, string>();
        for (const r of accRes.rows) {
          if (r.platform_user_id) pMap.set(r.id, r.platform_user_id);
        }
        void this.executeCreateGroupJob(job.id, creatorAccountId, memberAccountIds, pMap, job.group_id);
      } else if (job.type === 'leave_all' && job.group_id) {
        const gRes = await this.pool.query<{ id: string; gateway_group_id: string }>(
          'SELECT id, gateway_group_id FROM groups WHERE id = $1',
          [job.group_id]
        );
        if (gRes.rows[0]) {
          void this.executeLeaveAllJob(job.id, gRes.rows[0].id, gRes.rows[0].gateway_group_id);
        } else {
          await this.finishJob(job.id, job.group_id, []);
        }
      }
    }
  }

  public async listGroups(): Promise<GroupDto[]> {
    const groupsRes = await this.pool.query<{
      id: string;
      gateway_group_id: string;
      status: GroupStatus;
      creator_account_id: string;
      agent_enabled: boolean;
      auto_kick_enabled: boolean;
    }>(
      `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
       FROM groups ORDER BY created_at DESC`
    );

    if (groupsRes.rows.length === 0) return [];
    const groupIds = groupsRes.rows.map((g) => g.id);

    // Batched hydration (4 constant queries instead of 1 + 3N queries)
    const [membersRes, activeAgentsRes, activeSeqsRes] = await Promise.all([
      this.pool.query<{
        group_id: string;
        account_id: string;
        platform_user_id: string;
        role: GroupMemberRole;
      }>(
        `SELECT group_id, account_id, platform_user_id, role
         FROM group_members
         WHERE group_id = ANY($1::uuid[])
         ORDER BY CASE role WHEN 'creator' THEN 0 WHEN 'admin' THEN 1 ELSE 2 END, account_id ASC`,
        [groupIds]
      ),
      this.pool.query<{ group_id: string; id: string }>(
        "SELECT group_id, id FROM agent_runs WHERE group_id = ANY($1::uuid[]) AND status = 'running'",
        [groupIds]
      ),
      this.pool.query<{ group_id: string; id: string }>(
        "SELECT group_id, id FROM sequence_runs WHERE group_id = ANY($1::uuid[]) AND status = 'running'",
        [groupIds]
      ),
    ]);

    const membersByGroup = new Map<string, GroupDto['members']>();
    for (const m of membersRes.rows) {
      const list = membersByGroup.get(m.group_id) || [];
      list.push({ accountId: m.account_id, platformUserId: m.platform_user_id, role: m.role });
      membersByGroup.set(m.group_id, list);
    }
    const agentByGroup = new Map(activeAgentsRes.rows.map((r) => [r.group_id, r.id]));
    const seqByGroup = new Map(activeSeqsRes.rows.map((r) => [r.group_id, r.id]));

    return groupsRes.rows.map((g) => ({
      id: g.id,
      gatewayGroupId: g.gateway_group_id,
      status: g.status,
      creatorAccountId: g.creator_account_id,
      agentEnabled: g.agent_enabled,
      autoKickEnabled: g.auto_kick_enabled,
      members: membersByGroup.get(g.id) || [],
      activeSequenceRunId: seqByGroup.get(g.id) ?? null,
      activeAgentRunId: agentByGroup.get(g.id) ?? null,
    }));
  }

  public async getGroup(groupId: string): Promise<GroupDto> {
    const res = await this.pool.query<{
      id: string;
      gateway_group_id: string;
      status: GroupStatus;
      creator_account_id: string;
      agent_enabled: boolean;
      auto_kick_enabled: boolean;
    }>(
      `SELECT id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled
       FROM groups WHERE id = $1`,
      [groupId]
    );
    const g = res.rows[0];
    if (!g) {
      throw new ApiError(404, 'GROUP_NOT_FOUND', `Group ${groupId} not found`);
    }
    return this.hydrateGroup(g);
  }

  private async hydrateGroup(g: {
    id: string;
    gateway_group_id: string;
    status: GroupStatus;
    creator_account_id: string;
    agent_enabled: boolean;
    auto_kick_enabled: boolean;
  }): Promise<GroupDto> {
    const [membersRes, activeAgentRes, activeSeqRes] = await Promise.all([
      this.pool.query<{
        account_id: string;
        platform_user_id: string;
        role: GroupMemberRole;
      }>(
        `SELECT account_id, platform_user_id, role
         FROM group_members
         WHERE group_id = $1
         ORDER BY CASE role WHEN 'creator' THEN 0 WHEN 'admin' THEN 1 ELSE 2 END, account_id ASC`,
        [g.id]
      ),
      this.pool.query<{ id: string }>(
        "SELECT id FROM agent_runs WHERE group_id = $1 AND status = 'running' LIMIT 1",
        [g.id]
      ),
      this.pool.query<{ id: string }>(
        "SELECT id FROM sequence_runs WHERE group_id = $1 AND status = 'running' LIMIT 1",
        [g.id]
      ),
    ]);

    return {
      id: g.id,
      gatewayGroupId: g.gateway_group_id,
      status: g.status,
      creatorAccountId: g.creator_account_id,
      agentEnabled: g.agent_enabled,
      autoKickEnabled: g.auto_kick_enabled,
      members: membersRes.rows.map((m) => ({
        accountId: m.account_id,
        platformUserId: m.platform_user_id,
        role: m.role,
      })),
      activeSequenceRunId: activeSeqRes.rows[0]?.id ?? null,
      activeAgentRunId: activeAgentRes.rows[0]?.id ?? null,
    };
  }

  public async patchGroup(
    groupId: string,
    patch: { agentEnabled?: boolean; autoKickEnabled?: boolean }
  ): Promise<GroupDto> {
    const existing = await this.getGroup(groupId);
    const nextAgentEnabled =
      typeof patch.agentEnabled === 'boolean' ? patch.agentEnabled : existing.agentEnabled;
    const nextAutoKickEnabled =
      typeof patch.autoKickEnabled === 'boolean' ? patch.autoKickEnabled : existing.autoKickEnabled;

    await withTransaction(this.pool, async (client) => {
      await client.query(
        `UPDATE groups
         SET agent_enabled = $2, auto_kick_enabled = $3, updated_at = NOW()
         WHERE id = $1`,
        [groupId, nextAgentEnabled, nextAutoKickEnabled]
      );

      // A5.10: Turning off agentEnabled cancels running agent run after its current step
      if (existing.agentEnabled && !nextAgentEnabled) {
        await client.query(
          `UPDATE agent_runs
           SET cancel_requested = TRUE, updated_at = NOW()
           WHERE group_id = $1 AND status = 'running'`,
          [groupId]
        );
      }
    });

    return this.getGroup(groupId);
  }

  public async getJob(jobId: string): Promise<JobDto> {
    const res = await this.pool.query<{
      id: string;
      type: 'create_group' | 'leave_all';
      group_id: string | null;
      status: JobStatus;
      errors: Array<{ step: string; code: string }>;
    }>('SELECT id, type, group_id, status, errors FROM jobs WHERE id = $1', [jobId]);
    const row = res.rows[0];
    if (!row) {
      throw new ApiError(404, 'JOB_NOT_FOUND', `Job ${jobId} not found`);
    }
    return {
      id: row.id,
      type: row.type,
      groupId: row.group_id,
      status: row.status,
      errors: Array.isArray(row.errors) ? row.errors : [],
    };
  }

  /**
   * POST /api/groups { creatorAccountId, memberAccountIds[] } -> 202 { jobId }
   */
  public async startCreateGroupJob(
    creatorAccountId: unknown,
    memberAccountIds: unknown
  ): Promise<{ jobId: string }> {
    if (typeof creatorAccountId !== 'string' || !creatorAccountId.trim()) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'creatorAccountId is required');
    }
    if (!Array.isArray(memberAccountIds) || memberAccountIds.length === 0) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'memberAccountIds must be a non-empty array');
    }
    const members = memberAccountIds.map((m) => (typeof m === 'string' ? m.trim() : ''));
    if (members.some((m) => !m)) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'memberAccountIds must contain non-empty strings');
    }
    if (members.includes(creatorAccountId)) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'memberAccountIds must not include creatorAccountId');
    }
    if (new Set(members).size !== members.length) {
      throw new ApiError(400, 'VALIDATION_ERROR', 'memberAccountIds must not contain duplicates');
    }

    const allAccountIds = [creatorAccountId, ...members];
    const accRes = await this.pool.query<{
      id: string;
      status: string;
      platform_user_id: string | null;
    }>('SELECT id, status, platform_user_id FROM accounts WHERE id = ANY($1::text[])', [
      allAccountIds,
    ]);

    const accMap = new Map(accRes.rows.map((r) => [r.id, r]));
    for (const accId of allAccountIds) {
      const acc = accMap.get(accId);
      if (!acc || acc.status !== 'online' || !acc.platform_user_id) {
        throw new ApiError(
          422,
          'ACCOUNT_NOT_ONLINE',
          `Account ${accId} must be online before creating a group`,
          { accountId: accId }
        );
      }
    }

    const jobId = crypto.randomUUID();
    await this.pool.query(
      `INSERT INTO jobs (id, type, status, errors, payload)
       VALUES ($1, 'create_group', 'running', '[]'::jsonb, $2::jsonb)`,
      [jobId, JSON.stringify({ creatorAccountId, memberAccountIds: members })]
    );

    void this.executeCreateGroupJob(
      jobId,
      creatorAccountId,
      members,
      new Map(accRes.rows.map((r) => [r.id, r.platform_user_id!]))
    );

    return { jobId };
  }

  private async executeCreateGroupJob(
    jobId: string,
    creatorAccountId: string,
    memberAccountIds: string[],
    platformUserIds: Map<string, string>,
    existingGroupId: string | null = null
  ): Promise<void> {
    const errors: Array<{ step: string; code: string }> = [];
    let groupId: string | null = existingGroupId;
    let gatewayGroupId: string | null = null;

    try {
      // 1. Create group on gateway (or reuse existing group if resuming after restart)
      if (groupId) {
        const gRes = await this.pool.query<{ gateway_group_id: string }>(
          'SELECT gateway_group_id FROM groups WHERE id = $1',
          [groupId]
        );
        gatewayGroupId = gRes.rows[0]?.gateway_group_id ?? null;
      }

      if (!gatewayGroupId) {
        try {
          const created = await this.gateway.createGroup(creatorAccountId);
          gatewayGroupId = created.groupId;
          groupId = crypto.randomUUID();
          const creatorPlatformId = platformUserIds.get(creatorAccountId)!;

          await withTransaction(this.pool, async (client) => {
            await client.query(
              `INSERT INTO groups (id, gateway_group_id, status, creator_account_id, agent_enabled, auto_kick_enabled)
               VALUES ($1, $2, 'active', $3, FALSE, FALSE)`,
              [groupId, gatewayGroupId, creatorAccountId]
            );
            await client.query(
              `INSERT INTO group_members (group_id, account_id, platform_user_id, role)
               VALUES ($1, $2, $3, 'creator')`,
              [groupId, creatorAccountId, creatorPlatformId]
            );
            await client.query('UPDATE jobs SET group_id = $2, updated_at = NOW() WHERE id = $1', [
              jobId,
              groupId,
            ]);
          });
        } catch (err) {
          const code = err instanceof GatewayHttpError ? err.code : 'CREATE_FAILED';
          errors.push({ step: 'create', code });
          await this.finishJob(jobId, groupId, errors);
          return;
        }
      }

      // 2. Request invite link
      let inviteLink: string;
      try {
        const inv = await this.gateway.createInvite(gatewayGroupId);
        inviteLink = inv.inviteLink;
        if (inv.readyAfterMs > 0) {
          await sleep(inv.readyAfterMs);
        }
      } catch (err) {
        const code = err instanceof GatewayHttpError ? err.code : 'INVITE_FAILED';
        errors.push({ step: 'invite', code });
        await this.finishJob(jobId, groupId, errors);
        return;
      }

      // 3. Join each member (handling INVITE_NOT_READY, INVITE_EXPIRED, ALREADY_MEMBER, 10s JOIN_TIMEOUT)
      const joinedAccounts = new Set<string>();
      for (const accId of memberAccountIds) {
        const platformUserId = platformUserIds.get(accId)!;
        let expiredRetried = false;
        let notReadyRetries = 0;

        while (true) {
          // Prepare waiter BEFORE calling join so we never miss a fast member_joined SSE!
          const waiter = this.waitForMemberJoined(
            groupId!,
            gatewayGroupId,
            accId,
            platformUserId,
            this.joinTimeoutMs
          );
          try {
            await this.gateway.joinGroup(gatewayGroupId, accId, inviteLink);
            // 202 accepted -> wait up to joinTimeoutMs (default 10s) for member_joined
            const joined = await waiter.promise;
            if (joined) {
              joinedAccounts.add(accId);
            } else {
              errors.push({ step: `join:${accId}`, code: 'JOIN_TIMEOUT' });
            }
            break;
          } catch (err) {
            // Immediately cancel waiter timers & listener on sync error/retry
            waiter.cancel();

            if (err instanceof GatewayHttpError) {
              if (err.code === 'ALREADY_MEMBER') {
                // B2: Treat ALREADY_MEMBER as success; ensure member row exists in DB
                await this.pool.query(
                  `INSERT INTO group_members (group_id, account_id, platform_user_id, role)
                   VALUES ($1, $2, $3, 'member')
                   ON CONFLICT (group_id, account_id) DO NOTHING`,
                  [groupId, accId, platformUserId]
                );
                joinedAccounts.add(accId);
                break;
              }
              if (err.code === 'INVITE_NOT_READY' && notReadyRetries < 5) {
                notReadyRetries++;
                const waitMs = Math.max(100, Number(err.body.readyAfterMs ?? 300));
                await sleep(waitMs);
                continue;
              }
              if (err.code === 'INVITE_EXPIRED' && !expiredRetried) {
                expiredRetried = true;
                try {
                  const newInv = await this.gateway.createInvite(gatewayGroupId);
                  inviteLink = newInv.inviteLink;
                  if (newInv.readyAfterMs > 0) {
                    await sleep(newInv.readyAfterMs);
                  }
                  continue;
                } catch (invErr) {
                  const code = invErr instanceof GatewayHttpError ? invErr.code : 'INVITE_FAILED';
                  errors.push({ step: 'invite', code });
                  break;
                }
              }
              errors.push({ step: `join:${accId}`, code: err.code });
              break;
            }
            errors.push({ step: `join:${accId}`, code: 'JOIN_FAILED' });
            break;
          }
        }
      }

      // 4. Promote memberAccountIds[0] to admin (at most 2 calls total to promote if NOT_MEMBER_YET)
      const adminAccId = memberAccountIds[0];
      if (joinedAccounts.has(adminAccId)) {
        let promoteAttempts = 0;
        let promoted = false;
        let lastPromoteCode = 'PROMOTE_FAILED';

        while (promoteAttempts < 2 && !promoted) {
          promoteAttempts++;
          try {
            await this.gateway.promoteMember(gatewayGroupId, creatorAccountId, adminAccId);
            await this.pool.query(
              `UPDATE group_members SET role = 'admin' WHERE group_id = $1 AND account_id = $2`,
              [groupId, adminAccId]
            );
            promoted = true;
          } catch (err) {
            if (err instanceof GatewayHttpError) {
              lastPromoteCode = err.code;
              if (err.code === 'NOT_MEMBER_YET' && promoteAttempts < 2) {
                await sleep(300);
                continue;
              }
            }
            break;
          }
        }
        if (!promoted) {
          errors.push({ step: 'promote', code: lastPromoteCode });
        }
      }
    } finally {
      await this.finishJob(jobId, groupId, errors);
    }
  }

  private waitForMemberJoined(
    groupId: string,
    gatewayGroupId: string,
    accountId: string,
    platformUserId: string,
    timeoutMs: number
  ): { promise: Promise<boolean>; cancel: () => void } {
    let doneFn: (ok: boolean) => void = () => {};

    const promise = new Promise<boolean>((resolve) => {
      let settled = false;
      let pollTimer: NodeJS.Timeout | null = null;
      let timeoutTimer: NodeJS.Timeout | null = null;

      const done = (ok: boolean) => {
        if (settled) return;
        settled = true;
        unsub();
        if (pollTimer) clearInterval(pollTimer);
        if (timeoutTimer) clearTimeout(timeoutTimer);
        resolve(ok);
      };
      doneFn = done;

      const unsub = this.sseConsumer.onMemberEvent((evt) => {
        if (
          evt.type === 'member_joined' &&
          evt.gatewayGroupId === gatewayGroupId &&
          evt.platformUserId === platformUserId
        ) {
          done(true);
        }
      });

      // Also poll DB periodically in case SSE already persisted before listener attached
      pollTimer = setInterval(async () => {
        try {
          const res = await this.pool.query(
            'SELECT 1 FROM group_members WHERE group_id = $1 AND account_id = $2',
            [groupId, accountId]
          );
          if (res.rows.length > 0) {
            done(true);
          }
        } catch {
          // ignore
        }
      }, 150);

      timeoutTimer = setTimeout(() => {
        done(false);
      }, timeoutMs);
    });

    return {
      promise,
      cancel: () => doneFn(false),
    };
  }

  /**
   * POST /api/groups/:id/leave-all -> 202 { jobId } (B2)
   */
  public async startLeaveAllJob(groupId: string): Promise<{ jobId: string }> {
    const group = await this.getGroup(groupId);
    const jobId = crypto.randomUUID();

    await this.pool.query(
      `INSERT INTO jobs (id, type, group_id, status, errors, payload)
       VALUES ($1, 'leave_all', $2, 'running', '[]'::jsonb, '{}'::jsonb)`,
      [jobId, group.id]
    );

    void this.executeLeaveAllJob(jobId, group.id, group.gatewayGroupId);
    return { jobId };
  }

  private async executeLeaveAllJob(
    jobId: string,
    groupId: string,
    gatewayGroupId: string
  ): Promise<void> {
    const errors: Array<{ step: string; code: string }> = [];

    try {
      const memRes = await this.pool.query<{
        account_id: string;
        platform_user_id: string;
        role: GroupMemberRole;
      }>(
        `SELECT account_id, platform_user_id, role
         FROM group_members
         WHERE group_id = $1
         ORDER BY CASE role WHEN 'member' THEN 0 WHEN 'admin' THEN 1 ELSE 2 END, account_id ASC`,
        [groupId]
      );

      const nonCreators = memRes.rows.filter((m) => m.role !== 'creator');
      const creator = memRes.rows.find((m) => m.role === 'creator');

      // 1. Leave all non-creator service accounts first
      for (const member of nonCreators) {
        try {
          await this.gateway.leaveGroup(gatewayGroupId, member.account_id);
          await this.pool.query(
            'DELETE FROM group_members WHERE group_id = $1 AND account_id = $2',
            [groupId, member.account_id]
          );
        } catch (err) {
          const code = err instanceof GatewayHttpError ? err.code : 'LEAVE_FAILED';
          errors.push({ step: `leave:${member.account_id}`, code });
        }
      }

      // 2. If any non-creator failed to leave, do NOT leave the creator!
      if (errors.length === 0 && creator) {
        try {
          await this.gateway.leaveGroup(gatewayGroupId, creator.account_id);
          await withTransaction(this.pool, async (client) => {
            await client.query(
              'DELETE FROM group_members WHERE group_id = $1 AND account_id = $2',
              [groupId, creator.account_id]
            );
            await client.query(
              `UPDATE groups SET status = 'left', updated_at = NOW() WHERE id = $1`,
              [groupId]
            );
            await client.query(
              `UPDATE sequence_runs SET status = 'stopped', finished_at = NOW(), updated_at = NOW()
               WHERE group_id = $1 AND status = 'running'`,
              [groupId]
            );
            await client.query(
              `UPDATE agent_runs SET cancel_requested = TRUE, updated_at = NOW()
               WHERE group_id = $1 AND status = 'running'`,
              [groupId]
            );
          });
        } catch (err) {
          const code = err instanceof GatewayHttpError ? err.code : 'LEAVE_FAILED';
          errors.push({ step: `leave:${creator.account_id}`, code });
        }
      } else if (errors.length === 0 && !creator) {
        await this.pool.query(
          `UPDATE groups SET status = 'left', updated_at = NOW() WHERE id = $1`,
          [groupId]
        );
      }

      // 3. Reconcile our group_members table with gateway's GET /groups/:gid/members (B2)
      try {
        const gwMembers = await this.gateway.getGroupMembers(gatewayGroupId);
        const gwSet = new Set(gwMembers.map((m) => m.platformUserId));
        const dbMembers = await this.pool.query<{ account_id: string; platform_user_id: string }>(
          'SELECT account_id, platform_user_id FROM group_members WHERE group_id = $1',
          [groupId]
        );
        for (const m of dbMembers.rows) {
          if (!gwSet.has(m.platform_user_id)) {
            await this.pool.query(
              'DELETE FROM group_members WHERE group_id = $1 AND account_id = $2',
              [groupId, m.account_id]
            );
          }
        }
      } catch {
        // Ignore if gateway member sync fails transiently
      }
    } finally {
      await this.finishJob(jobId, groupId, errors);
    }
  }

  private async finishJob(
    jobId: string,
    groupId: string | null,
    errors: Array<{ step: string; code: string }>
  ): Promise<void> {
    const status: JobStatus = errors.length > 0 ? 'failed' : 'finished';
    await this.pool.query(
      `UPDATE jobs
       SET status = $2, group_id = COALESCE($3, group_id), errors = $4::jsonb, updated_at = NOW()
       WHERE id = $1`,
      [jobId, status, groupId, JSON.stringify(errors)]
    );
  }
}
