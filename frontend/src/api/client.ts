import type {
  AccountStatus,
  AgentRunEndReason,
  AgentRunStatus,
  AgentStepKind,
  DeliveryStatus,
  GroupMemberRole,
  GroupStatus,
  JobStatus,
  SequenceAccountRole,
  SequenceRunStatus,
  SequenceStepStatus,
  UserRole,
} from '@group-relay/shared';

export class ApiClientError extends Error {
  public readonly status: number;
  public readonly code: string;
  public readonly requestId?: string;
  public readonly extra: Record<string, unknown>;

  constructor(
    status: number,
    code: string,
    message: string,
    requestId?: string,
    extra: Record<string, unknown> = {}
  ) {
    super(message);
    this.status = status;
    this.code = code;
    this.requestId = requestId;
    this.extra = extra;
  }
}

export interface AuthUser {
  id: string;
  username: string;
  role: UserRole;
}

export interface AccountItem {
  id: string;
  status: AccountStatus;
  platformUserId: string | null;
  rateLimitedUntil: string | null;
}

export interface GroupItem {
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

export interface MessageItem {
  msgId: string | null;
  clientMsgId: string | null;
  senderPlatformUserId: string;
  isOwn: boolean;
  text: string;
  sentAt: string;
  deliveryStatus: DeliveryStatus | null;
  failCode: string | null;
  localFilePath?: string | null;
}

export interface AgentRunStepItem {
  kind: AgentStepKind;
  toolUseId: string | null;
  name: string | null;
  input: Record<string, unknown> | null;
  resultSummary: string | null;
  isError: boolean;
  errorCode: string | null;
  auditVerdict: string | null;
  rawResponse: string | null;
}

export interface AgentRunItem {
  id: string;
  groupId: string;
  status: AgentRunStatus;
  endReason: AgentRunEndReason | null;
  summary: string | null;
  createdAt: string;
  finishedAt: string | null;
  steps?: AgentRunStepItem[];
}

export interface SequenceStepTemplate {
  index: number;
  accountRole: SequenceAccountRole;
  text: string;
  delaySeconds: number;
}

export interface SequenceTemplateItem {
  id: string;
  name: string;
  steps: SequenceStepTemplate[];
  createdAt: string;
}

export interface SequenceRunItem {
  id: string;
  groupId: string;
  sequenceId: string;
  status: SequenceRunStatus;
  currentStepIndex: number;
  steps: Array<{
    index: number;
    accountRole: SequenceAccountRole;
    text: string;
    status: SequenceStepStatus;
    scheduledAt: string | null;
    sentAt: string | null;
    clientMsgId: string | null;
    resolvedVars: Record<string, string>;
    varSources: Record<string, string>;
  }>;
}

export interface JobItem {
  id: string;
  type: 'create_group' | 'leave_all';
  groupId: string | null;
  status: JobStatus;
  errors: Array<{ step: string; code: string }>;
}

let currentAccessToken: string | null = null;
let onAuthTokenUpdated: ((token: string | null, user?: AuthUser | null) => void) | null = null;

// Single-flight refresh promise (B3: concurrent 401s trigger ONLY ONE /api/auth/refresh)
let inFlightRefresh: Promise<string | null> | null = null;

export function setAccessToken(token: string | null): void {
  currentAccessToken = token;
}

export function getAccessToken(): string | null {
  return currentAccessToken;
}

export function registerAuthCallbacks(
  cb: (token: string | null, user?: AuthUser | null) => void
): void {
  onAuthTokenUpdated = cb;
}

export async function refreshAccessToken(): Promise<string | null> {
  if (inFlightRefresh) {
    return inFlightRefresh;
  }
  inFlightRefresh = (async () => {
    try {
      const resp = await fetch('/api/auth/refresh', {
        method: 'POST',
        credentials: 'include',
      });
      if (!resp.ok) {
        currentAccessToken = null;
        onAuthTokenUpdated?.(null, null);
        return null;
      }
      const data = (await resp.json()) as { accessToken: string; user?: AuthUser };
      currentAccessToken = data.accessToken;
      onAuthTokenUpdated?.(data.accessToken, data.user);
      return data.accessToken;
    } catch {
      currentAccessToken = null;
      onAuthTokenUpdated?.(null, null);
      return null;
    } finally {
      inFlightRefresh = null;
    }
  })();

  return inFlightRefresh;
}

export async function apiRequest<T>(
  path: string,
  options: RequestInit & { skipAutoRefresh?: boolean } = {}
): Promise<T> {
  const { skipAutoRefresh, headers, ...rest } = options;

  const exec = async (token: string | null): Promise<Response> => {
    const hdrs = new Headers(headers);
    if (rest.body && !hdrs.has('Content-Type')) {
      hdrs.set('Content-Type', 'application/json');
    }
    if (token) {
      hdrs.set('Authorization', `Bearer ${token}`);
    }
    return fetch(path, {
      ...rest,
      headers: hdrs,
      credentials: 'include',
    });
  };

  let resp = await exec(currentAccessToken);

  // Automatic single-flight refresh on 401 (B3)
  if (
    resp.status === 401 &&
    !skipAutoRefresh &&
    !path.startsWith('/api/auth/login') &&
    !path.startsWith('/api/auth/refresh')
  ) {
    const newToken = await refreshAccessToken();
    if (newToken) {
      resp = await exec(newToken);
    }
  }

  const text = await resp.text();
  let json: Record<string, unknown> = {};
  if (text) {
    try {
      json = JSON.parse(text) as Record<string, unknown>;
    } catch {
      json = {};
    }
  }

  if (!resp.ok) {
    const errObj = (json.error as Record<string, unknown> | undefined) || {};
    throw new ApiClientError(
      resp.status,
      String(errObj.code || `HTTP_${resp.status}`),
      String(errObj.message || `Request failed with status ${resp.status}`),
      typeof errObj.requestId === 'string' ? errObj.requestId : undefined,
      errObj
    );
  }

  return json as unknown as T;
}

export const api = {
  login: (username: string, password: string) =>
    apiRequest<{ accessToken: string; user: AuthUser }>('/api/auth/login', {
      method: 'POST',
      body: JSON.stringify({ username, password }),
      skipAutoRefresh: true,
    }),

  logout: () =>
    apiRequest<{ ok: boolean }>('/api/auth/logout', {
      method: 'POST',
      skipAutoRefresh: true,
    }),

  listAccounts: () => apiRequest<AccountItem[]>('/api/accounts'),

  connectAccount: (id: string) =>
    apiRequest<{ status: AccountStatus; platformUserId: string }>(
      `/api/accounts/${encodeURIComponent(id)}/connect`,
      { method: 'POST' }
    ),

  transitionAccount: (id: string, to: AccountStatus, expectedFrom: AccountStatus) =>
    apiRequest<{ status: AccountStatus }>(`/api/accounts/${encodeURIComponent(id)}/transition`, {
      method: 'POST',
      body: JSON.stringify({ to, expectedFrom }),
    }),

  listGroups: () => apiRequest<GroupItem[]>('/api/groups'),

  getGroup: (id: string) => apiRequest<GroupItem>(`/api/groups/${encodeURIComponent(id)}`),

  createGroup: (creatorAccountId: string, memberAccountIds: string[]) =>
    apiRequest<{ jobId: string }>('/api/groups', {
      method: 'POST',
      body: JSON.stringify({ creatorAccountId, memberAccountIds }),
    }),

  patchGroup: (id: string, patch: { agentEnabled?: boolean; autoKickEnabled?: boolean }) =>
    apiRequest<GroupItem>(`/api/groups/${encodeURIComponent(id)}`, {
      method: 'PATCH',
      body: JSON.stringify(patch),
    }),

  sendMessage: (groupId: string, accountId: string, text: string) =>
    apiRequest<{ clientMsgId: string }>(`/api/groups/${encodeURIComponent(groupId)}/send`, {
      method: 'POST',
      body: JSON.stringify({ accountId, text }),
    }),

  leaveAll: (groupId: string) =>
    apiRequest<{ jobId: string }>(`/api/groups/${encodeURIComponent(groupId)}/leave-all`, {
      method: 'POST',
    }),

  getJob: (jobId: string) => apiRequest<JobItem>(`/api/jobs/${encodeURIComponent(jobId)}`),

  listMessages: (groupId: string, before?: string, limit = 50) => {
    const qs = new URLSearchParams();
    qs.set('limit', String(limit));
    if (before) qs.set('before', before);
    return apiRequest<{ items: MessageItem[]; nextCursor: string | null }>(
      `/api/groups/${encodeURIComponent(groupId)}/messages?${qs.toString()}`
    );
  },

  listGroupAgentRuns: (groupId: string) =>
    apiRequest<AgentRunItem[]>(`/api/groups/${encodeURIComponent(groupId)}/agent-runs`),

  getAgentRun: (runId: string) =>
    apiRequest<AgentRunItem>(`/api/agent-runs/${encodeURIComponent(runId)}`),

  listSequences: () => apiRequest<SequenceTemplateItem[]>('/api/sequences'),

  createSequence: (name: string, steps: SequenceStepTemplate[]) =>
    apiRequest<{ id: string }>('/api/sequences', {
      method: 'POST',
      body: JSON.stringify({ name, steps }),
    }),

  previewSequence: (
    sequenceId: string,
    vars: Record<string, string>,
    stepVars: Record<string, Record<string, string>>
  ) =>
    apiRequest<{
      steps: Array<{
        index: number;
        accountRole: SequenceAccountRole;
        templateText: string;
        resolvedText: string;
        delaySeconds: number;
        resolvedVars: Record<string, string>;
        varSources: Record<string, string>;
      }>;
    }>(`/api/sequences/${encodeURIComponent(sequenceId)}/preview`, {
      method: 'POST',
      body: JSON.stringify({ vars, stepVars }),
    }),

  startSequenceRun: (
    groupId: string,
    sequenceId: string,
    vars: Record<string, string>,
    stepVars: Record<string, Record<string, string>>
  ) =>
    apiRequest<{ runId: string }>(`/api/groups/${encodeURIComponent(groupId)}/sequence-runs`, {
      method: 'POST',
      body: JSON.stringify({ sequenceId, vars, stepVars }),
    }),

  listGroupSequenceRuns: (groupId: string) =>
    apiRequest<SequenceRunItem[]>(`/api/groups/${encodeURIComponent(groupId)}/sequence-runs`),

  getSequenceRun: (runId: string) =>
    apiRequest<SequenceRunItem>(`/api/sequence-runs/${encodeURIComponent(runId)}`),
};
