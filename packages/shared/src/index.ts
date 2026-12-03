export type AccountStatus =
  | 'idle'
  | 'online'
  | 'rate_limited'
  | 'disconnected'
  | 'suspended'
  | 'session_expired';

export const ALL_ACCOUNT_STATUSES: readonly AccountStatus[] = [
  'idle',
  'online',
  'rate_limited',
  'disconnected',
  'suspended',
  'session_expired',
] as const;

export const TERMINAL_ACCOUNT_STATUSES: ReadonlySet<AccountStatus> = new Set([
  'suspended',
  'session_expired',
]);

export const ACCOUNT_TRANSITIONS: Readonly<Record<AccountStatus, ReadonlySet<AccountStatus>>> = {
  idle: new Set<AccountStatus>(['online', 'suspended', 'session_expired']),
  online: new Set<AccountStatus>(['idle', 'rate_limited', 'disconnected', 'suspended', 'session_expired']),
  rate_limited: new Set<AccountStatus>(['online', 'disconnected', 'suspended', 'session_expired']),
  disconnected: new Set<AccountStatus>(['idle', 'online', 'suspended', 'session_expired']),
  suspended: new Set<AccountStatus>([]),
  session_expired: new Set<AccountStatus>([]),
};

export function isAllowedAccountTransition(from: AccountStatus, to: AccountStatus): boolean {
  return ACCOUNT_TRANSITIONS[from]?.has(to) ?? false;
}

export function isTerminalAccountStatus(status: AccountStatus): boolean {
  return TERMINAL_ACCOUNT_STATUSES.has(status);
}

export type GroupStatus = 'active' | 'unreachable' | 'left';
export type GroupMemberRole = 'creator' | 'admin' | 'member';
export type DeliveryStatus = 'queued' | 'accepted' | 'sent' | 'failed' | 'unknown' | 'cancelled';

export type JobStatus = 'running' | 'finished' | 'failed';

export type AgentRunStatus = 'running' | 'finished' | 'failed' | 'blocked' | 'cancelled';
export type AgentRunEndReason =
  | 'final'
  | 'budget_exhausted'
  | 'wall_clock'
  | 'protocol_errors'
  | 'audit_blocked'
  | 'cancelled';
export type AgentStepKind = 'tool_use' | 'final' | 'protocol_error';

export type SequenceRunStatus = 'running' | 'finished' | 'failed' | 'stopped';
export type SequenceStepStatus = 'pending' | 'accepted' | 'sent' | 'skipped' | 'failed';
export type SequenceAccountRole = 'admin' | 'member';

export type UserRole = 'admin' | 'viewer';

export interface AgentToolDefinition {
  name: string;
  description: string;
  input_schema: {
    type: 'object';
    properties: Record<string, { type: string; description?: string }>;
    required: string[];
    additionalProperties?: boolean;
  };
}

export const AGENT_TOOLS: readonly AgentToolDefinition[] = [
  {
    name: 'get_recent_messages',
    description: 'Fetch recent messages in the group ordered by sentAt ascending (max 50).',
    input_schema: {
      type: 'object',
      properties: {
        limit: {
          type: 'number',
          description: 'Number of recent messages to return (capped at 50).',
        },
      },
      required: ['limit'],
      additionalProperties: false,
    },
  },
  {
    name: 'send_message',
    description: 'Send a text message to the current group with an idempotency key.',
    input_schema: {
      type: 'object',
      properties: {
        text: {
          type: 'string',
          description: 'Message text to send to the group.',
        },
        idempotency_key: {
          type: 'string',
          description: 'Unique key per intended message within this run to guarantee idempotency.',
        },
      },
      required: ['text', 'idempotency_key'],
      additionalProperties: false,
    },
  },
  {
    name: 'kick_user',
    description: 'Remove a user from the current group when auto-kick policy is enabled.',
    input_schema: {
      type: 'object',
      properties: {
        platform_user_id: {
          type: 'string',
          description: 'Target platform user ID to kick.',
        },
        reason: {
          type: 'string',
          description: 'Reason for kicking the user.',
        },
      },
      required: ['platform_user_id', 'reason'],
      additionalProperties: false,
    },
  },
  {
    name: 'finish',
    description: 'Finish the current agent run with a brief summary.',
    input_schema: {
      type: 'object',
      properties: {
        summary: {
          type: 'string',
          description: 'Summary of actions taken during this run.',
        },
      },
      required: ['summary'],
      additionalProperties: false,
    },
  },
] as const;

export type AgentErrorCode =
  | 'UNKNOWN_TOOL'
  | 'INVALID_INPUT'
  | 'DUPLICATE_TOOL_USE_ID'
  | 'BAD_JSON'
  | 'TURN_TIMEOUT'
  | 'AUDIT_REJECTED'
  | 'POLICY_DENIED'
  | 'SEND_TIMEOUT'
  | 'SEND_FAILED'
  | 'NO_AVAILABLE_ACCOUNT'
  | 'GROUP_UNREACHABLE'
  | 'OWNER_LEFT'
  | 'NO_PERMISSION';

export interface WsEventFrame<T = unknown> {
  seq: number;
  type:
    | 'account_status_changed'
    | 'account_terminal'
    | 'inconsistency'
    | 'message'
    | 'agent_run'
    | 'sequence_run';
  payload: T;
}

export interface ApiErrorBody {
  error: {
    code: string;
    message: string;
    requestId: string;
    [key: string]: unknown;
  };
}
