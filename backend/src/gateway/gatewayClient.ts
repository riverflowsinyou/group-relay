export class GatewayHttpError extends Error {
  public readonly status: number;
  public readonly code: string;
  public readonly body: Record<string, unknown>;

  constructor(status: number, code: string, message: string, body: Record<string, unknown> = {}) {
    super(message);
    this.status = status;
    this.code = code;
    this.body = body;
  }
}

export class GatewayClient {
  constructor(private readonly baseUrl: string) {}

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    timeoutMs = 10000
  ): Promise<T> {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: controller.signal,
      });
      const text = await resp.text();
      let parsed: Record<string, unknown> = {};
      if (text) {
        try {
          parsed = JSON.parse(text) as Record<string, unknown>;
        } catch {
          parsed = { raw: text };
        }
      }
      if (!resp.ok) {
        const code =
          typeof parsed.code === 'string'
            ? parsed.code
            : resp.status === 504
              ? 'NETWORK_TIMEOUT'
              : resp.status === 503
                ? 'SERVICE_UNAVAILABLE'
                : `HTTP_${resp.status}`;
        const message =
          typeof parsed.message === 'string' ? parsed.message : `Gateway returned ${resp.status}`;
        throw new GatewayHttpError(resp.status, code, message, parsed);
      }
      return parsed as T;
    } catch (err) {
      if (err instanceof GatewayHttpError) throw err;
      if (err instanceof Error && err.name === 'AbortError') {
        throw new GatewayHttpError(504, 'NETWORK_TIMEOUT', 'Gateway HTTP request timed out');
      }
      throw new GatewayHttpError(
        503,
        'SERVICE_UNAVAILABLE',
        err instanceof Error ? err.message : 'Gateway network error'
      );
    } finally {
      clearTimeout(timer);
    }
  }

  public connectAccount(accountId: string): Promise<{ platformUserId: string }> {
    return this.request('POST', `/accounts/${encodeURIComponent(accountId)}/connect`);
  }

  public disconnectAccount(accountId: string): Promise<void> {
    return this.request('POST', `/accounts/${encodeURIComponent(accountId)}/disconnect`);
  }

  public createGroup(creatorAccountId: string): Promise<{ groupId: string }> {
    return this.request('POST', '/groups', { creatorAccountId });
  }

  public createInvite(groupId: string): Promise<{ inviteLink: string; readyAfterMs: number }> {
    return this.request('POST', `/groups/${encodeURIComponent(groupId)}/invite`);
  }

  public joinGroup(
    groupId: string,
    accountId: string,
    inviteLink: string
  ): Promise<{ accepted: boolean }> {
    return this.request('POST', `/groups/${encodeURIComponent(groupId)}/join`, {
      accountId,
      inviteLink,
    });
  }

  public promoteMember(
    groupId: string,
    byAccountId: string,
    accountId: string
  ): Promise<Record<string, unknown>> {
    return this.request('POST', `/groups/${encodeURIComponent(groupId)}/promote`, {
      byAccountId,
      accountId,
    });
  }

  public kickMember(
    groupId: string,
    byAccountId: string,
    targetPlatformUserId: string
  ): Promise<{ kicked: boolean }> {
    return this.request(
      'POST',
      `/groups/${encodeURIComponent(groupId)}/kick`,
      { byAccountId, targetPlatformUserId },
      8000
    );
  }

  public leaveGroup(groupId: string, accountId: string): Promise<Record<string, unknown>> {
    return this.request('POST', `/groups/${encodeURIComponent(groupId)}/leave`, { accountId });
  }

  public getGroupMembers(groupId: string): Promise<Array<{ platformUserId: string }>> {
    return this.request('GET', `/groups/${encodeURIComponent(groupId)}/members`);
  }

  public sendMessage(
    groupId: string,
    accountId: string,
    clientMsgId: string,
    text: string
  ): Promise<{ accepted: boolean }> {
    return this.request(
      'POST',
      `/groups/${encodeURIComponent(groupId)}/send`,
      { accountId, clientMsgId, text },
      6000
    );
  }

  public async getMessageByClientId(
    groupId: string,
    clientMsgId: string
  ): Promise<{ found: true; msgId: string; sentAt: string } | { found: false }> {
    try {
      const res = await this.request<{ msgId: string; sentAt: string }>(
        'GET',
        `/groups/${encodeURIComponent(groupId)}/messages/by-client-id/${encodeURIComponent(clientMsgId)}`,
        undefined,
        3000
      );
      return { found: true, msgId: res.msgId, sentAt: res.sentAt };
    } catch (err) {
      if (err instanceof GatewayHttpError && err.status === 404) {
        return { found: false };
      }
      throw err;
    }
  }

  public async downloadMedia(mediaUrl: string): Promise<{ buffer: Buffer; contentType: string }> {
    const fullUrl = /^https?:\/\//i.test(mediaUrl) ? mediaUrl : `${this.baseUrl}${mediaUrl}`;
    const resp = await fetch(fullUrl);
    if (!resp.ok) {
      throw new GatewayHttpError(resp.status, 'MEDIA_FETCH_FAILED', `Failed to fetch media: ${resp.status}`);
    }
    const arrayBuf = await resp.arrayBuffer();
    return {
      buffer: Buffer.from(arrayBuf),
      contentType: resp.headers.get('content-type') || 'application/octet-stream',
    };
  }
}
