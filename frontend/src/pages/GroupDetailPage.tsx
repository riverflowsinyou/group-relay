import React, { useCallback, useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import {
  api,
  ApiClientError,
  getAccessToken,
  type AgentRunItem,
  type GroupItem,
  type JobItem,
  type MessageItem,
} from '../api/client';
import { wsClient } from '../api/wsClient';
import { useAuth } from '../auth/AuthContext';

function messageKey(m: MessageItem): string {
  return m.clientMsgId || m.msgId || `${m.senderPlatformUserId}:${m.sentAt}:${m.text}`;
}

export const GroupDetailPage: React.FC = () => {
  const { id } = useParams<{ id: string }>();
  const { isAdmin } = useAuth();

  const [group, setGroup] = useState<GroupItem | null>(null);
  const [messages, setMessages] = useState<MessageItem[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [agentRuns, setAgentRuns] = useState<AgentRunItem[]>([]);
  const [sendAccountId, setSendAccountId] = useState('');
  const [sendText, setSendText] = useState('');
  const [leaveJob, setLeaveJob] = useState<JobItem | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadGroupAndRuns = useCallback(async () => {
    if (!id) return;
    try {
      const [g, runs] = await Promise.all([api.getGroup(id), api.listGroupAgentRuns(id)]);
      setGroup(g);
      setAgentRuns(runs);
      setSendAccountId((prev) =>
        prev && g.members.some((m) => m.accountId === prev)
          ? prev
          : g.members[0]?.accountId || ''
      );
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载群详情失败');
    }
  }, [id]);

  const loadLatestMessages = useCallback(async () => {
    if (!id) return;
    try {
      const res = await api.listMessages(id, undefined, 20);
      setMessages((prev) => {
        // Merge newest page with any previously loaded older messages without duplicates
        const map = new Map<string, MessageItem>();
        for (const m of prev) map.set(messageKey(m), m);
        for (const m of res.items) map.set(messageKey(m), m);
        return Array.from(map.values()).sort(
          (a, b) => new Date(b.sentAt).getTime() - new Date(a.sentAt).getTime()
        );
      });
      setNextCursor((prev) => prev ?? res.nextCursor);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载消息失败');
    }
  }, [id]);

  useEffect(() => {
    if (!id) return;
    setMessages([]);
    setNextCursor(null);
    void loadGroupAndRuns();
    void (async () => {
      try {
        const res = await api.listMessages(id, undefined, 20);
        setMessages(res.items);
        setNextCursor(res.nextCursor);
      } catch (err) {
        setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载消息失败');
      }
    })();

    const unsub = wsClient.subscribe((frame) => {
      if (frame.type === 'message' && frame.payload.groupId === id) {
        void loadLatestMessages();
      } else if (frame.type === 'agent_run' && frame.payload.groupId === id) {
        void loadGroupAndRuns();
      } else if (
        frame.type === 'account_terminal' ||
        frame.type === 'account_status_changed' ||
        (frame.type === 'sequence_run' && frame.payload.groupId === id)
      ) {
        void loadGroupAndRuns();
      }
    });

    return unsub;
  }, [id, loadGroupAndRuns, loadLatestMessages]);

  const handleLoadOlder = async () => {
    if (!id || !nextCursor || loadingOlder) return;
    setLoadingOlder(true);
    try {
      const res = await api.listMessages(id, nextCursor, 20);
      setMessages((prev) => {
        const map = new Map<string, MessageItem>();
        for (const m of prev) map.set(messageKey(m), m);
        for (const m of res.items) map.set(messageKey(m), m);
        return Array.from(map.values()).sort(
          (a, b) => new Date(b.sentAt).getTime() - new Date(a.sentAt).getTime()
        );
      });
      setNextCursor(res.nextCursor);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载更早消息失败');
    } finally {
      setLoadingOlder(false);
    }
  };

  const handleToggle = async (field: 'agentEnabled' | 'autoKickEnabled') => {
    if (!group) return;
    setError(null);
    try {
      const updated = await api.patchGroup(group.id, { [field]: !group[field] });
      setGroup(updated);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '更新配置失败');
    }
  };

  const handleSend = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!group || !sendAccountId || !sendText.trim()) return;
    setError(null);
    try {
      await api.sendMessage(group.id, sendAccountId, sendText.trim());
      setSendText('');
      await loadLatestMessages();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '发送失败');
    }
  };

  const handleLeaveAll = async () => {
    if (!group) return;
    setError(null);
    try {
      const { jobId } = await api.leaveAll(group.id);
      const poll = async () => {
        const job = await api.getJob(jobId);
        setLeaveJob(job);
        if (job.status === 'running') {
          window.setTimeout(() => void poll(), 300);
        } else {
          await loadGroupAndRuns();
        }
      };
      await poll();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '退群失败');
    }
  };

  if (!group) {
    return (
      <div className="card">
        {error ? <div className="alert error">{error}</div> : <p className="muted">加载群详情...</p>}
      </div>
    );
  }

  const hasBlockedRun = agentRuns.some((r) => r.status === 'blocked');

  return (
    <div>
      {error && <div className="alert error">{error}</div>}
      {hasBlockedRun && (
        <div className="alert warning" data-testid="blocked-run-banner">
          警告：该群存在处于 BLOCKED（审计受阻）状态的 Agent 运行，请立即点击下方运行详情排查！
        </div>
      )}
      {leaveJob && (
        <div className={`alert ${leaveJob.status === 'failed' ? 'error' : 'info'}`}>
          Leave-All 任务 <span className="mono">{leaveJob.id}</span>：{leaveJob.status}
          {leaveJob.errors.length > 0 && (
            <span> — 失败步骤：{leaveJob.errors.map((e) => `${e.step}:${e.code}`).join(', ')}</span>
          )}
        </div>
      )}

      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between' }}>
          <div>
            <h2 style={{ marginBottom: 4 }}>
              群详情 <span className="mono">{group.gatewayGroupId}</span>
            </h2>
            <div className="row">
              <span className={`badge ${group.status}`}>{group.status}</span>
              <span className="muted mono">ID: {group.id}</span>
              <span className="badge">Agent: {group.agentEnabled ? 'ON' : 'OFF'}</span>
              <span className="badge">AutoKick: {group.autoKickEnabled ? 'ON' : 'OFF'}</span>
            </div>
          </div>
          {isAdmin && (
            <div className="row">
              <button onClick={() => void handleToggle('agentEnabled')}>
                {group.agentEnabled ? '关闭 Agent' : '开启 Agent'}
              </button>
              <button onClick={() => void handleToggle('autoKickEnabled')}>
                {group.autoKickEnabled ? '关闭 AutoKick' : '开启 AutoKick'}
              </button>
              <button className="danger" onClick={() => void handleLeaveAll()}>
                全部退群 (leave-all)
              </button>
            </div>
          )}
        </div>
      </div>

      <div className="grid-2">
        {/* Left: Message Timeline */}
        <div className="card">
          <div className="row" style={{ justifyContent: 'space-between', marginBottom: 10 }}>
            <h3>消息时间线</h3>
            <div className="row">
              <button onClick={() => void loadLatestMessages()}>刷新</button>
              {nextCursor && (
                <button
                  onClick={() => void handleLoadOlder()}
                  disabled={loadingOlder}
                  data-testid="load-older-btn"
                >
                  {loadingOlder ? '加载中...' : '加载更早'}
                </button>
              )}
            </div>
          </div>

          <div className="timeline" data-testid="message-timeline">
            {messages.length === 0 ? (
              <p className="muted">暂无消息</p>
            ) : (
              [...messages].reverse().map((m) => (
                <div key={messageKey(m)} className={`msg-item ${m.isOwn ? 'own' : ''}`}>
                  <div className="row" style={{ justifyContent: 'space-between', marginBottom: 4 }}>
                    <span className="mono" style={{ fontWeight: 600 }}>
                      {m.senderPlatformUserId} {m.isOwn ? '(己方)' : '(外部)'}
                    </span>
                    <div className="row" style={{ gap: 6 }}>
                      {m.isOwn && m.deliveryStatus && (
                        <span className={`badge ${m.deliveryStatus}`} data-testid="msg-delivery-status">
                          {m.deliveryStatus}
                          {m.failCode ? ` (${m.failCode})` : ''}
                        </span>
                      )}
                      <span className="muted mono">{new Date(m.sentAt).toLocaleTimeString()}</span>
                    </div>
                  </div>
                  <div>{m.text}</div>
                  {m.localFilePath && (
                    <div className="muted mono" style={{ marginTop: 4 }}>
                      附件已保存：{m.localFilePath}{' '}
                      <button
                        type="button"
                        style={{ padding: '2px 6px', fontSize: 11, marginLeft: 6 }}
                        onClick={async () => {
                          const parts = m.localFilePath!.split(/[\\/]/);
                          const filename = parts[parts.length - 1];
                          const groupSeg = parts[parts.length - 2];
                          if (!filename || !groupSeg) return;
                          const resp = await fetch(
                            `/api/media/${encodeURIComponent(groupSeg)}/${encodeURIComponent(filename)}`,
                            {
                              headers: { Authorization: `Bearer ${getAccessToken() || ''}` },
                              credentials: 'include',
                            }
                          );
                          if (!resp.ok) return;
                          const blob = await resp.blob();
                          const url = URL.createObjectURL(blob);
                          window.open(url, '_blank');
                        }}
                      >
                        预览附件
                      </button>
                    </div>
                  )}
                </div>
              ))
            )}
          </div>

          {isAdmin && (
            <form onSubmit={handleSend} className="row" style={{ marginTop: 12 }}>
              <select
                value={sendAccountId}
                onChange={(e) => setSendAccountId(e.target.value)}
                required
              >
                <option value="">选择发送账号</option>
                {group.members.map((m) => (
                  <option key={m.accountId} value={m.accountId}>
                    {m.accountId} ({m.role})
                  </option>
                ))}
              </select>
              <input
                value={sendText}
                onChange={(e) => setSendText(e.target.value)}
                placeholder="输入消息内容..."
                style={{ flex: 1 }}
                required
              />
              <button className="primary" type="submit">
                发送消息
              </button>
            </form>
          )}
        </div>

        {/* Right: Members & Recent Agent Runs */}
        <div>
          <div className="card">
            <h3>群成员 ({group.members.length})</h3>
            <table>
              <thead>
                <tr>
                  <th>账号</th>
                  <th>平台 ID</th>
                  <th>角色</th>
                </tr>
              </thead>
              <tbody>
                {group.members.length === 0 ? (
                  <tr>
                    <td colSpan={3} className="muted">
                      无服务账号成员
                    </td>
                  </tr>
                ) : (
                  group.members.map((m) => (
                    <tr key={m.accountId}>
                      <td className="mono">{m.accountId}</td>
                      <td className="mono">{m.platformUserId}</td>
                      <td>
                        <span className="badge">{m.role}</span>
                      </td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>

          <div className="card">
            <h3>最近 Agent 运行</h3>
            {agentRuns.length === 0 ? (
              <p className="muted">暂无 Agent 运行记录</p>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                {agentRuns.map((run) => (
                  <div
                    key={run.id}
                    className={`msg-item ${run.status === 'blocked' ? 'blocked-highlight' : ''}`}
                    data-testid={`agent-run-card-${run.id}`}
                  >
                    <div className="row" style={{ justifyContent: 'space-between' }}>
                      <Link to={`/agent-runs/${run.id}`} className="mono" data-testid={`agent-run-link-${run.id}`}>
                        {run.id.slice(0, 8)}...
                      </Link>
                      <span className={`badge ${run.status}`}>{run.status}</span>
                    </div>
                    <div className="muted" style={{ marginTop: 4 }}>
                      endReason: <span className="mono">{run.endReason || '-'}</span>
                    </div>
                    {run.summary && <div style={{ marginTop: 4 }}>{run.summary}</div>}
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
};
