import React, { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, ApiClientError, type AccountItem, type GroupItem, type JobItem } from '../api/client';
import { wsClient } from '../api/wsClient';
import { useAuth } from '../auth/AuthContext';

export const GroupsPage: React.FC = () => {
  const { isAdmin } = useAuth();
  const [groups, setGroups] = useState<GroupItem[]>([]);
  const [accounts, setAccounts] = useState<AccountItem[]>([]);
  const [creatorId, setCreatorId] = useState('');
  const [selectedMembers, setSelectedMembers] = useState<string[]>([]);
  const [activeJob, setActiveJob] = useState<JobItem | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadData = useCallback(async () => {
    try {
      const [gList, aList] = await Promise.all([api.listGroups(), api.listAccounts()]);
      setGroups(gList);
      setAccounts(aList);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载群列表失败');
    }
  }, []);

  useEffect(() => {
    void loadData();
    const unsub = wsClient.subscribe((frame) => {
      if (
        frame.type === 'account_status_changed' ||
        frame.type === 'agent_run' ||
        frame.type === 'sequence_run'
      ) {
        void loadData();
      }
    });
    return unsub;
  }, [loadData]);

  const onlineAccounts = accounts.filter((a) => a.status === 'online');

  const toggleMember = (id: string) => {
    setSelectedMembers((prev) =>
      prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]
    );
  };

  const handleCreateGroup = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    try {
      const { jobId } = await api.createGroup(creatorId, selectedMembers);
      const poll = async () => {
        const job = await api.getJob(jobId);
        setActiveJob(job);
        if (job.status === 'running') {
          window.setTimeout(() => void poll(), 300);
        } else {
          await loadData();
        }
      };
      await poll();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '建群失败');
    }
  };

  return (
    <div>
      {isAdmin && (
        <div className="card">
          <h3>创建新群</h3>
          {error && <div className="alert error">{error}</div>}
          {activeJob && (
            <div className={`alert ${activeJob.status === 'failed' ? 'error' : 'info'}`}>
              建群任务 <span className="mono">{activeJob.id}</span>：{activeJob.status}
              {activeJob.errors.length > 0 && (
                <span> — 错误：{activeJob.errors.map((e) => `${e.step}:${e.code}`).join(', ')}</span>
              )}
            </div>
          )}
          <form onSubmit={handleCreateGroup} className="row">
            <label>
              群主（online）：
              <select
                value={creatorId}
                onChange={(e) => {
                  const val = e.target.value;
                  setCreatorId(val);
                  setSelectedMembers((prev) => prev.filter((m) => m !== val));
                }}
                style={{ marginLeft: 6 }}
                required
              >
                <option value="">-- 选择群主 --</option>
                {onlineAccounts.map((a) => (
                  <option key={a.id} value={a.id}>
                    {a.id} ({a.platformUserId})
                  </option>
                ))}
              </select>
            </label>

            <div className="row">
              <span>初始成员（第 1 位自动升为 admin）：</span>
              {onlineAccounts
                .filter((a) => a.id !== creatorId)
                .map((a) => (
                  <label key={a.id} style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                    <input
                      type="checkbox"
                      checked={selectedMembers.includes(a.id)}
                      onChange={() => toggleMember(a.id)}
                    />
                    {a.id}
                  </label>
                ))}
            </div>

            <button
              className="primary"
              type="submit"
              disabled={!creatorId || selectedMembers.length === 0}
            >
              建群
            </button>
          </form>
        </div>
      )}

      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between', marginBottom: 12 }}>
          <h2>群组列表</h2>
          <button onClick={() => void loadData()}>刷新</button>
        </div>
        <table>
          <thead>
            <tr>
              <th>群 ID</th>
              <th>网关群 ID</th>
              <th>状态</th>
              <th>成员数</th>
              <th>Agent / AutoKick</th>
              <th>活跃运行</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody>
            {groups.length === 0 ? (
              <tr>
                <td colSpan={7} className="muted">
                  暂无群组
                </td>
              </tr>
            ) : (
              groups.map((g) => (
                <tr key={g.id} data-testid={`group-row-${g.id}`}>
                  <td className="mono">{g.id.slice(0, 8)}...</td>
                  <td className="mono">{g.gatewayGroupId}</td>
                  <td>
                    <span className={`badge ${g.status}`}>{g.status}</span>
                  </td>
                  <td>{g.members.length}</td>
                  <td>
                    <span className={`badge ${g.agentEnabled ? 'online' : 'idle'}`}>
                      Agent: {g.agentEnabled ? 'ON' : 'OFF'}
                    </span>{' '}
                    <span className={`badge ${g.autoKickEnabled ? 'online' : 'idle'}`}>
                      Kick: {g.autoKickEnabled ? 'ON' : 'OFF'}
                    </span>
                  </td>
                  <td className="mono">
                    {g.activeAgentRunId && <div>Agent: {g.activeAgentRunId.slice(0, 8)}</div>}
                    {g.activeSequenceRunId && <div>Seq: {g.activeSequenceRunId.slice(0, 8)}</div>}
                    {!g.activeAgentRunId && !g.activeSequenceRunId && '-'}
                  </td>
                  <td>
                    <Link to={`/groups/${g.id}`} data-testid={`open-group-${g.id}`}>
                      进入群详情
                    </Link>
                  </td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
};
