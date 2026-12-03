import React, { useCallback, useEffect, useState } from 'react';
import { isAllowedAccountTransition, type AccountStatus } from '@group-relay/shared';
import { api, ApiClientError, type AccountItem } from '../api/client';
import { wsClient } from '../api/wsClient';
import { useAuth } from '../auth/AuthContext';

export const AccountsPage: React.FC = () => {
  const { isAdmin } = useAuth();
  const [accounts, setAccounts] = useState<AccountItem[]>([]);
  const [loading, setLoading] = useState(true);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadAccounts = useCallback(async () => {
    try {
      const list = await api.listAccounts();
      setAccounts(list);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载账号失败');
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void loadAccounts();
    const unsub = wsClient.subscribe((frame) => {
      if (frame.type === 'account_status_changed' || frame.type === 'account_terminal') {
        void loadAccounts();
      }
    });
    return unsub;
  }, [loadAccounts]);

  const handleConnect = async (acc: AccountItem) => {
    setError(null);
    setBusyId(acc.id);
    try {
      await api.connectAccount(acc.id);
      await loadAccounts();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '连接失败');
    } finally {
      setBusyId(null);
    }
  };

  const handleTransition = async (acc: AccountItem, to: AccountStatus) => {
    setError(null);
    setBusyId(acc.id);
    try {
      await api.transitionAccount(acc.id, to, acc.status);
      await loadAccounts();
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '状态更新失败');
    } finally {
      setBusyId(null);
    }
  };

  return (
    <div className="card">
      <div className="row" style={{ justifyContent: 'space-between', marginBottom: 12 }}>
        <h2>服务账号列表</h2>
        <button onClick={() => void loadAccounts()}>刷新</button>
      </div>
      {error && <div className="alert error">{error}</div>}
      {loading ? (
        <p className="muted">加载中...</p>
      ) : (
        <table>
          <thead>
            <tr>
              <th>账号 ID</th>
              <th>状态</th>
              <th>平台用户 ID</th>
              <th>限流截止时间</th>
              {isAdmin && <th>操作</th>}
            </tr>
          </thead>
          <tbody>
            {accounts.map((acc) => {
              // Strictly follow A1 transition matrix:
              // "标记离线" -> disconnected (legal from online, rate_limited)
              // "重连" -> online via connect (legal from idle, disconnected)
              // "释放账号" -> idle (legal from online, disconnected)
              const canMarkOffline = isAllowedAccountTransition(acc.status, 'disconnected');
              const canReconnect = isAllowedAccountTransition(acc.status, 'online') && acc.status !== 'rate_limited';
              const canRelease = isAllowedAccountTransition(acc.status, 'idle');

              return (
                <tr key={acc.id} data-testid={`account-row-${acc.id}`}>
                  <td className="mono">{acc.id}</td>
                  <td>
                    <span className={`badge ${acc.status}`}>{acc.status}</span>
                  </td>
                  <td className="mono">{acc.platformUserId || '-'}</td>
                  <td className="mono">
                    {acc.rateLimitedUntil ? new Date(acc.rateLimitedUntil).toLocaleString() : '-'}
                  </td>
                  {isAdmin && (
                    <td>
                      <div className="row">
                        {canReconnect && (
                          <button
                            className="primary"
                            disabled={busyId === acc.id}
                            onClick={() => void handleConnect(acc)}
                          >
                            重连
                          </button>
                        )}
                        {canMarkOffline && (
                          <button
                            disabled={busyId === acc.id}
                            onClick={() => void handleTransition(acc, 'disconnected')}
                          >
                            标记离线
                          </button>
                        )}
                        {canRelease && (
                          <button
                            disabled={busyId === acc.id}
                            onClick={() => void handleTransition(acc, 'idle')}
                          >
                            释放账号
                          </button>
                        )}
                        {!canReconnect && !canMarkOffline && !canRelease && (
                          <span className="muted">不可操作（终态）</span>
                        )}
                      </div>
                    </td>
                  )}
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
    </div>
  );
};
