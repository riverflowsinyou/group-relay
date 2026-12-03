import React, { useEffect, useState } from 'react';
import { BrowserRouter, NavLink, Navigate, Route, Routes } from 'react-router-dom';
import { AuthProvider, useAuth } from './auth/AuthContext';
import { wsClient, type WsConnectionState } from './api/wsClient';
import { LoginPage } from './pages/LoginPage';
import { AccountsPage } from './pages/AccountsPage';
import { GroupsPage } from './pages/GroupsPage';
import { GroupDetailPage } from './pages/GroupDetailPage';
import { AgentRunDetailPage } from './pages/AgentRunDetailPage';
import { SequencesPage } from './pages/SequencesPage';

const AppShell: React.FC = () => {
  const { user, loading, logout } = useAuth();
  const [wsState, setWsState] = useState<WsConnectionState>('disconnected');
  const [alerts, setAlerts] = useState<Array<{ seq: number; text: string }>>([]);

  useEffect(() => {
    const unsubState = wsClient.subscribeState(setWsState);
    const unsubEvents = wsClient.subscribe((frame) => {
      if (frame.type === 'inconsistency') {
        setAlerts((prev) => [
          { seq: frame.seq, text: `[数据不一致] ${String(frame.payload.message || '')}` },
          ...prev.slice(0, 4),
        ]);
      } else if (frame.type === 'account_terminal') {
        setAlerts((prev) => [
          {
            seq: frame.seq,
            text: `[账号终态] 账号 ${String(frame.payload.accountId)} 已进入 ${String(frame.payload.status)}`,
          },
          ...prev.slice(0, 4),
        ]);
      } else if (frame.type === 'agent_run' && frame.payload.status === 'blocked') {
        setAlerts((prev) => [
          {
            seq: frame.seq,
            text: `[Agent 受阻] Run ${String(frame.payload.runId)} 因审计失败已 blocked`,
          },
          ...prev.slice(0, 4),
        ]);
      }
    });
    return () => {
      unsubState();
      unsubEvents();
    };
  }, []);

  if (loading) {
    return <div className="container">初始化会话中...</div>;
  }

  if (!user) {
    return (
      <Routes>
        <Route path="/login" element={<LoginPage />} />
        <Route path="*" element={<Navigate to="/login" replace />} />
      </Routes>
    );
  }

  return (
    <>
      <header className="topbar">
        <div className="row" style={{ gap: 24 }}>
          <span className="brand-mark">
            <span className="brand-dot" />
            Group Relay Console
          </span>
          <nav>
            <NavLink to="/accounts">账号列表</NavLink>
            <NavLink to="/groups">群组与消息</NavLink>
            <NavLink to="/sequences">定时序列</NavLink>
            <a href="http://127.0.0.1:4004" target="_blank" rel="noreferrer">
              场景验证台 ↗
            </a>
          </nav>
        </div>
        <div className="row">
          <span className={`badge ${wsState === 'connected' ? 'online' : 'rate_limited'}`}>
            WS: {wsState}
          </span>
          <span>
            {user.username} ({user.role})
          </span>
          <button onClick={() => void logout()}>退出登录</button>
        </div>
      </header>

      <main className="container">
        {alerts.map((a) => (
          <div key={a.seq} className="alert warning row" style={{ justifyContent: 'space-between' }}>
            <span>{a.text}</span>
            <button onClick={() => setAlerts((prev) => prev.filter((x) => x.seq !== a.seq))}>
              忽略
            </button>
          </div>
        ))}

        <Routes>
          <Route path="/accounts" element={<AccountsPage />} />
          <Route path="/groups" element={<GroupsPage />} />
          <Route path="/groups/:id" element={<GroupDetailPage />} />
          <Route path="/agent-runs/:id" element={<AgentRunDetailPage />} />
          <Route path="/sequences" element={<SequencesPage />} />
          <Route path="*" element={<Navigate to="/accounts" replace />} />
        </Routes>
      </main>
    </>
  );
};

export const App: React.FC = () => (
  <BrowserRouter>
    <AuthProvider>
      <AppShell />
    </AuthProvider>
  </BrowserRouter>
);
