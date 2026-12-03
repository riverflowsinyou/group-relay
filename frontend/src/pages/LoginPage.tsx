import React, { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { useAuth } from '../auth/AuthContext';
import { ApiClientError } from '../api/client';

export const LoginPage: React.FC = () => {
  const { login } = useAuth();
  const navigate = useNavigate();
  const [username, setUsername] = useState('admin');
  const [password, setPassword] = useState('admin');
  const [error, setError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);
    setSubmitting(true);
    try {
      await login(username.trim(), password);
      navigate('/accounts', { replace: true });
    } catch (err) {
      if (err instanceof ApiClientError) {
        setError(`${err.code}: ${err.message}`);
      } else {
        setError('登录失败');
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div className="login-box card">
      <h2>Group Relay 控制台登录</h2>
      <p className="muted">预置账号：admin / admin（全权限）、viewer / viewer（只读）</p>
      {error && <div className="alert error">{error}</div>}
      <form onSubmit={handleSubmit} style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
        <label>
          用户名
          <input
            name="username"
            data-testid="login-username"
            value={username}
            onChange={(e) => setUsername(e.target.value)}
            style={{ width: '100%', marginTop: 4 }}
            required
          />
        </label>
        <label>
          密码
          <input
            name="password"
            type="password"
            data-testid="login-password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            style={{ width: '100%', marginTop: 4 }}
            required
          />
        </label>
        <button className="primary" type="submit" disabled={submitting} data-testid="login-submit">
          {submitting ? '登录中...' : '登录'}
        </button>
      </form>
    </div>
  );
};
