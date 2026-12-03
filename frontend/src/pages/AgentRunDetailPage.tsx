import React, { useCallback, useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { api, ApiClientError, type AgentRunItem } from '../api/client';
import { wsClient } from '../api/wsClient';

export const AgentRunDetailPage: React.FC = () => {
  const { id } = useParams<{ id: string }>();
  const [run, setRun] = useState<AgentRunItem | null>(null);
  const [expandedRaw, setExpandedRaw] = useState<Record<number, boolean>>({});
  const [error, setError] = useState<string | null>(null);

  const loadRun = useCallback(async () => {
    if (!id) return;
    try {
      const data = await api.getAgentRun(id);
      setRun(data);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载运行详情失败');
    }
  }, [id]);

  useEffect(() => {
    void loadRun();
    const unsub = wsClient.subscribe((frame) => {
      if (frame.type === 'agent_run' && frame.payload.runId === id) {
        void loadRun();
      }
    });
    return unsub;
  }, [id, loadRun]);

  if (!run) {
    return (
      <div className="card">
        {error ? <div className="alert error">{error}</div> : <p className="muted">加载中...</p>}
      </div>
    );
  }

  return (
    <div>
      <div className={`card ${run.status === 'blocked' ? 'blocked-highlight' : ''}`}>
        <div className="row" style={{ justifyContent: 'space-between' }}>
          <div>
            <h2 style={{ marginBottom: 4 }}>Agent 运行详情</h2>
            <div className="row">
              <span className="mono">{run.id}</span>
              <span className={`badge ${run.status}`} data-testid="agent-run-status">
                {run.status}
              </span>
              <span className="muted">
                endReason: <strong className="mono">{run.endReason || '-'}</strong>
              </span>
            </div>
          </div>
          <div className="row">
            <Link to={`/groups/${run.groupId}`}>返回群详情</Link>
            <button onClick={() => void loadRun()}>刷新</button>
          </div>
        </div>
        {run.summary && (
          <div style={{ marginTop: 10 }}>
            <strong>Summary：</strong> {run.summary}
          </div>
        )}
      </div>

      <div className="card">
        <h3>执行步骤 ({run.steps?.length ?? 0})</h3>
        <table data-testid="agent-steps-table">
          <thead>
            <tr>
              <th>#</th>
              <th>Kind</th>
              <th>工具名</th>
              <th>入参</th>
              <th>结果摘要</th>
              <th>审计结论</th>
              <th>错误码</th>
              <th>原始响应</th>
            </tr>
          </thead>
          <tbody>
            {(run.steps || []).map((step, idx) => (
              <React.Fragment key={idx}>
                <tr data-testid={`agent-step-row-${idx}`}>
                  <td>{idx + 1}</td>
                  <td>
                    <span className={`badge ${step.kind === 'protocol_error' ? 'failed' : step.kind === 'final' ? 'finished' : 'running'}`}>
                      {step.kind}
                    </span>
                  </td>
                  <td className="mono">{step.name || '-'}</td>
                  <td className="mono" style={{ maxWidth: 220, wordBreak: 'break-all' }}>
                    {step.input ? JSON.stringify(step.input) : '-'}
                  </td>
                  <td>{step.resultSummary || '-'}</td>
                  <td>
                    {step.auditVerdict ? (
                      <span className={`badge ${step.auditVerdict}`}>{step.auditVerdict}</span>
                    ) : (
                      '-'
                    )}
                  </td>
                  <td className="mono">
                    {step.isError && step.errorCode ? (
                      <span className="badge failed">{step.errorCode}</span>
                    ) : (
                      '-'
                    )}
                  </td>
                  <td>
                    {step.rawResponse ? (
                      <button
                        onClick={() =>
                          setExpandedRaw((prev) => ({ ...prev, [idx]: !prev[idx] }))
                        }
                      >
                        {expandedRaw[idx] ? '收起原始响应' : '查看原始响应体'}
                      </button>
                    ) : (
                      '-'
                    )}
                  </td>
                </tr>
                {(expandedRaw[idx] || step.kind === 'protocol_error') && step.rawResponse && (
                  <tr>
                    <td colSpan={8}>
                      <div className="muted">原始响应体 (rawResponse)：</div>
                      <pre className="code-box" data-testid={`step-raw-${idx}`}>
                        {step.rawResponse}
                      </pre>
                    </td>
                  </tr>
                )}
              </React.Fragment>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
};
