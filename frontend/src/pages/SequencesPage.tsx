import React, { useCallback, useEffect, useMemo, useState } from 'react';
import {
  api,
  ApiClientError,
  type GroupItem,
  type SequenceRunItem,
  type SequenceTemplateItem,
} from '../api/client';
import { wsClient } from '../api/wsClient';
import { useAuth } from '../auth/AuthContext';

interface PreviewStep {
  index: number;
  accountRole: string;
  templateText: string;
  resolvedText: string;
  delaySeconds: number;
  resolvedVars: Record<string, string>;
  varSources: Record<string, string>;
}

function extractPlaceholders(text: string): string[] {
  const keys = new Set<string>();
  const re = /\{([A-Za-z0-9_]+)\}/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(text)) !== null) keys.add(m[1]);
  return Array.from(keys);
}

export const SequencesPage: React.FC = () => {
  const { isAdmin } = useAuth();
  const [groups, setGroups] = useState<GroupItem[]>([]);
  const [sequences, setSequences] = useState<SequenceTemplateItem[]>([]);
  const [selectedGroupId, setSelectedGroupId] = useState('');
  const [selectedSeqId, setSelectedSeqId] = useState('');
  const [varsMap, setVarsMap] = useState<Record<string, string>>({});
  const [stepVarsMap, setStepVarsMap] = useState<Record<string, Record<string, string>>>({});
  const [previewSteps, setPreviewSteps] = useState<PreviewStep[] | null>(null);
  const [preflightError, setPreflightError] = useState<{
    code: string;
    message: string;
    stepIndex?: number;
    key?: string;
  } | null>(null);
  const [runs, setRuns] = useState<SequenceRunItem[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [showCreateForm, setShowCreateForm] = useState(false);
  const [newSeqName, setNewSeqName] = useState('');
  const [newSeqStepsJson, setNewSeqStepsJson] = useState(
    JSON.stringify(
      [
        { index: 1, accountRole: 'admin', text: '{event} 将于 {time} 开始', delaySeconds: 3 },
        { index: 2, accountRole: 'member', text: '资料已上传至 {location}', delaySeconds: 3 },
      ],
      null,
      2
    )
  );

  const loadBase = useCallback(async () => {
    try {
      const [gList, sList] = await Promise.all([api.listGroups(), api.listSequences()]);
      setGroups(gList);
      setSequences(sList);
      if (!selectedGroupId && gList.length > 0) setSelectedGroupId(gList[0].id);
      if (!selectedSeqId && sList.length > 0) setSelectedSeqId(sList[0].id);
    } catch (err) {
      setError(err instanceof ApiClientError ? `${err.code}: ${err.message}` : '加载数据失败');
    }
  }, [selectedGroupId, selectedSeqId]);

  const loadRuns = useCallback(async () => {
    if (!selectedGroupId) return;
    try {
      const list = await api.listGroupSequenceRuns(selectedGroupId);
      setRuns(list);
    } catch {
      // ignore
    }
  }, [selectedGroupId]);

  useEffect(() => {
    void loadBase();
  }, [loadBase]);

  useEffect(() => {
    void loadRuns();
    const unsub = wsClient.subscribe((frame) => {
      if (frame.type === 'sequence_run' && frame.payload.groupId === selectedGroupId) {
        void loadRuns();
      }
    });
    return unsub;
  }, [selectedGroupId, loadRuns]);

  const activeSequence = useMemo(
    () => sequences.find((s) => s.id === selectedSeqId) || null,
    [sequences, selectedSeqId]
  );

  const allKeys = useMemo(() => {
    if (!activeSequence) return [];
    const set = new Set<string>();
    for (const s of activeSequence.steps) {
      for (const k of extractPlaceholders(s.text)) set.add(k);
    }
    return Array.from(set);
  }, [activeSequence]);

  const handlePreflight = async () => {
    if (!selectedSeqId) return;
    setError(null);
    setPreflightError(null);
    try {
      const res = await api.previewSequence(selectedSeqId, varsMap, stepVarsMap);
      setPreviewSteps(res.steps);
    } catch (err) {
      if (err instanceof ApiClientError) {
        setPreflightError({
          code: err.code,
          message: err.message,
          stepIndex: typeof err.extra.stepIndex === 'number' ? err.extra.stepIndex : undefined,
          key: typeof err.extra.key === 'string' ? err.extra.key : undefined,
        });
      } else {
        setError('预检失败');
      }
    }
  };

  const handleConfirmStart = async () => {
    if (!selectedGroupId || !selectedSeqId) return;
    setError(null);
    setPreflightError(null);
    try {
      await api.startSequenceRun(selectedGroupId, selectedSeqId, varsMap, stepVarsMap);
      setPreviewSteps(null);
      await loadRuns();
    } catch (err) {
      setPreviewSteps(null);
      if (err instanceof ApiClientError) {
        if (err.code === 'UNRESOLVED_PLACEHOLDER') {
          setPreflightError({
            code: err.code,
            message: err.message,
            stepIndex: typeof err.extra.stepIndex === 'number' ? err.extra.stepIndex : undefined,
            key: typeof err.extra.key === 'string' ? err.extra.key : undefined,
          });
        } else {
          setError(`${err.code}: ${err.message}`);
        }
      } else {
        setError('启动序列失败');
      }
    }
  };

  return (
    <div>
      {error && <div className="alert error">{error}</div>}
      {preflightError && (
        <div className="alert error" data-testid="preflight-error">
          <strong>预检不通过 ({preflightError.code})</strong>：{preflightError.message}
          {preflightError.stepIndex !== undefined && (
            <span>
              {' '}
              — stepIndex: <strong className="mono">{preflightError.stepIndex}</strong>, key:{' '}
              <strong className="mono">{preflightError.key}</strong>
            </span>
          )}
        </div>
      )}

      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between', marginBottom: 12 }}>
          <h2 style={{ margin: 0 }}>定时序列运行</h2>
          {isAdmin && (
            <button onClick={() => setShowCreateForm((v) => !v)}>
              {showCreateForm ? '收起新建模板' : '+ 新建序列模板'}
            </button>
          )}
        </div>

        {isAdmin && showCreateForm && (
          <div className="card" style={{ background: '#f8fafc', marginBottom: 14 }}>
            <h4>新建序列模板 (POST /api/sequences)</h4>
            <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
              <input
                value={newSeqName}
                onChange={(e) => setNewSeqName(e.target.value)}
                placeholder="序列名称（例如：周会通知序列）"
              />
              <textarea
                rows={6}
                className="mono"
                value={newSeqStepsJson}
                onChange={(e) => setNewSeqStepsJson(e.target.value)}
              />
              <div>
                <button
                  className="primary"
                  onClick={async () => {
                    setError(null);
                    try {
                      const parsedSteps = JSON.parse(newSeqStepsJson);
                      const created = await api.createSequence(newSeqName, parsedSteps);
                      setShowCreateForm(false);
                      setNewSeqName('');
                      await loadBase();
                      setSelectedSeqId(created.id);
                    } catch (err) {
                      setError(
                        err instanceof ApiClientError
                          ? `${err.code}: ${err.message}`
                          : '步骤 JSON 格式错误或创建失败'
                      );
                    }
                  }}
                >
                  保存序列模板
                </button>
              </div>
            </div>
          </div>
        )}

        <div className="row" style={{ marginBottom: 14 }}>
          <label>
            目标群组：
            <select
              value={selectedGroupId}
              onChange={(e) => setSelectedGroupId(e.target.value)}
              style={{ marginLeft: 6 }}
            >
              <option value="">-- 选择群 --</option>
              {groups.map((g) => (
                <option key={g.id} value={g.id}>
                  {g.gatewayGroupId} ({g.status})
                </option>
              ))}
            </select>
          </label>

          <label>
            序列模板：
            <select
              value={selectedSeqId}
              onChange={(e) => {
                setSelectedSeqId(e.target.value);
                setVarsMap({});
                setStepVarsMap({});
                setPreflightError(null);
              }}
              style={{ marginLeft: 6 }}
            >
              <option value="">-- 选择序列 --</option>
              {sequences.map((s) => (
                <option key={s.id} value={s.id}>
                  {s.name} ({s.steps.length} 步)
                </option>
              ))}
            </select>
          </label>
        </div>

        {activeSequence && (
          <>
            <div style={{ marginBottom: 14 }}>
              <h4>默认变量 (vars)</h4>
              <div className="row">
                {allKeys.map((k) => (
                  <label key={k}>
                    <span className="mono">{k}</span>：
                    <input
                      value={varsMap[k] || ''}
                      onChange={(e) => setVarsMap((prev) => ({ ...prev, [k]: e.target.value }))}
                      placeholder={`输入 ${k}`}
                      style={{ marginLeft: 4 }}
                    />
                  </label>
                ))}
              </div>
            </div>

            <div style={{ marginBottom: 14 }}>
              <h4>按步覆盖变量 (stepVars，留空表示不修改)</h4>
              <table>
                <thead>
                  <tr>
                    <th>步骤</th>
                    <th>角色</th>
                    <th>延迟(s)</th>
                    <th>模板文本</th>
                    <th>stepVars 覆盖</th>
                  </tr>
                </thead>
                <tbody>
                  {activeSequence.steps.map((step) => (
                    <tr key={step.index}>
                      <td>#{step.index}</td>
                      <td>
                        <span className="badge">{step.accountRole}</span>
                      </td>
                      <td>{step.delaySeconds}</td>
                      <td>{step.text}</td>
                      <td>
                        <div className="row">
                          {allKeys.map((k) => (
                            <input
                              key={k}
                              style={{ width: 130 }}
                              placeholder={`${k} (不改)`}
                              value={stepVarsMap[String(step.index)]?.[k] || ''}
                              onChange={(e) => {
                                const val = e.target.value;
                                setStepVarsMap((prev) => ({
                                  ...prev,
                                  [String(step.index)]: {
                                    ...(prev[String(step.index)] || {}),
                                    [k]: val,
                                  },
                                }));
                              }}
                            />
                          ))}
                        </div>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            {isAdmin && (
              <div className="row">
                <button
                  className="primary"
                  disabled={!selectedGroupId || !selectedSeqId}
                  onClick={() => void handlePreflight()}
                  data-testid="sequence-preflight-btn"
                >
                  预检并预览
                </button>
              </div>
            )}
          </>
        )}
      </div>

      {/* Preflight Modal */}
      {previewSteps && (
        <div className="modal-backdrop">
          <div className="modal" data-testid="preflight-modal">
            <h3>序列预检结果</h3>
            <p className="muted">请确认每一步解析后的消息文本、变量最终取值与来源：</p>
            <table>
              <thead>
                <tr>
                  <th>步骤</th>
                  <th>解析后文本</th>
                  <th>变量取值与来源</th>
                </tr>
              </thead>
              <tbody>
                {previewSteps.map((s) => (
                  <tr key={s.index}>
                    <td>#{s.index}</td>
                    <td>{s.resolvedText}</td>
                    <td>
                      {Object.entries(s.resolvedVars).map(([k, v]) => (
                        <div key={k} className="mono">
                          {k} = &quot;{v}&quot; <span className="badge">{s.varSources[k]}</span>
                        </div>
                      ))}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
            <div className="row" style={{ justifyContent: 'flex-end', marginTop: 16 }}>
              <button onClick={() => setPreviewSteps(null)}>取消</button>
              <button
                className="primary"
                onClick={() => void handleConfirmStart()}
                data-testid="sequence-start-confirm-btn"
              >
                确认启动序列
              </button>
            </div>
          </div>
        </div>
      )}

      {/* Sequence Runs Progress */}
      <div className="card">
        <div className="row" style={{ justifyContent: 'space-between', marginBottom: 10 }}>
          <h3>序列运行记录</h3>
          <button onClick={() => void loadRuns()}>刷新</button>
        </div>
        {runs.length === 0 ? (
          <p className="muted">该群暂无序列运行记录</p>
        ) : (
          runs.map((run) => (
            <div key={run.id} className="card" style={{ background: '#f8fafc' }}>
              <div className="row" style={{ justifyContent: 'space-between', marginBottom: 8 }}>
                <span className="mono">Run {run.id}</span>
                <div className="row">
                  <span className={`badge ${run.status}`}>{run.status}</span>
                  <span className="muted">当前步: #{run.currentStepIndex}</span>
                </div>
              </div>
              <table>
                <thead>
                  <tr>
                    <th>步</th>
                    <th>状态</th>
                    <th>文本</th>
                    <th>计划时间</th>
                    <th>发出/跳过时间</th>
                    <th>变量来源</th>
                  </tr>
                </thead>
                <tbody>
                  {run.steps.map((s) => (
                    <tr key={s.index}>
                      <td>#{s.index}</td>
                      <td>
                        <span className={`badge ${s.status}`}>{s.status}</span>
                      </td>
                      <td>{s.text}</td>
                      <td className="mono">
                        {s.scheduledAt ? new Date(s.scheduledAt).toLocaleTimeString() : '-'}
                      </td>
                      <td className="mono">
                        {s.sentAt ? new Date(s.sentAt).toLocaleTimeString() : '-'}
                      </td>
                      <td className="mono">
                        {Object.entries(s.varSources)
                          .map(([k, src]) => `${k}:${src}`)
                          .join(', ')}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          ))
        )}
      </div>
    </div>
  );
};
