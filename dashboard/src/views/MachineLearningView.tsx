import { useState } from 'react';
import { ShieldCheck, Lock } from 'lucide-react';
import { useModelDetail, useModels, useModelVerification } from '../api/queries';
import {
  Badge,
  Card,
  KeyValueGrid,
  Pagination,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import { formatUtc, humanizeCode, shortDigest } from '../lib/format';

export function MachineLearningView() {
  const [statusFilter, setStatusFilter] = useState<string>('');
  const [offset, setOffset] = useState(0);
  const [selectedId, setSelectedId] = useState<string | null>(null);

  const models = useModels(statusFilter || undefined, 20, offset);
  const items = models.data?.data.items ?? [];
  const activeModelId = selectedId ?? items[0]?.model_id ?? null;

  const detail = useModelDetail(activeModelId);
  const verification = useModelVerification(activeModelId);

  const d = detail.data?.data;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded border border-accent/30 bg-accent/10 px-3.5 py-2 text-[11px] text-accent">
        <div className="flex items-center gap-2">
          <Lock className="h-3.5 w-3.5 shrink-0" />
          <span>
            NON-EXECUTING REGISTRY INSPECTION · Model binaries are NEVER deserialized or executed by this API.
          </span>
        </div>
        <Badge tone="warn">Holdout Withheld</Badge>
      </div>

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <Card
          title="Registered Models"
          subtitle="Metadata-only inspection from local ModelRegistry"
          className="xl:col-span-5"
          right={
            <select
              aria-label="Filter models by lifecycle status"
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value);
                setOffset(0);
                setSelectedId(null);
              }}
              className="rounded border border-border-strong bg-surface px-2 py-1 text-[11px] text-ink"
            >
              <option value="">All statuses</option>
              <option value="candidate">candidate</option>
              <option value="validated">validated</option>
              <option value="approved">approved</option>
              <option value="rejected">rejected</option>
              <option value="retired">retired</option>
            </select>
          }
        >
          <StatePanel
            loading={models.isLoading}
            error={models.error}
            empty={items.length === 0}
            emptyTitle="No registered models"
            emptyDetail="No matching model metadata records exist in the configured model registry."
            onRetry={() => void models.refetch()}
          >
            <div className="space-y-1.5">
              {items.map((m) => {
                const selected = m.model_id === activeModelId;
                return (
                  <button
                    key={m.model_id}
                    type="button"
                    onClick={() => setSelectedId(m.model_id)}
                    className={`w-full rounded border px-3 py-2 text-left transition ${
                      selected
                        ? 'border-accent/60 bg-accent/10'
                        : 'border-border bg-surface hover:bg-surface-hover'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="num text-xs font-semibold text-ink">
                        {m.selected_candidate ?? m.task}
                      </span>
                      <Badge tone={healthTone(m.lifecycle_status)}>{humanizeCode(m.lifecycle_status)}</Badge>
                    </div>
                    <div className="num mt-0.5 text-[10px] text-ink-muted">
                      {shortDigest(m.model_id, 20)} · label: {m.label_name}
                    </div>
                    <div className="mt-1 flex flex-wrap items-center gap-1.5">
                      <ScopeBadge scope={m.scope} />
                      <Badge tone="neutral">{m.task}</Badge>
                      <Badge tone="neutral">{m.selection_metric}</Badge>
                    </div>
                  </button>
                );
              })}
            </div>
            {models.data && (
              <Pagination
                offset={models.data.data.offset}
                limit={models.data.data.limit}
                nextOffset={models.data.data.next_offset}
                count={items.length}
                onChange={setOffset}
              />
            )}
          </StatePanel>
        </Card>

        <div className="space-y-4 xl:col-span-7">
          <Card
            title="Model Metadata, Provenance & Protection"
            subtitle={activeModelId ? `ID ${shortDigest(activeModelId, 24)}` : 'Select a registered model'}
            right={
              d ? (
                <div className="flex flex-wrap items-center gap-1.5">
                  <Badge tone="ok">Holdout Withheld: {String(d.holdout_withheld)}</Badge>
                  <Badge tone="accent">Deserialized: {String(d.artifact_deserialized)}</Badge>
                </div>
              ) : null
            }
          >
            <StatePanel
              loading={detail.isLoading}
              error={detail.error}
              empty={!activeModelId}
              emptyTitle="No model selected"
              emptyDetail="Select a registered model on the left to inspect its metadata."
              onRetry={() => void detail.refetch()}
            >
              {d && (
                <div className="space-y-4">
                  <KeyValueGrid
                    cols={3}
                    rows={[
                      { label: 'Lifecycle Status', value: humanizeCode(d.lifecycle_status) },
                      { label: 'Selected Candidate', value: d.selected_candidate ?? '—' },
                      { label: 'Task', value: humanizeCode(d.task) },
                      { label: 'Label / Horizon', value: `${d.label_name} (${d.horizon_sessions}s)` },
                      { label: 'Selection Metric', value: `${d.selection_metric} (${d.tie_break})` },
                      { label: 'Feature Schema', value: shortDigest(d.feature_schema_sha256) },
                      { label: 'Dataset ID', value: shortDigest(d.dataset_id) },
                      { label: 'Model SHA-256', value: shortDigest(d.model_sha256) },
                      { label: 'Available (Sim UTC)', value: formatUtc(d.simulated_available_at) },
                      { label: 'Python / Platform', value: `${d.python_version} · ${d.platform}` },
                      { label: 'Git Commit', value: shortDigest(d.source_identity.git_commit_sha) },
                      {
                        label: 'Dirty Tree',
                        value:
                          d.source_identity.working_tree_dirty === null
                            ? 'unknown'
                            : d.source_identity.working_tree_dirty
                              ? `YES (${d.source_identity.dirty_paths_count ?? 0})`
                              : 'NO',
                      },
                    ]}
                  />

                  <div className="rounded border border-border bg-surface p-3">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <div>
                        <p className="text-xs font-semibold text-ink">
                          Non-Executing Artifact Verification
                        </p>
                        <p className="text-[11px] text-ink-muted">
                          On-demand SHA-256, provenance & runtime check. Never runs pickle/joblib load.
                        </p>
                      </div>
                      <button
                        type="button"
                        onClick={() => void verification.refetch()}
                        disabled={verification.isFetching}
                        className="inline-flex items-center gap-1.5 rounded border border-accent/40 bg-accent/15 px-3 py-1.5 text-[11px] font-medium text-accent hover:bg-accent/25 disabled:opacity-50"
                      >
                        <ShieldCheck className="h-3.5 w-3.5" />
                        {verification.isFetching ? 'Verifying…' : 'Verify Checksums'}
                      </button>
                    </div>
                    {verification.error && (
                      <div className="mt-2">
                        <StatePanel error={verification.error} />
                      </div>
                    )}
                    {verification.data && (
                      <div className="mt-3 space-y-2 border-t border-border pt-2.5 text-[11px]">
                        <div className="flex flex-wrap items-center gap-1.5">
                          <Badge tone={verification.data.data.verified ? 'ok' : 'crit'}>
                            {verification.data.data.status}
                          </Badge>
                          <Badge tone={verification.data.data.checksum_valid ? 'ok' : 'crit'}>
                            checksum: {verification.data.data.checksum_valid ? 'ok' : 'fail'}
                          </Badge>
                          <Badge tone={verification.data.data.provenance_valid ? 'ok' : 'crit'}>
                            provenance: {verification.data.data.provenance_valid ? 'ok' : 'fail'}
                          </Badge>
                          <Badge tone={verification.data.data.runtime_compatible ? 'ok' : 'warn'}>
                            runtime: {verification.data.data.runtime_compatible ? 'ok' : 'mismatch'}
                          </Badge>
                          <Badge tone="neutral">
                            deserialized: {String(verification.data.data.artifact_deserialized)}
                          </Badge>
                          <Badge tone="neutral">
                            execution_tested: {String(verification.data.data.execution_tested)}
                          </Badge>
                        </div>
                        {verification.data.data.issues.length > 0 && (
                          <ul className="list-disc pl-4 text-crit">
                            {verification.data.data.issues.map((issue) => (
                              <li key={issue}>{humanizeCode(issue)}</li>
                            ))}
                          </ul>
                        )}
                      </div>
                    )}
                  </div>

                  <div>
                    <p className="mb-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-muted">
                      Feature Columns ({d.feature_columns.length})
                    </p>
                    <div className="flex flex-wrap gap-1.5">
                      {d.feature_columns.map((col) => (
                        <code
                          key={col}
                          className="rounded border border-border bg-surface px-1.5 py-0.5 text-[11px] text-ink-secondary"
                        >
                          {col}
                        </code>
                      ))}
                    </div>
                  </div>
                </div>
              )}
            </StatePanel>
          </Card>

          {d && (
            <>
              <Card
                title="Validation & Test Evaluation"
                subtitle="Persisted synthetic evaluation metrics — holdout partition remains strictly excluded"
              >
                <div className="space-y-4">
                  <div className="overflow-x-auto">
                    <table className="w-full min-w-[480px] border-collapse text-left text-xs">
                      <thead>
                        <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                          <th className="py-1.5 pr-3">Candidate</th>
                          <th className="py-1.5 pr-3">Status</th>
                          <th className="py-1.5 pr-3">Rows</th>
                          <th className="py-1.5">Validation Metrics</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border/60">
                        {d.candidates.map((cand) => (
                          <tr key={cand.name} className="hover:bg-surface-hover">
                            <td className="num py-2 pr-3 font-medium text-ink">
                              {cand.name}
                              {cand.name === d.selected_candidate && (
                                <Badge tone="accent" className="ml-1.5">
                                  selected
                                </Badge>
                              )}
                            </td>
                            <td className="py-2 pr-3">
                              <Badge tone={healthTone(cand.status)}>{cand.status}</Badge>
                            </td>
                            <td className="num py-2 pr-3 text-ink-secondary">
                              {cand.validation?.rows ?? '—'}
                            </td>
                            <td className="py-2">
                              <div className="flex flex-wrap gap-2 text-[11px]">
                                {cand.validation
                                  ? Object.entries(cand.validation.metrics).map(([k, mv]) => (
                                      <span key={k} className="num rounded bg-surface px-1.5 py-0.5 text-ink-secondary">
                                        {k}:{' '}
                                        {mv.status === 'valid' && mv.value !== null && mv.value !== undefined
                                          ? mv.value.toFixed(4)
                                          : mv.status}
                                      </span>
                                    ))
                                  : cand.reason ?? '—'}
                              </div>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>

                  <div className="rounded border border-border bg-surface p-3">
                    <p className="text-[10px] font-semibold uppercase tracking-wider text-ink-muted">
                      Test Partition Evaluation
                    </p>
                    {d.test_evaluation ? (
                      <div className="mt-2 space-y-2">
                        <div className="flex flex-wrap gap-2 text-[11px]">
                          {Object.entries(d.test_evaluation.metrics).map(([k, mv]) => (
                            <span key={k} className="num rounded border border-border bg-panel px-2 py-1 text-ink">
                              <span className="text-ink-muted">{k}: </span>
                              {mv.status === 'valid' && mv.value !== null && mv.value !== undefined
                                ? mv.value.toFixed(4)
                                : mv.status}
                            </span>
                          ))}
                        </div>
                        <p className="text-[11px] text-ink-muted">
                          Rows: {d.test_evaluation.rows} · Classes: {d.test_evaluation.classes.join(', ')} ·
                          Support: [{d.test_evaluation.support.join(', ')}]
                        </p>
                      </div>
                    ) : (
                      <p className="mt-1 text-xs text-ink-muted">
                        Excluded: {humanizeCode(d.test_exclusion ?? 'not evaluated')}
                      </p>
                    )}
                  </div>
                </div>
              </Card>

              <Card title="Data Partitions & Lifecycle History">
                <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
                  <div className="overflow-x-auto">
                    <table className="w-full border-collapse text-left text-[11px]">
                      <thead>
                        <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                          <th className="py-1 pr-2">Partition</th>
                          <th className="py-1 pr-2">Eligible</th>
                          <th className="py-1">Rejected</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border/60">
                        {d.partitions.map((p) => (
                          <tr key={p.partition}>
                            <td className="num py-1.5 pr-2 font-medium text-ink">{p.partition}</td>
                            <td className="num py-1.5 pr-2 text-ink-secondary">{p.eligible_rows}</td>
                            <td className="num py-1.5 text-ink-muted">{p.missing_rejected}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  <div className="space-y-1.5">
                    {d.lifecycle_history.map((ev, i) => (
                      <div
                        key={`${ev.status}-${ev.at}-${i}`}
                        className="flex flex-wrap items-center justify-between gap-2 rounded border border-border bg-surface px-2.5 py-1.5 text-[11px]"
                      >
                        <div className="flex items-center gap-2">
                          <Badge tone={healthTone(ev.status)}>{ev.status}</Badge>
                          <span className="text-ink-secondary">{humanizeCode(ev.reason)}</span>
                        </div>
                        <span className="num text-[10px] text-ink-muted">{formatUtc(ev.at)}</span>
                      </div>
                    ))}
                  </div>
                </div>
              </Card>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
