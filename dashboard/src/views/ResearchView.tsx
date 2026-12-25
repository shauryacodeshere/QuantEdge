import { useState } from 'react';
import {
  useExperimentDetail,
  useExperimentPareto,
  useExperiments,
  useExperimentTrials,
  useWalkFolds,
  useWalkForwards,
  useWalkStability,
} from '../api/queries';
import { ParetoScatter } from '../components/Charts';
import {
  Badge,
  Card,
  KeyValueGrid,
  MetricResultCell,
  Pagination,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import { formatExactDecimal, humanizeCode, shortDigest, toChartNumber } from '../lib/format';

type ResearchTab = 'optimization' | 'walkforward';

export function ResearchView() {
  const [tab, setTab] = useState<ResearchTab>('optimization');
  const [expOffset, setExpOffset] = useState(0);
  const [selectedExpId, setSelectedExpId] = useState<string | null>(null);
  const [trialStatus, setTrialStatus] = useState('');
  const [trialOffset, setTrialOffset] = useState(0);
  const [paretoOffset, setParetoOffset] = useState(0);

  const [walkOffset, setWalkOffset] = useState(0);
  const [selectedWalkId, setSelectedWalkId] = useState<string | null>(null);
  const [foldStatus, setFoldStatus] = useState('');
  const [foldOffset, setFoldOffset] = useState(0);

  const exps = useExperiments(15, expOffset);
  const expItems = exps.data?.data.items ?? [];
  const activeExpId = selectedExpId ?? expItems[0]?.experiment_id ?? null;

  const expDetail = useExperimentDetail(activeExpId);
  const trials = useExperimentTrials(activeExpId, trialStatus || undefined, 20, trialOffset);
  const pareto = useExperimentPareto(activeExpId, 40, paretoOffset);

  const walks = useWalkForwards(15, walkOffset);
  const walkItems = walks.data?.data.items ?? [];
  const activeWalkId = selectedWalkId ?? walkItems[0]?.walk_id ?? null;

  const folds = useWalkFolds(activeWalkId, foldStatus || undefined, 20, foldOffset);
  const stability = useWalkStability(activeWalkId);

  const pData = pareto.data?.data;
  const xMetric = pData?.objectives[0]?.metric ?? '';
  const yMetric = pData?.objectives[1]?.metric ?? pData?.objectives[0]?.metric ?? '';
  const scatterPoints = (pData?.page.items ?? [])
    .map((entry) => {
      const x = toChartNumber(entry.objectives[xMetric]);
      const y = toChartNumber(entry.objectives[yMetric]);
      if (x === null || y === null) return null;
      return {
        id: entry.trial_id,
        x,
        y,
        rank: entry.front_rank,
        label: shortDigest(entry.trial_id, 10),
      };
    })
    .filter((pt): pt is NonNullable<typeof pt> => pt !== null);

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap gap-1.5 border-b border-border pb-2">
        <button
          type="button"
          onClick={() => setTab('optimization')}
          className={`rounded border px-3 py-1.5 text-xs font-medium ${
            tab === 'optimization'
              ? 'border-accent/50 bg-accent/15 text-accent'
              : 'border-border bg-panel text-ink-secondary hover:bg-surface-hover'
          }`}
        >
          Optimization Experiments
        </button>
        <button
          type="button"
          onClick={() => setTab('walkforward')}
          className={`rounded border px-3 py-1.5 text-xs font-medium ${
            tab === 'walkforward'
              ? 'border-accent/50 bg-accent/15 text-accent'
              : 'border-border bg-panel text-ink-secondary hover:bg-surface-hover'
          }`}
        >
          Walk-Forward Validation
        </button>
      </div>

      {tab === 'optimization' && (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
          <Card title="Experiments" className="xl:col-span-4">
            <StatePanel
              loading={exps.isLoading}
              error={exps.error}
              empty={expItems.length === 0}
              emptyTitle="No optimization experiments"
              emptyDetail="No experiment records exist in the configured experiment registry."
              onRetry={() => void exps.refetch()}
            >
              <div className="space-y-1.5">
                {expItems.map((exp) => (
                  <button
                    key={exp.experiment_id}
                    type="button"
                    onClick={() => {
                      setSelectedExpId(exp.experiment_id);
                      setTrialOffset(0);
                      setParetoOffset(0);
                    }}
                    className={`w-full rounded border px-2.5 py-2 text-left text-[11px] transition ${
                      exp.experiment_id === activeExpId
                        ? 'border-accent/60 bg-accent/10'
                        : 'border-border bg-surface hover:bg-surface-hover'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate font-semibold text-ink">{exp.name}</span>
                      <ScopeBadge scope={exp.scope} />
                    </div>
                    <div className="num mt-0.5 text-[10px] text-ink-muted">
                      {exp.algorithm} · {exp.dataset_id}@{exp.dataset_version}
                    </div>
                  </button>
                ))}
              </div>
              {exps.data && (
                <Pagination
                  offset={exps.data.data.offset}
                  limit={exps.data.data.limit}
                  nextOffset={exps.data.data.next_offset}
                  count={expItems.length}
                  onChange={setExpOffset}
                />
              )}
            </StatePanel>
          </Card>

          <div className="space-y-4 xl:col-span-8">
            <Card title="Experiment Configuration & Provenance">
              <StatePanel loading={expDetail.isLoading} error={expDetail.error} empty={!expDetail.data}>
                {expDetail.data && (
                  <KeyValueGrid
                    cols={3}
                    rows={[
                      { label: 'Algorithm', value: humanizeCode(expDetail.data.data.algorithm) },
                      { label: 'Run Mode', value: expDetail.data.data.run_mode },
                      { label: 'Max Trials', value: String(expDetail.data.data.max_trials) },
                      {
                        label: 'Objectives',
                        value: expDetail.data.data.objectives.map((o) => `${o.direction} ${o.metric}`).join(', '),
                      },
                      { label: 'Dataset SHA', value: shortDigest(expDetail.data.data.dataset_sha256) },
                      { label: 'Git Commit', value: shortDigest(expDetail.data.data.source_identity.git_commit_sha) },
                    ]}
                  />
                )}
              </StatePanel>
            </Card>

            <Card
              title="Pareto Front Visualization"
              subtitle={
                pData
                  ? `${pData.eligible_count} eligible · ${pData.excluded_count} excluded · multi-objective ranking`
                  : 'Select an experiment'
              }
            >
              <StatePanel loading={pareto.isLoading} error={pareto.error} empty={!pData}>
                {pData && (
                  <div className="space-y-3">
                    <ParetoScatter
                      points={scatterPoints}
                      xLabel={humanizeCode(xMetric)}
                      yLabel={humanizeCode(yMetric)}
                    />
                    <div className="overflow-x-auto">
                      <table className="w-full min-w-[540px] border-collapse text-left text-[11px]">
                        <thead>
                          <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                            <th className="py-1 pr-2">Front</th>
                            <th className="py-1 pr-2">Trial</th>
                            <th className="py-1 pr-2">Parameters</th>
                            <th className="py-1">Exact Objectives</th>
                          </tr>
                        </thead>
                        <tbody className="divide-y divide-border/60">
                          {pData.page.items.map((e) => (
                            <tr key={e.trial_id}>
                              <td className="py-1.5 pr-2">
                                <Badge tone={e.front_rank === 0 ? 'ok' : 'neutral'}>F{e.front_rank}</Badge>
                              </td>
                              <td className="num py-1.5 pr-2 text-ink">{shortDigest(e.trial_id, 12)}</td>
                              <td className="num py-1.5 pr-2 text-ink-secondary">
                                {e.parameters.map(([, name, val]) => `${name}=${val}`).join(', ')}
                              </td>
                              <td className="num py-1.5 text-ink">
                                {Object.entries(e.objectives)
                                  .map(([k, v]) => `${k}: ${formatExactDecimal(v)}`)
                                  .join(' · ')}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    </div>
                    <Pagination
                      offset={pData.page.offset}
                      limit={pData.page.limit}
                      nextOffset={pData.page.next_offset}
                      count={pData.page.items.length}
                      onChange={setParetoOffset}
                    />
                  </div>
                )}
              </StatePanel>
            </Card>

            <Card
              title="Trial Results"
              right={
                <select
                  aria-label="Filter trials by status"
                  value={trialStatus}
                  onChange={(e) => {
                    setTrialStatus(e.target.value);
                    setTrialOffset(0);
                  }}
                  className="rounded border border-border-strong bg-surface px-2 py-1 text-[11px] text-ink"
                >
                  <option value="">All statuses</option>
                  <option value="COMPLETED">COMPLETED</option>
                  <option value="FAILED">FAILED</option>
                  <option value="SKIPPED">SKIPPED</option>
                </select>
              }
            >
              <StatePanel
                loading={trials.isLoading}
                error={trials.error}
                empty={(trials.data?.data.items.length ?? 0) === 0}
                emptyTitle="No matching trials"
              >
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[540px] border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Trial</th>
                        <th className="py-1 pr-2">Status</th>
                        <th className="py-1 pr-2">Parameters</th>
                        <th className="py-1">Reason</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(trials.data?.data.items ?? []).map((t) => (
                        <tr key={t.trial_id}>
                          <td className="num py-1.5 pr-2 text-ink">{shortDigest(t.trial_id, 12)}</td>
                          <td className="py-1.5 pr-2">
                            <Badge tone={healthTone(t.status.toLowerCase())}>{t.status}</Badge>
                          </td>
                          <td className="num py-1.5 pr-2 text-ink-secondary">
                            {t.parameters.map(([, name, val]) => `${name}=${val}`).join(', ')}
                          </td>
                          <td className="py-1.5 text-ink-muted">{t.reason ? humanizeCode(t.reason) : '—'}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {trials.data && (
                  <Pagination
                    offset={trials.data.data.offset}
                    limit={trials.data.data.limit}
                    nextOffset={trials.data.data.next_offset}
                    count={trials.data.data.items.length}
                    onChange={setTrialOffset}
                  />
                )}
              </StatePanel>
            </Card>
          </div>
        </div>
      )}

      {tab === 'walkforward' && (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
          <Card title="Walk-Forward Runs" className="xl:col-span-4">
            <StatePanel
              loading={walks.isLoading}
              error={walks.error}
              empty={walkItems.length === 0}
              emptyTitle="No walk-forward studies"
              onRetry={() => void walks.refetch()}
            >
              <div className="space-y-1.5">
                {walkItems.map((w) => (
                  <button
                    key={w.walk_id}
                    type="button"
                    onClick={() => {
                      setSelectedWalkId(w.walk_id);
                      setFoldOffset(0);
                    }}
                    className={`w-full rounded border px-2.5 py-2 text-left text-[11px] transition ${
                      w.walk_id === activeWalkId
                        ? 'border-accent/60 bg-accent/10'
                        : 'border-border bg-surface hover:bg-surface-hover'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="truncate font-semibold text-ink">{w.name}</span>
                      <ScopeBadge scope={w.scope} />
                    </div>
                    <div className="num mt-0.5 text-[10px] text-ink-muted">
                      train {w.train_sessions}s / test {w.test_sessions}s / gap {w.gap_sessions}s
                    </div>
                  </button>
                ))}
              </div>
              {walks.data && (
                <Pagination
                  offset={walks.data.data.offset}
                  limit={walks.data.data.limit}
                  nextOffset={walks.data.data.next_offset}
                  count={walkItems.length}
                  onChange={setWalkOffset}
                />
              )}
            </StatePanel>
          </Card>

          <div className="space-y-4 xl:col-span-8">
            <Card title="Parameter Stability & Experimental Limitations">
              <StatePanel loading={stability.isLoading} error={stability.error} empty={!stability.data}>
                {stability.data && (
                  <div className="space-y-3">
                    <KeyValueGrid
                      cols={3}
                      rows={[
                        { label: 'Total Folds', value: String(stability.data.data.total_folds) },
                        { label: 'Selected Folds', value: String(stability.data.data.selected_folds) },
                        { label: 'Scope', value: humanizeCode(stability.data.data.scope) },
                      ]}
                    />
                    {stability.data.data.parameter_frequencies.length > 0 && (
                      <div className="overflow-x-auto">
                        <table className="w-full border-collapse text-left text-[11px]">
                          <thead>
                            <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                              <th className="py-1 pr-2">Parameter</th>
                              <th className="py-1 pr-2">Value</th>
                              <th className="py-1 pr-2 text-right">Folds</th>
                              <th className="py-1 text-right">Fraction</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-border/60">
                            {stability.data.data.parameter_frequencies.map((pf) => (
                              <tr key={`${pf.parameter}-${pf.value}`}>
                                <td className="num py-1 pr-2 text-ink">{pf.parameter}</td>
                                <td className="num py-1 pr-2 text-ink-secondary">{pf.value}</td>
                                <td className="num py-1 pr-2 text-right text-ink">{pf.selected_folds}</td>
                                <td className="num py-1 text-right text-accent">
                                  {formatExactDecimal(pf.fraction_of_selected_folds)}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                    )}
                    {stability.data.data.limitations.length > 0 && (
                      <div className="rounded border border-warn/25 bg-warn/10 px-3 py-2 text-[11px] text-warn">
                        <p className="font-semibold">Experimental Limitations</p>
                        <ul className="mt-1 list-disc pl-4">
                          {stability.data.data.limitations.map((lim) => (
                            <li key={lim}>{humanizeCode(lim)}</li>
                          ))}
                        </ul>
                      </div>
                    )}
                  </div>
                )}
              </StatePanel>
            </Card>

            <Card
              title="Walk-Forward Folds"
              right={
                <select
                  aria-label="Filter folds by status"
                  value={foldStatus}
                  onChange={(e) => {
                    setFoldStatus(e.target.value);
                    setFoldOffset(0);
                  }}
                  className="rounded border border-border-strong bg-surface px-2 py-1 text-[11px] text-ink"
                >
                  <option value="">All statuses</option>
                  <option value="COMPLETED">COMPLETED</option>
                  <option value="SKIPPED">SKIPPED</option>
                  <option value="FAILED">FAILED</option>
                </select>
              }
            >
              <StatePanel
                loading={folds.isLoading}
                error={folds.error}
                empty={(folds.data?.data.items.length ?? 0) === 0}
                emptyTitle="No matching folds"
              >
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[600px] border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Fold</th>
                        <th className="py-1 pr-2">Status</th>
                        <th className="py-1 pr-2">Train Window</th>
                        <th className="py-1 pr-2">Test Return</th>
                        <th className="py-1">Sharpe</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(folds.data?.data.items ?? []).map((f) => {
                        const fm = stability.data?.data.fold_validations.find((v) => v.fold_id === f.fold_id);
                        return (
                          <tr key={f.fold_id}>
                            <td className="num py-1.5 pr-2 font-medium text-ink">#{f.index}</td>
                            <td className="py-1.5 pr-2">
                              <Badge tone={healthTone(f.status.toLowerCase())}>{f.status}</Badge>
                            </td>
                            <td className="num py-1.5 pr-2 text-ink-secondary">
                              {f.train.first_session} → {f.train.last_session}
                            </td>
                            <td className="py-1.5 pr-2">
                              <MetricResultCell metric={fm?.total_return} />
                            </td>
                            <td className="py-1.5">
                              <MetricResultCell metric={fm?.sharpe} />
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
                {folds.data && (
                  <Pagination
                    offset={folds.data.data.offset}
                    limit={folds.data.data.limit}
                    nextOffset={folds.data.data.next_offset}
                    count={folds.data.data.items.length}
                    onChange={setFoldOffset}
                  />
                )}
              </StatePanel>
            </Card>
          </div>
        </div>
      )}
    </div>
  );
}
