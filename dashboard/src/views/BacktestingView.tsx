import { useState } from 'react';
import {
  useAnalyticsBenchmark,
  useAnalyticsReportDetail,
  useAnalyticsReportIndex,
  useBacktestDetail,
  useBacktestDiagnostics,
  useBacktestEquity,
  useBacktests,
  useBacktestTrades,
} from '../api/queries';
import { DrawdownChart, EquityCurveChart } from '../components/Charts';
import {
  Badge,
  Card,
  KeyValueGrid,
  MetricResultCell,
  MetricTile,
  Pagination,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import {
  formatDurationMs,
  formatExactDecimal,
  formatExactPercent,
  formatInrExact,
  formatUtc,
  humanizeCode,
  shortDigest,
} from '../lib/format';

export function BacktestingView() {
  const [runsOffset, setRunsOffset] = useState(0);
  const [selectedRunId, setSelectedRunId] = useState<string | null>(null);
  const [compareRunId, setCompareRunId] = useState<string>('');
  const [equityOffset, setEquityOffset] = useState(0);
  const [tradesOffset, setTradesOffset] = useState(0);

  const runs = useBacktests(20, runsOffset);
  const reports = useAnalyticsReportIndex(5);

  const runItems = runs.data?.data.items ?? [];
  const validRuns = runItems.filter((item) => item.integrity_status !== 'corrupt');
  const corruptRuns = runItems.filter((item) => item.integrity_status === 'corrupt');
  const activeRunId =
    selectedRunId && validRuns.some((r) => r.run_id === selectedRunId)
      ? selectedRunId
      : (validRuns[0]?.run_id ?? null);

  const reportItems = reports.data?.items ?? [];
  const corruptReports = reportItems.filter((r) => r.integrity === 'corrupt');
  const validReportsByRun = new Map(
    reportItems.filter((r) => r.integrity === 'valid' && r.run_id).map((r) => [r.run_id!, r]),
  );
  const activeReportMeta = activeRunId ? (validReportsByRun.get(activeRunId) ?? null) : null;
  const compareReportMeta = compareRunId ? (validReportsByRun.get(compareRunId) ?? null) : null;
  const comparableRunIds = [...validReportsByRun.keys()].filter((id) => id !== activeRunId);

  const detail = useBacktestDetail(activeRunId);
  const equity = useBacktestEquity(activeRunId, 500, equityOffset, Boolean(detail.data?.data.has_persisted_equity_history));
  const trades = useBacktestTrades(activeRunId, 20, tradesOffset);
  const diag = useBacktestDiagnostics(activeRunId);

  const reportDetail = useAnalyticsReportDetail(activeReportMeta?.report_id ?? null);
  const compareReport = useAnalyticsReportDetail(compareReportMeta?.report_id ?? null);
  const benchmark = useAnalyticsBenchmark(activeReportMeta?.report_id ?? null);

  const r = reportDetail.data?.data;
  const cr = compareReport.data?.data;

  const formatMetric = (
    mv: { status: string; value?: string | null } | null | undefined,
    pct = false,
  ): string => {
    if (!mv) return 'unavailable';
    if (mv.status !== 'valid' || mv.value === null || mv.value === undefined) return mv.status;
    return pct ? formatExactPercent(mv.value) : formatExactDecimal(mv.value);
  };

  const keyMetrics = [
    { key: 'total_return', label: 'Total Return', value: r?.returns.total_return, compare: cr?.returns.total_return, pct: true },
    { key: 'cagr', label: 'CAGR', value: r?.returns.cagr, compare: cr?.returns.cagr, pct: true },
    { key: 'expectancy', label: 'Expectancy', value: r?.trades.expectancy, compare: cr?.trades.expectancy, pct: false },
    { key: 'profit_factor', label: 'Profit Factor', value: r?.trades.profit_factor, compare: cr?.trades.profit_factor, pct: false },
    { key: 'sharpe', label: 'Sharpe', value: r?.risk.sharpe, compare: cr?.risk.sharpe, pct: false },
    { key: 'sortino', label: 'Sortino', value: r?.risk.sortino, compare: cr?.risk.sortino, pct: false },
    { key: 'calmar', label: 'Calmar', value: r?.risk.calmar, compare: cr?.risk.calmar, pct: false },
    { key: 'max_dd', label: 'Max Drawdown', value: r?.drawdown.maximum_fraction, compare: cr?.drawdown.maximum_fraction, pct: true },
  ];

  return (
    <div className="space-y-4">
      {(corruptReports.length > 0 || corruptRuns.length > 0) && (
        <div
          role="alert"
          className="rounded border border-crit/30 bg-crit/10 px-3.5 py-2 text-[11px] text-crit"
        >
          {corruptRuns.length > 0 && (
            <p>
              <strong>{corruptRuns.length} corrupt backtest run(s)</strong> isolated on this page:{' '}
              {corruptRuns.map((c) => c.run_id).join(', ')}
            </p>
          )}
          {corruptReports.length > 0 && (
            <p>
              <strong>{corruptReports.length} corrupt analytics report(s)</strong> detected in store
              and excluded from run metrics: {corruptReports.map((c) => c.report_id).join(', ')}
            </p>
          )}
        </div>
      )}

      {reports.data?.truncated && (
        <div className="rounded border border-warn/30 bg-warn/10 px-3.5 py-2 text-[11px] text-warn">
          Analytics report index reached the 500-report lookup bound; runs linked to later reports
          may appear unlinked here.
        </div>
      )}

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <Card
          title="Backtest Runs"
          subtitle="Select a persisted run to inspect accounting & analytics"
          className="xl:col-span-4"
        >
          <StatePanel
            loading={runs.isLoading}
            error={runs.error}
            empty={runItems.length === 0}
            emptyTitle="No persisted backtest runs"
            emptyDetail="No run metadata files were found in the local backtest store."
            onRetry={() => void runs.refetch()}
          >
            <div className="space-y-1.5">
              {runItems.map((run) => {
                const isCorrupt = run.integrity_status === 'corrupt';
                const selected = !isCorrupt && run.run_id === activeRunId;
                return (
                  <button
                    key={run.run_id}
                    type="button"
                    disabled={isCorrupt}
                    onClick={() => {
                      if (isCorrupt) return;
                      setSelectedRunId(run.run_id);
                      setEquityOffset(0);
                      setTradesOffset(0);
                    }}
                    className={`w-full rounded border px-2.5 py-2 text-left transition ${
                      isCorrupt
                        ? 'cursor-not-allowed border-crit/30 bg-crit/5 opacity-80'
                        : selected
                          ? 'border-accent/60 bg-accent/10'
                          : 'border-border bg-surface hover:bg-surface-hover'
                    }`}
                  >
                    <div className="flex items-center justify-between gap-2">
                      <span className="num truncate text-xs font-semibold text-ink">
                        {isCorrupt ? run.run_id : (run.strategy_id ?? run.run_id)}
                      </span>
                      {isCorrupt ? (
                        <Badge tone="crit">corrupt</Badge>
                      ) : (
                        <ScopeBadge scope={run.scope} />
                      )}
                    </div>
                    <div className="num mt-0.5 text-[10px] text-ink-muted">
                      {isCorrupt
                        ? 'Integrity verification failed — excluded from inspection'
                        : `${shortDigest(run.run_id, 20)} · ${run.dataset_id ?? '—'}@${run.dataset_version ?? '—'}`}
                    </div>
                    {!isCorrupt && (
                      <div className="mt-1 flex flex-wrap gap-1">
                        <Badge tone={healthTone(run.integrity_status)}>
                          {humanizeCode(run.integrity_status)}
                        </Badge>
                        {run.has_execution_evidence && <Badge tone="neutral">exec</Badge>}
                        {run.has_persisted_equity_history && <Badge tone="neutral">equity</Badge>}
                      </div>
                    )}
                  </button>
                );
              })}
            </div>
            {runs.data && (
              <Pagination
                offset={runs.data.data.offset}
                limit={runs.data.data.limit}
                nextOffset={runs.data.data.next_offset}
                count={runItems.length}
                onChange={setRunsOffset}
              />
            )}
          </StatePanel>
        </Card>

        <div className="space-y-4 xl:col-span-8">
          <Card
            title="Analytics Summary & Run Comparison"
            subtitle={
              activeRunId
                ? `Run ${shortDigest(activeRunId, 20)}${r ? ` · Report ${shortDigest(r.report_id, 14)}` : ''}`
                : 'Select a valid run'
            }
            right={
              comparableRunIds.length > 0 ? (
                <select
                  aria-label="Compare against run"
                  value={compareRunId}
                  onChange={(e) => setCompareRunId(e.target.value)}
                  className="rounded border border-border-strong bg-surface px-2 py-1 text-[11px] text-ink"
                >
                  <option value="">No comparison</option>
                  {comparableRunIds.map((rid) => {
                    const meta = validReportsByRun.get(rid);
                    return (
                      <option key={rid} value={rid}>
                        Compare: {meta?.strategy_id ?? rid} ({shortDigest(rid, 8)})
                      </option>
                    );
                  })}
                </select>
              ) : null
            }
          >
            <StatePanel
              loading={reportDetail.isLoading}
              error={reportDetail.error}
              empty={!activeReportMeta}
              emptyTitle="No verified analytics report linked"
              emptyDetail="This run has no matching valid analytics report in the store. Undefined metrics are never synthesized."
            >
              {r && (
                <div className="space-y-3">
                  <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
                    {keyMetrics.map((m) => (
                      <MetricTile
                        key={m.key}
                        label={m.label}
                        value={formatMetric(m.value, m.pct)}
                        status={m.value?.status}
                        reason={m.value?.reason}
                        tone={m.value?.status === 'valid' ? 'neutral' : 'warn'}
                        sub={
                          compareRunId && m.compare
                            ? `Cmp: ${formatMetric(m.compare, m.pct)}`
                            : undefined
                        }
                      />
                    ))}
                  </div>
                  <div className="flex flex-wrap items-center gap-2 text-[11px] text-ink-muted">
                    <ScopeBadge scope={r.scope} />
                    <Badge tone="neutral">{humanizeCode(r.config.methodology)}</Badge>
                    <span className="num">Freq: {r.config.frequency}</span>
                    <span className="num">Annualization: {r.config.annualization_factor}</span>
                    <span className="num">Sessions: {r.diagnostics.sessions}</span>
                    <span className="num">Reconciliation: {r.diagnostics.reconciliation}</span>
                  </div>
                  {r.diagnostics.warnings.length > 0 && (
                    <div className="rounded border border-warn/25 bg-warn/10 px-3 py-2 text-[11px] text-warn">
                      <p className="font-semibold">Reliability Warnings</p>
                      <ul className="mt-1 list-disc pl-4">
                        {r.diagnostics.warnings.map((w) => (
                          <li key={w}>{humanizeCode(w)}</li>
                        ))}
                      </ul>
                    </div>
                  )}
                </div>
              )}
            </StatePanel>
          </Card>

          <Card
            title="Equity & Drawdown History"
            subtitle="Float projection used strictly for chart plotting; exact Decimal strings appear in table/cost views"
          >
            <StatePanel
              loading={equity.isLoading}
              error={equity.error}
              empty={!detail.data?.data.has_persisted_equity_history || (equity.data?.data.items.length ?? 0) === 0}
              emptyTitle="No persisted equity Parquet history"
              emptyDetail="Run did not persist equity snapshots."
            >
              {equity.data && (
                <div className="space-y-3">
                  <EquityCurveChart points={equity.data.data.items} />
                  <DrawdownChart points={equity.data.data.items} />
                  <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-ink-muted">
                    <span className="num">
                      Total persisted rows: {equity.data.data.total_persisted_rows.toLocaleString()} · Integrity:{' '}
                      {humanizeCode(equity.data.data.integrity_check)} · Verified SHA:{' '}
                      {shortDigest(equity.data.data.equity_file_sha256)}
                    </span>
                    {equity.data.data.truncated && <Badge tone="warn">truncated at API offset cap</Badge>}
                  </div>
                  <Pagination
                    offset={equity.data.data.offset}
                    limit={equity.data.data.limit}
                    nextOffset={equity.data.data.next_offset}
                    count={equity.data.data.items.length}
                    onChange={setEquityOffset}
                  />
                </div>
              )}
            </StatePanel>
          </Card>

          <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
            <Card title="Transaction Cost Attribution (INR)">
              <StatePanel
                loading={trades.isLoading}
                error={trades.error}
                empty={!trades.data?.data.costs}
                emptyTitle="No accounting cost summary"
              >
                {trades.data?.data.costs && (
                  <KeyValueGrid
                    cols={2}
                    rows={[
                      { label: 'Initial Capital', value: formatInrExact(trades.data.data.costs.initial_capital) },
                      { label: 'Final Total Equity', value: formatInrExact(trades.data.data.costs.final_total_equity) },
                      { label: 'Brokerage', value: formatInrExact(trades.data.data.costs.cumulative_brokerage) },
                      { label: 'STT', value: formatInrExact(trades.data.data.costs.cumulative_stt) },
                      { label: 'Exchange Charges', value: formatInrExact(trades.data.data.costs.cumulative_exchange_charges) },
                      { label: 'SEBI / Stamp / GST', value: `${formatInrExact(trades.data.data.costs.cumulative_sebi_charges)} / ${formatInrExact(trades.data.data.costs.cumulative_stamp_duty)} / ${formatInrExact(trades.data.data.costs.cumulative_gst)}` },
                      { label: 'DP Charges', value: formatInrExact(trades.data.data.costs.cumulative_dp_charges) },
                      { label: 'Total Costs', value: formatInrExact(trades.data.data.costs.cumulative_transaction_costs) },
                    ]}
                  />
                )}
              </StatePanel>
            </Card>

            <Card title="Benchmark Comparison">
              <StatePanel
                loading={benchmark.isLoading}
                error={benchmark.error}
                empty={!activeReportMeta || !benchmark.data}
                emptyTitle="No benchmark comparison"
              >
                {benchmark.data && (
                  <div className="space-y-2 text-xs">
                    <div className="flex flex-wrap gap-2 text-[11px] text-ink-muted">
                      <span>Aligned: {benchmark.data.data.aligned_intervals}</span>
                      <span>Missing: {benchmark.data.data.benchmark_missing_intervals}</span>
                      <span>Freq: {benchmark.data.data.benchmark_frequency ?? '—'}</span>
                    </div>
                    <div className="grid grid-cols-2 gap-2">
                      {Object.entries(benchmark.data.data.metrics).map(([k, mv]) => (
                        <div key={k} className="rounded border border-border bg-surface px-2.5 py-1.5">
                          <div className="text-[10px] uppercase tracking-wider text-ink-muted">
                            {humanizeCode(k)}
                          </div>
                          <div className="mt-0.5 text-xs">
                            <MetricResultCell metric={mv} />
                          </div>
                        </div>
                      ))}
                    </div>
                  </div>
                )}
              </StatePanel>
            </Card>
          </div>

          <Card title="Fills & Executions" subtitle="Paginated simulated fill ledger">
            <StatePanel
              loading={trades.isLoading}
              error={trades.error}
              empty={(trades.data?.data.items.length ?? 0) === 0}
              emptyTitle="No fills recorded"
            >
              <div className="overflow-x-auto">
                <table className="w-full min-w-[680px] border-collapse text-left text-[11px]">
                  <thead>
                    <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                      <th className="py-1 pr-2">Time (UTC)</th>
                      <th className="py-1 pr-2">Instrument</th>
                      <th className="py-1 pr-2">Side</th>
                      <th className="py-1 pr-2 text-right">Qty</th>
                      <th className="py-1 pr-2 text-right">Exec Price</th>
                      <th className="py-1 pr-2 text-right">Slip/sh</th>
                      <th className="py-1 text-right">Notional</th>
                    </tr>
                  </thead>
                  <tbody className="divide-y divide-border/60">
                    {(trades.data?.data.items ?? []).map((f) => (
                      <tr key={f.fill_id} className="hover:bg-surface-hover">
                        <td className="num py-1.5 pr-2 text-ink-secondary">{formatUtc(f.fill_time_utc)}</td>
                        <td className="num py-1.5 pr-2 text-ink">{f.instrument_id}</td>
                        <td className="py-1.5 pr-2">
                          <Badge tone={f.side === 'BUY' ? 'ok' : 'crit'}>{f.side}</Badge>
                        </td>
                        <td className="num py-1.5 pr-2 text-right text-ink">{f.quantity}</td>
                        <td className="num py-1.5 pr-2 text-right text-ink">{formatInrExact(f.execution_price)}</td>
                        <td className="num py-1.5 pr-2 text-right text-ink-muted">{formatExactDecimal(f.slippage_per_share)}</td>
                        <td className="num py-1.5 text-right text-ink-secondary">{formatInrExact(f.gross_notional)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              {trades.data && (
                <Pagination
                  offset={trades.data.data.offset}
                  limit={trades.data.data.limit}
                  nextOffset={trades.data.data.next_offset}
                  count={trades.data.data.items.length}
                  onChange={setTradesOffset}
                />
              )}
            </StatePanel>
          </Card>

          <Card title="Execution Realism & Protection Diagnostics">
            <StatePanel loading={diag.isLoading} error={diag.error} empty={!diag.data}>
              {diag.data && (
                <div className="space-y-3">
                  <KeyValueGrid
                    cols={4}
                    rows={[
                      { label: 'Execution Scope', value: humanizeCode(diag.data.data.execution_scope) },
                      { label: 'Stop Activations', value: String(diag.data.data.stop_activations ?? '—') },
                      { label: 'Ambiguous Intrabar', value: String(diag.data.data.ambiguous_intrabar_events ?? '—') },
                      { label: 'Zero-Vol Skips', value: String(diag.data.data.zero_volume_skips ?? '—') },
                      { label: 'Protection Failures', value: String(diag.data.data.protection_failures_count) },
                      { label: 'Gaps Detected', value: String(diag.data.data.gaps_detected_count) },
                      { label: 'Unknown Avail Obs', value: String(diag.data.data.unknown_availability_count) },
                      {
                        label: 'Max Unprotected Delay',
                        value: diag.data.data.protection
                          ? formatDurationMs(diag.data.data.protection.max_initial_exposure_microseconds)
                          : '—',
                      },
                    ]}
                  />
                  {diag.data.data.model_disclaimer && (
                    <p className="text-[11px] text-ink-muted">{diag.data.data.model_disclaimer}</p>
                  )}
                </div>
              )}
            </StatePanel>
          </Card>
        </div>
      </div>
    </div>
  );
}
