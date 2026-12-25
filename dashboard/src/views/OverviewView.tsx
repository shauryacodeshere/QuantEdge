import { ArrowRight, Lock, ShieldCheck } from 'lucide-react';
import {
  useActiveAlerts,
  useAnalyticsReports,
  useBacktests,
  useDatasets,
  useMonitoringStatus,
  useReferenceStatus,
  useSystemStatus,
} from '../api/queries';
import {
  Badge,
  Card,
  HealthIcon,
  KeyValueGrid,
  MetricResultCell,
  MetricTile,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import { formatUtc, humanizeCode, shortDigest } from '../lib/format';

export type NavTab = 'overview' | 'data' | 'backtests' | 'research' | 'ml' | 'monitoring';

export function OverviewView({ onNavigate }: { onNavigate: (tab: NavTab) => void }) {
  const sys = useSystemStatus();
  const mon = useMonitoringStatus();
  const alerts = useActiveAlerts(5, 0);
  const datasets = useDatasets(10, 0);
  const ref = useReferenceStatus();
  const backtests = useBacktests(5, 0);
  const reports = useAnalyticsReports(25, 0);

  const validReportsByRun = new Map(
    (reports.data?.data.items ?? [])
      .filter((r) => r.integrity === 'valid' && r.run_id)
      .map((r) => [r.run_id!, r]),
  );

  const blockedReasons: string[] = [];
  if (sys.data) {
    if (!sys.data.live_execution_allowed) blockedReasons.push('live_execution_disabled');
    if (!sys.data.paper_execution_allowed) blockedReasons.push('paper_execution_disabled');
    if (!sys.data.real_ingestion_allowed) blockedReasons.push('real_ingestion_blocked');
  }
  if (ref.data) {
    for (const reason of ref.data.data.blocking_reasons) {
      if (!blockedReasons.includes(reason)) blockedReasons.push(reason);
    }
  }
  return (
    <div className="space-y-4">
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4">
        <MetricTile
          label="Execution Mode"
          value={sys.data ? sys.data.execution_mode.toUpperCase() : '—'}
          sub={sys.data ? `v${sys.data.package_version} · ${sys.data.environment}` : 'Checking local API…'}
          tone={sys.data ? 'warn' : 'unknown'}
        />
        <MetricTile
          label="Operational Health"
          value={mon.data ? humanizeCode(mon.data.health_state ?? 'unavailable').toUpperCase() : 'UNAVAILABLE'}
          sub={
            mon.data
              ? `Freshness: ${humanizeCode(mon.data.freshness)}`
              : 'Alert store not configured or unreachable'
          }
          tone={mon.data ? healthTone(mon.data.health_state ?? mon.data.freshness) : 'unknown'}
        />
        <MetricTile
          label="Active Alerts"
          value={
            alerts.data
              ? `${alerts.data.items.length}${alerts.data.next_offset !== null ? '+' : ''}`
              : '—'
          }
          sub={
            alerts.data
              ? alerts.data.next_offset !== null
                ? 'Truncated at page 1 (more active incidents)'
                : 'Showing all open incidents'
              : 'No alert store connected'
          }
          tone={
            !alerts.data
              ? 'unknown'
              : alerts.data.items.length > 0
                ? 'crit'
                : 'ok'
          }
        />
        <MetricTile
          label="Warehouse Datasets"
          value={datasets.data ? String(datasets.data.data.items.length) : '—'}
          sub={
            datasets.data
              ? `${datasets.data.data.items.filter((d) => d.lifecycle_state === 'SEALED').length} sealed on page 1`
              : 'Warehouse catalog unavailable'
          }
          tone={datasets.data ? 'accent' : 'unknown'}
        />
      </div>

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-3">
        <Card
          title="System Restrictions & Execution Gates"
          subtitle="Verified directly from validated local backend settings"
          right={sys.data ? <ScopeBadge scope={sys.data.scope} /> : null}
          className="xl:col-span-2"
        >
          <StatePanel loading={sys.isLoading} error={sys.error} onRetry={() => void sys.refetch()}>
            {sys.data && (
              <div className="space-y-3">
                <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
                  {[
                    { label: 'Live Execution', allowed: sys.data.live_execution_allowed },
                    { label: 'Paper Execution', allowed: sys.data.paper_execution_allowed },
                    { label: 'Real Ingestion', allowed: sys.data.real_ingestion_allowed },
                    { label: 'Real Archival', allowed: sys.data.real_archival_allowed },
                    { label: 'Auth Execution', allowed: sys.data.authoritative_execution_allowed },
                    { label: 'Broker Check', allowed: sys.data.broker_connectivity_checked },
                    { label: 'External Alerts', allowed: sys.data.external_notifications_enabled },
                    { label: 'Read-Only API', allowed: sys.data.read_only, goodWhenTrue: true },
                  ].map((gate) => {
                    const isSafe = gate.goodWhenTrue ? gate.allowed : !gate.allowed;
                    return (
                      <div
                        key={gate.label}
                        className="flex items-center justify-between rounded border border-border bg-surface px-2.5 py-2 text-[11px]"
                      >
                        <span className="truncate text-ink-secondary">{gate.label}</span>
                        <Badge tone={isSafe ? 'ok' : 'crit'}>
                          {gate.goodWhenTrue ? (gate.allowed ? 'ON' : 'OFF') : gate.allowed ? 'OPEN' : 'BLOCKED'}
                        </Badge>
                      </div>
                    );
                  })}
                </div>
                <KeyValueGrid
                  cols={3}
                  rows={[
                    { label: 'Package Version', value: `v${sys.data.package_version}` },
                    { label: 'Environment', value: sys.data.environment },
                    { label: 'Observed (UTC)', value: formatUtc(sys.data.observed_at_utc) },
                  ]}
                />
              </div>
            )}
          </StatePanel>
        </Card>

        <Card
          title="Data Readiness & Blocking Reasons"
          subtitle="Reference data and authoritative-use gates"
          right={
            <button
              type="button"
              onClick={() => onNavigate('data')}
              className="inline-flex items-center gap-1 text-[11px] text-accent hover:underline"
            >
              Explorer <ArrowRight className="h-3 w-3" />
            </button>
          }
        >
          <StatePanel loading={ref.isLoading} error={ref.error} onRetry={() => void ref.refetch()}>
            {ref.data && (
              <div className="space-y-3">
                <div className="flex flex-wrap items-center gap-2">
                  <ScopeBadge scope={ref.data.data.scope} />
                  <Badge tone={healthTone(ref.data.data.verification)}>{ref.data.data.verification}</Badge>
                  {ref.data.data.contains_synthetic_imports && (
                    <Badge tone="warn">synthetic imports</Badge>
                  )}
                </div>
                <KeyValueGrid
                  cols={2}
                  rows={[
                    { label: 'Snapshot', value: ref.data.data.snapshot_id ?? 'None' },
                    { label: 'Digest', value: shortDigest(ref.data.data.snapshot_digest) },
                  ]}
                />
                <div>
                  <p className="mb-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-muted">
                    Blocking Reasons
                  </p>
                  {blockedReasons.length === 0 ? (
                    <div className="flex items-center gap-1.5 text-xs text-ok">
                      <ShieldCheck className="h-3.5 w-3.5" /> No blocking reasons reported
                    </div>
                  ) : (
                    <ul className="space-y-1">
                      {blockedReasons.map((reason) => (
                        <li
                          key={reason}
                          className="flex items-center gap-1.5 rounded border border-border bg-surface px-2 py-1 text-[11px] text-ink-secondary"
                        >
                          <Lock className="h-3 w-3 shrink-0 text-warn" />
                          <span className="truncate">{humanizeCode(reason)}</span>
                        </li>
                      ))}
                    </ul>
                  )}
                </div>
              </div>
            )}
          </StatePanel>
        </Card>
      </div>

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-3">
        <Card
          title="Latest Backtest Runs"
          subtitle="Persisted synthetic/research runs — no live execution claims"
          className="xl:col-span-2"
          right={
            <button
              type="button"
              onClick={() => onNavigate('backtests')}
              className="inline-flex items-center gap-1 text-[11px] text-accent hover:underline"
            >
              Inspect <ArrowRight className="h-3 w-3" />
            </button>
          }
        >
          <StatePanel
            loading={backtests.isLoading}
            error={backtests.error}
            empty={backtests.data?.data.items.length === 0}
            emptyTitle="No persisted backtest runs"
            emptyDetail="Run offline backtests and persist outputs to inspect them here."
            onRetry={() => void backtests.refetch()}
          >
            <div className="overflow-x-auto">
              <table className="w-full min-w-[600px] border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                    <th className="py-1.5 pr-3">Run / Strategy</th>
                    <th className="py-1.5 pr-3">Scope</th>
                    <th className="py-1.5 pr-3">Dataset</th>
                    <th className="py-1.5 pr-3">Total Return</th>
                    <th className="py-1.5 pr-3">Max DD</th>
                    <th className="py-1.5">Integrity</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border/60">
                  {(backtests.data?.data.items ?? []).map((run) => {
                    const report = validReportsByRun.get(run.run_id);
                    return (
                      <tr key={run.run_id} className="hover:bg-surface-hover">
                        <td className="py-2 pr-3">
                          <div className="num font-medium text-ink">
                            {run.strategy_id ?? 'Unreadable run'}
                          </div>
                          <div className="num text-[10px] text-ink-muted">{shortDigest(run.run_id, 18)}</div>
                        </td>
                        <td className="py-2 pr-3">
                          <ScopeBadge scope={run.scope} />
                        </td>
                        <td className="num py-2 pr-3 text-ink-secondary">
                          {run.dataset_id && run.dataset_version
                            ? `${run.dataset_id}@${run.dataset_version}`
                            : '—'}
                        </td>
                        <td className="py-2 pr-3">
                          <MetricResultCell metric={report?.total_return} percent />
                        </td>
                        <td className="py-2 pr-3">
                          <MetricResultCell metric={report?.maximum_drawdown} percent />
                        </td>
                        <td className="py-2">
                          <Badge tone={healthTone(run.integrity_status)}>
                            {humanizeCode(run.integrity_status)}
                          </Badge>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          </StatePanel>
        </Card>

        <Card
          title="Active Operational Alerts"
          subtitle="From read-only SQLite alert projection"
          right={
            <button
              type="button"
              onClick={() => onNavigate('monitoring')}
              className="inline-flex items-center gap-1 text-[11px] text-accent hover:underline"
            >
              Monitoring <ArrowRight className="h-3 w-3" />
            </button>
          }
        >
          <StatePanel
            loading={alerts.isLoading}
            error={alerts.error}
            empty={alerts.data?.items.length === 0}
            emptyTitle="No active incidents"
            emptyDetail="The configured SQLite alert store currently has zero open incidents."
            onRetry={() => void alerts.refetch()}
          >
            <ul className="space-y-2">
              {(alerts.data?.items ?? []).map((inc) => (
                <li
                  key={inc.incident_id}
                  className="rounded border border-border bg-surface px-2.5 py-2 text-[11px]"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="flex items-center gap-1.5 font-medium text-ink">
                      <HealthIcon state={inc.severity} />
                      {humanizeCode(inc.check)}
                    </span>
                    <Badge tone={healthTone(inc.severity)}>{inc.severity}</Badge>
                  </div>
                  <p className="mt-1 text-ink-muted">{humanizeCode(inc.reason)}</p>
                  <p className="num mt-0.5 text-[10px] text-ink-muted">
                    Opened {formatUtc(inc.opened_at_utc)}
                  </p>
                </li>
              ))}
            </ul>
          </StatePanel>
        </Card>
      </div>
    </div>
  );
}
