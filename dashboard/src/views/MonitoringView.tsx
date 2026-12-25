import { useState } from 'react';
import { useActiveAlerts, useAlertHistory, useMonitoringStatus } from '../api/queries';
import {
  Badge,
  Card,
  HealthIcon,
  KeyValueGrid,
  MetricTile,
  Pagination,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import { formatUtc, humanizeCode, shortDigest } from '../lib/format';

export function MonitoringView() {
  const [activeOffset, setActiveOffset] = useState(0);
  const [historyOffset, setHistoryOffset] = useState(0);

  const status = useMonitoringStatus();
  const active = useActiveAlerts(20, activeOffset);
  const history = useAlertHistory(25, historyOffset);

  const mon = status.data;

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4">
        <MetricTile
          label="Health State"
          value={mon ? humanizeCode(mon.health_state ?? 'unknown').toUpperCase() : 'UNKNOWN'}
          sub={mon ? `Evidence ${shortDigest(mon.evidence_sha256)}` : 'No monitoring projection'}
          tone={mon ? healthTone(mon.health_state ?? 'unknown') : 'unknown'}
        />
        <MetricTile
          label="Decision Freshness"
          value={mon ? humanizeCode(mon.freshness).toUpperCase() : 'UNAVAILABLE'}
          sub={
            mon?.age_seconds !== null && mon?.age_seconds !== undefined
              ? `Age ${mon.age_seconds.toFixed(1)}s / max ${mon.max_age_seconds}s`
              : 'Decision timestamp missing'
          }
          tone={mon ? healthTone(mon.freshness) : 'unknown'}
        />
        <MetricTile
          label="Exposure Recommendation"
          value={mon ? (mon.recommend_block_new_exposure ? 'BLOCK NEW' : 'ALLOW RESEARCH') : 'UNKNOWN'}
          sub={mon?.execution_fault_pending ? 'Execution fault pending' : 'No pending execution fault'}
          tone={
            !mon
              ? 'unknown'
              : mon.recommend_block_new_exposure || mon.execution_fault_pending
                ? 'crit'
                : 'ok'
          }
        />
        <MetricTile
          label="Projection Rebuild"
          value={mon ? (mon.projection_rebuild_required ? 'REQUIRED' : 'CLEAN') : 'UNKNOWN'}
          sub={mon ? `Lag status: ${humanizeCode(mon.projection_lag_status)}` : 'Primary head unverified'}
          tone={!mon ? 'unknown' : mon.projection_rebuild_required ? 'warn' : 'ok'}
        />
      </div>

      <Card
        title="Operational Decision & Projection Status"
        subtitle="Distinguishes unknown, stale, degraded, rebuild_required, future_dated and critical states"
        right={
          mon ? (
            <div className="flex items-center gap-2">
              <ScopeBadge scope={mon.scope} />
              <Badge tone={healthTone(mon.freshness)}>{humanizeCode(mon.freshness)}</Badge>
            </div>
          ) : null
        }
      >
        <StatePanel loading={status.isLoading} error={status.error} onRetry={() => void status.refetch()}>
          {mon && (
            <div className="space-y-3">
              <KeyValueGrid
                cols={4}
                rows={[
                  { label: 'Observed (UTC)', value: formatUtc(mon.observed_at_utc) },
                  { label: 'Decision At (UTC)', value: formatUtc(mon.decision_at_utc) },
                  {
                    label: 'Last Projected Seq',
                    value:
                      mon.last_projected_journal_sequence !== null
                        ? String(mon.last_projected_journal_sequence)
                        : '—',
                  },
                  { label: 'Projection Lag Status', value: humanizeCode(mon.projection_lag_status) },
                  { label: 'Rebuild Required', value: mon.projection_rebuild_required ? 'YES' : 'NO' },
                  { label: 'Execution Fault Pending', value: mon.execution_fault_pending ? 'YES' : 'NO' },
                  { label: 'Provenance', value: humanizeCode(mon.provenance) },
                  { label: 'Evidence SHA-256', value: shortDigest(mon.evidence_sha256, 16) },
                ]}
              />
              <div>
                <p className="mb-1.5 text-[10px] font-medium uppercase tracking-wider text-ink-muted">
                  Health Reason Codes
                </p>
                {mon.reason_codes.length === 0 ? (
                  <p className="text-xs text-ink-muted">No reason codes attached to latest projection.</p>
                ) : (
                  <div className="flex flex-wrap gap-1.5">
                    {mon.reason_codes.map((reason) => (
                      <Badge key={reason} tone={healthTone(mon.health_state)}>
                        {humanizeCode(reason)}
                      </Badge>
                    ))}
                  </div>
                )}
              </div>
              <p className="text-[11px] text-ink-muted">
                Note: <code>projection_lag_events</code> is intentionally unverified in read-only mode
                without inspecting the primary execution journal head.
              </p>
            </div>
          )}
        </StatePanel>
      </Card>

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
        <Card
          title="Active Incidents"
          subtitle="Open operational alerts requiring operator awareness (read-only)"
        >
          <StatePanel
            loading={active.isLoading}
            error={active.error}
            empty={active.data?.items.length === 0}
            emptyTitle="Zero active incidents"
            emptyDetail="No unresolved incidents are persisted in the alert store."
            onRetry={() => void active.refetch()}
          >
            <div className="overflow-x-auto">
              <table className="w-full min-w-[520px] border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                    <th className="py-1.5 pr-3">Check / Reason</th>
                    <th className="py-1.5 pr-3">Severity</th>
                    <th className="py-1.5 pr-3">Opened (UTC)</th>
                    <th className="py-1.5">Ack</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border/60">
                  {(active.data?.items ?? []).map((inc) => (
                    <tr key={inc.incident_id} className="hover:bg-surface-hover">
                      <td className="py-2 pr-3">
                        <div className="flex items-center gap-1.5 font-medium text-ink">
                          <HealthIcon state={inc.severity} />
                          <span>{humanizeCode(inc.check)}</span>
                        </div>
                        <div className="text-[10px] text-ink-muted">{humanizeCode(inc.reason)}</div>
                      </td>
                      <td className="py-2 pr-3">
                        <Badge tone={healthTone(inc.severity)}>{inc.severity}</Badge>
                      </td>
                      <td className="num py-2 pr-3 text-ink-secondary">{formatUtc(inc.opened_at_utc)}</td>
                      <td className="py-2">
                        <Badge tone={inc.acknowledged_at_utc ? 'ok' : 'unknown'}>
                          {inc.acknowledged_at_utc ? 'ACK' : 'UNACK'}
                        </Badge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {active.data && (
              <Pagination
                offset={active.data.offset}
                limit={active.data.limit}
                nextOffset={active.data.next_offset}
                count={active.data.items.length}
                onChange={setActiveOffset}
              />
            )}
          </StatePanel>
        </Card>

        <Card title="Alert History" subtitle="Append-only incident lifecycle events">
          <StatePanel
            loading={history.isLoading}
            error={history.error}
            empty={history.data?.items.length === 0}
            emptyTitle="No alert events"
            emptyDetail="No historical alert lifecycle events were recorded."
            onRetry={() => void history.refetch()}
          >
            <div className="overflow-x-auto">
              <table className="w-full min-w-[520px] border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                    <th className="py-1.5 pr-3">At (UTC)</th>
                    <th className="py-1.5 pr-3">Action</th>
                    <th className="py-1.5 pr-3">Check</th>
                    <th className="py-1.5">Severity</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border/60">
                  {(history.data?.items ?? []).map((ev, idx) => (
                    <tr key={`${ev.incident_id}-${ev.at_utc}-${idx}`} className="hover:bg-surface-hover">
                      <td className="num py-2 pr-3 text-ink-secondary">{formatUtc(ev.at_utc)}</td>
                      <td className="py-2 pr-3">
                        <Badge tone="neutral">{humanizeCode(ev.action)}</Badge>
                      </td>
                      <td className="py-2 pr-3">
                        <div className="text-ink">{humanizeCode(ev.check)}</div>
                        <div className="text-[10px] text-ink-muted">{humanizeCode(ev.reason)}</div>
                      </td>
                      <td className="py-2">
                        <Badge tone={healthTone(ev.severity)}>{ev.severity}</Badge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {history.data && (
              <Pagination
                offset={history.data.offset}
                limit={history.data.limit}
                nextOffset={history.data.next_offset}
                count={history.data.items.length}
                onChange={setHistoryOffset}
              />
            )}
          </StatePanel>
        </Card>
      </div>
    </div>
  );
}
