import { useState } from 'react';
import {
  useDatasetCandles,
  useDatasetDetail,
  useDatasetGovernance,
  useDatasetManifests,
  useDatasetQuarantine,
  useDatasets,
  useIngestionJobAttempts,
  useIngestionPlanJobs,
  useIngestionPlans,
  useQualityInvalidRecords,
  useQualityMissingIntervals,
  useQualityReadiness,
  useQualityReportDetail,
  useQualityReports,
  useReferenceCalendar,
  useReferenceCorpActions,
  useReferenceCoverage,
  useReferenceStatus,
} from '../api/queries';
import { CandlestickVolumeChart } from '../components/Charts';
import {
  Badge,
  Card,
  KeyValueGrid,
  Pagination,
  ScopeBadge,
  StatePanel,
} from '../components/ui';
import { healthTone } from '../components/tones';
import { formatBytes, formatExactDecimal, formatUtc, humanizeCode, shortDigest } from '../lib/format';

type DataSubTab = 'datasets' | 'quality' | 'reference' | 'ingestion';

export function DataExplorerView() {
  const [subTab, setSubTab] = useState<DataSubTab>('datasets');
  const [dsOffset, setDsOffset] = useState(0);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);

  // Candle query controls (bounded — never loads unbounded ranges automatically).
  const [instrumentId, setInstrumentId] = useState('SYN:EQ:AAA');
  const [timeframe, setTimeframe] = useState('1m');
  const [candleStart, setCandleStart] = useState('2025-01-02T00:00:00Z');
  const [candleEnd, setCandleEnd] = useState('2025-01-10T23:59:59Z');
  const [candlesEnabled, setCandlesEnabled] = useState(false);
  const [candleOffset, setCandleOffset] = useState(0);
  const [manifestOffset, setManifestOffset] = useState(0);
  const [quarantineOffset, setQuarantineOffset] = useState(0);

  // Quality state
  const [selectedRevision, setSelectedRevision] = useState<number | null>(null);
  const [invalidOffset, setInvalidOffset] = useState(0);
  const [missingOffset, setMissingOffset] = useState(0);

  // Reference state
  const [refStart, setRefStart] = useState('2025-01-01');
  const [refEnd, setRefEnd] = useState('2025-01-31');
  const [refInst, setRefInst] = useState('SYN:EQ:AAA');
  const [refIndex, setRefIndex] = useState('SYN:IDX:NIFTY50');

  // Ingestion state
  const [planOffset, setPlanOffset] = useState(0);
  const [selectedPlanId, setSelectedPlanId] = useState<string | null>(null);
  const [jobStatusFilter, setJobStatusFilter] = useState('');
  const [jobOffset, setJobOffset] = useState(0);
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [attemptOffset, setAttemptOffset] = useState(0);

  const datasets = useDatasets(20, dsOffset);
  const dsItems = datasets.data?.data.items ?? [];
  const activeDs =
    dsItems.find((d) => `${d.dataset_id}::${d.dataset_version}` === selectedKey) ?? dsItems[0] ?? null;
  const dsId = activeDs?.dataset_id ?? null;
  const dsVer = activeDs?.dataset_version ?? null;

  const dsDetail = useDatasetDetail(dsId, dsVer);
  const dsGov = useDatasetGovernance(dsId, dsVer);
  const dsManifests = useDatasetManifests(dsId, dsVer, 15, manifestOffset);
  const dsQuarantine = useDatasetQuarantine(dsId, dsVer, 15, quarantineOffset);
  const candles = useDatasetCandles({
    datasetId: dsId,
    version: dsVer,
    instrumentId,
    timeframe,
    start: candleStart,
    end: candleEnd,
    limit: 500,
    offset: candleOffset,
    enabled: candlesEnabled,
  });

  const qReports = useQualityReports(dsId, dsVer, 15, 0);
  const qItems = qReports.data?.data.items ?? [];
  const activeRevision = selectedRevision ?? qItems[0]?.revision ?? null;
  const qDetail = useQualityReportDetail(dsId, dsVer, activeRevision);
  const qReadiness = useQualityReadiness(dsId, dsVer, activeRevision);
  const qInvalid = useQualityInvalidRecords(dsId, dsVer, activeRevision, 15, invalidOffset);
  const qMissing = useQualityMissingIntervals(dsId, dsVer, activeRevision, 15, missingOffset);

  const refStatus = useReferenceStatus();
  const refCalendar = useReferenceCalendar(refStart, refEnd, undefined, 31, 0, subTab === 'reference');
  const refCorp = useReferenceCorpActions(refInst, refStart, refEnd, 20, 0, subTab === 'reference');
  const refCov = useReferenceCoverage(refIndex, refStart, refEnd, undefined, 20, 0, subTab === 'reference');

  const plans = useIngestionPlans(15, planOffset);
  const planItems = plans.data?.data.items ?? [];
  const activePlanId = selectedPlanId ?? planItems[0]?.plan_id ?? null;
  const jobs = useIngestionPlanJobs(activePlanId, jobStatusFilter || undefined, 15, jobOffset);
  const jobItems = jobs.data?.data.items ?? [];
  const activeJobId = selectedJobId ?? jobItems[0]?.job_id ?? null;
  const attempts = useIngestionJobAttempts(activeJobId, 15, attemptOffset);

  const tabs: Array<{ id: DataSubTab; label: string }> = [
    { id: 'datasets', label: 'Datasets & Candles' },
    { id: 'quality', label: 'Quality & Readiness' },
    { id: 'reference', label: 'Reference Data' },
    { id: 'ingestion', label: 'Ingestion Plans & Jobs' },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap gap-1.5 border-b border-border pb-2">
        {tabs.map((t) => (
          <button
            key={t.id}
            type="button"
            onClick={() => setSubTab(t.id)}
            className={`rounded border px-3 py-1.5 text-xs font-medium transition ${
              subTab === t.id
                ? 'border-accent/50 bg-accent/15 text-accent'
                : 'border-border bg-panel text-ink-secondary hover:bg-surface-hover'
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {subTab === 'datasets' && (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
          <Card title="Warehouse Datasets" subtitle="Immutable manifests & dataset versions" className="xl:col-span-4">
            <StatePanel
              loading={datasets.isLoading}
              error={datasets.error}
              empty={dsItems.length === 0}
              emptyTitle="No warehouse datasets"
              emptyDetail="The local SQLite warehouse catalog has zero registered datasets."
              onRetry={() => void datasets.refetch()}
            >
              <div className="space-y-1.5">
                {dsItems.map((d) => {
                  const key = `${d.dataset_id}::${d.dataset_version}`;
                  const active = activeDs && `${activeDs.dataset_id}::${activeDs.dataset_version}` === key;
                  return (
                    <button
                      key={key}
                      type="button"
                      onClick={() => {
                        setSelectedKey(key);
                        setSelectedRevision(null);
                        setManifestOffset(0);
                        setQuarantineOffset(0);
                        setCandleOffset(0);
                      }}
                      className={`w-full rounded border px-2.5 py-2 text-left transition ${
                        active
                          ? 'border-accent/60 bg-accent/10'
                          : 'border-border bg-surface hover:bg-surface-hover'
                      }`}
                    >
                      <div className="flex items-center justify-between gap-2">
                        <span className="num truncate text-xs font-semibold text-ink">{d.dataset_id}</span>
                        <Badge tone={d.lifecycle_state === 'SEALED' ? 'ok' : 'warn'}>{d.lifecycle_state}</Badge>
                      </div>
                      <div className="num mt-0.5 text-[10px] text-ink-muted">
                        v{d.dataset_version} · {d.layer} · {d.manifest_count} files
                      </div>
                      <div className="mt-1 flex flex-wrap gap-1">
                        <ScopeBadge scope={d.scope} />
                        <Badge tone="neutral">{humanizeCode(d.adjustment_status)}</Badge>
                      </div>
                    </button>
                  );
                })}
              </div>
              {datasets.data && (
                <Pagination
                  offset={datasets.data.data.offset}
                  limit={datasets.data.data.limit}
                  nextOffset={datasets.data.data.next_offset}
                  count={dsItems.length}
                  onChange={setDsOffset}
                />
              )}
            </StatePanel>
          </Card>

          <div className="space-y-4 xl:col-span-8">
            <Card
              title="Provenance & Governance"
              subtitle={dsId ? `${dsId} @ ${dsVer}` : 'Select a dataset'}
              right={dsDetail.data ? <ScopeBadge scope={dsDetail.data.data.scope} /> : null}
            >
              <StatePanel
                loading={dsDetail.isLoading}
                error={dsDetail.error}
                empty={!activeDs}
                emptyTitle="No dataset selected"
                onRetry={() => void dsDetail.refetch()}
              >
                {dsDetail.data && (
                  <div className="space-y-3">
                    <KeyValueGrid
                      cols={3}
                      rows={[
                        { label: 'Source', value: dsDetail.data.data.dataset.source },
                        { label: 'Layer', value: dsDetail.data.data.dataset.layer },
                        { label: 'Adjustment', value: humanizeCode(dsDetail.data.data.dataset.adjustment_status) },
                        { label: 'Integrity', value: dsDetail.data.data.integrity },
                        { label: 'Snapshot SHA-256', value: shortDigest(dsDetail.data.data.dataset.snapshot_digest, 16) },
                        { label: 'Sealed (UTC)', value: formatUtc(dsDetail.data.data.dataset.sealed_at_utc) },
                      ]}
                    />
                    {dsGov.data && (
                      <div className="flex flex-wrap gap-1.5">
                        <Badge tone={dsGov.data.data.catalog_licensing_verified ? 'ok' : 'warn'}>
                          Licensing: {dsGov.data.data.catalog_licensing_verified ? 'verified' : 'unverified'}
                        </Badge>
                        <Badge tone={dsGov.data.data.catalog_official_calendar_verified ? 'ok' : 'warn'}>
                          Official Calendar: {dsGov.data.data.catalog_official_calendar_verified ? 'verified' : 'unverified'}
                        </Badge>
                        <Badge tone={dsGov.data.data.catalog_historical_constituents_verified ? 'ok' : 'warn'}>
                          Constituents: {dsGov.data.data.catalog_historical_constituents_verified ? 'verified' : 'unverified'}
                        </Badge>
                        <Badge tone={dsGov.data.data.catalog_raw_execution_prices_available ? 'ok' : 'warn'}>
                          Raw Exec Prices: {dsGov.data.data.catalog_raw_execution_prices_available ? 'yes' : 'no'}
                        </Badge>
                      </div>
                    )}
                    {dsDetail.data.data.blocking_reasons.length > 0 && (
                      <div className="flex flex-wrap gap-1.5">
                        {dsDetail.data.data.blocking_reasons.map((r) => (
                          <Badge key={r} tone="crit">
                            {humanizeCode(r)}
                          </Badge>
                        ))}
                      </div>
                    )}
                  </div>
                )}
              </StatePanel>
            </Card>

            <Card
              title="Bounded Candlestick & Volume Explorer"
              subtitle="Queries up to 500 verified Parquet bars per page (max 366-day window)"
            >
              <form
                className="mb-3 grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-5"
                onSubmit={(e) => {
                  e.preventDefault();
                  setCandleOffset(0);
                  setCandlesEnabled(true);
                  if (candlesEnabled) void candles.refetch();
                }}
              >
                <input
                  aria-label="Instrument ID"
                  value={instrumentId}
                  onChange={(e) => setInstrumentId(e.target.value)}
                  placeholder="SYN:EQ:AAA"
                  className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
                />
                <select
                  aria-label="Timeframe"
                  value={timeframe}
                  onChange={(e) => setTimeframe(e.target.value)}
                  className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
                >
                  <option value="1m">1m</option>
                  <option value="5m">5m</option>
                  <option value="15m">15m</option>
                  <option value="1h">1h</option>
                  <option value="1d">1d</option>
                </select>
                <input
                  aria-label="Start UTC"
                  value={candleStart}
                  onChange={(e) => setCandleStart(e.target.value)}
                  className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
                />
                <input
                  aria-label="End UTC"
                  value={candleEnd}
                  onChange={(e) => setCandleEnd(e.target.value)}
                  className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
                />
                <button
                  type="submit"
                  disabled={!activeDs}
                  className="rounded border border-accent/40 bg-accent/15 px-3 py-1.5 text-xs font-medium text-accent hover:bg-accent/25 disabled:opacity-40"
                >
                  Load Candles
                </button>
              </form>

              {!candlesEnabled ? (
                <p className="rounded border border-dashed border-border py-6 text-center text-xs text-ink-muted">
                  Enter an instrument ID and UTC range, then click <strong>Load Candles</strong> to inspect verified Parquet bars.
                </p>
              ) : (
                <StatePanel
                  loading={candles.isLoading}
                  error={candles.error}
                  empty={candles.data?.data.items.length === 0}
                  emptyTitle="No candles in requested range"
                  emptyDetail="Verify the instrument ID, timeframe, and UTC window."
                  onRetry={() => void candles.refetch()}
                >
                  {candles.data && (
                    <div className="space-y-3">
                      <div className="flex flex-wrap items-center gap-2 text-[11px] text-ink-muted">
                        <ScopeBadge scope={candles.data.data.scope} />
                        <Badge tone="neutral">{humanizeCode(candles.data.data.adjustment_status)}</Badge>
                        <span className="num">Verified files: {candles.data.data.verified_files}</span>
                        <span className="num">Snapshot: {shortDigest(candles.data.data.snapshot_digest)}</span>
                      </div>
                      <CandlestickVolumeChart candles={candles.data.data.items} />
                      <div className="overflow-x-auto">
                        <table className="w-full min-w-[600px] border-collapse text-left text-[11px]">
                          <thead>
                            <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                              <th className="py-1 pr-2">Bar Open (UTC)</th>
                              <th className="py-1 pr-2 text-right">Open</th>
                              <th className="py-1 pr-2 text-right">High</th>
                              <th className="py-1 pr-2 text-right">Low</th>
                              <th className="py-1 pr-2 text-right">Close</th>
                              <th className="py-1 pr-2 text-right">Volume</th>
                              <th className="py-1">Avail</th>
                            </tr>
                          </thead>
                          <tbody className="divide-y divide-border/60">
                            {candles.data.data.items.slice(0, 12).map((c) => (
                              <tr key={`${c.bar_open_time}-${c.instrument_id}`}>
                                <td className="num py-1 pr-2 text-ink-secondary">{formatUtc(c.bar_open_time)}</td>
                                <td className="num py-1 pr-2 text-right text-ink">{formatExactDecimal(c.open)}</td>
                                <td className="num py-1 pr-2 text-right text-ink">{formatExactDecimal(c.high)}</td>
                                <td className="num py-1 pr-2 text-right text-ink">{formatExactDecimal(c.low)}</td>
                                <td className="num py-1 pr-2 text-right text-ink">{formatExactDecimal(c.close)}</td>
                                <td className="num py-1 pr-2 text-right text-ink-secondary">
                                  {c.volume !== null ? c.volume.toLocaleString() : '—'}
                                </td>
                                <td className="py-1 text-ink-muted">{humanizeCode(c.availability_source)}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>
                      <Pagination
                        offset={candles.data.data.offset}
                        limit={candles.data.data.limit}
                        nextOffset={candles.data.data.next_offset}
                        count={candles.data.data.items.length}
                        onChange={setCandleOffset}
                      />
                    </div>
                  )}
                </StatePanel>
              )}
            </Card>

            <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
              <Card title="Parquet Manifests">
                <StatePanel
                  loading={dsManifests.isLoading}
                  error={dsManifests.error}
                  empty={dsManifests.data?.data.items.length === 0}
                  emptyTitle="No manifests"
                >
                  <div className="overflow-x-auto">
                    <table className="w-full border-collapse text-left text-[11px]">
                      <thead>
                        <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                          <th className="py-1 pr-2">TF</th>
                          <th className="py-1 pr-2 text-right">Rows</th>
                          <th className="py-1 pr-2 text-right">Size</th>
                          <th className="py-1">State</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border/60">
                        {(dsManifests.data?.data.items ?? []).map((m) => (
                          <tr key={m.file_id}>
                            <td className="num py-1 pr-2 text-ink">{m.timeframe}</td>
                            <td className="num py-1 pr-2 text-right text-ink-secondary">{m.row_count.toLocaleString()}</td>
                            <td className="num py-1 pr-2 text-right text-ink-muted">{formatBytes(m.file_size_bytes)}</td>
                            <td className="py-1">
                              <Badge tone="neutral">{m.publication_state}</Badge>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  {dsManifests.data && (
                    <Pagination
                      offset={dsManifests.data.data.offset}
                      limit={dsManifests.data.data.limit}
                      nextOffset={dsManifests.data.data.next_offset}
                      count={dsManifests.data.data.items.length}
                      onChange={setManifestOffset}
                    />
                  )}
                </StatePanel>
              </Card>

              <Card title="Quarantine Batches">
                <StatePanel
                  loading={dsQuarantine.isLoading}
                  error={dsQuarantine.error}
                  empty={dsQuarantine.data?.data.items.length === 0}
                  emptyTitle="Zero quarantined batches"
                  emptyDetail="No rejected or quarantined batches recorded for this dataset version."
                >
                  <div className="overflow-x-auto">
                    <table className="w-full border-collapse text-left text-[11px]">
                      <thead>
                        <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                          <th className="py-1 pr-2">ID</th>
                          <th className="py-1 pr-2 text-right">Rej</th>
                          <th className="py-1 text-right">Quar</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-border/60">
                        {(dsQuarantine.data?.data.items ?? []).map((q) => (
                          <tr key={q.quarantine_id}>
                            <td className="num py-1 pr-2 text-ink">{shortDigest(q.quarantine_id, 14)}</td>
                            <td className="num py-1 pr-2 text-right text-crit">{q.rejected_rows}</td>
                            <td className="num py-1 text-right text-warn">{q.quarantined_rows}</td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                  {dsQuarantine.data && (
                    <Pagination
                      offset={dsQuarantine.data.data.offset}
                      limit={dsQuarantine.data.data.limit}
                      nextOffset={dsQuarantine.data.data.next_offset}
                      count={dsQuarantine.data.data.items.length}
                      onChange={setQuarantineOffset}
                    />
                  )}
                </StatePanel>
              </Card>
            </div>
          </div>
        </div>
      )}

      {subTab === 'quality' && (
        <div className="space-y-4">
          <Card
            title="Quality Report Revisions"
            subtitle={dsId ? `Dataset: ${dsId} @ ${dsVer}` : 'Select a dataset in Datasets & Candles first'}
            right={
              qItems.length > 0 ? (
                <select
                  aria-label="Quality report revision"
                  value={activeRevision ?? ''}
                  onChange={(e) => {
                    setSelectedRevision(Number(e.target.value));
                    setInvalidOffset(0);
                    setMissingOffset(0);
                  }}
                  className="num rounded border border-border-strong bg-surface px-2 py-1 text-xs text-ink"
                >
                  {qItems.map((r) => (
                    <option key={r.revision} value={r.revision}>
                      Rev {r.revision} ({r.readiness_policy_version})
                    </option>
                  ))}
                </select>
              ) : null
            }
          >
            <StatePanel
              loading={qReports.isLoading || qDetail.isLoading}
              error={qReports.error ?? qDetail.error}
              empty={qItems.length === 0}
              emptyTitle="No quality reports persisted"
              emptyDetail="Run the offline quality reconciler to generate reports for this dataset."
            >
              {qDetail.data && (
                <KeyValueGrid
                  cols={4}
                  rows={[
                    { label: 'Scope', value: qDetail.data.data.scope },
                    { label: 'Coverage %', value: `${formatExactDecimal(qDetail.data.data.metrics.coverage_pct)}%` },
                    { label: 'Expected Bars', value: String(qDetail.data.data.metrics.expected_candles) },
                    { label: 'Valid Observed', value: String(qDetail.data.data.metrics.valid_observed_candles) },
                    { label: 'Missing Intervals', value: String(qDetail.data.data.metrics.missing_intervals) },
                    { label: 'Invalid OHLCV', value: String(qDetail.data.data.metrics.invalid_ohlcv_records) },
                    { label: 'Quarantined', value: String(qDetail.data.data.metrics.quarantined_records) },
                    { label: 'Unknown Avail', value: String(qDetail.data.data.metrics.unknown_availability_records) },
                  ]}
                />
              )}
            </StatePanel>
          </Card>

          <Card title="Research Purpose Readiness Gates">
            <StatePanel loading={qReadiness.isLoading} error={qReadiness.error} empty={!qReadiness.data}>
              <div className="grid grid-cols-1 gap-2 sm:grid-cols-2 xl:grid-cols-3">
                {(qReadiness.data?.data.assessments ?? []).map((a) => (
                  <div key={a.purpose} className="rounded border border-border bg-surface p-2.5 text-[11px]">
                    <div className="flex items-center justify-between gap-2">
                      <span className="font-semibold text-ink">{humanizeCode(a.purpose)}</span>
                      <Badge tone={healthTone(a.status)}>{a.status}</Badge>
                    </div>
                    {a.blocking_reasons.length > 0 && (
                      <div className="mt-1.5 flex flex-wrap gap-1">
                        {a.blocking_reasons.map((b) => (
                          <span key={b} className="rounded bg-panel px-1.5 py-0.5 text-[10px] text-ink-muted">
                            {humanizeCode(b)}
                          </span>
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            </StatePanel>
          </Card>

          <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
            <Card title="Invalid & Conflicting Records">
              <StatePanel
                loading={qInvalid.isLoading}
                error={qInvalid.error}
                empty={qInvalid.data?.data.items.length === 0}
                emptyTitle="Zero invalid records"
              >
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[440px] border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Instrument</th>
                        <th className="py-1 pr-2 text-right">OHLCV</th>
                        <th className="py-1 pr-2 text-right">Out Sess</th>
                        <th className="py-1 pr-2 text-right">Conflict</th>
                        <th className="py-1 text-right">Dup</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(qInvalid.data?.data.items ?? []).map((row) => (
                        <tr key={`${row.instrument_id}-${row.timeframe}`}>
                          <td className="num py-1 pr-2 text-ink">{row.instrument_id}</td>
                          <td className="num py-1 pr-2 text-right text-crit">{row.invalid_ohlcv_records}</td>
                          <td className="num py-1 pr-2 text-right text-warn">{row.out_of_session_records}</td>
                          <td className="num py-1 pr-2 text-right text-warn">{row.conflicting_records}</td>
                          <td className="num py-1 text-right text-ink-secondary">{row.duplicate_records}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {qInvalid.data && (
                  <Pagination
                    offset={qInvalid.data.data.offset}
                    limit={qInvalid.data.data.limit}
                    nextOffset={qInvalid.data.data.next_offset}
                    count={qInvalid.data.data.items.length}
                    onChange={setInvalidOffset}
                  />
                )}
              </StatePanel>
            </Card>

            <Card title="Missing Intervals">
              <StatePanel
                loading={qMissing.isLoading}
                error={qMissing.error}
                empty={qMissing.data?.data.items.length === 0}
                emptyTitle="Zero missing intervals"
              >
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[460px] border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Instrument</th>
                        <th className="py-1 pr-2">Date</th>
                        <th className="py-1 pr-2 text-right">Bars</th>
                        <th className="py-1">Cause</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(qMissing.data?.data.items ?? []).map((m, i) => (
                        <tr key={`${m.instrument_id}-${m.trading_date}-${i}`}>
                          <td className="num py-1 pr-2 text-ink">{m.instrument_id}</td>
                          <td className="num py-1 pr-2 text-ink-secondary">{m.trading_date}</td>
                          <td className="num py-1 pr-2 text-right text-warn">{m.missing_bars}</td>
                          <td className="py-1 text-ink-muted">{humanizeCode(m.cause)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {qMissing.data && (
                  <Pagination
                    offset={qMissing.data.data.offset}
                    limit={qMissing.data.data.limit}
                    nextOffset={qMissing.data.data.next_offset}
                    count={qMissing.data.data.items.length}
                    onChange={setMissingOffset}
                  />
                )}
              </StatePanel>
            </Card>
          </div>
        </div>
      )}

      {subTab === 'reference' && (
        <div className="space-y-4">
          <Card title="Reference Snapshot Status">
            <StatePanel loading={refStatus.isLoading} error={refStatus.error}>
              {refStatus.data && (
                <KeyValueGrid
                  cols={4}
                  rows={[
                    { label: 'Scope', value: refStatus.data.data.scope },
                    { label: 'Verification', value: refStatus.data.data.verification },
                    { label: 'Snapshot ID', value: refStatus.data.data.snapshot_id ?? 'None' },
                    { label: 'Synthetic Imports', value: refStatus.data.data.contains_synthetic_imports ? 'YES' : 'NO' },
                  ]}
                />
              )}
            </StatePanel>
          </Card>

          <div className="grid grid-cols-1 gap-2 sm:grid-cols-4">
            <input
              aria-label="Reference start date"
              type="date"
              value={refStart}
              onChange={(e) => setRefStart(e.target.value)}
              className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
            />
            <input
              aria-label="Reference end date"
              type="date"
              value={refEnd}
              onChange={(e) => setRefEnd(e.target.value)}
              className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
            />
            <input
              aria-label="Instrument for corporate actions"
              value={refInst}
              onChange={(e) => setRefInst(e.target.value)}
              placeholder="SYN:EQ:AAA"
              className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
            />
            <input
              aria-label="Index for constituent coverage"
              value={refIndex}
              onChange={(e) => setRefIndex(e.target.value)}
              placeholder="SYN:IDX:NIFTY50"
              className="num rounded border border-border-strong bg-surface px-2 py-1.5 text-xs text-ink"
            />
          </div>

          <div className="grid grid-cols-1 gap-4 xl:grid-cols-3">
            <Card title="Exchange Calendar">
              <StatePanel
                loading={refCalendar.isLoading}
                error={refCalendar.error}
                empty={refCalendar.data?.data.items.length === 0}
                emptyTitle="No calendar entries"
              >
                <div className="max-h-72 overflow-auto">
                  <table className="w-full border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Date</th>
                        <th className="py-1 pr-2">Status</th>
                        <th className="py-1">Evidence</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(refCalendar.data?.data.items ?? []).map((d) => (
                        <tr key={d.trading_date}>
                          <td className="num py-1 pr-2 text-ink">{d.trading_date}</td>
                          <td className="py-1 pr-2 text-ink-secondary">{humanizeCode(d.status)}</td>
                          <td className="py-1">
                            <Badge tone={healthTone(d.evidence)}>{d.evidence}</Badge>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </StatePanel>
            </Card>

            <Card title="Corporate Actions">
              <StatePanel
                loading={refCorp.isLoading}
                error={refCorp.error}
                empty={refCorp.data?.data.items.length === 0}
                emptyTitle="No corporate actions"
              >
                <ul className="space-y-2 text-[11px]">
                  {(refCorp.data?.data.items ?? []).map((ca) => (
                    <li key={ca.action_id} className="rounded border border-border bg-surface p-2">
                      <div className="flex items-center justify-between gap-2">
                        <span className="font-semibold text-ink">{humanizeCode(ca.action_type)}</span>
                        <Badge tone="neutral">Ex {ca.ex_date}</Badge>
                      </div>
                      <p className="num mt-0.5 text-ink-muted">
                        Ratio: {ca.ratio_numerator ?? '—'}:{ca.ratio_denominator ?? '—'} · Cash:{' '}
                        {ca.cash_amount_inr ? `₹${ca.cash_amount_inr}` : '—'}
                      </p>
                    </li>
                  ))}
                </ul>
              </StatePanel>
            </Card>

            <Card title="Constituent Coverage">
              <StatePanel loading={refCov.isLoading} error={refCov.error} empty={!refCov.data}>
                {refCov.data && (
                  <div className="space-y-2 text-[11px]">
                    <div className="flex items-center gap-2">
                      <Badge tone={refCov.data.data.recorded_complete ? 'ok' : 'warn'}>
                        {refCov.data.data.recorded_complete ? 'complete' : 'incomplete'}
                      </Badge>
                      <ScopeBadge scope={refCov.data.data.scope} />
                    </div>
                    <p className="text-ink-muted">
                      Uncovered ranges: {refCov.data.data.uncovered_date_ranges.length}
                    </p>
                    {refCov.data.data.uncovered_date_ranges.map(([a, b]) => (
                      <div key={`${a}-${b}`} className="num rounded border border-warn/30 bg-warn/10 px-2 py-1 text-warn">
                        {a} → {b}
                      </div>
                    ))}
                  </div>
                )}
              </StatePanel>
            </Card>
          </div>
        </div>
      )}

      {subTab === 'ingestion' && (
        <div className="grid grid-cols-1 gap-4 xl:grid-cols-12">
          <Card title="Ingestion Plans" className="xl:col-span-4">
            <StatePanel
              loading={plans.isLoading}
              error={plans.error}
              empty={planItems.length === 0}
              emptyTitle="No ingestion plans"
              emptyDetail="The SQLite ingestion ops database has zero plans."
            >
              <div className="space-y-1.5">
                {planItems.map((p) => (
                  <button
                    key={p.plan_id}
                    type="button"
                    onClick={() => {
                      setSelectedPlanId(p.plan_id);
                      setJobOffset(0);
                      setSelectedJobId(null);
                    }}
                    className={`w-full rounded border px-2.5 py-2 text-left text-[11px] transition ${
                      p.plan_id === activePlanId
                        ? 'border-accent/60 bg-accent/10'
                        : 'border-border bg-surface hover:bg-surface-hover'
                    }`}
                  >
                    <div className="num truncate font-semibold text-ink">{shortDigest(p.plan_id, 22)}</div>
                    <div className="num text-ink-muted">
                      {p.provider} · {p.timeframe} · {p.total_jobs} jobs
                    </div>
                    <div className="num text-[10px] text-ink-muted">
                      pub {p.total_published_rows} / ret {p.total_returned_rows} / q {p.total_quarantined_rows}
                    </div>
                  </button>
                ))}
              </div>
              {plans.data && (
                <Pagination
                  offset={plans.data.data.offset}
                  limit={plans.data.data.limit}
                  nextOffset={plans.data.data.next_offset}
                  count={planItems.length}
                  onChange={setPlanOffset}
                />
              )}
            </StatePanel>
          </Card>

          <div className="space-y-4 xl:col-span-8">
            <Card
              title="Jobs in Plan"
              right={
                <select
                  aria-label="Filter jobs by status"
                  value={jobStatusFilter}
                  onChange={(e) => {
                    setJobStatusFilter(e.target.value);
                    setJobOffset(0);
                  }}
                  className="rounded border border-border-strong bg-surface px-2 py-1 text-[11px] text-ink"
                >
                  <option value="">All statuses</option>
                  <option value="PENDING">PENDING</option>
                  <option value="COMPLETED">COMPLETED</option>
                  <option value="FAILED_RETRYABLE">FAILED_RETRYABLE</option>
                  <option value="FAILED_TERMINAL">FAILED_TERMINAL</option>
                  <option value="PARTIAL_OR_QUALITY_BLOCKED">PARTIAL_OR_QUALITY_BLOCKED</option>
                </select>
              }
            >
              <StatePanel
                loading={jobs.isLoading}
                error={jobs.error}
                empty={jobItems.length === 0}
                emptyTitle="No matching jobs"
              >
                <div className="overflow-x-auto">
                  <table className="w-full min-w-[540px] border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">Instrument</th>
                        <th className="py-1 pr-2">Status</th>
                        <th className="py-1 pr-2 text-right">Att</th>
                        <th className="py-1 text-right">Pub / Ret</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {jobItems.map((j) => (
                        <tr
                          key={j.job_id}
                          onClick={() => {
                            setSelectedJobId(j.job_id);
                            setAttemptOffset(0);
                          }}
                          className={`cursor-pointer ${
                            j.job_id === activeJobId ? 'bg-accent/10' : 'hover:bg-surface-hover'
                          }`}
                        >
                          <td className="num py-1.5 pr-2 text-ink">{j.instrument_id}</td>
                          <td className="py-1.5 pr-2">
                            <Badge tone={healthTone(j.status.toLowerCase())}>{humanizeCode(j.status)}</Badge>
                          </td>
                          <td className="num py-1.5 pr-2 text-right text-ink-secondary">
                            {j.attempt_count}/{j.max_attempts}
                          </td>
                          <td className="num py-1.5 text-right text-ink-secondary">
                            {j.published_rows} / {j.returned_rows}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {jobs.data && (
                  <Pagination
                    offset={jobs.data.data.offset}
                    limit={jobs.data.data.limit}
                    nextOffset={jobs.data.data.next_offset}
                    count={jobItems.length}
                    onChange={setJobOffset}
                  />
                )}
              </StatePanel>
            </Card>

            <Card title="Attempt History" subtitle={activeJobId ? `Job ${shortDigest(activeJobId, 20)}` : 'Click a job row'}>
              <StatePanel
                loading={attempts.isLoading}
                error={attempts.error}
                empty={(attempts.data?.data.items.length ?? 0) === 0}
                emptyTitle="No attempts recorded"
              >
                <div className="overflow-x-auto">
                  <table className="w-full border-collapse text-left text-[11px]">
                    <thead>
                      <tr className="border-b border-border text-[10px] uppercase tracking-wider text-ink-muted">
                        <th className="py-1 pr-2">#</th>
                        <th className="py-1 pr-2">Started (UTC)</th>
                        <th className="py-1 pr-2">Outcome</th>
                        <th className="py-1 pr-2 text-right">HTTP</th>
                        <th className="py-1">Failure</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-border/60">
                      {(attempts.data?.data.items ?? []).map((a) => (
                        <tr key={a.attempt_number}>
                          <td className="num py-1 pr-2 text-ink">{a.attempt_number}</td>
                          <td className="num py-1 pr-2 text-ink-secondary">{formatUtc(a.started_at_utc)}</td>
                          <td className="py-1 pr-2">
                            <Badge tone="neutral">{humanizeCode(a.outcome)}</Badge>
                          </td>
                          <td className="num py-1 pr-2 text-right text-ink-secondary">{a.http_attempts_used}</td>
                          <td className="py-1 text-ink-muted">{a.failure_category ?? '—'}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                {attempts.data && (
                  <Pagination
                    offset={attempts.data.data.offset}
                    limit={attempts.data.data.limit}
                    nextOffset={attempts.data.data.next_offset}
                    count={attempts.data.data.items.length}
                    onChange={setAttemptOffset}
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
