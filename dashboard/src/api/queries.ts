import { useQuery, type UseQueryResult } from '@tanstack/react-query';
import { ApiError, apiGet } from './client';
import type { components, paths } from './schema';

export type Schemas = components['schemas'];

type GetOk<P extends keyof paths> = paths[P] extends {
  get: { responses: { 200: { content: { 'application/json': infer R } } } };
}
  ? R
  : never;

export type SystemStatusResponse = GetOk<'/api/v1/system/status'>;
export type MonitoringStatusResponse = GetOk<'/api/v1/monitoring/status'>;
export type ActiveAlertsResponse = GetOk<'/api/v1/monitoring/alerts/active'>;
export type AlertHistoryResponse = GetOk<'/api/v1/monitoring/alerts/history'>;

export type DatasetListResponse = GetOk<'/api/v1/warehouse/datasets'>;
export type DatasetDetailResponse = GetOk<'/api/v1/warehouse/datasets/{dataset_id}/{version}'>;
export type DatasetGovernanceResponse = GetOk<'/api/v1/warehouse/datasets/{dataset_id}/{version}/governance'>;
export type DatasetManifestsResponse = GetOk<'/api/v1/warehouse/datasets/{dataset_id}/{version}/manifests'>;
export type DatasetQuarantineResponse = GetOk<'/api/v1/warehouse/datasets/{dataset_id}/{version}/quarantine'>;
export type DatasetCandlesResponse = GetOk<'/api/v1/warehouse/datasets/{dataset_id}/{version}/candles'>;

export type QualityReportsResponse = GetOk<'/api/v1/quality/datasets/{dataset_id}/{version}/reports'>;
export type QualityReportDetailResponse = GetOk<'/api/v1/quality/datasets/{dataset_id}/{version}/reports/{revision}'>;
export type QualityInvalidResponse = GetOk<'/api/v1/quality/datasets/{dataset_id}/{version}/reports/{revision}/invalid-records'>;
export type QualityMissingResponse = GetOk<'/api/v1/quality/datasets/{dataset_id}/{version}/reports/{revision}/missing-intervals'>;
export type QualityReadinessResponse = GetOk<'/api/v1/quality/datasets/{dataset_id}/{version}/reports/{revision}/readiness'>;

export type ReferenceStatusResponse = GetOk<'/api/v1/reference/status'>;
export type ReferenceCalendarResponse = GetOk<'/api/v1/reference/calendar'>;
export type ReferenceCorpActionsResponse = GetOk<'/api/v1/reference/corporate-actions'>;
export type ReferenceCoverageResponse = GetOk<'/api/v1/reference/constituent-coverage'>;

export type IngestionPlansResponse = GetOk<'/api/v1/ingestion/plans'>;
export type IngestionPlanDetailResponse = GetOk<'/api/v1/ingestion/plans/{plan_id}'>;
export type IngestionPlanJobsResponse = GetOk<'/api/v1/ingestion/plans/{plan_id}/jobs'>;
export type IngestionJobDetailResponse = GetOk<'/api/v1/ingestion/jobs/{job_id}'>;
export type IngestionJobAttemptsResponse = GetOk<'/api/v1/ingestion/jobs/{job_id}/attempts'>;

export type BacktestsResponse = GetOk<'/api/v1/backtests'>;
export type BacktestDetailResponse = GetOk<'/api/v1/backtests/{run_id}'>;
export type BacktestEquityResponse = GetOk<'/api/v1/backtests/{run_id}/equity'>;
export type BacktestTradesResponse = GetOk<'/api/v1/backtests/{run_id}/trades'>;
export type BacktestDiagnosticsResponse = GetOk<'/api/v1/backtests/{run_id}/diagnostics'>;

export type AnalyticsReportsResponse = GetOk<'/api/v1/analytics/reports'>;
export type AnalyticsReportDetailResponse = GetOk<'/api/v1/analytics/reports/{report_id}'>;
export type AnalyticsBenchmarkResponse = GetOk<'/api/v1/analytics/reports/{report_id}/benchmark'>;

export type ExperimentsResponse = GetOk<'/api/v1/research/experiments'>;
export type ExperimentDetailResponse = GetOk<'/api/v1/research/experiments/{experiment_id}'>;
export type ExperimentTrialsResponse = GetOk<'/api/v1/research/experiments/{experiment_id}/trials'>;
export type ExperimentParetoResponse = GetOk<'/api/v1/research/experiments/{experiment_id}/pareto'>;
export type WalkForwardsResponse = GetOk<'/api/v1/research/walk-forwards'>;
export type WalkFoldsResponse = GetOk<'/api/v1/research/walk-forwards/{walk_id}/folds'>;
export type WalkStabilityResponse = GetOk<'/api/v1/research/walk-forwards/{walk_id}/stability'>;

export type ModelsResponse = GetOk<'/api/v1/models'>;
export type ModelDetailResponse = GetOk<'/api/v1/models/{model_id}'>;
export type ModelVerificationResponse = GetOk<'/api/v1/models/{model_id}/verification'>;

function enc(segment: string): string {
  return encodeURIComponent(segment);
}

export function shouldRetryQuery(failureCount: number, error: unknown): boolean {
  if (failureCount >= 1) return false;
  if (error instanceof ApiError && error.status >= 400 && error.status < 500) {
    return false;
  }
  if (error instanceof ApiError && error.status === 503) {
    // Missing/corrupt stores are deterministic until operator fixes configuration.
    return false;
  }
  return true;
}

const STATIC_STALE_MS = 30_000;

// --- System & Monitoring ---

export function useSystemStatus(): UseQueryResult<SystemStatusResponse> {
  return useQuery({
    queryKey: ['system', 'status'],
    queryFn: ({ signal }) => apiGet<SystemStatusResponse>('/system/status', undefined, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useMonitoringStatus(): UseQueryResult<MonitoringStatusResponse> {
  return useQuery({
    queryKey: ['monitoring', 'status'],
    queryFn: ({ signal }) => apiGet<MonitoringStatusResponse>('/monitoring/status', undefined, signal),
    staleTime: 10_000,
  });
}

export function useActiveAlerts(limit = 20, offset = 0): UseQueryResult<ActiveAlertsResponse> {
  return useQuery({
    queryKey: ['monitoring', 'alerts', 'active', limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ActiveAlertsResponse>('/monitoring/alerts/active', { limit, offset }, signal),
    staleTime: 10_000,
  });
}

export function useAlertHistory(limit = 25, offset = 0): UseQueryResult<AlertHistoryResponse> {
  return useQuery({
    queryKey: ['monitoring', 'alerts', 'history', limit, offset],
    queryFn: ({ signal }) =>
      apiGet<AlertHistoryResponse>('/monitoring/alerts/history', { limit, offset }, signal),
    staleTime: 10_000,
  });
}

// --- Warehouse ---

export function useDatasets(limit = 25, offset = 0): UseQueryResult<DatasetListResponse> {
  return useQuery({
    queryKey: ['warehouse', 'datasets', limit, offset],
    queryFn: ({ signal }) => apiGet<DatasetListResponse>('/warehouse/datasets', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useDatasetDetail(datasetId: string | null, version: string | null) {
  return useQuery({
    queryKey: ['warehouse', 'dataset', datasetId, version],
    queryFn: ({ signal }) =>
      apiGet<DatasetDetailResponse>(`/warehouse/datasets/${enc(datasetId!)}/${enc(version!)}`, undefined, signal),
    enabled: Boolean(datasetId && version),
    staleTime: STATIC_STALE_MS,
  });
}

export function useDatasetGovernance(datasetId: string | null, version: string | null) {
  return useQuery({
    queryKey: ['warehouse', 'governance', datasetId, version],
    queryFn: ({ signal }) =>
      apiGet<DatasetGovernanceResponse>(
        `/warehouse/datasets/${enc(datasetId!)}/${enc(version!)}/governance`,
        undefined,
        signal,
      ),
    enabled: Boolean(datasetId && version),
    staleTime: STATIC_STALE_MS,
  });
}

export function useDatasetManifests(
  datasetId: string | null,
  version: string | null,
  limit = 20,
  offset = 0,
) {
  return useQuery({
    queryKey: ['warehouse', 'manifests', datasetId, version, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<DatasetManifestsResponse>(
        `/warehouse/datasets/${enc(datasetId!)}/${enc(version!)}/manifests`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(datasetId && version),
    staleTime: STATIC_STALE_MS,
  });
}

export function useDatasetQuarantine(
  datasetId: string | null,
  version: string | null,
  limit = 20,
  offset = 0,
) {
  return useQuery({
    queryKey: ['warehouse', 'quarantine', datasetId, version, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<DatasetQuarantineResponse>(
        `/warehouse/datasets/${enc(datasetId!)}/${enc(version!)}/quarantine`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(datasetId && version),
    staleTime: STATIC_STALE_MS,
  });
}

export interface CandleQueryArgs {
  datasetId: string | null;
  version: string | null;
  instrumentId: string;
  timeframe: string;
  start: string;
  end: string;
  limit?: number;
  offset?: number;
  enabled: boolean;
}

export function useDatasetCandles(args: CandleQueryArgs) {
  return useQuery({
    queryKey: [
      'warehouse',
      'candles',
      args.datasetId,
      args.version,
      args.instrumentId,
      args.timeframe,
      args.start,
      args.end,
      args.limit ?? 500,
      args.offset ?? 0,
    ],
    queryFn: ({ signal }) =>
      apiGet<DatasetCandlesResponse>(
        `/warehouse/datasets/${enc(args.datasetId!)}/${enc(args.version!)}/candles`,
        {
          instrument_id: args.instrumentId,
          timeframe: args.timeframe,
          start: args.start,
          end: args.end,
          limit: args.limit ?? 500,
          offset: args.offset ?? 0,
        },
        signal,
      ),
    enabled:
      args.enabled &&
      Boolean(args.datasetId && args.version && args.instrumentId && args.timeframe && args.start && args.end),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Quality ---

export function useQualityReports(
  datasetId: string | null,
  version: string | null,
  limit = 20,
  offset = 0,
) {
  return useQuery({
    queryKey: ['quality', 'reports', datasetId, version, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<QualityReportsResponse>(
        `/quality/datasets/${enc(datasetId!)}/${enc(version!)}/reports`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(datasetId && version),
    staleTime: STATIC_STALE_MS,
  });
}

export function useQualityReportDetail(
  datasetId: string | null,
  version: string | null,
  revision: number | null,
) {
  return useQuery({
    queryKey: ['quality', 'report', datasetId, version, revision],
    queryFn: ({ signal }) =>
      apiGet<QualityReportDetailResponse>(
        `/quality/datasets/${enc(datasetId!)}/${enc(version!)}/reports/${revision}`,
        undefined,
        signal,
      ),
    enabled: Boolean(datasetId && version && revision !== null),
    staleTime: STATIC_STALE_MS,
  });
}

export function useQualityReadiness(
  datasetId: string | null,
  version: string | null,
  revision: number | null,
) {
  return useQuery({
    queryKey: ['quality', 'readiness', datasetId, version, revision],
    queryFn: ({ signal }) =>
      apiGet<QualityReadinessResponse>(
        `/quality/datasets/${enc(datasetId!)}/${enc(version!)}/reports/${revision}/readiness`,
        undefined,
        signal,
      ),
    enabled: Boolean(datasetId && version && revision !== null),
    staleTime: STATIC_STALE_MS,
  });
}

export function useQualityInvalidRecords(
  datasetId: string | null,
  version: string | null,
  revision: number | null,
  limit = 20,
  offset = 0,
) {
  return useQuery({
    queryKey: ['quality', 'invalid', datasetId, version, revision, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<QualityInvalidResponse>(
        `/quality/datasets/${enc(datasetId!)}/${enc(version!)}/reports/${revision}/invalid-records`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(datasetId && version && revision !== null),
    staleTime: STATIC_STALE_MS,
  });
}

export function useQualityMissingIntervals(
  datasetId: string | null,
  version: string | null,
  revision: number | null,
  limit = 20,
  offset = 0,
) {
  return useQuery({
    queryKey: ['quality', 'missing', datasetId, version, revision, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<QualityMissingResponse>(
        `/quality/datasets/${enc(datasetId!)}/${enc(version!)}/reports/${revision}/missing-intervals`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(datasetId && version && revision !== null),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Reference Data ---

export function useReferenceStatus(snapshotId?: string | null) {
  return useQuery({
    queryKey: ['reference', 'status', snapshotId ?? null],
    queryFn: ({ signal }) =>
      apiGet<ReferenceStatusResponse>(
        '/reference/status',
        snapshotId ? { snapshot_id: snapshotId } : undefined,
        signal,
      ),
    staleTime: STATIC_STALE_MS,
  });
}

export function useReferenceCalendar(
  start: string,
  end: string,
  asOf?: string,
  limit = 31,
  offset = 0,
  enabled = true,
) {
  return useQuery({
    queryKey: ['reference', 'calendar', start, end, asOf ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ReferenceCalendarResponse>(
        '/reference/calendar',
        { start, end, as_of: asOf || undefined, limit, offset },
        signal,
      ),
    enabled: enabled && Boolean(start && end),
    staleTime: STATIC_STALE_MS,
  });
}

export function useReferenceCorpActions(
  instrumentId: string,
  start: string,
  end: string,
  limit = 25,
  offset = 0,
  enabled = true,
) {
  return useQuery({
    queryKey: ['reference', 'corp-actions', instrumentId, start, end, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ReferenceCorpActionsResponse>(
        '/reference/corporate-actions',
        { instrument_id: instrumentId, start, end, limit, offset },
        signal,
      ),
    enabled: enabled && Boolean(instrumentId && start && end),
    staleTime: STATIC_STALE_MS,
  });
}

export function useReferenceCoverage(
  indexId: string,
  start: string,
  end: string,
  asOf?: string,
  limit = 25,
  offset = 0,
  enabled = true,
) {
  return useQuery({
    queryKey: ['reference', 'coverage', indexId, start, end, asOf ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ReferenceCoverageResponse>(
        '/reference/constituent-coverage',
        { index_id: indexId, start, end, as_of: asOf || undefined, limit, offset },
        signal,
      ),
    enabled: enabled && Boolean(indexId && start && end),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Ingestion ---

export function useIngestionPlans(limit = 20, offset = 0) {
  return useQuery({
    queryKey: ['ingestion', 'plans', limit, offset],
    queryFn: ({ signal }) => apiGet<IngestionPlansResponse>('/ingestion/plans', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useIngestionPlanDetail(planId: string | null) {
  return useQuery({
    queryKey: ['ingestion', 'plan', planId],
    queryFn: ({ signal }) =>
      apiGet<IngestionPlanDetailResponse>(`/ingestion/plans/${enc(planId!)}`, undefined, signal),
    enabled: Boolean(planId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useIngestionPlanJobs(planId: string | null, status?: string, limit = 20, offset = 0) {
  return useQuery({
    queryKey: ['ingestion', 'plan-jobs', planId, status ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<IngestionPlanJobsResponse>(
        `/ingestion/plans/${enc(planId!)}/jobs`,
        { status: status || undefined, limit, offset },
        signal,
      ),
    enabled: Boolean(planId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useIngestionJobDetail(jobId: string | null) {
  return useQuery({
    queryKey: ['ingestion', 'job', jobId],
    queryFn: ({ signal }) =>
      apiGet<IngestionJobDetailResponse>(`/ingestion/jobs/${enc(jobId!)}`, undefined, signal),
    enabled: Boolean(jobId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useIngestionJobAttempts(jobId: string | null, limit = 20, offset = 0) {
  return useQuery({
    queryKey: ['ingestion', 'attempts', jobId, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<IngestionJobAttemptsResponse>(
        `/ingestion/jobs/${enc(jobId!)}/attempts`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(jobId),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Backtesting & Analytics ---

export function useBacktests(limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['backtests', limit, offset],
    queryFn: ({ signal }) => apiGet<BacktestsResponse>('/backtests', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useBacktestDetail(runId: string | null) {
  return useQuery({
    queryKey: ['backtest', runId],
    queryFn: ({ signal }) =>
      apiGet<BacktestDetailResponse>(`/backtests/${enc(runId!)}`, undefined, signal),
    enabled: Boolean(runId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useBacktestEquity(runId: string | null, limit = 100, offset = 0, enabled = true) {
  return useQuery({
    queryKey: ['backtest', 'equity', runId, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<BacktestEquityResponse>(
        `/backtests/${enc(runId!)}/equity`,
        { limit, offset },
        signal,
      ),
    enabled: enabled && Boolean(runId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useBacktestTrades(runId: string | null, limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['backtest', 'trades', runId, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<BacktestTradesResponse>(
        `/backtests/${enc(runId!)}/trades`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(runId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useBacktestDiagnostics(runId: string | null) {
  return useQuery({
    queryKey: ['backtest', 'diagnostics', runId],
    queryFn: ({ signal }) =>
      apiGet<BacktestDiagnosticsResponse>(`/backtests/${enc(runId!)}/diagnostics`, undefined, signal),
    enabled: Boolean(runId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useAnalyticsReports(limit = 50, offset = 0) {
  return useQuery({
    queryKey: ['analytics', 'reports', limit, offset],
    queryFn: ({ signal }) => apiGet<AnalyticsReportsResponse>('/analytics/reports', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export interface AnalyticsReportIndexResult {
  items: Schemas['AnalyticsReportListItem'][];
  truncated: boolean;
}

/**
 * Fetch up to `maxPages` pages (100 items/page) to link runs to analytics reports across pages.
 */
export function useAnalyticsReportIndex(maxPages = 5) {
  return useQuery({
    queryKey: ['analytics', 'reports-index', maxPages],
    queryFn: async ({ signal }): Promise<AnalyticsReportIndexResult> => {
      const items: Schemas['AnalyticsReportListItem'][] = [];
      let offset: number | null = 0;
      let pagesFetched = 0;
      while (offset !== null && pagesFetched < maxPages) {
        const res: AnalyticsReportsResponse = await apiGet<AnalyticsReportsResponse>(
          '/analytics/reports',
          { limit: 100, offset },
          signal,
        );
        items.push(...res.data.items);
        offset = res.data.next_offset;
        pagesFetched += 1;
      }
      return { items, truncated: offset !== null };
    },
    staleTime: STATIC_STALE_MS,
  });
}

export function useAnalyticsReportDetail(reportId: string | null) {
  return useQuery({
    queryKey: ['analytics', 'report', reportId],
    queryFn: ({ signal }) =>
      apiGet<AnalyticsReportDetailResponse>(`/analytics/reports/${enc(reportId!)}`, undefined, signal),
    enabled: Boolean(reportId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useAnalyticsBenchmark(reportId: string | null) {
  return useQuery({
    queryKey: ['analytics', 'benchmark', reportId],
    queryFn: ({ signal }) =>
      apiGet<AnalyticsBenchmarkResponse>(`/analytics/reports/${enc(reportId!)}/benchmark`, undefined, signal),
    enabled: Boolean(reportId),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Research ---

export function useExperiments(limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['research', 'experiments', limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ExperimentsResponse>('/research/experiments', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useExperimentDetail(experimentId: string | null) {
  return useQuery({
    queryKey: ['research', 'experiment', experimentId],
    queryFn: ({ signal }) =>
      apiGet<ExperimentDetailResponse>(`/research/experiments/${enc(experimentId!)}`, undefined, signal),
    enabled: Boolean(experimentId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useExperimentTrials(experimentId: string | null, status?: string, limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['research', 'trials', experimentId, status ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ExperimentTrialsResponse>(
        `/research/experiments/${enc(experimentId!)}/trials`,
        { status: status || undefined, limit, offset },
        signal,
      ),
    enabled: Boolean(experimentId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useExperimentPareto(experimentId: string | null, limit = 50, offset = 0) {
  return useQuery({
    queryKey: ['research', 'pareto', experimentId, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ExperimentParetoResponse>(
        `/research/experiments/${enc(experimentId!)}/pareto`,
        { limit, offset },
        signal,
      ),
    enabled: Boolean(experimentId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useWalkForwards(limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['research', 'walk-forwards', limit, offset],
    queryFn: ({ signal }) =>
      apiGet<WalkForwardsResponse>('/research/walk-forwards', { limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useWalkFolds(walkId: string | null, status?: string, limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['research', 'walk-folds', walkId, status ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<WalkFoldsResponse>(
        `/research/walk-forwards/${enc(walkId!)}/folds`,
        { status: status || undefined, limit, offset },
        signal,
      ),
    enabled: Boolean(walkId),
    staleTime: STATIC_STALE_MS,
  });
}

export function useWalkStability(walkId: string | null) {
  return useQuery({
    queryKey: ['research', 'walk-stability', walkId],
    queryFn: ({ signal }) =>
      apiGet<WalkStabilityResponse>(`/research/walk-forwards/${enc(walkId!)}/stability`, undefined, signal),
    enabled: Boolean(walkId),
    staleTime: STATIC_STALE_MS,
  });
}

// --- Machine Learning ---

export function useModels(status?: string, limit = 25, offset = 0) {
  return useQuery({
    queryKey: ['models', status ?? null, limit, offset],
    queryFn: ({ signal }) =>
      apiGet<ModelsResponse>('/models', { status: status || undefined, limit, offset }, signal),
    staleTime: STATIC_STALE_MS,
  });
}

export function useModelDetail(modelId: string | null) {
  return useQuery({
    queryKey: ['model', modelId],
    queryFn: ({ signal }) =>
      apiGet<ModelDetailResponse>(`/models/${enc(modelId!)}`, undefined, signal),
    enabled: Boolean(modelId),
    staleTime: STATIC_STALE_MS,
  });
}

/**
 * Expensive checksum/provenance check — MUST stay on-demand (never polled).
 */
export function useModelVerification(modelId: string | null) {
  return useQuery({
    queryKey: ['model', 'verification', modelId],
    queryFn: ({ signal }) =>
      apiGet<ModelVerificationResponse>(`/models/${enc(modelId!)}/verification`, undefined, signal),
    enabled: false,
    staleTime: Infinity,
    retry: false,
  });
}
