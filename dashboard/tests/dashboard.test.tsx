import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { App } from '../src/App';
import { BacktestingView } from '../src/views/BacktestingView';
import { DataExplorerView } from '../src/views/DataExplorerView';
import { MachineLearningView } from '../src/views/MachineLearningView';
import { MonitoringView } from '../src/views/MonitoringView';
import { ResearchView } from '../src/views/ResearchView';

const SHA_A = 'a'.repeat(64);
const SHA_B = 'b'.repeat(64);
const SHA_C = 'c'.repeat(64);
const NOW = '2026-01-10T10:00:00Z';

function makeClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
}

function jsonResp(body: unknown, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json' },
  });
}

function stubRoutes(routes: Record<string, (url: URL) => Response>) {
  const calls: string[] = [];
  vi.stubGlobal(
    'fetch',
    vi.fn((input: RequestInfo | URL) => {
      const raw = typeof input === 'string' ? input : input.toString();
      const url = new URL(raw, 'http://127.0.0.1:5173');
      calls.push(url.pathname + url.search);
      const handler = routes[url.pathname];
      if (handler) return Promise.resolve(handler(url));
      return Promise.resolve(jsonResp({ error: 'not_found' }, 404));
    }),
  );
  return calls;
}

afterEach(() => {
  vi.restoreAllMocks();
  window.location.hash = '';
});

describe('QuantEdge read-only dashboard views', () => {
  it('renders Overview with blocked execution gates and handles unavailable alert store', async () => {
    stubRoutes({
      '/api/v1/system/status': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          package_version: '0.11.0',
          environment: 'development',
          execution_mode: 'research',
          provenance: 'validated_local_settings',
          read_only: true,
          loopback_only: true,
          live_execution_allowed: false,
          paper_execution_allowed: false,
          authoritative_execution_allowed: false,
          real_ingestion_allowed: false,
          real_archival_allowed: false,
          broker_connectivity_checked: false,
          external_notifications_enabled: false,
        }),
      '/api/v1/monitoring/status': () => jsonResp({ error: 'alert_store_missing' }, 503),
      '/api/v1/monitoring/alerts/active': () => jsonResp({ error: 'alert_store_missing' }, 503),
      '/api/v1/warehouse/datasets': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: { limit: 10, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/reference/status': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'reference_repository',
          data: {
            scope: 'synthetic',
            verification: 'unverified',
            snapshot_id: null,
            snapshot_digest: null,
            contains_synthetic_imports: true,
            blocking_reasons: ['licensing_unverified'],
          },
        }),
      '/api/v1/backtests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 5, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/analytics/reports': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'analytics_report_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 25, offset: 0, next_offset: null, items: [] },
        }),
    });

    render(<App queryClient={makeClient()} />);

    await waitFor(() => expect(screen.getAllByText(/v0\.11\.0/i).length).toBeGreaterThanOrEqual(1));
    expect(screen.getByText(/READ-ONLY · LOOPBACK ONLY/i)).toBeInTheDocument();
    expect(screen.getByText(/licensing unverified/i)).toBeInTheDocument();
    expect(screen.getAllByText(/BLOCKED/i).length).toBeGreaterThanOrEqual(4);
    expect(screen.queryByRole('button', { name: /buy|sell|execute|trade|submit order/i })).toBeNull();
  });

  it('distinguishes rebuild_required monitoring freshness and paginates alert history', async () => {
    const calls = stubRoutes({
      '/api/v1/monitoring/status': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          provenance: 'sqlite_alert_projection',
          freshness: 'rebuild_required',
          decision_at_utc: '2026-01-10T09:50:00Z',
          age_seconds: 600,
          max_age_seconds: 120,
          last_projected_journal_sequence: 3,
          projection_lag_events: null,
          projection_lag_status: 'primary_head_unverified',
          projection_rebuild_required: true,
          execution_fault_pending: true,
          health_state: 'critical',
          reason_codes: ['heartbeat_stale'],
          recommend_block_new_exposure: true,
          evidence_sha256: SHA_A,
        }),
      '/api/v1/monitoring/alerts/active': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          provenance: 'sqlite_alert_store',
          limit: 20,
          offset: 0,
          next_offset: null,
          items: [
            {
              incident_id: 'inc-1',
              check: 'heartbeat',
              reason: 'heartbeat_stale',
              severity: 'critical',
              opened_at_utc: NOW,
              last_fault_at_utc: NOW,
              last_notified_at_utc: null,
              acknowledged_at_utc: null,
              resolved_at_utc: null,
              latest_evidence_sha256: SHA_A,
            },
          ],
        }),
      '/api/v1/monitoring/alerts/history': (url) => {
        const offset = Number(url.searchParams.get('offset') ?? '0');
        return jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          provenance: 'sqlite_alert_store',
          limit: 25,
          offset,
          next_offset: offset === 0 ? 25 : null,
          items: [
            {
              incident_id: `inc-${offset}`,
              action: 'opened',
              check: 'heartbeat',
              reason: 'heartbeat_stale',
              severity: 'critical',
              at_utc: NOW,
              evidence_sha256: SHA_A,
              notification_id: null,
            },
          ],
        });
      },
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <MonitoringView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('REBUILD REQUIRED')).toBeInTheDocument());
    expect(screen.getByText('BLOCK NEW')).toBeInTheDocument();
    expect(screen.getAllByText(/primary head unverified/i).length).toBeGreaterThan(0);

    const nextButtons = screen.getAllByRole('button', { name: /next/i });
    fireEvent.click(nextButtons[1]!);
    await waitFor(() => expect(calls.some((c) => c.includes('offset=25'))).toBe(true));
  });

  it('keeps ML verification strictly on-demand and displays holdout protection', async () => {
    const calls = stubRoutes({
      '/api/v1/models': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'model_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 20,
            offset: 0,
            next_offset: null,
            items: [
              {
                model_id: SHA_A,
                classification: 'synthetic_research',
                scope: 'synthetic',
                lifecycle_status: 'validated',
                task: 'classification',
                label_name: 'fwd_ret_sign',
                selected_candidate: 'logistic_l2',
                selection_metric: 'log_loss',
                dataset_id: SHA_B,
                feature_schema_sha256: SHA_C,
                model_sha256: SHA_A,
                simulated_available_at: NOW,
                actual_created_at: NOW,
              },
            ],
          },
        }),
      [`/api/v1/models/${SHA_A}`]: () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'model_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            model_id: SHA_A,
            classification: 'synthetic_research',
            scope: 'synthetic',
            lifecycle_status: 'validated',
            lifecycle_history: [{ status: 'validated', at: NOW, reason: 'synthetic_check' }],
            training_artifact: SHA_B,
            task: 'classification',
            selection_metric: 'log_loss',
            tie_break: 'simpler',
            selected_candidate: 'logistic_l2',
            selected_sha256: SHA_C,
            label_name: 'fwd_ret_sign',
            label_kind: 'binary',
            horizon_sessions: 1,
            feature_schema_sha256: SHA_C,
            feature_columns: ['ret_1d', 'vol_5d'],
            preprocessing_policy: {},
            preprocessing_summary: null,
            candidates: [],
            test_evaluation: null,
            test_exclusion: 'not_requested',
            partitions: [],
            dataset_id: SHA_B,
            dataset_schema_version: '1.0.0',
            dataset_columns: [],
            holdout_withheld: true,
            trust_locally_generated: false,
            model_sha256: SHA_A,
            simulated_available_at: NOW,
            actual_created_at: NOW,
            python_version: '3.12.14',
            platform: 'darwin-arm64',
            package_versions: {},
            source_identity: { working_tree_dirty: false, dirty_paths_count: 0 },
            artifact_deserialized: false,
          },
        }),
      [`/api/v1/models/${SHA_A}/verification`]: () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'model_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            model_id: SHA_A,
            scope: 'synthetic',
            verified: true,
            status: 'verified',
            checksum_valid: true,
            provenance_valid: true,
            runtime_compatible: true,
            issues: [],
            artifact_deserialized: false,
            execution_tested: false,
          },
        }),
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <MachineLearningView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText(/Holdout Withheld: true/i)).toBeInTheDocument());
    expect(screen.getByText(/Deserialized: false/i)).toBeInTheDocument();
    // Verification MUST NOT have been called on mount.
    expect(calls.some((c) => c.includes('/verification'))).toBe(false);

    fireEvent.click(screen.getByRole('button', { name: /verify checksums/i }));
    await waitFor(() => expect(screen.getByText(/execution_tested: false/i)).toBeInTheDocument());
    expect(calls.some((c) => c.includes('/verification'))).toBe(true);
  });

  it('flags corrupt analytics reports and preserves exact Decimal strings in costs', async () => {
    stubRoutes({
      '/api/v1/backtests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 20,
            offset: 0,
            next_offset: null,
            items: [
              {
                run_id: 'run_01',
                strategy_id: 'syn_ema',
                run_mode: 'SYNTHETIC',
                scope: 'synthetic',
                execution_scope: 'governed',
                dataset_id: 'ds_syn',
                dataset_version: '1.0.0',
                dataset_snapshot_digest: SHA_A,
                result_fingerprint_sha256: SHA_B,
                started_at_utc: NOW,
                finished_at_utc: NOW,
                wall_clock_duration_s: 0.5,
                has_execution_evidence: true,
                has_accounting_report: true,
                has_persisted_equity_history: false,
                integrity_status: 'verified',
              },
            ],
          },
        }),
      '/api/v1/analytics/reports': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'analytics_report_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 50,
            offset: 0,
            next_offset: null,
            items: [
              {
                report_id: 'rep_corrupt',
                integrity: 'corrupt',
                scope: 'diagnostic',
              },
            ],
          },
        }),
      '/api/v1/backtests/run_01': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            run_id: 'run_01',
            strategy_id: 'syn_ema',
            run_mode: 'SYNTHETIC',
            scope: 'synthetic',
            execution_scope: 'governed',
            integrity_status: 'verified',
            lifecycle_state: 'COMPLETED',
            started_at_utc: NOW,
            finished_at_utc: NOW,
            wall_clock_duration_s: 0.5,
            time_range_start_utc: NOW,
            time_range_end_utc: NOW,
            instrument_ids: ['SYN:EQ:AAA'],
            timeframes: ['1m'],
            adjustment_status: 'UNVERIFIED',
            integrity_mode: 'STRICT',
            allow_synthetic_data: true,
            dataset_id: 'ds_syn',
            dataset_version: '1.0.0',
            dataset_snapshot_digest: SHA_A,
            dataset_source: 'synthetic',
            dataset_adjustment_status: 'UNVERIFIED',
            reference_snapshot_id: null,
            contains_synthetic_reference_data: true,
            quality_report_id: null,
            quality_report_revision: null,
            strategy_config_digest: SHA_A,
            backtest_config_digest: SHA_A,
            result_fingerprint_sha256: SHA_B,
            execution_fingerprint_sha256: null,
            accounting_fingerprint_sha256: null,
            signals_sha256: null,
            evidence_sha256: null,
            signals_emitted_count: 1,
            has_execution_evidence: true,
            has_accounting_report: true,
            has_persisted_equity_history: false,
            source_identity: null,
            disclaimer: null,
          },
        }),
      '/api/v1/backtests/run_01/trades': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            run_id: 'run_01',
            scope: 'synthetic',
            has_execution_evidence: true,
            limit: 20,
            offset: 0,
            next_offset: null,
            items: [],
            orders: null,
            costs: {
              currency: 'INR',
              initial_capital: '100000.1234',
              final_cash_balance: '99979.6434',
              final_reserved_cash: '0',
              final_unsettled_cash: '0',
              final_available_cash: '99979.6434',
              final_total_equity: '99979.6434',
              cost_breakdowns_count: 1,
              cumulative_brokerage: '0.00',
              cumulative_stt: '0.00',
              cumulative_exchange_charges: '0.00',
              cumulative_sebi_charges: '0.00',
              cumulative_gst: '0.00',
              cumulative_stamp_duty: '0.00',
              cumulative_dp_charges: '20.48',
              cumulative_additional_charges: '0.00',
              cumulative_transaction_costs: '20.48',
              cumulative_slippage_attribution: '0.00',
            },
          },
        }),
      '/api/v1/backtests/run_01/diagnostics': () => jsonResp({ error: 'not_found' }, 404),
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <BacktestingView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText(/corrupt analytics report/i)).toBeInTheDocument());
    await waitFor(() => expect(screen.getByText('₹100,000.1234')).toBeInTheDocument());
    expect(screen.getAllByText('₹20.48').length).toBeGreaterThanOrEqual(1);
    expect(screen.getByText(/No verified analytics report linked/i)).toBeInTheDocument();
  });

  it('renders Research Pareto scatter with exact Decimal objective table', async () => {
    stubRoutes({
      '/api/v1/research/experiments': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'experiment_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 15,
            offset: 0,
            next_offset: null,
            items: [
              {
                experiment_id: SHA_A,
                name: 'syn_grid',
                algorithm: 'grid',
                dataset_id: 'ds_syn',
                dataset_version: '1.0.0',
                dataset_sha256: SHA_B,
                run_mode: 'SYNTHETIC',
                scope: 'synthetic',
                objectives: [
                  { metric: 'total_return', direction: 'maximize' },
                  { metric: 'max_dd', direction: 'minimize' },
                ],
                constraints: [],
                max_trials: 10,
                trial_counts_by_status: { COMPLETED: 1 },
                created_at_utc: NOW,
              },
            ],
          },
        }),
      [`/api/v1/research/experiments/${SHA_A}`]: () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'experiment_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            experiment_id: SHA_A,
            name: 'syn_grid',
            algorithm: 'grid',
            dataset_id: 'ds_syn',
            dataset_version: '1.0.0',
            dataset_sha256: SHA_B,
            run_mode: 'SYNTHETIC',
            scope: 'synthetic',
            objectives: [
              { metric: 'total_return', direction: 'maximize' },
              { metric: 'max_dd', direction: 'minimize' },
            ],
            constraints: [],
            max_trials: 10,
            trial_counts_by_status: { COMPLETED: 1 },
            created_at_utc: NOW,
            reference_snapshot_id: null,
            reference_sha256: null,
            benchmark_sha256: null,
            base_parameters_sha256: SHA_C,
            replay_inputs_sha256: SHA_C,
            search_axes: [],
            less_than_rules: [],
            source_identity: { working_tree_dirty: false, dirty_paths_count: 0 },
          },
        }),
      [`/api/v1/research/experiments/${SHA_A}/pareto`]: () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'experiment_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            experiment_id: SHA_A,
            scope: 'synthetic',
            objectives: [
              { metric: 'total_return', direction: 'maximize' },
              { metric: 'max_dd', direction: 'minimize' },
            ],
            constraints: [],
            eligible_count: 1,
            excluded_count: 0,
            excluded_trials: [],
            page: {
              limit: 40,
              offset: 0,
              next_offset: null,
              items: [
                {
                  trial_id: SHA_C,
                  front_rank: 0,
                  report_id: SHA_B,
                  run_id: 'run_01',
                  parameters: [['int', 'fast', 5]],
                  objectives: { total_return: '0.0123456', max_dd: '0.0051' },
                },
              ],
            },
          },
        }),
      [`/api/v1/research/experiments/${SHA_A}/trials`]: () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'experiment_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 20, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/research/walk-forwards': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'walk_forward_registry',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 15, offset: 0, next_offset: null, items: [] },
        }),
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <ResearchView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByRole('img', { name: /pareto front scatter/i })).toBeInTheDocument());
    expect(screen.getByText(/total_return: 0\.0123456/)).toBeInTheDocument();
  });

  it('loads bounded DataExplorer candles only after explicit submit', async () => {
    const calls = stubRoutes({
      '/api/v1/warehouse/datasets': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: {
            limit: 20,
            offset: 0,
            next_offset: null,
            items: [
              {
                dataset_id: 'ds_syn',
                dataset_version: '1.0.0',
                parent_version: null,
                source: 'synthetic',
                layer: 'SILVER',
                adjustment_status: 'UNVERIFIED',
                candle_schema_version: '1.0.0',
                lifecycle_state: 'SEALED',
                manifest_count: 1,
                snapshot_digest: SHA_A,
                created_at_utc: NOW,
                sealed_at_utc: NOW,
                scope: 'synthetic',
              },
            ],
          },
        }),
      '/api/v1/warehouse/datasets/ds_syn/1.0.0': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: {
            dataset: {
              dataset_id: 'ds_syn',
              dataset_version: '1.0.0',
              parent_version: null,
              source: 'synthetic',
              layer: 'SILVER',
              adjustment_status: 'UNVERIFIED',
              candle_schema_version: '1.0.0',
              lifecycle_state: 'SEALED',
              manifest_count: 1,
              snapshot_digest: SHA_A,
              created_at_utc: NOW,
              sealed_at_utc: NOW,
            },
            scope: 'synthetic',
            integrity: 'verified',
            corruption_recorded: false,
            blocking_reasons: ['licensing_unverified'],
          },
        }),
      '/api/v1/warehouse/datasets/ds_syn/1.0.0/governance': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: {
            dataset: {
              dataset_id: 'ds_syn',
              dataset_version: '1.0.0',
              parent_version: null,
              source: 'synthetic',
              layer: 'SILVER',
              adjustment_status: 'UNVERIFIED',
              candle_schema_version: '1.0.0',
              lifecycle_state: 'SEALED',
              manifest_count: 1,
              snapshot_digest: SHA_A,
              created_at_utc: NOW,
              sealed_at_utc: NOW,
            },
            scope: 'synthetic',
            integrity: 'verified',
            corruption_recorded: false,
            catalog_raw_execution_prices_available: false,
            catalog_historical_constituents_verified: false,
            catalog_official_calendar_verified: false,
            catalog_licensing_verified: false,
            blocking_reasons: [],
          },
        }),
      '/api/v1/warehouse/datasets/ds_syn/1.0.0/manifests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: { limit: 15, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/warehouse/datasets/ds_syn/1.0.0/quarantine': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: { limit: 15, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/warehouse/datasets/ds_syn/1.0.0/candles': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_parquet',
          data: {
            scope: 'synthetic',
            adjustment_status: 'UNVERIFIED',
            snapshot_digest: SHA_A,
            verified_files: 1,
            limit: 500,
            offset: 0,
            next_offset: null,
            items: [
              {
                instrument_id: 'SYN:EQ:AAA',
                timeframe: '1m',
                bar_open_time: '2025-01-02T03:45:00Z',
                bar_close_time: '2025-01-02T03:46:00Z',
                availability_time: '2025-01-02T03:46:01Z',
                availability_source: 'SIMULATED',
                open: '100.1250',
                high: '101.2500',
                low: '99.8750',
                close: '100.7500',
                volume: 1200,
                is_complete: true,
              },
            ],
          },
        }),
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <DataExplorerView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('SEALED')).toBeInTheDocument());
    expect(calls.some((c) => c.includes('/candles'))).toBe(false);

    fireEvent.click(screen.getByRole('button', { name: /load candles/i }));
    await waitFor(() => expect(screen.getByText('100.1250')).toBeInTheDocument());
    expect(calls.some((c) => c.includes('/candles') && c.includes('limit=500'))).toBe(true);
  });

  it('shows 5+ for truncated active alerts on Overview (L2)', async () => {
    stubRoutes({
      '/api/v1/system/status': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          package_version: '0.11.0',
          environment: 'development',
          execution_mode: 'research',
          provenance: 'validated_local_settings',
          read_only: true,
          loopback_only: true,
          live_execution_allowed: false,
          paper_execution_allowed: false,
          authoritative_execution_allowed: false,
          real_ingestion_allowed: false,
          real_archival_allowed: false,
          broker_connectivity_checked: false,
          external_notifications_enabled: false,
        }),
      '/api/v1/monitoring/status': () => jsonResp({ error: 'alert_store_missing' }, 503),
      '/api/v1/monitoring/alerts/active': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          provenance: 'sqlite_alert_store',
          limit: 5,
          offset: 0,
          next_offset: 5,
          items: Array.from({ length: 5 }, (_, i) => ({
            incident_id: `inc-${i}`,
            check: 'heartbeat',
            reason: 'heartbeat_stale',
            severity: 'critical',
            opened_at_utc: NOW,
            last_fault_at_utc: NOW,
            last_notified_at_utc: null,
            acknowledged_at_utc: null,
            resolved_at_utc: null,
            latest_evidence_sha256: SHA_A,
          })),
        }),
      '/api/v1/warehouse/datasets': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: { limit: 10, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/reference/status': () => jsonResp({ error: 'source_missing' }, 503),
      '/api/v1/backtests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 5, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/analytics/reports': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'analytics_report_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 25, offset: 0, next_offset: null, items: [] },
        }),
    });

    render(<App queryClient={makeClient()} />);
    await waitFor(() => expect(screen.getByText('5+')).toBeInTheDocument());
  });

  it('isolates corrupt backtest runs in UI and disables selecting them (M3)', async () => {
    stubRoutes({
      '/api/v1/backtests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 20,
            offset: 0,
            next_offset: null,
            items: [
              {
                run_id: 'bad_run_01',
                integrity_status: 'corrupt',
                scope: 'diagnostic',
                has_execution_evidence: false,
                has_accounting_report: false,
                has_persisted_equity_history: false,
              },
            ],
          },
        }),
      '/api/v1/analytics/reports': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'analytics_report_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: { limit: 100, offset: 0, next_offset: null, items: [] },
        }),
    });

    render(
      <QueryClientProvider client={makeClient()}>
        <BacktestingView />
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText(/1 corrupt backtest run/i)).toBeInTheDocument());
    expect(screen.getByRole('button', { name: /bad_run_01/i })).toBeDisabled();
  });

  it('formats Overview max drawdown as exact percent with full tooltip (L5)', async () => {
    stubRoutes({
      '/api/v1/system/status': () =>
        jsonResp({
          schema_version: '1.0.0',
          scope: 'synthetic_research',
          observed_at_utc: NOW,
          package_version: '0.12.0',
          environment: 'development',
          execution_mode: 'research',
          provenance: 'validated_local_settings',
          read_only: true,
          loopback_only: true,
          live_execution_allowed: false,
          paper_execution_allowed: false,
          authoritative_execution_allowed: false,
          real_ingestion_allowed: false,
          real_archival_allowed: false,
          broker_connectivity_checked: false,
          external_notifications_enabled: false,
        }),
      '/api/v1/monitoring/status': () => jsonResp({ error: 'alert_store_missing' }, 503),
      '/api/v1/monitoring/alerts/active': () => jsonResp({ error: 'alert_store_missing' }, 503),
      '/api/v1/warehouse/datasets': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'warehouse_catalog',
          data: { limit: 10, offset: 0, next_offset: null, items: [] },
        }),
      '/api/v1/reference/status': () => jsonResp({ error: 'source_missing' }, 503),
      '/api/v1/backtests': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'backtest_run_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 5,
            offset: 0,
            next_offset: null,
            items: [
              {
                run_id: 'run_pct_01',
                strategy_id: 'syn_ema',
                run_mode: 'SYNTHETIC',
                scope: 'synthetic',
                execution_scope: 'governed',
                dataset_id: 'ds_syn',
                dataset_version: '1.0.0',
                dataset_snapshot_digest: SHA_A,
                result_fingerprint_sha256: SHA_B,
                started_at_utc: NOW,
                finished_at_utc: NOW,
                wall_clock_duration_s: 0.2,
                has_execution_evidence: false,
                has_accounting_report: false,
                has_persisted_equity_history: false,
                integrity_status: 'verified',
              },
            ],
          },
        }),
      '/api/v1/analytics/reports': () =>
        jsonResp({
          schema_version: '1.0.0',
          observed_at_utc: NOW,
          provenance: 'analytics_report_store',
          scope: 'synthetic',
          execution_allowed: false,
          data: {
            limit: 25,
            offset: 0,
            next_offset: null,
            items: [
              {
                report_id: 'rep_01',
                integrity: 'valid',
                run_id: 'run_pct_01',
                strategy_id: 'syn_ema',
                scope: 'synthetic',
                total_return: { status: 'valid', value: '0.0325' },
                maximum_drawdown: { status: 'valid', value: '-0.00126533056881572' },
              },
            ],
          },
        }),
    });

    render(<App queryClient={makeClient()} />);
    await waitFor(() => expect(screen.getByText('3.25%')).toBeInTheDocument());
    const ddCell = screen.getByText('-0.126533056881572%');
    expect(ddCell).toHaveAttribute('title', '-0.00126533056881572'.replace('-0.00126533056881572', '-0.126533056881572%'));
  });
});
