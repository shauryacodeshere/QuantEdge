import { useEffect, useState, type ReactNode } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Activity,
  Brain,
  Database,
  FlaskConical,
  LayoutDashboard,
  LineChart,
  Menu,
  X,
} from 'lucide-react';
import { shouldRetryQuery, useSystemStatus } from './api/queries';
import { ReadOnlyBanner } from './components/ui';
import { BacktestingView } from './views/BacktestingView';
import { DataExplorerView } from './views/DataExplorerView';
import { MachineLearningView } from './views/MachineLearningView';
import { MonitoringView } from './views/MonitoringView';
import { OverviewView, type NavTab } from './views/OverviewView';
import { ResearchView } from './views/ResearchView';

const NAV_ITEMS: Array<{ id: NavTab; label: string; icon: ReactNode; subtitle: string }> = [
  { id: 'overview', label: 'Overview', icon: <LayoutDashboard className="h-4 w-4" />, subtitle: 'System gates, readiness & latest runs' },
  { id: 'data', label: 'Data Explorer', icon: <Database className="h-4 w-4" />, subtitle: 'Warehouse datasets, candles, quality, reference & ingestion' },
  { id: 'backtests', label: 'Backtesting', icon: <LineChart className="h-4 w-4" />, subtitle: 'Equity, drawdown, analytics, costs & diagnostics' },
  { id: 'research', label: 'Research', icon: <FlaskConical className="h-4 w-4" />, subtitle: 'Optimization, Pareto fronts & walk-forward stability' },
  { id: 'ml', label: 'ML Models', icon: <Brain className="h-4 w-4" />, subtitle: 'Non-executing metadata & holdout-protected verification' },
  { id: 'monitoring', label: 'Monitoring', icon: <Activity className="h-4 w-4" />, subtitle: 'Operational health, freshness & alert history' },
];

const VALID_TABS = new Set<NavTab>(NAV_ITEMS.map((n) => n.id));

function readHashTab(): NavTab {
  const raw = window.location.hash.replace(/^#/, '') as NavTab;
  return VALID_TABS.has(raw) ? raw : 'overview';
}

function createAppQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: shouldRetryQuery,
        refetchOnWindowFocus: false,
      },
    },
  });
}

function DashboardShell() {
  const [tab, setTab] = useState<NavTab>(readHashTab);
  const [mobileOpen, setMobileOpen] = useState(false);
  const sys = useSystemStatus();

  useEffect(() => {
    const onHash = () => setTab(readHashTab());
    window.addEventListener('hashchange', onHash);
    return () => window.removeEventListener('hashchange', onHash);
  }, []);

  const navigate = (next: NavTab) => {
    setTab(next);
    window.location.hash = next;
    setMobileOpen(false);
  };

  const current = NAV_ITEMS.find((n) => n.id === tab) ?? NAV_ITEMS[0]!;

  return (
    <div className="flex min-h-screen bg-canvas text-ink">
      {/* Mobile backdrop */}
      {mobileOpen && (
        <button
          type="button"
          aria-label="Close navigation menu"
          onClick={() => setMobileOpen(false)}
          className="fixed inset-0 z-30 bg-black/60 lg:hidden"
        />
      )}

      {/* Sidebar */}
      <aside
        className={`fixed inset-y-0 left-0 z-40 flex w-56 flex-col border-r border-border bg-panel transition-transform lg:static lg:translate-x-0 ${
          mobileOpen ? 'translate-x-0' : '-translate-x-full'
        }`}
      >
        <div className="flex items-center justify-between border-b border-border px-3.5 py-3">
          <div>
            <div className="text-sm font-bold tracking-tight text-ink">QuantEdge</div>
            <div className="num text-[10px] uppercase tracking-widest text-ink-muted">
              {sys.data ? `v${sys.data.package_version} · Research` : 'Read-Only Terminal'}
            </div>
          </div>
          <button
            type="button"
            aria-label="Close sidebar"
            onClick={() => setMobileOpen(false)}
            className="rounded p-1 text-ink-muted hover:bg-surface-hover lg:hidden"
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <nav aria-label="Primary navigation" className="flex-1 space-y-0.5 p-2">
          {NAV_ITEMS.map((item) => {
            const active = item.id === tab;
            return (
              <button
                key={item.id}
                type="button"
                aria-current={active ? 'page' : undefined}
                onClick={() => navigate(item.id)}
                className={`flex w-full items-center gap-2.5 rounded px-2.5 py-2 text-left text-xs font-medium transition ${
                  active
                    ? 'bg-accent/15 text-accent ring-1 ring-inset ring-accent/30'
                    : 'text-ink-secondary hover:bg-surface-hover hover:text-ink'
                }`}
              >
                {item.icon}
                <span>{item.label}</span>
              </button>
            );
          })}
        </nav>

        <div className="border-t border-border px-3 py-2.5 text-[10px] text-ink-muted">
          <div className="font-medium text-ink-secondary">Loopback API Boundary</div>
          <div className="num mt-0.5">GET-only · 127.0.0.1:8000</div>
          <div className="mt-1">No execution or mutation controls exist in this UI.</div>
        </div>
      </aside>

      {/* Main area */}
      <div className="flex min-w-0 flex-1 flex-col">
        <ReadOnlyBanner
          mode={sys.data?.execution_mode ?? 'research'}
          scope={sys.data?.scope ?? 'synthetic_research'}
        />

        <header className="flex items-center justify-between gap-3 border-b border-border bg-panel/60 px-4 py-2.5">
          <div className="flex min-w-0 items-center gap-2.5">
            <button
              type="button"
              aria-label="Open navigation menu"
              onClick={() => setMobileOpen(true)}
              className="rounded border border-border bg-surface p-1.5 text-ink-secondary hover:bg-surface-hover lg:hidden"
            >
              <Menu className="h-4 w-4" />
            </button>
            <div className="min-w-0">
              <h1 className="truncate text-sm font-semibold text-ink">{current.label}</h1>
              <p className="truncate text-[11px] text-ink-muted">{current.subtitle}</p>
            </div>
          </div>
          <div className="hidden items-center gap-2 text-[10px] uppercase tracking-wider text-ink-muted sm:flex">
            <span className="h-1.5 w-1.5 rounded-full bg-warn" />
            <span>Synthetic / Research Only</span>
          </div>
        </header>

        <main className="flex-1 p-4">
          {tab === 'overview' && <OverviewView onNavigate={navigate} />}
          {tab === 'data' && <DataExplorerView />}
          {tab === 'backtests' && <BacktestingView />}
          {tab === 'research' && <ResearchView />}
          {tab === 'ml' && <MachineLearningView />}
          {tab === 'monitoring' && <MonitoringView />}
        </main>
      </div>
    </div>
  );
}

export function App({ queryClient }: { queryClient?: QueryClient }) {
  const [client] = useState(() => queryClient ?? createAppQueryClient());
  return (
    <QueryClientProvider client={client}>
      <DashboardShell />
    </QueryClientProvider>
  );
}

export default App;
