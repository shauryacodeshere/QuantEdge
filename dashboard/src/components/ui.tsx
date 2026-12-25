import type { ReactNode } from 'react';
import {
  AlertTriangle,
  CheckCircle2,
  ChevronLeft,
  ChevronRight,
  CircleOff,
  HelpCircle,
  Loader2,
  ShieldAlert,
  XCircle,
} from 'lucide-react';
import { describeApiError } from '../api/client';
import { formatExactDecimal, formatExactPercent, humanizeCode } from '../lib/format';
import { healthTone, scopeTone, type Tone } from './tones';

const TONE_CLASSES: Record<Tone, string> = {
  ok: 'border-ok/30 bg-ok/10 text-ok',
  warn: 'border-warn/30 bg-warn/10 text-warn',
  crit: 'border-crit/30 bg-crit/10 text-crit',
  unknown: 'border-unknown/30 bg-unknown/10 text-unknown',
  accent: 'border-accent/30 bg-accent/10 text-accent',
  neutral: 'border-border-strong bg-surface text-ink-secondary',
};

export function Badge({
  children,
  tone = 'neutral',
  className = '',
}: {
  children: ReactNode;
  tone?: Tone;
  className?: string;
}) {
  return (
    <span
      className={`inline-flex items-center gap-1 rounded border px-1.5 py-0.5 text-[11px] font-medium uppercase tracking-wider whitespace-nowrap ${TONE_CLASSES[tone]} ${className}`}
    >
      {children}
    </span>
  );
}

export function ScopeBadge({ scope }: { scope: string | null | undefined }) {
  return <Badge tone={scopeTone(scope)}>{humanizeCode(scope ?? 'unknown')}</Badge>;
}

export function HealthIcon({ state, className = 'h-3.5 w-3.5' }: { state: string | null | undefined; className?: string }) {
  const tone = healthTone(state);
  const color =
    tone === 'ok'
      ? 'text-ok'
      : tone === 'warn'
        ? 'text-warn'
        : tone === 'crit'
          ? 'text-crit'
          : 'text-unknown';
  if (tone === 'ok') return <CheckCircle2 className={`${className} ${color}`} />;
  if (tone === 'warn') return <AlertTriangle className={`${className} ${color}`} />;
  if (tone === 'crit') return <XCircle className={`${className} ${color}`} />;
  return <HelpCircle className={`${className} ${color}`} />;
}

export function Card({
  title,
  subtitle,
  right,
  children,
  className = '',
}: {
  title?: string;
  subtitle?: string;
  right?: ReactNode;
  children: ReactNode;
  className?: string;
}) {
  return (
    <section className={`rounded border border-border bg-panel ${className}`}>
      {(title || right) && (
        <header className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-3.5 py-2.5">
          <div className="min-w-0">
            {title && <h2 className="text-xs font-semibold uppercase tracking-wider text-ink">{title}</h2>}
            {subtitle && <p className="mt-0.5 text-[11px] text-ink-muted">{subtitle}</p>}
          </div>
          {right && <div className="flex items-center gap-2">{right}</div>}
        </header>
      )}
      <div className="p-3.5">{children}</div>
    </section>
  );
}

export function MetricTile({
  label,
  value,
  sub,
  tone = 'neutral',
  status,
  reason,
}: {
  label: string;
  value: string;
  sub?: string;
  tone?: Tone;
  status?: string;
  reason?: string | null;
}) {
  const valColor =
    tone === 'ok'
      ? 'text-ok'
      : tone === 'crit'
        ? 'text-crit'
        : tone === 'warn'
          ? 'text-warn'
          : 'text-ink';
  return (
    <div className="rounded border border-border bg-surface px-3 py-2.5">
      <div className="flex items-center justify-between gap-2">
        <span className="text-[10px] font-medium uppercase tracking-wider text-ink-muted">{label}</span>
        {status && status !== 'valid' && <Badge tone={healthTone(status)}>{status}</Badge>}
      </div>
      <div className={`num mt-1 truncate text-base font-semibold ${valColor}`} title={value}>
        {value}
      </div>
      {(sub || reason) && (
        <p className="mt-0.5 truncate text-[11px] text-ink-muted" title={reason ?? sub}>
          {reason ? humanizeCode(reason) : sub}
        </p>
      )}
    </div>
  );
}

export function MetricResultCell({
  metric,
  prefix = '',
  suffix = '',
  percent = false,
}: {
  metric: { status: string; value?: string | number | null; reason?: string | null } | null | undefined;
  prefix?: string;
  suffix?: string;
  percent?: boolean;
}) {
  if (!metric) return <span className="text-ink-muted">—</span>;
  if (metric.status !== 'valid' || metric.value === null || metric.value === undefined) {
    return (
      <span className="inline-flex items-center gap-1" title={metric.reason ?? undefined}>
        <Badge tone={healthTone(metric.status)}>{metric.status}</Badge>
        {metric.reason && <span className="text-[10px] text-ink-muted">{humanizeCode(metric.reason)}</span>}
      </span>
    );
  }
  const formatted = percent
    ? formatExactPercent(metric.value)
    : formatExactDecimal(metric.value, { prefix, suffix });
  return (
    <span className="num inline-block max-w-[14rem] truncate align-bottom text-ink" title={formatted}>
      {formatted}
    </span>
  );
}

export function StatePanel({
  loading,
  error,
  empty,
  emptyTitle = 'No persisted records',
  emptyDetail = 'No matching artifacts were found in the configured local store.',
  onRetry,
  children,
}: {
  loading?: boolean;
  error?: unknown;
  empty?: boolean;
  emptyTitle?: string;
  emptyDetail?: string;
  onRetry?: () => void;
  children?: ReactNode;
}) {
  if (loading) {
    return (
      <div className="flex items-center justify-center gap-2 py-10 text-xs text-ink-secondary">
        <Loader2 className="h-4 w-4 animate-spin text-accent" />
        <span>Loading verified local evidence…</span>
      </div>
    );
  }
  if (error) {
    const info = describeApiError(error);
    const tone = info.kind === 'corrupt' ? 'text-crit' : info.kind === 'missing' ? 'text-unknown' : 'text-warn';
    const Icon = info.kind === 'corrupt' ? ShieldAlert : info.kind === 'missing' ? CircleOff : AlertTriangle;
    return (
      <div
        role="alert"
        className="flex flex-col items-center justify-center gap-2 rounded border border-border bg-surface px-4 py-8 text-center"
      >
        <Icon className={`h-5 w-5 ${tone}`} />
        <p className="text-xs font-semibold text-ink">{info.title}</p>
        <p className="max-w-md text-[11px] text-ink-muted">{info.detail}</p>
        {onRetry && (
          <button
            type="button"
            onClick={onRetry}
            className="mt-1 rounded border border-border-strong bg-panel px-2.5 py-1 text-[11px] font-medium text-ink hover:bg-surface-hover"
          >
            Retry
          </button>
        )}
      </div>
    );
  }
  if (empty) {
    return (
      <div className="flex flex-col items-center justify-center gap-1.5 rounded border border-dashed border-border px-4 py-8 text-center">
        <CircleOff className="h-4 w-4 text-ink-muted" />
        <p className="text-xs font-medium text-ink-secondary">{emptyTitle}</p>
        <p className="max-w-md text-[11px] text-ink-muted">{emptyDetail}</p>
      </div>
    );
  }
  return <>{children}</>;
}

export function Pagination({
  offset,
  limit,
  nextOffset,
  count,
  onChange,
}: {
  offset: number;
  limit: number;
  nextOffset: number | null;
  count: number;
  onChange: (nextOffset: number) => void;
}) {
  const start = count === 0 ? 0 : offset + 1;
  const end = offset + count;
  return (
    <div className="mt-3 flex flex-wrap items-center justify-between gap-2 border-t border-border pt-2.5 text-[11px] text-ink-muted">
      <span className="num">
        Showing {start}–{end} (page size {limit})
      </span>
      <div className="flex items-center gap-1.5">
        <button
          type="button"
          disabled={offset === 0}
          onClick={() => onChange(Math.max(0, offset - limit))}
          className="inline-flex items-center gap-1 rounded border border-border bg-surface px-2 py-1 text-ink-secondary hover:bg-surface-hover disabled:cursor-not-allowed disabled:opacity-40"
        >
          <ChevronLeft className="h-3.5 w-3.5" />
          Prev
        </button>
        <button
          type="button"
          disabled={nextOffset === null}
          onClick={() => nextOffset !== null && onChange(nextOffset)}
          className="inline-flex items-center gap-1 rounded border border-border bg-surface px-2 py-1 text-ink-secondary hover:bg-surface-hover disabled:cursor-not-allowed disabled:opacity-40"
        >
          Next
          <ChevronRight className="h-3.5 w-3.5" />
        </button>
      </div>
    </div>
  );
}

export function KeyValueGrid({
  rows,
  cols = 2,
}: {
  rows: Array<{ label: string; value: ReactNode }>;
  cols?: 2 | 3 | 4;
}) {
  const grid =
    cols === 4
      ? 'grid-cols-1 sm:grid-cols-2 xl:grid-cols-4'
      : cols === 3
        ? 'grid-cols-1 sm:grid-cols-2 lg:grid-cols-3'
        : 'grid-cols-1 sm:grid-cols-2';
  return (
    <dl className={`grid gap-x-4 gap-y-2.5 ${grid}`}>
      {rows.map((row) => (
        <div key={row.label} className="min-w-0 border-b border-border/60 pb-1.5">
          <dt className="text-[10px] uppercase tracking-wider text-ink-muted">{row.label}</dt>
          <dd className="num mt-0.5 truncate text-xs text-ink">{row.value}</dd>
        </div>
      ))}
    </dl>
  );
}

export function ReadOnlyBanner({
  mode = 'research',
  scope = 'synthetic_research',
}: {
  mode?: string;
  scope?: string;
}) {
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 border-b border-warn/25 bg-warn/10 px-4 py-1.5 text-[11px] text-warn">
      <div className="flex items-center gap-2 font-medium">
        <AlertTriangle className="h-3.5 w-3.5 shrink-0" />
        <span>
          READ-ONLY · LOOPBACK ONLY · {mode.toUpperCase()} MODE · NO LIVE / PAPER EXECUTION
        </span>
      </div>
      <div className="flex items-center gap-2">
        <span className="hidden text-[10px] uppercase tracking-wider text-warn/80 sm:inline">
          Scope: {humanizeCode(scope)}
        </span>
      </div>
    </div>
  );
}
