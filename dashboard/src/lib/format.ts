/**
 * Formatting helpers preserving exact string-encoded Decimal financial values.
 * Chart-only numeric conversion MUST never be used to render authoritative text.
 */

export function formatExactDecimal(
  value: string | number | null | undefined,
  options?: { suffix?: string; prefix?: string; unavailableLabel?: string },
): string {
  if (value === null || value === undefined || value === '') {
    return options?.unavailableLabel ?? '—';
  }
  const text = typeof value === 'number' ? String(value) : value;
  const isNegative = text.startsWith('-');
  const unsigned = isNegative ? text.slice(1) : text;
  const [intPart = '0', fracPart] = unsigned.split('.');
  const groupedInt = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  const formatted = fracPart !== undefined ? `${groupedInt}.${fracPart}` : groupedInt;
  const sign = isNegative ? '-' : '';
  return `${options?.prefix ?? ''}${sign}${formatted}${options?.suffix ?? ''}`;
}

export function formatInrExact(value: string | number | null | undefined): string {
  return formatExactDecimal(value, { prefix: '₹' });
}

export function formatExactPercent(value: string | number | null | undefined): string {
  if (value === null || value === undefined || value === '') {
    return '—';
  }
  const raw = typeof value === 'number' ? String(value) : value;
  // Exact decimal shift by 2 places without IEEE-754 multiplication.
  const neg = raw.startsWith('-');
  const unsigned = neg ? raw.slice(1) : raw;
  const [intRaw = '0', fracRaw = ''] = unsigned.split('.');
  const paddedFrac = (fracRaw + '00').slice(0, Math.max(2, fracRaw.length));
  const shifted = `${intRaw}${paddedFrac.slice(0, 2)}.${paddedFrac.slice(2)}`;
  const normalized = shifted.replace(/^0+(?=\d)/, '').replace(/\.$/, '');
  const trimmed = normalized.includes('.')
    ? normalized.replace(/0+$/, '').replace(/\.$/, '') || '0'
    : normalized;
  return `${neg && trimmed !== '0' ? '-' : ''}${trimmed}%`;
}

/**
 * Convert a Decimal string strictly for chart coordinate plotting.
 * Never feed its return value back into tables, metrics, or assertions.
 */
export function toChartNumber(value: string | number | null | undefined): number | null {
  if (value === null || value === undefined || value === '') {
    return null;
  }
  const n = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(n) ? n : null;
}

export function formatUtc(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toISOString().replace('T', ' ').slice(0, 19) + ' UTC';
}

export function formatIst(iso: string | null | undefined): string {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return (
    new Intl.DateTimeFormat('en-GB', {
      timeZone: 'Asia/Kolkata',
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      hour12: false,
    }).format(d) + ' IST'
  );
}

export function shortDigest(hash: string | null | undefined, length = 12): string {
  if (!hash) return '—';
  return hash.length <= length ? hash : `${hash.slice(0, length)}…`;
}

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || !Number.isFinite(bytes)) return '—';
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

export function formatDurationMs(microseconds: number | null | undefined): string {
  if (microseconds === null || microseconds === undefined) return '—';
  const seconds = microseconds / 1_000_000;
  if (seconds < 60) return `${seconds.toFixed(1)} s`;
  return `${(seconds / 60).toFixed(2)} min`;
}

export function humanizeCode(code: string | null | undefined): string {
  if (!code) return '—';
  return code.replace(/_/g, ' ');
}

export function signClass(value: string | number | null | undefined): string {
  if (value === null || value === undefined || value === '') return 'text-ink-secondary';
  const s = typeof value === 'number' ? String(value) : value;
  if (s.startsWith('-')) return 'text-crit';
  if (s === '0' || /^0(\.0+)?$/.test(s)) return 'text-ink';
  return 'text-ok';
}
