import { useEffect, useRef } from 'react';
import {
  AreaSeries,
  CandlestickSeries,
  ColorType,
  HistogramSeries,
  createChart,
  type UTCTimestamp,
} from 'lightweight-charts';
import { toChartNumber } from '../lib/format';

export interface CandlePoint {
  bar_open_time: string;
  open: string;
  high: string;
  low: string;
  close: string;
  volume: number | null;
}

export interface EquityPoint {
  snapshot_time_utc: string;
  total_equity: string | null;
  drawdown_fraction: string | null;
}

const CHART_BASE = {
  layout: {
    background: { type: ColorType.Solid, color: '#101318' },
    textColor: '#9aa4b2',
    fontSize: 11,
  },
  grid: {
    vertLines: { color: '#1a202a' },
    horzLines: { color: '#1a202a' },
  },
  rightPriceScale: {
    borderColor: '#1f2630',
  },
  timeScale: {
    borderColor: '#1f2630',
    timeVisible: true,
    secondsVisible: false,
  },
  crosshair: {
    vertLine: { color: '#3b82f680', labelBackgroundColor: '#1f2630' },
    horzLine: { color: '#3b82f680', labelBackgroundColor: '#1f2630' },
  },
};

function toTimestamp(iso: string): UTCTimestamp | null {
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) return null;
  return Math.floor(ms / 1000) as UTCTimestamp;
}

function dedupeSorted<T extends { time: UTCTimestamp }>(points: T[]): T[] {
  const sorted = [...points].sort((a, b) => a.time - b.time);
  const out: T[] = [];
  for (const pt of sorted) {
    const prev = out[out.length - 1];
    if (prev && prev.time === pt.time) {
      out[out.length - 1] = pt;
    } else {
      out.push(pt);
    }
  }
  return out;
}

export function CandlestickVolumeChart({
  candles,
  height = 300,
}: {
  candles: CandlePoint[];
  height?: number;
}) {
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const container = ref.current;
    if (!container || candles.length === 0) return;
    const chart = createChart(container, { ...CHART_BASE, height, width: container.clientWidth });
    const ohlc = chart.addSeries(CandlestickSeries, {
      upColor: '#10b981',
      downColor: '#ef4444',
      borderVisible: false,
      wickUpColor: '#10b981',
      wickDownColor: '#ef4444',
    });
    const vol = chart.addSeries(HistogramSeries, {
      priceFormat: { type: 'volume' },
      priceScaleId: 'volume',
    });
    chart.priceScale('volume').applyOptions({
      scaleMargins: { top: 0.78, bottom: 0 },
    });

    const candleData = dedupeSorted(
      candles
        .map((c) => {
          const time = toTimestamp(c.bar_open_time);
          const open = toChartNumber(c.open);
          const high = toChartNumber(c.high);
          const low = toChartNumber(c.low);
          const close = toChartNumber(c.close);
          if (time === null || open === null || high === null || low === null || close === null) {
            return null;
          }
          return { time, open, high, low, close };
        })
        .filter((v): v is NonNullable<typeof v> => v !== null),
    );

    const volData = dedupeSorted(
      candles
        .map((c) => {
          const time = toTimestamp(c.bar_open_time);
          const open = toChartNumber(c.open);
          const close = toChartNumber(c.close);
          if (time === null || c.volume === null) return null;
          return {
            time,
            value: c.volume,
            color: (close ?? 0) >= (open ?? 0) ? '#10b98144' : '#ef444444',
          };
        })
        .filter((v): v is NonNullable<typeof v> => v !== null),
    );

    ohlc.setData(candleData);
    vol.setData(volData);
    chart.timeScale().fitContent();

    const ro = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width;
      if (width && width > 0) chart.applyOptions({ width });
    });
    ro.observe(container);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [candles, height]);

  return (
    <div
      ref={ref}
      className="w-full overflow-hidden rounded border border-border bg-panel"
      style={{ minHeight: height }}
      aria-label="Candlestick and volume chart"
    />
  );
}

export function EquityCurveChart({
  points,
  height = 240,
}: {
  points: EquityPoint[];
  height?: number;
}) {
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const container = ref.current;
    if (!container || points.length === 0) return;
    const chart = createChart(container, { ...CHART_BASE, height, width: container.clientWidth });
    const series = chart.addSeries(AreaSeries, {
      lineColor: '#3b82f6',
      topColor: '#3b82f633',
      bottomColor: '#3b82f605',
      lineWidth: 2,
    });
    const data = dedupeSorted(
      points
        .map((p) => {
          const time = toTimestamp(p.snapshot_time_utc);
          const value = toChartNumber(p.total_equity);
          if (time === null || value === null) return null;
          return { time, value };
        })
        .filter((v): v is NonNullable<typeof v> => v !== null),
    );
    series.setData(data);
    chart.timeScale().fitContent();

    const ro = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width;
      if (width && width > 0) chart.applyOptions({ width });
    });
    ro.observe(container);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height]);

  return (
    <div
      ref={ref}
      className="w-full overflow-hidden rounded border border-border bg-panel"
      style={{ minHeight: height }}
      aria-label="Equity curve chart"
    />
  );
}

export function DrawdownChart({
  points,
  height = 170,
}: {
  points: EquityPoint[];
  height?: number;
}) {
  const ref = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    const container = ref.current;
    if (!container || points.length === 0) return;
    const chart = createChart(container, { ...CHART_BASE, height, width: container.clientWidth });
    const series = chart.addSeries(AreaSeries, {
      lineColor: '#ef4444',
      topColor: '#ef444408',
      bottomColor: '#ef444430',
      lineWidth: 1,
      priceFormat: {
        type: 'custom',
        formatter: (v: number) => `${v.toFixed(2)}%`,
      },
    });
    const data = dedupeSorted(
      points
        .map((p) => {
          const time = toTimestamp(p.snapshot_time_utc);
          const frac = toChartNumber(p.drawdown_fraction);
          if (time === null || frac === null) return null;
          return { time, value: -frac * 100 };
        })
        .filter((v): v is NonNullable<typeof v> => v !== null),
    );
    series.setData(data);
    chart.timeScale().fitContent();

    const ro = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width;
      if (width && width > 0) chart.applyOptions({ width });
    });
    ro.observe(container);
    return () => {
      ro.disconnect();
      chart.remove();
    };
  }, [points, height]);

  return (
    <div
      ref={ref}
      className="w-full overflow-hidden rounded border border-border bg-panel"
      style={{ minHeight: height }}
      aria-label="Drawdown chart"
    />
  );
}

export function ParetoScatter({
  points,
  xLabel,
  yLabel,
}: {
  points: Array<{ id: string; x: number; y: number; rank: number; label: string }>;
  xLabel: string;
  yLabel: string;
}) {
  if (points.length === 0) {
    return (
      <div className="flex h-52 items-center justify-center rounded border border-dashed border-border text-xs text-ink-muted">
        No eligible multi-objective points persisted.
      </div>
    );
  }
  const w = 480;
  const h = 230;
  const pad = { left: 56, right: 18, top: 18, bottom: 38 };
  const xs = points.map((p) => p.x);
  const ys = points.map((p) => p.y);
  const xMin = Math.min(...xs);
  const xMax = Math.max(...xs);
  const yMin = Math.min(...ys);
  const yMax = Math.max(...ys);
  const sx = (v: number) =>
    xMax === xMin ? (pad.left + w - pad.right) / 2 : pad.left + ((v - xMin) / (xMax - xMin)) * (w - pad.left - pad.right);
  const sy = (v: number) =>
    yMax === yMin ? (pad.top + h - pad.bottom) / 2 : h - pad.bottom - ((v - yMin) / (yMax - yMin)) * (h - pad.top - pad.bottom);

  const front = points.filter((p) => p.rank === 0).sort((a, b) => a.x - b.x);
  const polyline = front.map((p) => `${sx(p.x)},${sy(p.y)}`).join(' ');

  return (
    <div className="w-full overflow-x-auto rounded border border-border bg-panel p-2">
      <svg viewBox={`0 0 ${w} ${h}`} className="h-56 w-full" role="img" aria-label="Pareto front scatter">
        <line x1={pad.left} y1={pad.top} x2={pad.left} y2={h - pad.bottom} stroke="#2d3748" />
        <line x1={pad.left} y1={h - pad.bottom} x2={w - pad.right} y2={h - pad.bottom} stroke="#2d3748" />
        {front.length > 1 && (
          <polyline fill="none" stroke="#3b82f6" strokeWidth="1.5" strokeDasharray="4 3" points={polyline} />
        )}
        {points.map((p) => (
          <circle
            key={p.id}
            cx={sx(p.x)}
            cy={sy(p.y)}
            r={p.rank === 0 ? 5.5 : 4}
            fill={p.rank === 0 ? '#10b981' : '#697386'}
            stroke="#0a0c0f"
            strokeWidth="1.5"
          >
            <title>{`${p.label} (front ${p.rank}): ${xLabel}=${p.x}, ${yLabel}=${p.y}`}</title>
          </circle>
        ))}
        <text x={(pad.left + w - pad.right) / 2} y={h - 10} fill="#9aa4b2" fontSize="11" textAnchor="middle">
          {xLabel}
        </text>
        <text
          x={14}
          y={(pad.top + h - pad.bottom) / 2}
          fill="#9aa4b2"
          fontSize="11"
          textAnchor="middle"
          transform={`rotate(-90 14 ${(pad.top + h - pad.bottom) / 2})`}
        >
          {yLabel}
        </text>
        <text x={pad.left} y={h - 22} fill="#697386" fontSize="9.5" textAnchor="start">
          {xMin.toPrecision(4)}
        </text>
        <text x={w - pad.right} y={h - 22} fill="#697386" fontSize="9.5" textAnchor="end">
          {xMax.toPrecision(4)}
        </text>
        <text x={pad.left - 6} y={h - pad.bottom} fill="#697386" fontSize="9.5" textAnchor="end">
          {yMin.toPrecision(4)}
        </text>
        <text x={pad.left - 6} y={pad.top + 8} fill="#697386" fontSize="9.5" textAnchor="end">
          {yMax.toPrecision(4)}
        </text>
      </svg>
      <p className="mt-1 text-[10px] text-ink-muted">
        Chart uses float coordinate projection for display only; table values preserve exact Decimal strings. Green = Pareto front 0.
      </p>
    </div>
  );
}
