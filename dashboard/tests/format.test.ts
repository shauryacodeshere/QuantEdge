import { describe, expect, it } from 'vitest';
import {
  formatExactDecimal,
  formatExactPercent,
  formatInrExact,
  formatIst,
  formatUtc,
  shortDigest,
  signClass,
  toChartNumber,
} from '../src/lib/format';

describe('formatExactDecimal', () => {
  it('preserves precision beyond IEEE-754 double precision', () => {
    expect(formatExactDecimal('9007199254740993.123456')).toBe('9,007,199,254,740,993.123456');
    expect(formatInrExact('100000.0050')).toBe('₹100,000.0050');
    expect(formatExactDecimal('-1234.50', { prefix: '₹' })).toBe('₹-1,234.50');
  });

  it('handles missing values explicitly', () => {
    expect(formatExactDecimal(null)).toBe('—');
    expect(formatExactDecimal(undefined)).toBe('—');
    expect(formatExactDecimal('')).toBe('—');
    expect(formatExactDecimal(null, { unavailableLabel: 'N/A' })).toBe('N/A');
  });

  it('shifts decimals for percentages without float artifacts', () => {
    // 0.14 * 100 in IEEE-754 is 14.000000000000002
    expect(formatExactPercent('0.14')).toBe('14%');
    expect(formatExactPercent('0.12345')).toBe('12.345%');
    expect(formatExactPercent('-0.0525')).toBe('-5.25%');
    expect(formatExactPercent('0.00')).toBe('0%');
    expect(formatExactPercent('1')).toBe('100%');
  });

  it('returns chart numbers strictly as finite numbers or null', () => {
    expect(toChartNumber('123.45')).toBe(123.45);
    expect(toChartNumber('NaN')).toBeNull();
    expect(toChartNumber(null)).toBeNull();
  });

  it('formats UTC, IST, digests and signs', () => {
    expect(formatUtc('2025-01-02T03:45:00Z')).toBe('2025-01-02 03:45:00 UTC');
    expect(formatIst('2025-01-02T03:45:00Z')).toContain('09:15:00 IST');
    expect(shortDigest('a'.repeat(64), 12)).toBe('aaaaaaaaaaaa…');
    expect(signClass('-0.1')).toBe('text-crit');
    expect(signClass('0.00')).toBe('text-ink');
    expect(signClass('1.5')).toBe('text-ok');
  });
});
