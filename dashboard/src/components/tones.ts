export type Tone = 'ok' | 'warn' | 'crit' | 'unknown' | 'accent' | 'neutral';

export function scopeTone(scope: string | null | undefined): Tone {
  if (scope === 'synthetic' || scope === 'synthetic_research') return 'warn';
  if (scope === 'authoritative') return 'ok';
  return 'unknown';
}

export function healthTone(state: string | null | undefined): Tone {
  switch (state) {
    case 'healthy':
    case 'fresh':
    case 'verified':
    case 'valid':
    case 'ready':
    case 'completed':
      return 'ok';
    case 'degraded':
    case 'stale':
    case 'warning':
    case 'unreliable':
    case 'rebuild_required':
    case 'research_only':
      return 'warn';
    case 'critical':
    case 'corrupt':
    case 'failed':
    case 'blocked':
    case 'future_dated':
    case 'verification_failed':
      return 'crit';
    default:
      return 'unknown';
  }
}
