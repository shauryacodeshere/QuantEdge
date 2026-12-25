/**
 * Strictly read-only (GET-only) HTTP client targeting the local loopback API proxy.
 * Uses bounded timeouts, sanitized errors, and typed OpenAPI contracts.
 */

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string) {
    super(code);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }
}

export type QueryParams = Record<string, string | number | boolean | null | undefined>;

const DEFAULT_TIMEOUT_MS = 10_000;

export function buildUrl(path: string, params?: QueryParams): string {
  const safePath = path.startsWith('/api/') ? path : `/api/v1${path.startsWith('/') ? '' : '/'}${path}`;
  if (!params) return safePath;
  const search = new URLSearchParams();
  for (const [key, val] of Object.entries(params)) {
    if (val !== undefined && val !== null && val !== '') {
      search.set(key, String(val));
    }
  }
  const qs = search.toString();
  return qs ? `${safePath}?${qs}` : safePath;
}

export async function apiGet<T>(
  path: string,
  params?: QueryParams,
  signal?: AbortSignal,
): Promise<T> {
  const controller = new AbortController();
  const timer = window.setTimeout(() => controller.abort(), DEFAULT_TIMEOUT_MS);
  const onAbort = () => controller.abort();
  if (signal) {
    if (signal.aborted) {
      window.clearTimeout(timer);
      throw new ApiError(0, 'request_aborted');
    }
    signal.addEventListener('abort', onAbort, { once: true });
  }
  try {
    const response = await fetch(buildUrl(path, params), {
      method: 'GET',
      headers: { Accept: 'application/json' },
      cache: 'no-store',
      credentials: 'same-origin',
      signal: controller.signal,
    });
    if (!response.ok) {
      let code = `http_${response.status}`;
      try {
        const body = (await response.json()) as { error?: unknown };
        if (typeof body.error === 'string' && /^[a-z0-9_]+$/.test(body.error)) {
          code = body.error;
        }
      } catch {
        // Keep generic sanitized status code when response body is not JSON.
      }
      throw new ApiError(response.status, code);
    }
    return (await response.json()) as T;
  } catch (err) {
    if (err instanceof ApiError) throw err;
    if (err instanceof DOMException && err.name === 'AbortError') {
      throw new ApiError(0, signal?.aborted ? 'request_aborted' : 'request_timeout');
    }
    throw new ApiError(0, 'api_unreachable');
  } finally {
    window.clearTimeout(timer);
    if (signal) signal.removeEventListener('abort', onAbort);
  }
}

export function describeApiError(err: unknown): { title: string; detail: string; kind: 'missing' | 'corrupt' | 'unavailable' | 'error' } {
  if (!(err instanceof ApiError)) {
    return {
      title: 'Unexpected inspection failure',
      detail: 'Unable to parse response from the local read-only API.',
      kind: 'error',
    };
  }
  if (err.code === 'api_unreachable') {
    return {
      title: 'Local API unreachable',
      detail: 'Start `quantedge api-serve` on 127.0.0.1:8000 and retry.',
      kind: 'unavailable',
    };
  }
  if (err.code === 'request_timeout') {
    return {
      title: 'Request timed out',
      detail: 'The local API did not respond within the 10s read timeout.',
      kind: 'unavailable',
    };
  }
  if (err.status === 404 || err.code.endsWith('_missing') || err.code.endsWith('_not_found')) {
    return {
      title: 'Not configured or missing',
      detail: `Code: ${err.code}`,
      kind: 'missing',
    };
  }
  if (err.code.includes('invalid') || err.code.includes('corrupt')) {
    return {
      title: 'Corrupt or incompatible evidence',
      detail: `Code: ${err.code}. Source verification failed closed.`,
      kind: 'corrupt',
    };
  }
  if (err.status === 503) {
    return {
      title: 'Source store unavailable',
      detail: `Code: ${err.code}. Configure the store path on api-serve if optional.`,
      kind: 'unavailable',
    };
  }
  if (err.status === 422) {
    return {
      title: 'Invalid query parameters',
      detail: `Code: ${err.code}. Check identifiers, dates, or page bounds.`,
      kind: 'error',
    };
  }
  return {
    title: 'API request rejected',
    detail: `HTTP ${err.status} (${err.code}).`,
    kind: 'error',
  };
}
