import { afterEach, describe, expect, it, vi } from 'vitest';
import { ApiError, apiGet, buildUrl, describeApiError } from '../src/api/client';

describe('api client', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('builds /api/v1 URLs and drops empty params', () => {
    expect(buildUrl('/backtests', { limit: 20, offset: 0, status: '', q: null, extra: undefined })).toBe(
      '/api/v1/backtests?limit=20&offset=0',
    );
  });

  it('enforces GET-only no-store same-origin requests', async () => {
    const fetchMock = vi.fn().mockResolvedValue(
      new Response(JSON.stringify({ ok: true }), { status: 200 }),
    );
    vi.stubGlobal('fetch', fetchMock);
    const out = await apiGet<{ ok: boolean }>('/system/status');
    expect(out.ok).toBe(true);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const [url, init] = fetchMock.mock.calls[0] as [string, RequestInit];
    expect(url).toBe('/api/v1/system/status');
    expect(init.method).toBe('GET');
    expect(init.cache).toBe('no-store');
    expect(init.credentials).toBe('same-origin');
  });

  it('sanitizes backend error bodies and never leaks arbitrary text', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(
        new Response(JSON.stringify({ error: 'secret_path:/Users/alice/.env' }), { status: 503 }),
      ),
    );
    await expect(apiGet('/monitoring/status')).rejects.toMatchObject({
      status: 503,
      code: 'http_503',
    });
  });

  it('passes through safe snake_case error codes', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn().mockResolvedValue(
        new Response(JSON.stringify({ error: 'alert_store_missing' }), { status: 503 }),
      ),
    );
    await expect(apiGet('/monitoring/status')).rejects.toEqual(new ApiError(503, 'alert_store_missing'));
  });

  it('maps error kinds clearly for UI state panels', () => {
    expect(describeApiError(new ApiError(0, 'api_unreachable')).kind).toBe('unavailable');
    expect(describeApiError(new ApiError(0, 'request_timeout')).kind).toBe('unavailable');
    expect(describeApiError(new ApiError(404, 'not_found')).kind).toBe('missing');
    expect(describeApiError(new ApiError(503, 'alert_store_invalid')).kind).toBe('corrupt');
  });
});
