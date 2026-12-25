import { describe, expect, it } from 'vitest';
import { isAllowedProxyRequest, validateLoopbackApiTarget } from '../proxySecurity';

describe('validateLoopbackApiTarget (H2)', () => {
  it('accepts explicitly supported HTTP loopback origins', () => {
    expect(validateLoopbackApiTarget('http://127.0.0.1:8000')).toBe('http://127.0.0.1:8000');
    expect(validateLoopbackApiTarget('http://localhost:8010')).toBe('http://localhost:8010');
    expect(validateLoopbackApiTarget('http://[::1]:8000')).toBe('http://[::1]:8000');
  });

  it.each([
    '',
    ' http://127.0.0.1:8000',
    'https://127.0.0.1:8000',
    'http://0.0.0.0:8000',
    'http://[::]:8000',
    'http://127.0.0.2:8000',
    'http://evil.example:8000',
    'http://user:pass@127.0.0.1:8000',
    'http://127.0.0.1:8000/api',
    'http://127.0.0.1:8000/',
    'http://127.0.0.1:8000?x=1',
    'http://127.0.0.1:8000#frag',
    'file:///etc/passwd',
    'http://127.0.0.1:99999',
  ])('rejects invalid proxy target: %j', (raw) => {
    expect(() => validateLoopbackApiTarget(raw)).toThrow();
  });
});

describe('isAllowedProxyRequest (H1)', () => {
  const allowed = new Set(['http://127.0.0.1:5173', 'http://localhost:5173']);

  it('allows legitimate same-origin browser calls and local CLI calls', () => {
    expect(
      isAllowedProxyRequest(
        {
          host: '127.0.0.1:5173',
          origin: 'http://127.0.0.1:5173',
          'sec-fetch-site': 'same-origin',
        },
        allowed,
      ).allowed,
    ).toBe(true);

    expect(
      isAllowedProxyRequest({ host: '127.0.0.1:5173' }, allowed).allowed,
    ).toBe(true);

    expect(
      isAllowedProxyRequest(
        { host: 'localhost:5173', 'sec-fetch-site': 'none' },
        allowed,
      ).allowed,
    ).toBe(true);
  });

  it.each([
    [{ host: 'evil.example:5173' }, 'invalid_host'],
    [{ host: '127.0.0.1:5173', origin: 'null' }, 'null_origin'],
    [{ host: '127.0.0.1:5173', origin: 'not-a-url' }, 'malformed_origin'],
    [{ host: '127.0.0.1:5173', origin: 'https://evil.example' }, 'disallowed_origin'],
    [{ host: '127.0.0.1:5173', origin: 'http://127.0.0.1:9999' }, 'disallowed_origin'],
    [{ host: '127.0.0.1:5173', origin: 'http://localhost:5173' }, 'host_origin_mismatch'],
    [{ host: 'localhost:5173', origin: 'http://127.0.0.1:5173' }, 'host_origin_mismatch'],
    [{ host: '127.0.0.1:5173', origin: ['http://127.0.0.1:5173', 'https://evil.example'] }, 'ambiguous_origin'],
    [{ host: '127.0.0.1:5173', 'sec-fetch-site': 'cross-site' }, 'cross_site_fetch_metadata'],
    [{ host: '127.0.0.1:5173', 'sec-fetch-site': 'same-site' }, 'cross_site_fetch_metadata'],
    [{ host: '127.0.0.1:5173', 'sec-fetch-site': ['same-origin', 'cross-site'] }, 'ambiguous_fetch_site'],
  ])('rejects adversarial headers %j (%s)', (headers, reason) => {
    expect(isAllowedProxyRequest(headers, allowed)).toEqual({ allowed: false, reason });
  });
});
