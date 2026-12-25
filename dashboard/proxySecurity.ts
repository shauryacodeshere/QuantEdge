/**
 * Loopback destination and browser-origin guards for the local Vite dev proxy.
 * Pure functions exported here are unit-tested independently of Vite runtime.
 */

const ALLOWED_LOOPBACK_HOSTS = new Set(['127.0.0.1', '[::1]', 'localhost']);
const ALLOWED_FETCH_SITES = new Set(['same-origin', 'none']);

export interface IncomingHeaderMap {
  [name: string]: string | string[] | undefined;
}

export function validateLoopbackApiTarget(raw: string): string {
  const value = raw.trim();
  if (!value || value !== raw) {
    throw new Error('QUANTEDGE_API_URL must be a clean http:// loopback URL without whitespace.');
  }
  if (/[?#]/.test(value)) {
    throw new Error('QUANTEDGE_API_URL must not include query strings or fragments.');
  }
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error('QUANTEDGE_API_URL is not a valid URL.');
  }
  if (parsed.protocol !== 'http:') {
    throw new Error('QUANTEDGE_API_URL must use http:// protocol.');
  }
  if (parsed.username || parsed.password) {
    throw new Error('QUANTEDGE_API_URL must not include embedded credentials.');
  }
  if (!ALLOWED_LOOPBACK_HOSTS.has(parsed.hostname)) {
    throw new Error('QUANTEDGE_API_URL must target 127.0.0.1, [::1], or localhost only.');
  }
  if (parsed.pathname !== '/' && parsed.pathname !== '') {
    throw new Error('QUANTEDGE_API_URL must not include a path prefix.');
  }
  if (parsed.pathname === '/' && value.endsWith('/')) {
    throw new Error('QUANTEDGE_API_URL must not include a trailing slash or path.');
  }
  if (parsed.port) {
    const portNum = Number(parsed.port);
    if (!Number.isInteger(portNum) || portNum < 1 || portNum > 65535) {
      throw new Error('QUANTEDGE_API_URL port must be between 1 and 65535.');
    }
  }
  return parsed.origin;
}

export function headerValues(headers: IncomingHeaderMap, name: string): string[] {
  const raw = headers[name.toLowerCase()];
  if (raw === undefined) return [];
  return Array.isArray(raw) ? raw : [raw];
}

function isAllowedHostHeader(host: string): boolean {
  if (!host || /\s/.test(host)) return false;
  try {
    const parsed = new URL(`http://${host}`);
    if (parsed.username || parsed.password || parsed.pathname !== '/' || parsed.search || parsed.hash) {
      return false;
    }
    return ALLOWED_LOOPBACK_HOSTS.has(parsed.hostname);
  } catch {
    return false;
  }
}

/**
 * Validate browser origin, host, and Fetch Metadata headers before proxying `/api`.
 * - Legitimate same-origin browser calls (matching `Origin` and `Sec-Fetch-Site: same-origin`) pass.
 * - Direct local non-browser clients (no `Origin` and no `Sec-Fetch-Site`) pass.
 * - `Origin: null`, malformed origins, foreign origins, multiple conflicting headers,
 *   and `Sec-Fetch-Site: cross-site` / `same-site` are rejected with 403.
 */
export function isAllowedProxyRequest(
  headers: IncomingHeaderMap,
  allowedOrigins: ReadonlySet<string>,
): { allowed: true } | { allowed: false; reason: string } {
  const hosts = headerValues(headers, 'host');
  if (hosts.length !== 1 || !isAllowedHostHeader(hosts[0] ?? '')) {
    return { allowed: false, reason: 'invalid_host' };
  }

  const fetchSites = headerValues(headers, 'sec-fetch-site');
  if (fetchSites.length > 1) {
    return { allowed: false, reason: 'ambiguous_fetch_site' };
  }
  if (fetchSites.length === 1) {
    const site = (fetchSites[0] ?? '').trim().toLowerCase();
    if (!ALLOWED_FETCH_SITES.has(site)) {
      return { allowed: false, reason: 'cross_site_fetch_metadata' };
    }
  }

  const origins = headerValues(headers, 'origin');
  if (origins.length > 1) {
    return { allowed: false, reason: 'ambiguous_origin' };
  }
  if (origins.length === 1) {
    const rawOrigin = (origins[0] ?? '').trim();
    if (!rawOrigin || rawOrigin.toLowerCase() === 'null') {
      return { allowed: false, reason: 'null_origin' };
    }
    let parsedOrigin: URL;
    try {
      parsedOrigin = new URL(rawOrigin);
    } catch {
      return { allowed: false, reason: 'malformed_origin' };
    }
    if (
      parsedOrigin.origin !== rawOrigin ||
      !allowedOrigins.has(parsedOrigin.origin)
    ) {
      return { allowed: false, reason: 'disallowed_origin' };
    }
    const expectedHostOrigin = `http://${hosts[0]}`;
    if (parsedOrigin.origin !== expectedHostOrigin) {
      return { allowed: false, reason: 'host_origin_mismatch' };
    }
  }

  return { allowed: true };
}
