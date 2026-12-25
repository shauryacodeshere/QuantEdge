import { loadEnv, type Plugin } from 'vite';
import { defineConfig } from 'vitest/config';
import react from '@vitejs/plugin-react';
import tailwindcss from '@tailwindcss/vite';
import {
  isAllowedProxyRequest,
  validateLoopbackApiTarget,
  type IncomingHeaderMap,
} from './proxySecurity';

function createLoopbackOriginGuard(): Plugin {
  return {
    name: 'quantedge-loopback-origin-guard',
    configureServer(server) {
      // Runs before Vite's proxy middleware so disallowed cross-site requests never reach the API.
      server.middlewares.use('/api', (req, res, next) => {
        const addr = server.httpServer?.address();
        const port =
          addr && typeof addr === 'object' ? addr.port : (server.config.server.port ?? 5173);
        const allowedOrigins = new Set([`http://127.0.0.1:${port}`, `http://localhost:${port}`]);
        const headers = (req as unknown as { headers: IncomingHeaderMap }).headers;
        const verdict = isAllowedProxyRequest(headers, allowedOrigins);
        if (!verdict.allowed) {
          res.statusCode = 403;
          res.setHeader('Content-Type', 'application/json');
          res.setHeader('Cache-Control', 'no-store');
          res.end(JSON.stringify({ error: 'local_access_required' }));
          return;
        }
        next();
      });
    },
  };
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, '.', 'QUANTEDGE_');
  const rawTarget = env.QUANTEDGE_API_URL || 'http://127.0.0.1:8000';
  const apiTarget = validateLoopbackApiTarget(rawTarget);
  const devPort = 5173;

  return {
    plugins: [react(), tailwindcss(), createLoopbackOriginGuard()],
    server: {
      host: '127.0.0.1',
      port: devPort,
      strictPort: true,
      cors: false,
      proxy: {
        '/api': {
          target: apiTarget,
          changeOrigin: true,
          followRedirects: false,
          configure: (proxy) => {
            proxy.on('proxyReq', (proxyReq) => {
              // Origin has already been validated by createLoopbackOriginGuard above;
              // drop it here so FastAPI's matching Host/Origin check succeeds without CORS.
              proxyReq.removeHeader('origin');
            });
          },
        },
      },
    },
    preview: {
      host: '127.0.0.1',
      port: 4173,
      strictPort: true,
    },
    build: {
      outDir: 'dist',
      sourcemap: false,
      rollupOptions: {
        output: {
          manualChunks: {
            charts: ['lightweight-charts'],
            query: ['@tanstack/react-query'],
          },
        },
      },
    },
    test: {
      environment: 'jsdom',
      globals: true,
      setupFiles: ['./tests/setup.ts'],
      css: false,
    },
  };
});
