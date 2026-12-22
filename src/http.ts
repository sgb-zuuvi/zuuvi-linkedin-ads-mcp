#!/usr/bin/env node
/**
 * Streamable HTTP entrypoint.
 *
 * Replaces the previous `supergateway --stdio "node dist/index.js"` setup,
 * which spawned a new Node child process per MCP connection and never reaped
 * them — memory climbed until the container was OOM-killed, which clients saw
 * as connection timeouts.
 *
 * Here every session lives in this one process, is tracked by session id, and
 * is torn down on close or after an idle period.
 */
import 'dotenv/config';
import express, { Request, Response } from 'express';
import { StreamableHTTPServerTransport } from '@modelcontextprotocol/sdk/server/streamableHttp.js';
import { isInitializeRequest } from '@modelcontextprotocol/sdk/types.js';
import { LinkedInAdsMCPServer } from './index.js';

const PORT = Number(process.env.PORT ?? 8000);
const PATH_SECRET = process.env.MCP_PATH_SECRET;
if (!PATH_SECRET) {
  console.error('MCP_PATH_SECRET is not set — refusing to start.');
  process.exit(1);
}
const MCP_PATH = `/mcp/${PATH_SECRET}`;

/** Hard ceiling on concurrent in-flight requests, so a client loop can't exhaust memory. */
const MAX_CONCURRENT = Number(process.env.MCP_MAX_CONCURRENT ?? 50);

let inFlight = 0;

/** Handshake replayed in-process for clients that skip initialize. */
const INITIALIZE_BODY = {
  jsonrpc: '2.0' as const,
  id: 'srv-init',
  method: 'initialize',
  params: {
    protocolVersion: '2025-06-18',
    capabilities: {},
    clientInfo: { name: 'zuuvi-linkedin-ads-mcp', version: '1.0.0' },
  },
};

/** Minimal stand-ins so the SDK can run the handshake without a real round trip. */
class PassThroughRequest {
  headers: Record<string, string> = {
    'content-type': 'application/json',
    accept: 'application/json, text/event-stream',
  };
  method = 'POST';
  constructor(public body: unknown) {}
  on(): this {
    return this;
  }
}

class NullResponse {
  headersSent = false;
  statusCode = 200;
  writeHead(): this {
    return this;
  }
  setHeader(): this {
    return this;
  }
  write(): boolean {
    return true;
  }
  end(): this {
    return this;
  }
  on(): this {
    return this;
  }
  once(): this {
    return this;
  }
  emit(): boolean {
    return true;
  }
  removeListener(): this {
    return this;
  }
  flushHeaders(): void {}
}

const app = express();
app.use(express.json({ limit: '10mb' }));

app.get('/healthz', (_req: Request, res: Response) => {
  res.json({
    status: 'ok',
    inFlight,
    rssMb: Math.round(process.memoryUsage().rss / 1024 / 1024),
    uptimeSec: Math.round(process.uptime()),
  });
});

app.post(MCP_PATH, async (req: Request, res: Response) => {
  if (inFlight >= MAX_CONCURRENT) {
    console.error(`[mcp] refusing request: ${inFlight} already in flight`);
    res.status(503).json({
      jsonrpc: '2.0',
      error: { code: -32000, message: 'Server busy' },
      id: null,
    });
    return;
  }

  // Stateless: one short-lived Server + transport per request, both closed as
  // soon as the response is done. Clients here (Claude connectors, Paperclip)
  // send tool calls without a session handshake, so there is no session to
  // keep — and nothing accumulates between requests.
  const server = new LinkedInAdsMCPServer();
  const transport = new StreamableHTTPServerTransport({
    sessionIdGenerator: undefined,
  });

  inFlight += 1;
  let disposed = false;
  const dispose = () => {
    if (disposed) return;
    disposed = true;
    inFlight -= 1;
    void transport.close().catch(() => {});
    void server.close().catch(() => {});
  };
  res.on('close', dispose);

  try {
    await server.mcpServer.connect(transport);

    // The SDK rejects anything before initialize, so run the handshake
    // in-process first when the client skipped it.
    if (!isInitializeRequest(req.body)) {
      await transport.handleRequest(
        new PassThroughRequest(INITIALIZE_BODY) as unknown as Request,
        new NullResponse() as unknown as Response,
        INITIALIZE_BODY
      );
    }

    await transport.handleRequest(req, res, req.body);
  } catch (error) {
    console.error('[mcp] request failed:', error);
    if (!res.headersSent) {
      res.status(500).json({
        jsonrpc: '2.0',
        error: { code: -32603, message: 'Internal server error' },
        id: null,
      });
    }
    dispose();
  }
});

// Stateless: there is no server-initiated stream and no session to delete.
const methodNotAllowed = (_req: Request, res: Response) => {
  res.status(405).json({
    jsonrpc: '2.0',
    error: { code: -32000, message: 'Method not allowed: server is stateless' },
    id: null,
  });
};

app.get(MCP_PATH, methodNotAllowed);
app.delete(MCP_PATH, methodNotAllowed);

const httpServer = app.listen(PORT, () => {
  console.error(`[mcp] LinkedIn Ads MCP listening on :${PORT} at /mcp/<secret>`);
});

async function shutdown(signal: string): Promise<void> {
  console.error(`[mcp] ${signal} — ${inFlight} request(s) in flight`);
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
