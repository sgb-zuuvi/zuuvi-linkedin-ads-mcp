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
import { randomUUID } from 'node:crypto';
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

/** Reap sessions idle longer than this (ms). */
const SESSION_IDLE_MS = Number(process.env.MCP_SESSION_IDLE_MS ?? 10 * 60 * 1000);
/** Hard ceiling on concurrent sessions, so a client loop can't exhaust memory. */
const MAX_SESSIONS = Number(process.env.MCP_MAX_SESSIONS ?? 50);

interface Session {
  transport: StreamableHTTPServerTransport;
  server: LinkedInAdsMCPServer;
  lastSeen: number;
}

const sessions = new Map<string, Session>();

async function destroySession(id: string, reason: string): Promise<void> {
  const session = sessions.get(id);
  if (!session) return;
  sessions.delete(id);
  try {
    await session.transport.close();
    await session.server.close();
  } catch (error) {
    console.error(`[mcp] error closing session ${id}:`, error);
  }
  console.error(`[mcp] session ${id} closed (${reason}); ${sessions.size} active`);
}

setInterval(() => {
  const cutoff = Date.now() - SESSION_IDLE_MS;
  for (const [id, session] of sessions) {
    if (session.lastSeen < cutoff) void destroySession(id, 'idle');
  }
}, 60_000).unref();

const app = express();
app.use(express.json({ limit: '10mb' }));

app.get('/healthz', (_req: Request, res: Response) => {
  res.json({
    status: 'ok',
    sessions: sessions.size,
    rssMb: Math.round(process.memoryUsage().rss / 1024 / 1024),
    uptimeSec: Math.round(process.uptime()),
  });
});

app.post(MCP_PATH, async (req: Request, res: Response) => {
  const sessionId = req.headers['mcp-session-id'] as string | undefined;
  const existing = sessionId ? sessions.get(sessionId) : undefined;

  if (existing) {
    existing.lastSeen = Date.now();
    await existing.transport.handleRequest(req, res, req.body);
    return;
  }

  // A session id we don't know means the session is gone (server restart,
  // idle reap). The MCP spec requires 404 here: that is what tells the client
  // to open a new session instead of retrying a dead one.
  if (sessionId) {
    res.status(404).json({
      jsonrpc: '2.0',
      error: { code: -32001, message: 'Session not found' },
      id: null,
    });
    return;
  }

  if (!isInitializeRequest(req.body)) {
    res.status(400).json({
      jsonrpc: '2.0',
      error: { code: -32000, message: 'Bad Request: no valid session id' },
      id: null,
    });
    return;
  }

  if (sessions.size >= MAX_SESSIONS) {
    console.error(`[mcp] refusing new session: ${sessions.size} already open`);
    res.status(503).json({
      jsonrpc: '2.0',
      error: { code: -32000, message: 'Server busy: too many sessions' },
      id: null,
    });
    return;
  }

  const server = new LinkedInAdsMCPServer();
  const transport = new StreamableHTTPServerTransport({
    sessionIdGenerator: () => randomUUID(),
    onsessioninitialized: (id: string) => {
      sessions.set(id, { transport, server, lastSeen: Date.now() });
      console.error(`[mcp] session ${id} opened; ${sessions.size} active`);
    },
  });

  transport.onclose = () => {
    if (transport.sessionId) void destroySession(transport.sessionId, 'transport closed');
  };

  await server.mcpServer.connect(transport);
  await transport.handleRequest(req, res, req.body);
});

// SSE stream (GET) and session teardown (DELETE)
const handleSessionRequest = async (req: Request, res: Response) => {
  const sessionId = req.headers['mcp-session-id'] as string | undefined;
  const session = sessionId ? sessions.get(sessionId) : undefined;
  if (!session) {
    res.status(sessionId ? 404 : 400).send(
      sessionId ? 'Session not found' : 'Missing session id'
    );
    return;
  }
  session.lastSeen = Date.now();
  await session.transport.handleRequest(req, res);
};

app.get(MCP_PATH, handleSessionRequest);
app.delete(MCP_PATH, handleSessionRequest);

const httpServer = app.listen(PORT, () => {
  console.error(`[mcp] LinkedIn Ads MCP listening on :${PORT} at /mcp/<secret>`);
});

async function shutdown(signal: string): Promise<void> {
  console.error(`[mcp] ${signal} — closing ${sessions.size} session(s)`);
  await Promise.all([...sessions.keys()].map((id) => destroySession(id, 'shutdown')));
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));
