# TodoMVC + LiveStore (NATS JetStream)

This example uses TanStack Start + React and syncs with NATS JetStream via `@livestore/sync-nats`.

## Commands

- Dev: `pnpm dev`
- Build: `pnpm build`
- Preview: `pnpm start`
- E2E: `pnpm test:e2e`

## Prerequisites

This example is configured to use the **public NATS demo server** at `demo.nats.io`, so you can run it immediately without any local setup!

> **Note**: The demo server is public and shared. Your todos will be visible to anyone using the same store ID. For production use, run your own NATS server.

### (Optional) Run Your Own NATS Server

If you want to run a local NATS server instead:

#### Quick Start with Docker

```bash
docker run -p 4222:4222 -p 8222:8222 nats:latest -js
```

This starts a NATS server with:
- Port 4222: NATS protocol (WebSocket available)
- Port 8222: HTTP monitoring
- JetStream enabled (`-js` flag)

#### Or Install NATS Server Locally

```bash
# macOS
brew install nats-server

# Start with JetStream
nats-server -js
```

Then update [src/livestore.worker.ts](src/livestore.worker.ts) to use `nats://localhost:4222`.

## Configuration

The example connects directly to the NATS demo server at `ws://demo.nats.io:8443` (configured in [src/livestore.worker.ts](src/livestore.worker.ts)).

To use a different NATS server, update the `servers` configuration:

```typescript
makeSyncBackend({
  servers: 'nats://your-nats-server:4222',
  // Optional: Add authentication
  auth: {
    token: 'your-token',
    // or username/password:
    // username: 'user',
    // password: 'pass',
  },
})
```

## How It Works

Unlike the S2 and Electric examples that use an API proxy, this example connects **directly** to the NATS server from the browser using WebSockets. This means:

- ✅ Simpler setup (no API proxy needed)
- ✅ Lower latency (direct connection)
- ⚠️ NATS server must be accessible from the browser
- ⚠️ Authentication is handled by NATS server directly

## Architecture

- **Client**: Browser-based TodoMVC app with LiveStore
- **Sync Provider**: `@livestore/sync-nats` (NATS JetStream client)
- **Backend**: NATS server with JetStream enabled
- **Storage**: JetStream streams (one per LiveStore `storeId`)

Each LiveStore creates a NATS JetStream stream with auto-configured limits:
- Max messages: 1,000,000 (configurable)
- Max age: 7 days (configurable)
- Storage: File-based (configurable: `file` or `memory`)
