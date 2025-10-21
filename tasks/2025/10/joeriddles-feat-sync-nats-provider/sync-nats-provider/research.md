# Research: NATS JetStream Sync Provider

## Context

Create a NATS JetStream sync provider for LiveStore at `@livestore/sync-nats`. This provider will enable LiveStore to sync events using NATS JetStream as the backend storage and transport mechanism.

## Existing Sync Provider Patterns

### Architecture Overview

LiveStore uses a `SyncBackend` interface (defined in `packages/@livestore/common/src/sync/sync-backend.ts`) that all sync providers must implement:

```typescript
export type SyncBackend<TSyncMetadata = Schema.JsonValue> = {
  connect: Effect.Effect<void, IsOfflineError | UnexpectedError, Scope.Scope>
  pull: (cursor, options?) => Stream.Stream<PullResItem<TSyncMetadata>, IsOfflineError | InvalidPullError>
  push: (batch) => Effect.Effect<void, IsOfflineError | InvalidPushError>
  ping: Effect.Effect<void, IsOfflineError | UnexpectedError | Cause.TimeoutException>
  isConnected: SubscriptionRef.SubscriptionRef<boolean>
  metadata: { name: string; description: string } & Record<string, Schema.JsonValue>
  supports: {
    pullPageInfoKnown: boolean
    pullLive: boolean
  }
}
```

### Existing Implementations

#### 1. ElectricSQL (`@livestore/sync-electric`)
- **Protocol**: HTTP (GET for pull, POST for push, HEAD for ping)
- **Architecture**: API proxy pattern
- **Features**:
  - Long-polling for live pulls (~20s timeout, returns 204 on no data)
  - Cursor via offset + handle in response headers
  - SSE-like behavior with periodic reconnections
  - `pullPageInfoKnown: false` (can't know remaining until end)
  - `pullLive: true` (supports reactive pulls)

#### 2. S2 (`@livestore/sync-s2`) - Most Relevant Pattern
- **Protocol**: HTTP with SSE for live pulls
- **Architecture**: API proxy pattern (GET `/?args=...` for pull, POST `/` for push, HEAD `/` for ping)
- **Key Patterns**:
  - **Sequence number separation**: S2's `seq_num` (physical position) is separate from LiveStore's `seqNum` (logical)
  - **Metadata**: `SyncMetadata` contains `s2SeqNum` for cursor management
  - **Live pulling**: Uses SSE streaming with automatic reconnection
  - **Cursor**: `from-start` literal or numeric sequence number
  - **Batching**: Chunks events for S2 limits with retry logic
  - **Error handling**: Maps various errors to `InvalidPullError`/`InvalidPushError`
  - **Pagination**: Emits at least once even with no data
  - **Page info**: `pullPageInfoKnown: false`, calculates remaining from tail

**File structure** (`packages/@livestore/sync-s2/src/`):
- `sync-provider.ts` - Main implementation
- `api-schema.ts` - Request/response schemas
- `types.ts` - Branded types for S2SeqNum and SyncMetadata
- `decode.ts` - Response decoding logic
- `limits.ts` - Batching/chunking logic
- `http-client-generated.ts` - Generated HTTP client types
- `mod.ts` - Public exports

#### 3. Cloudflare (`@livestore/sync-cf`)
- **Protocol**: Multiple transports (HTTP, WebSocket, Durable Object RPC)
- **Architecture**: Cloudflare Durable Objects backend
- **Features**: More complex, not the best reference for NATS implementation

### Common Patterns Across Providers

1. **Endpoint Configuration**: Support both string and object forms:
   ```typescript
   endpoint: string | { push: string, pull: string, ping: string }
   ```

2. **Ping Configuration**:
   ```typescript
   ping?: {
     enabled?: boolean  // default true
     requestTimeout?: Duration.DurationInput  // default 10s
     requestInterval?: Duration.DurationInput  // default 10s
   }
   ```

3. **Same-origin optimization**: Skip connect/ping if endpoint is same origin
4. **Retry logic**: Default retry schedule with configurable overrides
5. **Connection state**: Track via `SubscriptionRef<boolean>`
6. **Metadata separation**: Backend-specific metadata separate from LiveStore event metadata

## NATS JetStream Overview

### Core Concepts

**JetStream** is NATS's built-in distributed persistence layer. Key features:
- **Streams**: Named message stores with subjects
- **Consumers**: Stateful subscriptions to streams
- **Sequence numbers**: Server-assigned, sequential, 0-indexed
- **At-least-once delivery**: Messages require acknowledgment
- **Replay capability**: Can consume from any sequence number

### NATS.js Client API

**Installation**: `nats` package (modular, includes JetStream)

**Basic Usage**:
```typescript
import { connect, jetstream, jetstreamManager } from "nats"

// Connect to NATS
const nc = await connect({ servers: "nats://localhost:4222" })

// Get JetStream manager for admin operations
const jsm = jetstreamManager(nc)
await jsm.streams.add({
  name: "mystream",
  subjects: ["mystream.*"]
})

// Get JetStream client for pub/sub
const js = jetstream(nc)

// Publish
const pubAck = await js.publish("mystream.a", data, {
  msgID: "unique_id",  // deduplication
  expect: { lastSequence: 3 }  // optimistic concurrency
})

// Consume
const consumer = await js.consumers.get("mystream", "myconsumer")
const m = await consumer.next()
if (m) {
  console.log(m.subject, m.data)
  m.ack()
}
```

### Relevant JetStream Features for LiveStore

1. **Sequence-based cursor**: Can replay from any sequence number
2. **Ordered delivery**: Messages delivered in order
3. **Stream positioning**: Start from beginning, end, or specific sequence
4. **Live subscriptions**: Push-based message delivery for real-time updates
5. **Message metadata**: Each message has sequence, timestamp, stream info
6. **Acknowledgment**: Supports ack(), nak(), working(), term()

## Mapping LiveStore to NATS JetStream

### Conceptual Mapping

| LiveStore Concept | NATS JetStream Equivalent | Notes |
|------------------|---------------------------|-------|
| storeId | Stream name | Needs sanitization (alphanumeric + hyphens only) |
| Event | Message in stream | JSON-encoded in message data |
| Push batch | Multiple publish() calls | Could use publish() for each event |
| Pull cursor | Consumer start sequence | Use sequence number from metadata |
| Live pull | Push consumer subscription | Use ordered consumer with callback |
| Event seqNum | (Stored in message data) | LiveStore's logical sequence |
| Sync metadata | JetStream sequence | Physical stream position (separate!) |

### Sequence Number Strategy

Following S2's pattern, we should **separate** JetStream's sequence numbers from LiveStore's event sequence numbers:

- **JetStream seqNum**: Physical stream position (0-indexed, assigned by NATS)
- **LiveStore seqNum**: Logical event sequence (in event payload)
- **SyncMetadata**: Contains `natsSeqNum` for cursor management

This separation allows:
- Future optimizations like compaction without breaking event ordering
- Clear abstraction between storage (NATS) and application (LiveStore)
- Cursor management independent of event semantics

### Stream Naming Convention

Options:
1. **Direct mapping**: `storeId` → stream name (requires sanitization)
2. **Prefix pattern**: `livestore-{storeId}` (clearer namespacing)
3. **Hash-based**: Hash long store IDs (avoids length limits)

NATS stream naming rules:
- Alphanumeric characters and hyphens only
- No special characters, spaces, or underscores
- Case-sensitive

Recommendation: Use S2's sanitization pattern with optional prefix.

## Implementation Approach

### Option A: Direct NATS Connection (Recommended for MVP)

**Pros**:
- Simpler implementation
- Fewer moving parts
- Direct access to NATS features (push consumers, etc.)
- Lower latency

**Cons**:
- Exposes NATS connection to clients
- Auth/rate-limiting must be handled by NATS server
- Less flexible for multi-tenancy

### Option B: API Proxy Pattern (Like S2 and Electric)

**Pros**:
- Consistent with other providers
- Better auth/rate-limiting control
- Can add custom business logic
- Easier multi-tenancy

**Cons**:
- More complex (need proxy server)
- Additional latency
- More deployment components

**Recommendation**: Start with **Option A** (direct connection) for MVP, document proxy pattern for future enhancement.

## Technical Considerations

### 1. Connection Management
- Use NATS `connect()` with reconnection enabled (default behavior)
- Monitor connection status for `isConnected` ref
- Handle `connect()` for initial setup
- Implement `ping()` using NATS RTT or custom request/reply

### 2. Pull Implementation
- **Non-live mode**: Fetch batch from sequence, paginate until caught up
  - Use `consumer.fetch(batchSize)` or `consumer.next()`
  - Return `pageInfoNoMore` when caught up
- **Live mode**: Subscribe with push consumer
  - Use ordered consumer for guaranteed ordering
  - Stream continuously, reconnect on errors
  - Similar to S2's SSE reconnection pattern

### 3. Push Implementation
- Publish each event in batch sequentially
- Use `msgID` for deduplication (based on event seqNum?)
- Handle publish errors → `InvalidPushError`
- Consider chunking for large batches

### 4. Metadata Schema
```typescript
export const SyncMetadata = Schema.Struct({
  /** NATS JetStream seq_num for stream positioning */
  natsSeqNum: NatsSeqNum, // Branded type
})
```

### 5. Error Handling
- Connection errors → `IsOfflineError`
- Publish failures → `InvalidPushError`
- Consume failures → `InvalidPullError`
- Use Effect's error handling with retries

### 6. Stream Management
- Auto-create stream on first push/pull?
- Or require manual setup?
- Stream limits (retention, max messages, etc.)

## Dependencies

Add to `package.json`:
```json
{
  "dependencies": {
    "@livestore/common": "workspace:*",
    "@livestore/utils": "workspace:*",
    "nats": "^3.0.0" // or latest version
  }
}
```

## Decisions Made

### ✅ Architecture: Direct WebSocket Connection
- Use direct NATS WebSocket connection (not API proxy pattern)
- Simpler implementation, fewer moving parts
- NATS handles reconnection automatically

### ✅ Sequence Number Strategy: Separate NATS and LiveStore Sequence Numbers
**Following S2's pattern** - Keep NATS JetStream sequence numbers separate from LiveStore sequence numbers:
- **NATS seqNum**: Physical stream position (1-indexed, assigned by NATS)
- **LiveStore seqNum**: Logical event sequence (stored in event payload)
- **SyncMetadata**: Contains `natsSeqNum` for cursor management
- This separation allows future optimizations (compaction, etc.) without breaking event ordering

### ✅ Stream Naming: Sanitization
- Sanitize `storeId` for NATS stream names (alphanumeric + hyphens only)
- Follow pattern similar to S2's sanitization

### ✅ Live Pulls: NATS Push Consumers
- Use NATS subscriptions/push consumers for reactive streaming
- Similar pattern to S2's SSE but using NATS native subscriptions
- Ordered consumers for simplicity and automatic management

## Open Questions (Remaining)

1. **Connection configuration**: Support both string and object forms
   - Single server: `{ servers: "nats://localhost:4222" }`
   - Multiple servers: `{ servers: ["nats://server1:4222", "nats://server2:4222"] }`
   - Credentials: Optional token, username/password, or JWT

2. **Stream lifecycle**: Auto-create streams on first push with reasonable defaults?
   - Default retention: LimitsPolicy with generous limits
   - Allow configuration override via options

3. **Consumer naming**: Generate unique ephemeral consumer names per client instance
   - Use `clientId` as basis for consumer name

4. **Deduplication**: Use NATS msgID for deduplication based on event seqNum

5. **Batch size**: Default fetch batch size of 100 events (matching LiveStore's batch constraints)

6. **Stream subjects**: Single subject per stream: `{streamName}.events`

## Next Steps

1. ✅ Research complete with architectural decisions
2. Create implementation plan in `plan.md`
3. Define exact API schemas and types
4. Implement core functionality
5. Add tests
6. Document usage patterns
