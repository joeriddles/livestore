# Implementation Plan: NATS JetStream Sync Provider

## Overview

Implement a NATS JetStream sync provider that uses **direct WebSocket connections** to NATS and **keeps NATS sequence numbers separate from LiveStore sequence numbers** (following S2's pattern).

## Key Design Decisions

1. **Direct connection**: No API proxy, client connects directly to NATS
2. **Separate sequence numbers**: NATS JetStream seqNum (physical) separate from LiveStore seqNum (logical)
3. **Stream sanitization**: Convert `storeId` to valid NATS stream names
4. **Live pulls**: Use NATS ordered consumers for reactive streaming
5. **Auto-creation**: Automatically create streams with sensible defaults

## File Structure

```
packages/@livestore/sync-nats/
├── src/
│   ├── index.ts              # Main sync provider implementation
│   ├── types.ts              # TypeScript types (minimal metadata)
│   ├── stream-utils.ts       # Stream name sanitization & management
│   └── nats-client.ts        # NATS connection wrapper (Effect-based)
├── package.json
├── tsconfig.json
└── README.md
```

## Implementation Steps

### 1. Update package.json Dependencies

Add NATS client library:
```json
{
  "dependencies": {
    "@livestore/common": "workspace:*",
    "@livestore/utils": "workspace:*",
    "nats": "catalog:" // or specific version
  }
}
```

### 2. Create Types (src/types.ts)

Define types following S2's pattern with branded NATS sequence numbers:

```typescript
import { Brand, Schema } from '@livestore/utils/effect'

/**
 * Branded type for NATS's sequence numbers to ensure type safety
 * and prevent accidental mixing with LiveStore's sequence numbers.
 */
export type NatsSeqNum = Brand.Branded<number, 'NatsSeqNum'>
export const natsSeqNum = Brand.nominal<NatsSeqNum>()
export const NatsSeqNum = Schema.fromBrand(natsSeqNum)(Schema.Int.pipe(Schema.greaterThanOrEqualTo(1)))

/**
 * Configuration options for NATS JetStream sync backend
 */
export interface SyncNatsOptions {
  /**
   * NATS server connection configuration
   * @example "nats://localhost:4222"
   * @example ["nats://server1:4222", "nats://server2:4222"]
   */
  servers: string | string[]

  /**
   * Optional authentication
   */
  auth?: {
    token?: string
    username?: string
    password?: string
    // JWT support can be added later
  }

  /**
   * Ping configuration for connection health monitoring
   */
  ping?: {
    enabled?: boolean  // default true
    requestTimeout?: Duration.DurationInput  // default 10s
    requestInterval?: Duration.DurationInput  // default 10s
  }

  /**
   * Stream configuration (applied when auto-creating streams)
   */
  stream?: {
    /**
     * Maximum number of messages in stream (default: 1,000,000)
     */
    maxMessages?: number
    /**
     * Maximum age of messages (default: 7 days)
     */
    maxAge?: Duration.DurationInput
    /**
     * Storage type (default: 'file')
     */
    storage?: 'file' | 'memory'
  }

  /**
   * Batch size for fetching events (default: 100)
   */
  batchSize?: number
}

/**
 * Sync metadata for tracking NATS-specific cursor information.
 * This is separate from LiveStore's event sequence numbers to maintain
 * proper abstraction boundaries between storage and application logic.
 */
export const SyncMetadata = Schema.Struct({
  /** NATS JetStream seq_num for stream positioning */
  natsSeqNum: NatsSeqNum,
})

export type SyncMetadata = typeof SyncMetadata.Type
```

### 3. Create Stream Utilities (src/stream-utils.ts)

Handle stream name sanitization and stream management:

```typescript
import { Effect } from '@livestore/utils/effect'
import type { JetStreamManager } from 'nats'

/**
 * Sanitize storeId to valid NATS stream name
 * Rules: alphanumeric and hyphens only, no underscores or special chars
 */
export const sanitizeStreamName = (storeId: string): string => {
  // Replace invalid chars with hyphens, collapse multiple hyphens
  return storeId
    .replace(/[^a-zA-Z0-9-]/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-|-$/g, '') // trim leading/trailing hyphens
}

/**
 * Get stream subject for a given stream name
 */
export const getStreamSubject = (streamName: string): string => {
  return `${streamName}.events`
}

/**
 * Ensure stream exists, create if not
 */
export const ensureStream = (
  jsm: JetStreamManager,
  streamName: string,
  options: {
    maxMessages?: number
    maxAge?: number // nanoseconds
    storage?: 'file' | 'memory'
  }
): Effect.Effect<void, Error> =>
  Effect.tryPromise({
    try: async () => {
      try {
        // Try to get stream info first
        await jsm.streams.info(streamName)
      } catch (err) {
        // Stream doesn't exist, create it
        await jsm.streams.add({
          name: streamName,
          subjects: [getStreamSubject(streamName)],
          max_msgs: options.maxMessages ?? 1_000_000,
          max_age: options.maxAge ?? 7 * 24 * 60 * 60 * 1_000_000_000, // 7 days in ns
          storage: options.storage ?? 'file',
          retention: 'limits', // LimitsPolicy
        })
      }
    },
    catch: (error) => new Error(`Failed to ensure stream: ${error}`),
  })
```

### 4. Create NATS Client Wrapper (src/nats-client.ts)

Wrap NATS connection in Effect for proper resource management:

```typescript
import { Effect, Layer, Scope, SubscriptionRef } from '@livestore/utils/effect'
import { connect, type NatsConnection, type ConnectionOptions } from 'nats'
import type { SyncNatsOptions } from './types.ts'

/**
 * NATS Connection service tag
 */
export class NatsConnection {
  readonly _tag = 'NatsConnection'
}

/**
 * Create NATS connection as a scoped resource
 */
export const makeNatsConnection = (
  options: Pick<SyncNatsOptions, 'servers' | 'auth'>
): Effect.Effect<NatsConnection, Error, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.tryPromise({
      try: async () => {
        const connectionOptions: ConnectionOptions = {
          servers: Array.isArray(options.servers) ? options.servers : [options.servers],
          ...(options.auth?.token && { token: options.auth.token }),
          ...(options.auth?.username && options.auth.password && {
            user: options.auth.username,
            pass: options.auth.password,
          }),
        }
        return await connect(connectionOptions)
      },
      catch: (error) => new Error(`Failed to connect to NATS: ${error}`),
    }),
    (nc) => Effect.sync(() => nc.close())
  )

/**
 * Create connection status tracker
 */
export const makeConnectionStatus = (nc: NatsConnection): Effect.Effect<SubscriptionRef.SubscriptionRef<boolean>> =>
  Effect.gen(function* () {
    const isConnected = yield* SubscriptionRef.make(!nc.isClosed())

    // Monitor connection status
    ;(async () => {
      for await (const status of nc.status()) {
        const connected = status.type === 'update' && status.data === 'CONNECTED'
        await SubscriptionRef.set(isConnected, connected).pipe(Effect.runPromise)
      }
    })()

    return isConnected
  })
```

### 5. Main Sync Provider (src/index.ts)

Implement the core `SyncBackend` interface:

```typescript
import {
  InvalidPullError,
  InvalidPushError,
  SyncBackend,
  UnexpectedError,
} from '@livestore/common'
import { LiveStoreEvent } from '@livestore/common/schema'
import type { EventSequenceNumber } from '@livestore/common/schema'
import {
  Effect,
  Option,
  ReadonlyArray,
  Schedule,
  Stream,
  SubscriptionRef,
} from '@livestore/utils/effect'
import { jetstream, jetstreamManager } from 'nats'
import type { SyncNatsOptions, SyncMetadata } from './types.ts'
import { ensureStream, getStreamSubject, sanitizeStreamName } from './stream-utils.ts'

export * from './types.ts'

export const makeSyncBackend =
  (options: SyncNatsOptions): SyncBackend.SyncBackendConstructor<SyncMetadata> =>
  ({ storeId, clientId, payload }) =>
    Effect.gen(function* () {
      const streamName = sanitizeStreamName(storeId)
      const streamSubject = getStreamSubject(streamName)
      const batchSize = options.batchSize ?? 100

      // Connect to NATS
      const nc = yield* Effect.tryPromise({
        try: () => connect({
          servers: Array.isArray(options.servers) ? options.servers : [options.servers],
          ...(options.auth?.token && { token: options.auth.token }),
          ...(options.auth?.username && options.auth.password && {
            user: options.auth.username,
            pass: options.auth.password,
          }),
        }),
        catch: (error) => new UnexpectedError({ cause: error }),
      })

      // Track connection status
      const isConnected = yield* SubscriptionRef.make(!nc.isClosed())

      // Monitor connection status changes
      yield* Effect.forkScoped(
        Effect.async<void>(() => {
          ;(async () => {
            for await (const status of nc.status()) {
              const connected = status.type === 'update' && status.data === 'CONNECTED'
              await SubscriptionRef.set(isConnected, connected).pipe(Effect.runPromise)
            }
          })()
        })
      )

      const js = jetstream(nc)
      const jsm = jetstreamManager(nc)

      // Ensure stream exists
      yield* ensureStream(jsm, streamName, {
        maxMessages: options.stream?.maxMessages,
        maxAge: options.stream?.maxAge ? /* convert to nanoseconds */ : undefined,
        storage: options.stream?.storage,
      }).pipe(Effect.mapError((cause) => new UnexpectedError({ cause })))

      // Connect implementation (ensure stream is ready)
      const connect: SyncBackend.SyncBackend<SyncMetadata>['connect'] = Effect.void

      // Ping implementation using NATS RTT
      const pingTimeout = options.ping?.requestTimeout ?? 10_000
      const ping: SyncBackend.SyncBackend<SyncMetadata>['ping'] = Effect.gen(function* () {
        yield* Effect.tryPromise({
          try: () => nc.rtt(),
          catch: (error) => new UnexpectedError({ cause: error }),
        })
        yield* SubscriptionRef.set(isConnected, true)
      }).pipe(
        Effect.timeout(pingTimeout),
        Effect.catchTag('TimeoutException', () => SubscriptionRef.set(isConnected, false))
      )

      // Auto-ping if enabled
      const pingInterval = options.ping?.requestInterval ?? 10_000
      if (options.ping?.enabled !== false) {
        yield* ping.pipe(
          Effect.repeat(Schedule.spaced(pingInterval)),
          Effect.tapCauseLogPretty,
          Effect.forkScoped
        )
      }

      // Pull implementation
      const pull: SyncBackend.SyncBackend<SyncMetadata>['pull'] = (cursor, pullOptions) => {
        const startSeq = cursor.pipe(
          Option.map((c) => c.eventSequenceNumber + 1), // Start from next sequence
          Option.getOrElse(() => 1) // NATS sequences start at 1
        )

        if (pullOptions?.live) {
          // Live mode: Use ordered consumer for continuous streaming
          return Stream.asyncEffect<
            SyncBackend.PullResItem<SyncMetadata>,
            InvalidPullError
          >((emit) =>
            Effect.gen(function* () {
              const consumer = yield* Effect.tryPromise({
                try: () => js.consumers.get(streamName, {
                  // Ordered consumer config
                  deliver_policy: 'by_start_sequence',
                  opt_start_seq: startSeq,
                  ack_policy: 'none', // Ordered consumers don't require acks
                }),
                catch: (error) => new InvalidPullError({ cause: error }),
              })

              // Subscribe and emit events
              for await (const msg of await consumer.consume()) {
                const event = JSON.parse(new TextDecoder().decode(msg.data))
                yield* emit.single({
                  batch: [{
                    eventEncoded: event as LiveStoreEvent.AnyEncodedGlobal,
                    metadata: Option.some({ lastSeq: msg.seq }),
                  }],
                  pageInfo: SyncBackend.pageInfoNoMore, // Continuous stream
                })
                msg.ack()
              }
            })
          )
        } else {
          // Non-live mode: Fetch batches until caught up
          return Stream.unfoldEffect(startSeq, (currentSeq) =>
            Effect.gen(function* () {
              const consumer = yield* Effect.tryPromise({
                try: () => js.consumers.get(streamName, {
                  deliver_policy: 'by_start_sequence',
                  opt_start_seq: currentSeq,
                  ack_policy: 'explicit',
                }),
                catch: (error) => new InvalidPullError({ cause: error }),
              })

              const batch: Array<{
                eventEncoded: LiveStoreEvent.AnyEncodedGlobal
                metadata: Option.Option<SyncMetadata>
              }> = []

              const messages = await consumer.fetch({ max_messages: batchSize })
              for await (const msg of messages) {
                const event = JSON.parse(new TextDecoder().decode(msg.data))
                batch.push({
                  eventEncoded: event as LiveStoreEvent.AnyEncodedGlobal,
                  metadata: Option.some({ lastSeq: msg.seq }),
                })
                msg.ack()
              }

              if (batch.length === 0) {
                return Option.none() // No more events
              }

              const lastSeq = batch[batch.length - 1]?.metadata.pipe(
                Option.flatMap((m) => m.lastSeq),
                Option.getOrElse(() => currentSeq)
              )

              return Option.some([
                {
                  batch,
                  pageInfo: batch.length < batchSize
                    ? SyncBackend.pageInfoNoMore
                    : SyncBackend.pageInfoMoreUnknown,
                },
                lastSeq + 1, // Next sequence to fetch
              ])
            })
          )
        }
      }

      // Push implementation
      const push: SyncBackend.SyncBackend<SyncMetadata>['push'] = (batch) =>
        Effect.gen(function* () {
          for (const event of batch) {
            yield* Effect.tryPromise({
              try: () => js.publish(
                streamSubject,
                JSON.stringify(event),
                {
                  msgID: `${storeId}-${event.seqNum}`, // Deduplication
                }
              ),
              catch: (error) => new InvalidPushError({ cause: new UnexpectedError({ cause: error }) }),
            })
          }
        })

      return SyncBackend.of({
        connect,
        pull,
        push,
        ping,
        isConnected,
        metadata: {
          name: '@livestore/sync-nats',
          description: 'LiveStore sync backend using NATS JetStream',
          protocol: 'nats',
          servers: options.servers,
        },
        supports: {
          pullPageInfoKnown: false, // Don't know total count until end
          pullLive: true, // Support live streaming
        },
      })
    })
```

### 6. Update package.json

Ensure proper exports and scripts:
```json
{
  "name": "@livestore/sync-nats",
  "exports": {
    ".": "./src/index.ts"
  },
  "publishConfig": {
    "exports": {
      ".": "./dist/index.js"
    }
  }
}
```

### 7. Create README.md

Document usage with examples:
- Basic setup
- Configuration options
- Stream management
- Authentication
- Error handling

## Testing Strategy

1. **Unit tests**: Stream name sanitization
2. **Integration tests**:
   - Connect to local NATS server
   - Push/pull events
   - Live streaming
   - Reconnection handling
3. **Error scenarios**:
   - Connection failures
   - Invalid stream names
   - Publish errors

## Implementation Checklist

- [ ] Add `nats` dependency to package.json
- [ ] Create `types.ts` with options and metadata schemas
- [ ] Create `stream-utils.ts` with sanitization and stream management
- [ ] Create `index.ts` with main sync provider implementation
- [ ] Implement `connect` method
- [ ] Implement `ping` method with auto-ping
- [ ] Implement `pull` method (non-live mode)
- [ ] Implement `pull` method (live mode)
- [ ] Implement `push` method
- [ ] Handle connection status tracking
- [ ] Add proper error mapping
- [ ] Write README with usage examples
- [ ] Add unit tests for utilities
- [ ] Add integration tests (if NATS available)
- [ ] Run linter and fix issues
- [ ] Build TypeScript
- [ ] Update CHANGELOG.md

## Notes

- NATS JetStream sequences start at **1**, not 0 (important!)
- Using NATS seqNum directly means simpler implementation but tighter coupling
- Ordered consumers are perfect for live streaming (ephemeral, auto-managed)
- Pull consumers with `fetch()` work well for batch retrieval
- Stream auto-creation makes setup easier but could be made optional
- Need to handle TextDecoder for message data conversion
