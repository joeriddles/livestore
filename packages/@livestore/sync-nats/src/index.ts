/**
 * NATS JetStream Sync Provider — Client Overview
 *
 * Architecture
 * - This package implements LiveStore's SyncBackend using direct NATS JetStream connections.
 * - Uses WebSocket connections to NATS servers for real-time messaging and persistence.
 * - No API proxy layer - clients connect directly to NATS (simpler, lower latency).
 *
 * LiveStore → NATS JetStream mapping
 * - storeId → NATS stream name (sanitized). Each store maps to one NATS stream.
 * - LiveStore event (AnyEncodedGlobal) → NATS message body (JSON-encoded).
 * - Sequence numbers → INDEPENDENT systems (following S2's pattern):
 *   * LiveStore's seqNum tracks logical event ordering (in event payload)
 *   * NATS's seq_num tracks physical stream position (starts at 1)
 *   * SyncMetadata.natsSeqNum bridges the two for cursor management
 * - Pull (cursor) → NATS consumer with start sequence from metadata
 * - Live pulling → NATS ordered consumer with continuous delivery
 *
 * NATS JetStream constraints & considerations
 * - Streams are auto-created with configurable limits (max messages, max age, storage type)
 * - Consumers are ephemeral (ordered consumers) for simplicity
 * - Message deduplication via msgID based on storeId + event seqNum
 * - Sequence numbers start at 1 (not 0) in NATS
 *
 * Errors
 * - Connection errors → IsOfflineError
 * - Push failures → InvalidPushError
 * - Pull failures → InvalidPullError
 * - Ping timeouts → connection marked as offline
 */
import { InvalidPullError, InvalidPushError, SyncBackend, UnexpectedError } from '@livestore/common'
import type { LiveStoreEvent } from '@livestore/common/schema'
import { Effect, Option, Schedule, Stream, SubscriptionRef } from '@livestore/utils/effect'
import {
  type JetStreamClient,
  type JetStreamManager,
  type JsMsg,
  jetstream,
  jetstreamManager,
} from '@nats-io/jetstream'
import { type ConnectionOptions, type NatsConnection, wsconnect } from '@nats-io/nats-core'

import { ensureStream, getStreamSubject, sanitizeStreamName } from './stream-utils.ts'
import { natsSeqNum, type SyncMetadata, type SyncNatsOptions } from './types.ts'

export * from './types.ts'

export const makeSyncBackend =
  (options: SyncNatsOptions): SyncBackend.SyncBackendConstructor<SyncMetadata> =>
  ({ storeId, clientId }) =>
    Effect.gen(function* () {
      const streamName = sanitizeStreamName(`livestore-${storeId}`)
      const streamSubject = getStreamSubject(streamName)
      const batchSize = options.batchSize ?? 100

      // Connect to NATS
      const connectionOptions: ConnectionOptions = {
        servers: Array.isArray(options.servers) ? options.servers : [options.servers],
        name: options.name ?? `livestore-${storeId}-${clientId}`,
        ...(options.auth?.token && { token: options.auth.token }),
        ...(options.auth?.username &&
          options.auth?.password && {
            user: options.auth.username,
            pass: options.auth.password,
          }),
      }

      const nc: NatsConnection = yield* Effect.tryPromise({
        try: () => wsconnect(connectionOptions),
        catch: (error) => new UnexpectedError({ cause: error }),
      }).pipe(
        Effect.acquireRelease((conn) =>
          Effect.sync(() => {
            void conn.close()
          }),
        ),
      )

      // Track connection status
      const isConnected = yield* SubscriptionRef.make(!nc.isClosed())

      // Monitor NATS connection status changes
      yield* Effect.forkScoped(
        Effect.async<void>(() => {
          ;(async () => {
            for await (const _status of nc.status()) {
              const connected = !nc.isClosed()
              await SubscriptionRef.set(isConnected, connected).pipe(Effect.runPromise)
            }
          })().catch(() => {
            // Ignore errors in status monitoring
          })
        }),
      )

      const js: JetStreamClient = jetstream(nc)
      const jsm: JetStreamManager = yield* Effect.promise(() => jetstreamManager(nc))

      // Ensure stream exists with configured options
      yield* ensureStream(jsm, streamName, {
        maxMessages: options.stream?.maxMessages,
        maxAge: options.stream?.maxAge,
        storage: options.stream?.storage,
      }).pipe(Effect.mapError((cause) => new UnexpectedError({ cause })))

      // Connect is essentially a no-op since we already connected
      const connectFn: SyncBackend.SyncBackend<SyncMetadata>['connect'] = Effect.void

      // Ping using NATS RTT measurement
      const pingTimeout = options.ping?.requestTimeout ?? 10_000
      const ping: SyncBackend.SyncBackend<SyncMetadata>['ping'] = Effect.gen(function* () {
        yield* Effect.tryPromise({
          try: () => nc.rtt(),
          catch: (error) => new UnexpectedError({ cause: error }),
        })
        yield* SubscriptionRef.set(isConnected, true)
      }).pipe(
        Effect.timeout(pingTimeout),
        Effect.catchTag('TimeoutException', () => SubscriptionRef.set(isConnected, false)),
        Effect.withSpan('nats-provider:ping'),
      )

      // Auto-ping if enabled (default: true)
      const pingInterval = options.ping?.requestInterval ?? 10_000
      if (options.ping?.enabled !== false) {
        yield* ping.pipe(Effect.repeat(Schedule.spaced(pingInterval)), Effect.tapCauseLogPretty, Effect.forkScoped)
      }

      // Helper to decode NATS message to LiveStore event
      const decodeMessage = (msg: JsMsg): LiveStoreEvent.AnyEncodedGlobal => {
        const data = new TextDecoder().decode(msg.data)
        return JSON.parse(data) as LiveStoreEvent.AnyEncodedGlobal
      }

      // Pull implementation
      const pull: SyncBackend.SyncBackend<SyncMetadata>['pull'] = (cursor, pullOptions) => {
        // Extract NATS sequence from metadata, default to start of stream (1)
        const startNatsSeq = cursor.pipe(
          Option.flatMap((_) => _.metadata),
          Option.map((_) => _.natsSeqNum),
          Option.getOrElse(() => natsSeqNum(1)),
        )

        if (pullOptions?.live) {
          // Live mode: Use ordered consumer for continuous streaming
          return Stream.asyncEffect<SyncBackend.PullResItem<SyncMetadata>, InvalidPullError>((emit) =>
            Effect.gen(function* () {
              // Create ordered consumer for live streaming
              const consumer = yield* Effect.tryPromise({
                try: async () => {
                  // Use ordered consumer (no name needed for ordered consumers)
                  return await js.consumers.get(streamName)
                },
                catch: (error) => new InvalidPullError({ cause: error }),
              })

              // Consume messages continuously using async iterator
              yield* Effect.tryPromise({
                try: async () => {
                  const messages = await consumer.consume({
                    max_messages: 1,
                  })

                  for await (const msg of messages) {
                    const event = decodeMessage(msg)
                    const natsSeq = natsSeqNum(msg.seq)

                    // emit.single returns a Promise, not an Effect
                    await emit.single({
                      batch: [
                        {
                          eventEncoded: event,
                          metadata: Option.some({ natsSeqNum: natsSeq }),
                        },
                      ],
                      pageInfo: SyncBackend.pageInfoNoMore, // Continuous stream
                    })
                  }
                },
                catch: (error) => new InvalidPullError({ cause: error }),
              })
            }).pipe(Effect.withSpan('nats-provider:pull-live')),
          )
        } else {
          // Non-live mode: Fetch batches until caught up
          return Stream.unfoldEffect(startNatsSeq, (currentNatsSeq) =>
            Effect.gen(function* () {
              // Create pull consumer for batch fetching
              const consumer = yield* Effect.tryPromise({
                try: async () => {
                  // Get ordered consumer (simplest approach)
                  return await js.consumers.get(streamName)
                },
                catch: (error) => new InvalidPullError({ cause: error }),
              })

              const batch: Array<{
                eventEncoded: LiveStoreEvent.AnyEncodedGlobal
                metadata: Option.Option<SyncMetadata>
              }> = []

              // Fetch a batch of messages
              yield* Effect.tryPromise({
                try: async () => {
                  const messages = await consumer.fetch({ max_messages: batchSize })
                  for await (const msg of messages) {
                    const event = decodeMessage(msg)
                    const natsSeq = natsSeqNum(msg.seq)

                    batch.push({
                      eventEncoded: event,
                      metadata: Option.some({ natsSeqNum: natsSeq }),
                    })
                    msg.ack()
                  }
                },
                catch: (error) => new InvalidPullError({ cause: error }),
              })

              // If no messages, we're caught up
              if (batch.length === 0) {
                return Option.none()
              }

              // Get last sequence number from batch (safe because we checked length above)
              const lastItem = batch[batch.length - 1]!
              const lastNatsSeq = lastItem.metadata.pipe(
                Option.map((_) => _.natsSeqNum),
                Option.getOrElse(() => currentNatsSeq),
              )

              return Option.some([
                {
                  batch,
                  pageInfo: batch.length < batchSize ? SyncBackend.pageInfoNoMore : SyncBackend.pageInfoMoreUnknown,
                },
                natsSeqNum(lastNatsSeq + 1), // Next sequence to fetch
              ] as const)
            }).pipe(Effect.withSpan('nats-provider:pull-batch')),
          )
        }
      }

      // Push implementation
      const push: SyncBackend.SyncBackend<SyncMetadata>['push'] = (batch) =>
        Effect.gen(function* () {
          for (const event of batch) {
            yield* Effect.tryPromise({
              try: () =>
                js.publish(streamSubject, JSON.stringify(event), {
                  msgID: `${storeId}-${event.seqNum}`, // Deduplication based on event seqNum
                }),
              catch: (error) => new InvalidPushError({ cause: new UnexpectedError({ cause: error }) }),
            })
          }
        }).pipe(Effect.withSpan('nats-provider:push'))

      return SyncBackend.of({
        connect: connectFn,
        pull,
        push,
        ping,
        isConnected,
        metadata: {
          name: '@livestore/sync-nats',
          description: 'LiveStore sync backend implementation using NATS JetStream',
          protocol: 'nats',
          servers: options.servers,
        },
        supports: {
          pullPageInfoKnown: false, // Don't know total remaining until we reach the end
          pullLive: true, // Support live streaming via ordered consumers
        },
      })
    })
