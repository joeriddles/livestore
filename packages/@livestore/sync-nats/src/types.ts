import { Brand, type Duration, Schema } from '@livestore/utils/effect'
import type { StorageType } from '@nats-io/jetstream'

/**
 * Branded type for NATS's sequence numbers to ensure type safety
 * and prevent accidental mixing with LiveStore's sequence numbers.
 *
 * NATS sequence numbers:
 * - Start at 1 for the first message in a stream
 * - Are assigned sequentially by NATS JetStream for each appended message
 * - Are used for physical stream positioning (reading from a specific point)
 * - Are completely independent from LiveStore's logical event sequence numbers
 */
export type NatsSeqNum = Brand.Branded<number, 'NatsSeqNum'>
export const natsSeqNum = Brand.nominal<NatsSeqNum>()
export const NatsSeqNum = Schema.fromBrand(natsSeqNum)(Schema.Int.pipe(Schema.greaterThanOrEqualTo(1)))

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
   * Optional NATS connection name
   */
  name?: string | undefined

  /**
   * Optional authentication credentials
   */
  auth?: {
    /** Authentication token */
    token?: string
    /** Username for user/password authentication */
    username?: string
    /** Password for user/password authentication */
    password?: string
  }

  /**
   * Ping configuration for connection health monitoring
   */
  ping?: {
    /**
     * Enable periodic ping requests
     * @default true
     */
    enabled?: boolean
    /**
     * Timeout for individual ping request
     * @default 10 seconds
     */
    requestTimeout?: Duration.DurationInput
    /**
     * Interval between ping requests
     * @default 10 seconds
     */
    requestInterval?: Duration.DurationInput
  }

  /**
   * Stream configuration (applied when auto-creating streams)
   */
  stream?: {
    /**
     * Maximum number of messages in stream
     * @default 1,000,000
     */
    maxMessages?: number
    /**
     * Maximum age of messages
     * @default 7 days
     */
    maxAge?: Duration.DurationInput
    /**
     * Storage type for the stream
     * @default 'file'
     */
    storage?: StorageType
  }

  /**
   * Batch size for fetching events in non-live mode
   * @default 100
   */
  batchSize?: number
}
