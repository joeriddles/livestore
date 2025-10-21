import { Duration, Effect } from '@livestore/utils/effect'
import type { JetStreamManager, StorageType } from '@nats-io/jetstream'

/**
 * Sanitize storeId to valid NATS stream name.
 * NATS stream naming rules:
 * - Alphanumeric characters and hyphens only
 * - No underscores or special characters
 * - Case-sensitive
 *
 * @example
 * sanitizeStreamName("my_store-123") // "my-store-123"
 * sanitizeStreamName("store@#$%name") // "store-name"
 */
export const sanitizeStreamName = (storeId: string): string => {
  return (
    storeId
      // Replace invalid characters with hyphens
      .replace(/[^a-zA-Z0-9-]/g, '-')
      // Collapse multiple hyphens into one
      .replace(/-+/g, '-')
      // Remove leading and trailing hyphens
      .replace(/^-|-$/g, '')
  )
}

/**
 * Get the subject pattern for a given stream name.
 * We use a simple pattern: `{streamName}.events`
 *
 * @example
 * getStreamSubject("my-store") // "my-store.events"
 */
export const getStreamSubject = (streamName: string): string => {
  return `${streamName}.events`
}

/**
 * Ensure a NATS JetStream stream exists, creating it if necessary.
 * If the stream already exists, this is a no-op.
 *
 * @param jsm - JetStream Manager instance
 * @param streamName - Name of the stream
 * @param options - Stream configuration options
 */
export const ensureStream = (
  jsm: JetStreamManager,
  streamName: string,
  options: {
    maxMessages?: number | undefined
    maxAge?: Duration.DurationInput | undefined
    storage?: StorageType | undefined
  },
): Effect.Effect<void, Error> =>
  Effect.tryPromise({
    try: async () => {
      try {
        // Try to get stream info first to check if it exists
        await jsm.streams.info(streamName)
        // Stream exists, nothing to do
      } catch (_err) {
        // Stream doesn't exist, create it
        const maxAgeNs = options.maxAge
          ? Duration.toNanos(Duration.decode(options.maxAge))
          : // Default: 7 days in nanoseconds
            7n * 24n * 60n * 60n * 1_000_000_000n

        await jsm.streams.add({
          name: streamName,
          subjects: [getStreamSubject(streamName)],
          max_msgs: options.maxMessages ?? 1_000_000,
          max_age: Number(maxAgeNs),
          storage: options.storage ?? 'file',
          retention: 'limits', // LimitsPolicy - keep messages based on limits
        })
      }
    },
    catch: (error) => new Error(`Failed to ensure stream '${streamName}': ${String(error)}`),
  })
