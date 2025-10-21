import { makeWorker } from '@livestore/adapter-web/worker'
import { makeSyncBackend } from '@livestore/sync-nats'

import { schema } from './livestore/schema.ts'

makeWorker({
  schema,
  sync: {
    backend: makeSyncBackend({
      servers: 'wss://demo.nats.io:8443',
    }),
  },
})
