// Money worker. Two loops side by side, so transfers settle between CSV chunks.
import { processBatches } from './batches.ts'
import { runLoops } from './shared.ts'
import { settleTransfers } from './transfers.ts'

await runLoops({ transfers: settleTransfers, batches: processBatches })
