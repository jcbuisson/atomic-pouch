import { createSync, DatabaseChangedError } from 'atomic-pouch/sync'

const databaseHeader = 'X-Atomic-Pouch-Database'

export function startSync(database, { onStatus, onRejection }) {
   const sync = createSync(database, {
      fetchHistory,
      submitProposal,
      onRejection,
      onSynced: () => onStatus('Synced with PostgreSQL.', true),
      onRetry: error => onStatus(`Sync paused. Retrying automatically. ${error.message}`),
   })
   const events = new EventSource('/api/events')
   events.addEventListener('open', sync)
   events.addEventListener('commits', sync)
   events.addEventListener('error', () => onStatus('Live sync disconnected. Reconnecting…'))
   window.addEventListener('online', sync)
   void sync()
   return sync
}

async function fetchHistory(expectedId) {
   const { databaseId, body } = await requestCommits(expectedId)
   return { databaseId, commits: body }
}

async function submitProposal(databaseId, proposal) {
   try {
      const result = await requestCommits(databaseId, {
         method: 'POST',
         headers: { 'Content-Type': 'application/json' },
         body: JSON.stringify(proposal),
      })
      return { databaseId: result.databaseId, decision: result.body }
   } catch (error) {
      if (![400, 413].includes(error.status)) throw error
      const reason = error.status === 413
         ? 'Transaction exceeds the server request size limit.'
         : 'Server refused the transaction proposal.'
      return { databaseId, decision: { status: 'rejected', reason } }
   }
}

async function requestCommits(expectedId, options) {
   const headers = new Headers(options?.headers)
   if (expectedId) headers.set(databaseHeader, expectedId)
   const response = await fetch('/api/commits', {
      cache: 'no-store',
      signal: AbortSignal.timeout(10000),
      ...options,
      headers,
   })
   const databaseId = response.headers.get(databaseHeader)
   if (expectedId && databaseId && databaseId !== expectedId) throw new DatabaseChangedError()
   if (!response.ok || !response.headers.get('content-type')?.includes('application/json')) {
      const error = new Error(`Commit endpoint unavailable (HTTP ${response.status}).`)
      if (databaseId) error.status = response.status
      throw error
   }
   if (!databaseId) throw new Error('The server did not identify its PostgreSQL database.')
   return { databaseId, body: await response.json() }
}
