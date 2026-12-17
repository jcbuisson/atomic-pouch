import { createSync, DatabaseChangedError } from 'atomic-pouch/sync'

const databaseHeader = 'X-Atomic-Pouch-Database'

export function startSync(database, { onStatus, onRejection }) {
   const sync = createSync(database, {
      fetchSnapshot,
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

async function fetchSnapshot() {
   const { databaseId, body } = await request('/api/snapshot')
   if (body.databaseId !== databaseId) throw new DatabaseChangedError()
   return body
}

async function fetchHistory(expectedId, since) {
   const path = since === undefined ? '/api/commits' : '/api/commits?since=' + since
   const { databaseId, body } = await request(path, expectedId)
   return { databaseId, commits: body }
}

async function submitProposal(databaseId, proposal) {
   try {
      const result = await request('/api/commits', databaseId, {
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

async function request(path, expectedId, options = {}) {
   const headers = new Headers(options?.headers)
   if (expectedId) headers.set(databaseHeader, expectedId)
   const response = await fetch(path, {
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
