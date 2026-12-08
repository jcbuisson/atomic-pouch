import { readSnapshot, versionId } from '../src/transaction.js'

function log(event, fields) {
   console.log('[atomic-pouch] sync', { event, ...fields })
}

export function startSync(database, { onStatus, onRejection }) {
   let running = false
   let requested = false
   let retry

   async function sync() {
      if (running) {
         requested = true
         return
      }
      clearTimeout(retry)
      running = true
      try {
         const { commits } = await readSnapshot(database)
         const decisions = []
         for (const commit of commits) {
            if (!/^commit:tx-[0-9]{16}$/.test(commit._id)) continue
            const proposalId = commit.documents[0]
            const context = { proposalId, localCommitId: commit._id }
            log('proposal_submitting', { ...context, rowCount: commit.entries.length })
            const decision = await requestCommits({
               method: 'POST',
               headers: { 'Content-Type': 'application/json' },
               body: JSON.stringify({ proposalId, entries: commit.entries }),
            })
            log('proposal_decided', { ...context, status: decision.status, commitId: decision.commitId })
            decisions.push([commit, decision])
         }

         const accepted = await requestCommits()
         for (const commit of accepted) await importCommit(database, commit)

         for (const [marker, decision] of decisions) {
            const context = { localCommitId: marker._id, proposalId: marker.documents[0], status: decision.status }
            if (decision.status === 'accepted' &&
                !accepted.some(commit => commit.commitId === decision.commitId)) {
               log('decision_deferred', { ...context, commitId: decision.commitId })
               continue
            }
            const stored = await storeDecision(database, marker._id, decision)
            log(stored ? 'decision_stored' : 'decision_already_stored', context)
            if (stored && decision.status === 'rejected') onRejection(marker._id, decision.reason)
         }
         onStatus('Synced with PostgreSQL.')
      } catch (error) {
         log('retry_scheduled', { delayMs: 3000, errorType: error?.name, status: error?.status })
         onStatus(`Sync paused. Retrying automatically. ${error.message}`)
         retry = setTimeout(sync, 3000)
      } finally {
         running = false
         if (requested) {
            requested = false
            void sync()
         }
      }
   }

   const events = new EventSource('/api/events')
   events.addEventListener('open', sync)
   events.addEventListener('commits', sync)
   events.addEventListener('error', () => onStatus('Live sync disconnected. Reconnecting…'))
   window.addEventListener('online', sync)
   void sync()
   return sync
}

async function requestCommits(options) {
   const response = await fetch('/api/commits', {
      cache: 'no-store',
      signal: AbortSignal.timeout(10000),
      ...options,
   })
   if (!response.ok || !response.headers.get('content-type')?.includes('application/json')) {
      throw new Error(`Commit endpoint unavailable (HTTP ${response.status}).`)
   }
   return response.json()
}

async function importCommit(database, { commitId, entries }) {
   const transactionId = 'remote-' + commitId.slice('commit:'.length)
   const markerId = 'commit:' + transactionId
   let marker
   try {
      marker = await database.get(markerId)
   } catch (error) {
      if (error.status !== 404) throw error
   }

   const versions = entries.map(({ name, row }) => {
      const { _id: entityId, ...fields } = row
      const _id = versionId(name, entityId, transactionId)
      return { ...fields, _id, tableName: name, entityId, transactionId }
   })
   const documents = versions.map(version => version._id)
   let missing = versions
   if (marker) {
      const { rows } = await database.allDocs({ keys: documents })
      const present = new Set(rows.filter(row => row.id).map(row => row.id))
      missing = versions.filter(version => !present.has(version._id))
      if (!missing.length) return
   }

   const context = { commitId, localCommitId: markerId, rowCount: entries.length }
   log(marker ? 'import_repair_started' : 'import_started', { ...context, missingCount: missing.length })
   for (const version of missing) await putIfNew(database, version)
   log('import_versions_ready', context)
   if (marker) {
      log('import_repaired', context)
      return
   }
   const stored = await putIfNew(database, { _id: markerId, documents })
   log(stored ? 'import_committed' : 'import_marker_exists', context)
}

async function storeDecision(database, markerId, decision) {
   for (;;) {
      const marker = await database.get(markerId)
      if (marker.decision) return false
      try {
         await database.put({ ...marker, decision })
         return true
      } catch (error) {
         if (error.status !== 409) throw error
      }
   }
}

async function putIfNew(database, document) {
   try {
      await database.put(document)
      return true
   } catch (error) {
      if (error.status !== 409) throw error
      return false
   }
}
