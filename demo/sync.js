import { readSnapshot, versionId } from '../src/transaction.js'

export function startSync(database, { onStatus, onRejection }) {
   let running = false

   async function sync() {
      if (running) return
      running = true
      try {
         const { commits } = await readSnapshot(database)
         const decisions = []
         for (const commit of commits) {
            if (!/^commit:tx-[0-9]{16}$/.test(commit._id)) continue
            const decision = await requestCommits({
               method: 'POST',
               headers: { 'Content-Type': 'application/json' },
               body: JSON.stringify({ proposalId: commit.documents[0], entries: commit.entries }),
            })
            decisions.push([commit, decision])
         }

         const accepted = await requestCommits()
         for (const commit of accepted) await importCommit(database, commit)

         for (const [{ entries, ...marker }, decision] of decisions) {
            if (decision.status === 'accepted' &&
                !accepted.some(commit => commit.commitId === decision.commitId)) continue
            await putIfNew(database, { ...marker, decision })
            if (decision.status === 'rejected') onRejection(marker._id, decision.reason)
         }
         onStatus('Synced with CouchDB.')
      } catch (error) {
         onStatus(`Sync paused. Retrying automatically. ${error.message}`)
      } finally {
         running = false
      }
   }

   setInterval(sync, 3000)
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
   try {
      await database.get(markerId)
      return
   } catch (error) {
      if (error.status !== 404) throw error
   }

   const documents = []
   for (const { name, row } of entries) {
      const { _id: entityId, ...fields } = row
      const _id = versionId(name, entityId, transactionId)
      await putIfNew(database, { ...fields, _id, tableName: name, entityId, transactionId })
      documents.push(_id)
   }
   await putIfNew(database, { _id: markerId, documents })
}

async function putIfNew(database, document) {
   try {
      await database.put(document)
   } catch (error) {
      if (error.status !== 409) throw error
   }
}
