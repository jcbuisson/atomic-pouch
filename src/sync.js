import { canonicalJson, readSnapshot, rowKey, versionId } from './transaction.js'

const bindingId = '_local/atomic-pouch-sync'
const remotePrefix = 'commit:remote-'

function log(event, fields) {
   console.log('[atomic-pouch] sync', { event, ...fields })
}

export function createSync(database, {
   fetchHistory,
   submitProposal,
   onRejection = () => {},
   onSynced = () => {},
   onRetry = () => {},
}) {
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
         const { commits, incomplete } = await readSnapshot(database)
         const { databaseId, commits: initialHistory } = await requestHistory(fetchHistory)
         let accepted = initialHistory
         await bindDatabase(database, databaseId, accepted)
         for (const commit of commits) {
            if (!commit._id.startsWith(remotePrefix)) continue
            const serverCommit = accepted.get('commit:' + commit._id.slice(remotePrefix.length))
            if (canonicalJson(commit.entries) !== canonicalJson(serverCommit?.entries)) {
               throw new DatabaseChangedError()
            }
         }
         const approvals = []
         let submissionError
         for (const commit of commits) {
            if (!/^commit:tx-[0-9]{16}$/.test(commit._id)) continue
            const proposalId = commit.documents[0]
            const context = { proposalId, localCommitId: commit._id }
            log('proposal_submitting', { ...context, rowCount: commit.entries.length })
            let decision
            try {
               const result = await submitProposal(databaseId, { proposalId, entries: commit.entries })
               verifyDatabaseId(result.databaseId, databaseId)
               decision = result.decision
            } catch (error) {
               if (error instanceof DatabaseChangedError) throw error
               submissionError = error
               break
            }
            const rejected = decision?.status === 'rejected' &&
               typeof decision.reason === 'string' && decision.reason.trim() !== ''
            const approved = decision?.status === 'accepted' &&
               typeof decision.commitId === 'string' && decision.commitId.trim() !== ''
            if (!rejected && !approved) {
               submissionError = new Error('Server returned an invalid proposal decision.')
               break
            }
            log('proposal_decided', { ...context, status: decision.status, commitId: decision.commitId })
            if (rejected) {
               const stored = await storeDecision(database, commit, decision)
               log(stored ? 'decision_stored' : 'decision_already_stored', { ...context, status: decision.status })
               if (stored) onRejection(commit._id, decision.reason)
            } else {
               approvals.push([commit, decision])
            }
         }

         if (!submissionError && approvals.some(([, decision]) => !accepted.has(decision.commitId))) {
            const latest = await requestHistory(fetchHistory, databaseId)
            for (const [id, commit] of accepted) {
               if (canonicalJson(commit.entries) !== canonicalJson(latest.commits.get(id)?.entries)) {
                  throw new DatabaseChangedError()
               }
            }
            accepted = latest.commits
         }
         for (const commit of accepted.values()) await importCommit(database, commit)

         for (const [marker, decision] of approvals) {
            const context = { localCommitId: marker._id, proposalId: marker.documents[0], status: decision.status }
            const serverCommit = accepted.get(decision.commitId)
            if (!serverCommit) {
               if (submissionError) continue
               throw new Error(`Accepted commit ${decision.commitId} is missing from the server history.`)
            }
            if (canonicalJson(serverCommit.entries) !== canonicalJson(marker.entries)) {
               throw new Error(`Accepted commit ${decision.commitId} does not match the submitted rows.`)
            }
            const stored = await storeDecision(database, marker, decision)
            log(stored ? 'decision_stored' : 'decision_already_stored', context)
         }
         if (submissionError) throw submissionError
         if (incomplete && (await readSnapshot(database)).incomplete) {
            throw new Error('Published row versions are still missing from the browser database.')
         }
         onSynced()
      } catch (error) {
         const delayMs = 3000
         log('retry_scheduled', { delayMs, errorType: error?.name, status: error?.status })
         onRetry(error, delayMs)
         retry = setTimeout(sync, delayMs)
      } finally {
         running = false
         if (requested) {
            requested = false
            void sync()
         }
      }
   }

   return sync
}

// Fetches the server’s accepted commits through the supplied fetchHistory function.
// It checks the server’s database ID, validates the commit and row IDs, and rejects duplicate commit IDs or duplicate rows within a commit.
// It returns the database ID and a Map keyed by commit ID.
async function requestHistory(fetchHistory, expectedId) {
   const { databaseId, commits: body } = await fetchHistory(expectedId)
   verifyDatabaseId(databaseId, expectedId)
   const invalidHistory = () => new Error('Server returned an invalid commit history.')
   if (!Array.isArray(body)) throw invalidHistory()
   const commits = new Map()
   for (const commit of body) {
      if (typeof commit?.commitId !== 'string' || !/^commit:pg-[1-9]\d*$/.test(commit.commitId) ||
          commits.has(commit.commitId) || !Array.isArray(commit.entries) || !commit.entries.length) {
         throw invalidHistory()
      }
      const rows = new Set()
      for (const entry of commit.entries) {
         const row = entry?.row
         if (typeof entry?.name !== 'string' || !row || typeof row !== 'object' || Array.isArray(row) ||
             typeof row._id !== 'string' || !row._id) throw invalidHistory()
         const key = rowKey(entry.name, row._id)
         if (rows.has(key)) throw invalidHistory()
         rows.add(key)
      }
      commits.set(commit.commitId, commit)
   }
   return { databaseId, commits }
}

function verifyDatabaseId(databaseId, expectedId) {
   if (typeof databaseId !== 'string' || !databaseId) throw new Error('The server did not identify its database.')
   if (expectedId !== undefined && databaseId !== expectedId) throw new DatabaseChangedError()
}

async function bindDatabase(database, databaseId, accepted) {
   const binding = await getIfPresent(database, bindingId)
   if (binding) {
      if (binding.databaseId !== databaseId) throw new DatabaseChangedError()
      return
   }

   // Older clients have imported commits but no database identity.
   const { rows } = await database.allDocs({
      startkey: remotePrefix, endkey: remotePrefix + '\ufff0', include_docs: true,
   })
   for (const { doc: marker } of rows) {
      const commit = accepted.get('commit:' + marker._id.slice(remotePrefix.length))
      if (!commit) throw new DatabaseChangedError()
      const versions = remoteVersions(commit)
      const keys = versions.map(version => version._id)
      if (JSON.stringify(marker.documents) !== JSON.stringify(keys)) throw new DatabaseChangedError()
      const { rows: stored } = await database.allDocs({ keys, include_docs: true })
      const expected = new Map(versions.map(version => [version._id, version]))
      for (const { doc } of stored) {
         if (!doc || doc._deleted) continue
         const { _rev, ...version } = doc
         if (canonicalJson(version) !== canonicalJson(expected.get(doc._id))) throw new DatabaseChangedError()
      }
   }
   if (!await putIfNew(database, { _id: bindingId, databaseId })) {
      const current = await database.get(bindingId)
      if (current.databaseId !== databaseId) throw new DatabaseChangedError()
   }
}

export class DatabaseChangedError extends Error {
   constructor() {
      super('The PostgreSQL database has changed. This browser database belongs to a different server database.')
   }
}

async function getIfPresent(database, id) {
   try {
      return await database.get(id)
   } catch (error) {
      if (error.status !== 404) throw error
   }
}

function remoteVersions({ commitId, entries }) {
   const transactionId = 'remote-' + commitId.slice('commit:'.length)
   return entries.map(({ name, row }) => {
      const { _id: entityId, ...fields } = row
      const _id = versionId(name, entityId, transactionId)
      return { ...fields, _id, tableName: name, entityId, transactionId }
   })
}

async function importCommit(database, commit) {
   const { commitId, entries } = commit
   const markerId = remotePrefix + commitId.slice('commit:'.length)
   const marker = await getIfPresent(database, markerId)
   const versions = remoteVersions(commit)
   const documents = versions.map(version => version._id)
   const expectedDocuments = JSON.stringify(documents)
   let toWrite = versions
   if (marker) {
      const { rows } = await database.allDocs({ keys: documents, include_docs: true })
      const stored = new Map(rows.map(row => [row.id, row.doc]))
      toWrite = versions.filter(version => !hasExpectedMetadata(stored.get(version._id), version))
      if (!toWrite.length && JSON.stringify(marker.documents) === expectedDocuments) return
   }

   const context = { commitId, localCommitId: markerId, rowCount: entries.length }
   log(marker ? 'import_repair_started' : 'import_started', { ...context, writeCount: toWrite.length })
   for (const version of toWrite) await importVersion(database, version)
   log('import_versions_ready', context)
   const stored = await storeImportMarker(database, markerId, documents, marker)
   if (marker) {
      log('import_repaired', context)
      return
   }
   log(stored ? 'import_committed' : 'import_marker_exists', context)
}

async function storeImportMarker(database, id, documents, current) {
   const expected = JSON.stringify(documents)
   for (;;) {
      if (current && JSON.stringify(current.documents) === expected) return false
      try {
         await database.put({ _id: id, _rev: current?._rev, documents })
         return true
      } catch (error) {
         if (error.status !== 409) throw error
         current = await getIfPresent(database, id)
      }
   }
}

function hasExpectedMetadata(current, expected) {
   return current && !current._deleted && current._id === expected._id &&
      current.tableName === expected.tableName && current.entityId === expected.entityId &&
      current.transactionId === expected.transactionId
}

async function importVersion(database, version) {
   let current
   for (;;) {
      try {
         await database.put({ ...version, _rev: current?._rev })
         return
      } catch (error) {
         if (error.status !== 409) throw error
         current = await getIfPresent(database, version._id)
         if (hasExpectedMetadata(current, version)) return
      }
   }
}

async function storeDecision(database, submitted, decision) {
   const documents = JSON.stringify(submitted.documents)
   for (;;) {
      const marker = await database.get(submitted._id)
      if (JSON.stringify(marker.documents) !== documents) {
         throw new Error(`Local commit ${submitted._id} changed during submission.`)
      }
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
