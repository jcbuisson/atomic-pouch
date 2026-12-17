import { canonicalJson, readSnapshot, rowKey, versionId } from './transaction.js'

const bindingId = '_local/atomic-pouch-sync'
const remotePrefix = 'commit:remote-'

function log(event, fields) {
   console.log('[atomic-pouch] sync', { event, ...fields })
}

export function createSync(database, {
   fetchSnapshot,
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
      // Combine overlapping sync requests into one more pass after this one finishes.
      if (running) {
         requested = true
         return
      }
      clearTimeout(retry)
      running = true
      try {
         const { incremental, commits, incomplete, binding } = await loadSyncState()
         // After a snapshot, fetch commits made since its sequence, including writes
         // made during the download. An undefined sequence requests the full history.
         const since = binding?.lastSequence
         const { databaseId, commits: initialHistory } = await requestHistory(fetchHistory, binding?.databaseId, since)
         let accepted = initialHistory
         await bindDatabase(database, databaseId)
         verifyImportedCommits(commits, accepted, since)
         const { approvals, submissionError } = await submitProposals(databaseId, commits)

         // The first history request predates our submissions. Fetch again if a new
         // approval is missing, picking up concurrent commits in the same pass.
         if (!submissionError && approvals.some(([, decision]) => !accepted.has(decision.commitId))) {
            accepted = await refreshHistory(databaseId, since, accepted)
         }
         for (const commit of accepted.values()) await importCommit(database, commit)

         // readSnapshot skips local markers with a decision. Record approval only
         // after importing and verifying the server copy so the rows stay visible.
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
         // Advance the cursor last so a failed pass can replay the same commits.
         if (incremental && accepted.size) {
            let last = 0n
            for (const id of accepted.keys()) {
               const sequence = BigInt(id.slice('commit:pg-'.length))
               if (sequence > last) last = sequence
            }
            const current = await database.get(bindingId)
            if (BigInt(current.lastSequence ?? 0) < last) {
               await database.put({ ...current, lastSequence: String(last) })
            }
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

   async function loadSyncState() {
      // readSnapshot reads local commits, including pending offline writes.
      // Only an empty, unbound client can start from a server snapshot.
      const incremental = Boolean(fetchSnapshot && database.installSnapshot)
      let { commits, incomplete } = await readSnapshot(database)
      let binding = incremental && await getIfPresent(database, bindingId)
      if (incremental && !binding && !commits.length && !incomplete) {
         const snapshot = await fetchSnapshot()
         const installed = await installSnapshot(database, snapshot)
         binding = await getIfPresent(database, bindingId)
         // Another writer may have populated the database while the snapshot was in flight.
         if (!installed) ({ commits, incomplete } = await readSnapshot(database))
      }
      return { incremental, commits, incomplete, binding }
   }

   async function submitProposals(databaseId, commits) {
      // Only commit:tx- markers represent local proposals. Keep the same proposal ID
      // across retries so the server can recognize a repeated submission.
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
      return { approvals, submissionError }
   }

   async function refreshHistory(databaseId, since, accepted) {
      const latest = await requestHistory(fetchHistory, databaseId, since)

      for (const [id, commit] of accepted) {
         if (canonicalJson(commit.entries) !== canonicalJson(latest.commits.get(id)?.entries)) {
            throw new DatabaseChangedError()
         }
      }

      return latest.commits
   }

   return sync
}

function verifyImportedCommits(commits, accepted, since) {
   for (const commit of commits) {
      if (!commit._id.startsWith(remotePrefix)) continue

      // Earlier commits are outside an incremental response.
      if (since !== undefined && (
         commit._id.startsWith('commit:remote-snapshot-') ||
         BigInt(commit._id.slice('commit:remote-pg-'.length)) <= BigInt(since)
      )) continue

      const serverCommit = accepted.get('commit:' + commit._id.slice(remotePrefix.length))
      if (canonicalJson(commit.entries) !== canonicalJson(serverCommit?.entries)) {
         throw new DatabaseChangedError()
      }
   }
}

// Fetches the server’s accepted commits through the supplied fetchHistory function.
// It checks the server’s database ID, validates the commit and row IDs, and rejects duplicate commit IDs or duplicate rows within a commit.
// It returns the database ID and a Map keyed by commit ID.
async function requestHistory(fetchHistory, expectedId, since) {
   const { databaseId, commits: body } = await fetchHistory(expectedId, since)
   let previous = BigInt(since ?? 0)
   verifyDatabaseId(databaseId, expectedId)
   const invalidHistory = () => new Error('Server returned an invalid commit history.')
   if (!Array.isArray(body)) throw invalidHistory()
   const commits = new Map()
   for (const commit of body) {
      if (typeof commit?.commitId !== 'string' || !/^commit:pg-[1-9]\d*$/.test(commit.commitId) ||
          commits.has(commit.commitId) || !Array.isArray(commit.entries) || !commit.entries.length) {
         throw invalidHistory()
      }
      const sequence = BigInt(commit.commitId.slice('commit:pg-'.length))
      if (sequence <= previous && since !== undefined) throw invalidHistory()
      previous = sequence
      validateEntries(commit.entries)
      commits.set(commit.commitId, commit)
   }
   return { databaseId, commits }
}

function validateEntries(entries) {
   const rows = new Set()
   for (const entry of entries) {
      const row = entry?.row
      if (typeof entry?.name !== 'string' || !row || typeof row !== 'object' || Array.isArray(row) ||
          typeof row._id !== 'string' || !row._id) throw new Error('Server returned an invalid commit history.')
      const key = rowKey(entry.name, row._id)
      if (rows.has(key)) throw new Error('Server returned an invalid commit history.')
      rows.add(key)
   }
}

async function installSnapshot(database, { databaseId, sequence, entries }) {
   verifyDatabaseId(databaseId)
   if (typeof sequence !== 'string' || !/^(0|[1-9]\d*)$/.test(sequence) || !Array.isArray(entries)) {
      throw new Error('Server returned an invalid snapshot.')
   }
   validateEntries(entries)
   // Group the snapshot rows under one synthetic commit so readSnapshot can
   // read them the same way it reads rows from individual server commits.
   const versions = remoteVersions({ commitId: 'commit:snapshot-' + sequence, entries })
   return database.installSnapshot(
      { _id: bindingId, databaseId, lastSequence: sequence },
      versions,
      { _id: remotePrefix + 'snapshot-' + sequence, documents: versions.map(version => version._id) },
   )
}

function verifyDatabaseId(databaseId, expectedId) {
   if (typeof databaseId !== 'string' || !databaseId) throw new Error('The server did not identify its database.')
   if (expectedId !== undefined && databaseId !== expectedId) throw new DatabaseChangedError()
}

async function bindDatabase(database, databaseId) {
   const binding = await getIfPresent(database, bindingId)
   if (binding) {
      if (binding.databaseId !== databaseId) throw new DatabaseChangedError()
      return
   }

   const { rows } = await database.allDocs({
      startkey: remotePrefix, endkey: remotePrefix + '\ufff0', limit: 1,
   })
   if (rows.length && !(await getIfPresent(database, bindingId))) throw new DatabaseChangedError()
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

// Each entry already contains the full row. No separate row fetch is needed.
// Keep the business row ID in entityId and use _id for this specific version.
// readSnapshot in transaction.js reverses this mapping for local queries.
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
   // A marker can outlive a missing version. On replay, check the referenced
   // documents and repair missing versions or mismatched metadata.
   let toWrite = versions
   if (marker) {
      const { rows } = await database.allDocs({ keys: documents, include_docs: true })
      const stored = new Map(rows.map(row => [row.id, row.doc]))
      toWrite = versions.filter(version => !hasExpectedMetadata(stored.get(version._id), version))
      if (!toWrite.length && JSON.stringify(marker.documents) === expectedDocuments) return
   }

   const context = { commitId, localCommitId: markerId, rowCount: entries.length }
   log(marker ? 'import_repair_started' : 'import_started', { ...context, writeCount: toWrite.length })
   // Write the row values first, then publish the marker listing their IDs.
   // readSnapshot exposes the commit only when all referenced versions are present.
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
