import assert from 'node:assert/strict'
import { beforeEach, test } from 'node:test'
import { createSync } from 'atomic-pouch/sync'
import { startSync } from '../demo/sync.js'
import { createTransaction, readSnapshot, versionId } from '../src/transaction.js'

const schema = { items: {} }
const firstDatabase = '00000000-0000-4000-8000-000000000001'
const secondDatabase = '00000000-0000-4000-8000-000000000002'
const databaseHeader = 'X-Atomic-Pouch-Database'

beforeEach(t => { t.mock.method(console, 'log', () => {}) })

function storage() {
   const documents = new Map()
   return {
      async allDocs({ keys, startkey, endkey, include_docs }) {
         const ids = keys ?? [...documents.keys()].sort().filter(id => id >= startkey && id <= endkey)
         return {
            rows: ids.map(id => documents.has(id)
               ? { id, doc: include_docs ? documents.get(id) : undefined }
               : { key: id, error: 'not_found' }),
         }
      },
      async get(id) {
         if (!documents.has(id)) throw Object.assign(new Error('Missing document'), { status: 404 })
         return documents.get(id)
      },
      async put(doc) {
         const previous = documents.get(doc._id)
         if (previous?._rev !== doc._rev) throw Object.assign(new Error('Revision conflict'), { status: 409 })
         documents.set(doc._id, { ...doc, _rev: String(Number(previous?._rev ?? 0) + 1) })
      },
   }
}

function committed(id, sequence = 1) {
   return { commitId: `commit:pg-${sequence}`, entries: [{ name: 'items', row: { _id: id } }] }
}

function response(body, { status = 200, databaseId = firstDatabase } = {}) {
   return Response.json(body, { status, headers: { [databaseHeader]: databaseId } })
}

async function sync(t, database, fetch) {
   const existingEventSource = globalThis.EventSource
   const existingWindow = globalThis.window
   globalThis.EventSource = class { addEventListener() {} }
   globalThis.window = { addEventListener() {} }
   let retry
   const timer = t.mock.method(globalThis, 'setTimeout', () => { retry = true })
   const request = t.mock.method(globalThis, 'fetch', fetch)
   const rejections = []
   try {
      const status = await new Promise(resolve => {
         startSync(database, {
            onStatus: resolve,
            onRejection: (id, reason) => rejections.push({ id, reason }),
         })
      })
      return { status, rejections, retry }
   } finally {
      timer.mock.restore()
      request.mock.restore()
      globalThis.EventSource = existingEventSource
      globalThis.window = existingWindow
   }
}

function insert(transaction, row) {
   return transaction(tx => tx.table('items').insert(row))
}

function get(transaction, id) {
   return transaction(tx => tx.table('items').get(id)).then(result => result.value)
}

test('the exported sync engine works with an injected transport and no browser APIs', async () => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const local = await insert(transaction, { _id: 'local' })
   const entry = committed('local')
   let history = []
   let synced = false
   const run = createSync(database, {
      async fetchHistory(expectedId) {
         assert.equal(expectedId, history.length ? firstDatabase : undefined)
         return { databaseId: firstDatabase, commits: history }
      },
      async submitProposal(expectedId, proposal) {
         assert.equal(expectedId, firstDatabase)
         assert.deepEqual(proposal.entries, entry.entries)
         assert.equal(proposal.proposalId, (await database.get(local.commitId)).documents[0])
         history = [entry]
         return { databaseId: firstDatabase, decision: { status: 'accepted', commitId: entry.commitId } }
      },
      onSynced() { synced = true },
      onRetry(error) { assert.fail(error.message) },
   })

   await run()
   assert.equal(synced, true)
   assert.equal((await database.get(local.commitId)).decision.status, 'accepted')
   assert.deepEqual(await get(transaction, 'local'), { _id: 'local' })
})

test('records terminal failures and keeps submitting later transactions', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const rejected = await insert(transaction, { _id: 'duplicate' })
   const oversized = await insert(transaction, { _id: 'oversized', data: 'x'.repeat(103000) })
   const accepted = await insert(transaction, { _id: 'accepted' })
   const submissions = []
   let history = [committed('duplicate')]
   const result = await sync(t, database, async (_url, options) => {
      if (options.method !== 'POST') return response(history)
      assert.equal(options.headers.get(databaseHeader), firstDatabase)
      const { entries } = JSON.parse(options.body)
      const id = entries[0].row._id
      submissions.push(id)
      if (id === 'duplicate') return response({ status: 'rejected', reason: 'Duplicate row.' })
      if (id === 'oversized') return response({}, { status: 413 })
      history = [...history, committed(id, 2)]
      return response({ status: 'accepted', commitId: 'commit:pg-2' })
   })
   assert.match(result.status, /^Synced/)
   assert.deepEqual(submissions, ['duplicate', 'oversized', 'accepted'])
   assert.deepEqual(result.rejections.map(item => item.id), [rejected.commitId, oversized.commitId])
   assert.equal((await database.get(rejected.commitId)).decision.status, 'rejected')
   assert.equal((await database.get(accepted.commitId)).decision.status, 'accepted')
   assert.equal(await get(transaction, 'oversized'), null)
   assert.deepEqual(await get(transaction, 'accepted'), { _id: 'accepted' })
})

test('preserves a rejection and imports fetched history when a later submission fails', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   await insert(transaction, { _id: 'rejected' })
   const pending = await insert(transaction, { _id: 'retry' })
   let posts = 0
   const result = await sync(t, database, async (_url, options) => {
      if (options.method !== 'POST') return response([committed('remote')])
      if (++posts === 1) return response({ status: 'rejected', reason: 'Rejected.' })
      return response({}, { status: 503 })
   })
   assert.match(result.status, /HTTP 503/)
   assert.equal(result.retry, true)
   assert.equal(await get(transaction, 'rejected'), null)
   assert.equal((await database.get(pending.commitId)).decision, undefined)
   assert.deepEqual(await get(transaction, 'remote'), { _id: 'remote' })
})

test('keeps a proposal pending if the rejection response is incomplete', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const pending = await insert(transaction, { _id: 'pending' })
   const result = await sync(t, database, async (_url, options) => options.method === 'POST'
      ? response({ status: 'rejected' })
      : response([]))

   assert.match(result.status, /invalid proposal decision/)
   assert.equal(result.retry, true)
   assert.deepEqual(result.rejections, [])
   assert.equal((await database.get(pending.commitId)).decision, undefined)
   assert.deepEqual(await get(transaction, 'pending'), { _id: 'pending' })
})

test('rejects a malformed server history before importing any of its commits', async t => {
   const malformed = [
      { commitId: 'commit:pg-2', entries: [] },
      committed('duplicate-commit-id'),
      { commitId: 'commit:pg-2', entries: [{ name: 'items', row: {} }] },
   ]
   for (const invalid of malformed) {
      const database = storage()
      const result = await sync(t, database, async () => response([committed('valid'), invalid]))

      assert.match(result.status, /invalid commit history/)
      assert.equal(result.retry, true)
      assert.deepEqual((await readSnapshot(database)).commits, [])
      await assert.rejects(database.get('commit:remote-pg-1'), { status: 404 })
   }
})

test('rejects a refreshed history that changes an earlier commit', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const local = await insert(transaction, { _id: 'local' })
   let reads = 0
   const result = await sync(t, database, async (_url, options) => {
      if (options.method === 'POST') return response({ status: 'accepted', commitId: 'commit:pg-2' })
      if (++reads === 1) return response([committed('original')])
      return response([committed('changed'), committed('local', 2)])
   })

   assert.equal(reads, 2)
   assert.match(result.status, /PostgreSQL database has changed/)
   assert.equal((await database.get(local.commitId)).decision, undefined)
   assert.deepEqual(await get(transaction, 'local'), { _id: 'local' })
   assert.equal(await get(transaction, 'changed'), null)
})

test('keeps a proposal pending if its acceptance points at an unrelated commit', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const local = await insert(transaction, { _id: 'local' })
   const result = await sync(t, database, async (_url, options) => options.method === 'POST'
      ? response({ status: 'accepted', commitId: 'commit:pg-1' })
      : response([committed('someone-else')]))

   assert.match(result.status, /does not match the submitted rows/)
   assert.equal((await database.get(local.commitId)).decision, undefined)
   assert.deepEqual(await get(transaction, 'local'), { _id: 'local' })
})

test('does not attach a server decision to a local marker changed during submission', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   const local = await insert(transaction, { _id: 'original' })
   const result = await sync(t, database, async (_url, options) => {
      if (options.method !== 'POST') return response([])
      const marker = await database.get(local.commitId)
      const transactionId = marker._id.slice('commit:'.length)
      const replacementId = versionId('items', 'replacement', 'another-attempt')
      await database.put({ _id: replacementId, tableName: 'items', entityId: 'replacement', transactionId })
      await database.put({ ...marker, documents: [replacementId] })
      return response({ status: 'rejected', reason: 'Rejected original proposal.' })
   })

   assert.match(result.status, /changed during submission/)
   assert.equal((await database.get(local.commitId)).decision, undefined)
   assert.deepEqual(await get(transaction, 'replacement'), { _id: 'replacement' })
})

test('refuses to upload or mix rows after the backend database changes', async t => {
   const database = storage()
   const transaction = createTransaction(database, schema)
   await sync(t, database, async () => response([committed('old')]))
   await insert(transaction, { _id: 'pending' })
   let posts = 0
   const result = await sync(t, database, async (_url, options) => {
      if (options.method === 'POST') posts++
      return response([committed('new')], { databaseId: secondDatabase })
   })
   assert.match(result.status, /PostgreSQL database has changed/)
   assert.equal(posts, 0)
   assert.deepEqual(await get(transaction, 'old'), { _id: 'old' })
   assert.equal(await get(transaction, 'new'), null)
})

test('rejects an unbound remote commit before binding the local database', async t => {
   const database = storage()
   const id = versionId('items', 'old', 'remote-pg-1')
   await database.put({ _id: 'commit:remote-pg-1', documents: [id] })
   const result = await sync(t, database, async () => response([committed('new')]))
   assert.match(result.status, /PostgreSQL database has changed/)
})

test('restores missing row versions in a bound database', async t => {
   const database = storage()
   await sync(t, database, async () => response([]))
   const id = versionId('items', 'missing', 'remote-pg-1')
   const markerId = 'commit:remote-pg-1'
   await database.put({ _id: markerId, documents: [id] })
   assert.equal((await readSnapshot(database)).incomplete, true)
   const originalMarker = await database.get(markerId)
   const result = await sync(t, database, async () => response([committed('missing')]))
   assert.match(result.status, /^Synced/)
   assert.equal((await readSnapshot(database)).incomplete, false)
   assert.deepEqual(await database.get(markerId), originalMarker)
   await insert(createTransaction(database, schema), { _id: 'unblocked' })
})

test('refuses a history rollback even when the database identity is unchanged', async t => {
   const database = storage()
   await sync(t, database, async () => response([committed('before-rollback')]))
   const result = await sync(t, database, async () => response([]))
   assert.match(result.status, /PostgreSQL database has changed/)
})

test('restores a tombstoned imported version', async t => {
   const database = storage()
   const history = [committed('deleted')]
   await sync(t, database, async () => response(history))
   const id = versionId('items', 'deleted', 'remote-pg-1')
   await database.put({ ...await database.get(id), _deleted: true })
   assert.equal((await readSnapshot(database)).incomplete, true)
   const result = await sync(t, database, async () => response(history))
   assert.match(result.status, /^Synced/)
   assert.equal((await readSnapshot(database)).incomplete, false)
   const transaction = createTransaction(database, schema)
   assert.deepEqual(await get(transaction, 'deleted'), { _id: 'deleted' })
})

test('repairs imported versions whose metadata disagrees with their document ID', async t => {
   const database = storage()
   const history = [committed('original')]
   await sync(t, database, async () => response(history))
   const id = versionId('items', 'original', 'remote-pg-1')
   await database.put({ ...await database.get(id), entityId: 'damaged' })
   const transaction = createTransaction(database, schema)
   assert.equal(await get(transaction, 'original'), null)

   const result = await sync(t, database, async () => response(history))
   assert.match(result.status, /^Synced/)
   assert.deepEqual(await get(transaction, 'original'), { _id: 'original' })
   assert.equal(await get(transaction, 'damaged'), null)
})

test('repairs an imported marker that points at the wrong version', async t => {
   const database = storage()
   const history = [committed('original')]
   await sync(t, database, async () => response(history))
   const markerId = 'commit:remote-pg-1'
   const original = await database.get(markerId)
   await database.put({ ...original, documents: [versionId('items', 'missing', 'remote-pg-1')] })
   assert.equal((await readSnapshot(database)).incomplete, true)

   const result = await sync(t, database, async () => response(history))
   assert.match(result.status, /^Synced/)
   assert.deepEqual((await database.get(markerId)).documents, original.documents)
   assert.deepEqual(await get(createTransaction(database, schema), 'original'), { _id: 'original' })
})

test('reports an incomplete local commit when the server cannot repair it', async t => {
   const database = storage()
   await database.put({
      _id: 'commit:tx-0000000000000001',
      documents: ['version:items:missing:attempt'],
   })
   const result = await sync(t, database, async () => response([]))
   assert.match(result.status, /Published row versions are still missing/)
})
