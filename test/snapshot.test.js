import 'fake-indexeddb/auto'
import assert from 'node:assert/strict'
import { test } from 'node:test'
import pg from 'pg'
import { openClient } from 'atomic-pouch/client'
import { openServer } from 'atomic-pouch/server'
import { createSync } from 'atomic-pouch/sync'
import { schema } from '../demo/schema.js'

const binding = '_local/atomic-pouch-sync'
const entry = id => ({ name: 'stables', row: { _id: id, name: id } })

async function clientFor(t) {
   t.mock.method(console, 'log', () => {})
   const client = await openClient({ name: crypto.randomUUID(), schema })
   t.after(() => client.database.close())
   return client
}

test('Dexie installs one snapshot and resumes at an exact bigint cursor', async t => {
   const client = await clientFor(t)
   const cursors = []
   let snapshots = 0
   const sync = createSync(client.database, {
      async fetchSnapshot() {
         snapshots++
         return { databaseId: 'db', sequence: '9007199254740993', entries: [entry('a'), entry('b')] }
      },
      async fetchHistory(databaseId, since) {
         cursors.push(since)
         return { databaseId, commits: cursors.length === 1
            ? [{ commitId: 'commit:pg-9007199254740994', entries: [entry('c')] }] : [] }
      },
      onRetry(error) { throw error },
   })
   await sync()
   await sync()
   assert.equal(snapshots, 1)
   assert.deepEqual(cursors, ['9007199254740993', '9007199254740994'])
   for (const id of ['a', 'b', 'c']) assert.deepEqual(await client.get('stables', id), entry(id).row)
   assert.equal((await client.database.get('commit:remote-snapshot-9007199254740993')).documents.length, 2)
})

test('an offline insertion during download survives bootstrap', async t => {
   const client = await clientFor(t)
   let accepted = []
   const sync = createSync(client.database, {
      async fetchSnapshot() {
         await client.transaction(tx => tx.table('stables').insert(entry('offline').row))
         return { databaseId: 'db', sequence: '0', entries: [] }
      },
      async fetchHistory() { return { databaseId: 'db', commits: accepted } },
      async submitProposal(databaseId, { entries }) {
         accepted = [{ commitId: 'commit:pg-1', entries }]
         return { databaseId, decision: { status: 'accepted', commitId: 'commit:pg-1' } }
      },
      onRetry(error) { throw error },
   })
   await sync()
   assert.equal((await client.database.get(binding)).lastSequence, '1')
   assert.deepEqual(await client.get('stables', 'offline'), entry('offline').row)
})

const testUrl = process.env.ATOMIC_POUCH_TEST_URL

test('PostgreSQL reopens a new database and publishes business rows with their commits', { skip: !testUrl }, async t => {
   const client = await clientFor(t)
   const namespace = 'snapshot_' + crypto.randomUUID().replaceAll('-', '')
   const url = new URL(testUrl)
   url.searchParams.set('options', '-csearch_path=' + namespace)
   const sql = new pg.Client({ connectionString: url.href })
   await sql.connect()
   await sql.query('CREATE SCHEMA ' + namespace)
   t.after(async () => {
      await sql.query('DROP SCHEMA ' + namespace + ' CASCADE')
      await sql.end()
   })
   const initial = await openServer({ url: url.href, schema })
   try {
      assert.deepEqual(await initial.snapshot(), { databaseId: initial.databaseId, sequence: '0', entries: [] })
      await initial.transaction(tx => tx.table('stables').insert(entry('a').row))
   } finally {
      await initial.database.close()
   }
   const server = await openServer({ url: url.href, schema })
   t.after(() => server.database.close())
   assert.equal(server.databaseId, initial.databaseId)
   assert.deepEqual((await server.snapshot()).entries, [entry('a')])
   const horse = { _id: 'h', name: 'Horse', stable_id: 'a', extras: [1, null] }
   const sync = createSync(client.database, {
      async fetchSnapshot() {
         const snapshot = await server.snapshot()
         await server.transaction(tx => tx.table('horses').insert(horse))
         return snapshot
      },
      async fetchHistory(databaseId, since) {
         assert.equal(since, '1')
         return { databaseId, commits: await server.commits(since) }
      },
      onRetry(error) { throw error },
   })
   await sync()
   assert.deepEqual(await client.get('horses', 'h'), horse)
   assert.deepEqual(await server.get('horses', 'h'), horse)
   assert.equal((await sql.query('SELECT stable_id FROM horses')).rows[0].stable_id, 'a')
   assert.equal((await server.submit('proposal', [entry('b')])).status, 'accepted')
   assert.equal((await server.submit('duplicate', [entry('b')])).status, 'rejected')
   assert.equal((await sql.query('SELECT * FROM stables')).rowCount, 2)
   assert.equal((await server.commits('2')).length, 1)
   await sql.query('ALTER TABLE atomic_pouch_commits ADD CHECK (entries IS NULL) NOT VALID')
   await assert.rejects(server.transaction(tx => tx.table('stables').insert(entry('rollback').row)), { code: '23514' })
   assert.equal(await server.get('stables', 'rollback'), null)
})

test('an empty snapshot persists its cursor without creating an empty commit', async t => {
   const client = await clientFor(t)
   let downloads = 0
   const sync = createSync(client.database, {
      async fetchSnapshot() {
         downloads++
         return { databaseId: 'db', sequence: '0', entries: [] }
      },
      async fetchHistory(databaseId, since) {
         assert.equal(since, '0')
         return { databaseId, commits: [] }
      },
      onRetry(error) { throw error },
   })
   await sync()
   await sync()
   assert.equal(downloads, 1)
   assert.deepEqual((await client.database.allDocs()).rows, [])
})
