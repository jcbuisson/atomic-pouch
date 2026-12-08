import assert from 'node:assert/strict'
import { test } from 'node:test'
import { createTransaction, readSnapshot, rowKey, runTransaction, validateInsertions, versionId } from '../src/transaction.js'

const schema = { items: { fields: { value: { type: 'object', unique: true } } } }

function entries(...values) {
   return new Map(values.map(([id, value]) => [
      rowKey('items', id),
      { name: 'items', row: { _id: id, value } },
   ]))
}

test('unique JSON values ignore object key order, including nested objects', () => {
   const first = ['first', { nested: { a: 1, b: 2 }, labels: ['a', 'b'] }]
   const duplicate = ['duplicate', { labels: ['a', 'b'], nested: { b: 2, a: 1 } }]
   const distinct = ['distinct', { nested: { b: 2, a: 1 }, labels: ['b', 'a'] }]

   assert.throws(() => validateInsertions(schema, entries(first), entries(duplicate)), /Unique constraint failed/)
   assert.throws(() => validateInsertions(schema, entries(), entries(first, duplicate)), /Unique constraint failed/)
   assert.doesNotThrow(() => validateInsertions(schema, entries(first), entries(distinct)))
   assert.doesNotThrow(() => validateInsertions(schema, entries(first, duplicate), entries(distinct)))
})

test('rejects non-string table names before writing any transaction documents', async t => {
   t.mock.method(console, 'log', () => {})
   const put = t.mock.fn()
   const transaction = createTransaction({ allDocs: async () => ({ rows: [] }), put }, schema)

   await assert.rejects(transaction(async tx => {
      await tx.table('items').insert({ _id: 'valid-row' })
      await tx.table(['items']).insert({ _id: 'invalid-row' })
   }), { name: 'TypeError', message: 'Expected a table name string' })
   assert.equal(put.mock.callCount(), 0)
})

test('rejects non-finite numbers before JSON serialization can turn them into null', async () => {
   const numericSchema = { items: { fields: { value: { type: 'number' } } } }
   const insert = row => runTransaction(new Map(), numericSchema, tx => tx.table('items').insert(row))
   for (const value of [NaN, Infinity, -Infinity]) {
      await assert.rejects(insert({ _id: 'number', value }), /Expected a finite number/)
      await assert.rejects(insert({ _id: 'nested', extra: [value] }), /Expected a finite number/)
   }
   for (const value of [0, 1.5, null]) {
      assert.deepEqual((await insert({ _id: 'valid', value })).value, { _id: 'valid', value })
   }
})

test('distinguishes object fields from array fields', async () => {
   const typedSchema = { items: { fields: { details: { type: 'object' }, tags: { type: 'array' } } } }
   const insert = fields => runTransaction(new Map(), typedSchema, tx => tx.table('items').insert({ _id: 'item', ...fields }))

   await assert.rejects(insert({ details: [] }), /Invalid value for items.details/)
   await assert.rejects(insert({ tags: {} }), /Invalid value for items.tags/)
   const fields = { details: { nested: [] }, tags: ['tag'] }
   assert.deepEqual((await insert(fields)).value, { _id: 'item', ...fields })
})

test('rejects functions and symbols instead of silently dropping them from rows', async () => {
   const insert = fields => runTransaction(new Map(), schema, tx => tx.table('items').insert({ _id: 'item', ...fields }))
   for (const value of [() => {}, Symbol('value')]) {
      await assert.rejects(insert({ extra: value }), /Expected a JSON-serializable value/)
      await assert.rejects(insert({ extra: { values: [value] } }), /Expected a JSON-serializable value/)
   }
   assert.deepEqual((await insert({ extra: undefined })).value, { _id: 'item' })
})

test('rejects undefined and missing array elements while preserving explicit null', async () => {
   const insert = values => runTransaction(new Map(), schema, tx => tx.table('items').insert({ _id: 'item', values }))

   await assert.rejects(insert([undefined]), /Array element 0 .*missing or undefined/)
   await assert.rejects(insert([{ nested: Array(1) }]), /Array element 0 .*missing or undefined/)
   assert.deepEqual((await insert([null])).value, { _id: 'item', values: [null] })
})

test('requires a row to retain its original own ID during JSON serialization', async () => {
   const insert = row => runTransaction(new Map(), schema, tx => tx.table('items').insert(row))
   const changed = {
      _id: 'original',
      toJSON() {
         this._id = 'changed'
         return { _id: this._id }
      },
   }
   const stable = { _id: 'original', toJSON() { return { _id: this._id, extra: true } } }
   const inherited = Object.create({ _id: 'inherited', toJSON: stable.toJSON })

   await assert.rejects(insert(changed), /Expected a serializable row/)
   await assert.rejects(insert(inherited), /Expected a non-empty string _id/)
   assert.deepEqual((await insert(stable)).value, { _id: 'original', extra: true })
})

test('reports a row that serializes to undefined as a validation error', async () => {
   const row = { _id: 'item', toJSON() { return undefined } }
   await assert.rejects(runTransaction(new Map(), schema, tx => tx.table('items').insert(row)), {
      name: 'TypeError',
      message: 'Expected a serializable row',
   })
})

test('compares object and array enum entries by their JSON values', async () => {
   const enumSchema = {
      items: {
         fields: {
            config: { enum: [{ a: 1, b: 2 }] },
            tags: { enum: [['a', 'b']] },
            status: { enum: ['active'] },
         },
      },
   }
   const insert = fields => runTransaction(new Map(), enumSchema, tx => tx.table('items').insert({ _id: 'item', ...fields }))
   const fields = { config: { b: 2, a: 1 }, tags: ['a', 'b'], status: 'active' }

   assert.deepEqual((await insert(fields)).value, { _id: 'item', ...fields })
   await assert.rejects(insert({ config: { a: 1 } }), /Invalid value for items.config/)
   await assert.rejects(insert({ tags: ['b', 'a'] }), /Invalid value for items.tags/)
   await assert.rejects(insert({ status: 'inactive' }), /Invalid value for items.status/)
})

test('enforces foreign keys to an empty-string table name', async t => {
   t.mock.method(console, 'log', () => {})
   const linkedSchema = {
      '': {},
      items: { fields: { parentId: { type: 'string', linkTo: { table: '' } } } },
   }
   const put = t.mock.fn()
   const transaction = createTransaction({ allDocs: async () => ({ rows: [] }), put }, linkedSchema)

   await assert.rejects(transaction(tx => tx.table('items').insert({ _id: 'child', parentId: 'parent' })),
      /Missing referenced row for items.parentId/)
   assert.equal(put.mock.callCount(), 0)

   await transaction(async tx => {
      await tx.table('items').insert({ _id: 'child', parentId: 'parent' })
      await tx.table('').insert({ _id: 'parent' })
   })
   assert.equal(put.mock.callCount(), 3)
})

test('hides an entire commit when it references the same logical row twice', async () => {
   const transactionId = 'tx-0000000000000001'
   const validTransaction = 'tx-0000000000000002'
   const version = (entityId, attemptId, tx = transactionId) => ({
      _id: versionId('items', entityId, attemptId), tableName: 'items', entityId, transactionId: tx,
   })
   const first = version('repeated', 'first')
   const second = version('repeated', 'second')
   const sibling = version('sibling', 'first')
   const valid = version('visible', 'third', validTransaction)
   const docs = new Map([first, second, sibling, valid].map(doc => [doc._id, doc]))
   for (const duplicate of [first, second]) {
      const markers = [
         { _id: 'commit:' + transactionId, documents: [first._id, duplicate._id, sibling._id] },
         { _id: 'commit:' + validTransaction, documents: [valid._id] },
      ]
      const snapshot = await readSnapshot({
         async allDocs({ keys }) {
            return { rows: keys ? keys.map(id => ({ id, doc: docs.get(id) })) : markers.map(doc => ({ doc })) }
         },
      })
      assert.deepEqual([...snapshot.rows.values()], [{ name: 'items', row: { _id: 'visible' } }])
      assert.deepEqual(snapshot.commits.map(commit => commit._id), ['commit:' + validTransaction])
   }
})

test('hides versions whose row metadata disagrees with their document ID', async () => {
   const transactionId = 'tx-0000000000000001'
   const id = versionId('items', 'original', 'attempt')
   async function snapshot(doc) {
      return readSnapshot({
         async allDocs({ keys }) {
            return { rows: keys
               ? [{ id: doc._id, doc: { tableName: 'items', transactionId, ...doc } }]
               : [{ doc: { _id: 'commit:' + transactionId, documents: [doc._id] } }] }
         },
      })
   }
   assert.equal((await snapshot({ _id: id, entityId: 'different' })).rows.size, 0)
   assert.equal((await snapshot({ _id: id, tableName: 'different', entityId: 'original' })).rows.size, 0)
   assert.ok((await snapshot({ _id: id, entityId: 'original' })).rows.has(rowKey('items', 'original')))
   const legacy = { _id: 'version:00000000-0000-4000-8000-000000000001:0', entityId: 'legacy' }
   assert.ok((await snapshot(legacy)).rows.has(rowKey('items', 'legacy')))
})
