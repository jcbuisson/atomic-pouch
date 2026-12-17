const commitPrefix = 'commit:'
const sequencePattern = /^commit:tx-(\d{16})$/
const reservedFields = new Set(['tableName', 'entityId', 'transactionId'])

export function createTransaction(database, schema) {
   return async function transaction(callback) {
      const operationId = globalThis.crypto.randomUUID()
      const log = (event, fields) => console.log('[atomic-pouch] local transaction', { event, operationId, ...fields })
      log('started')
      try {
         return await execute(callback, log)
      } catch (error) {
         log('failed', { errorType: error?.name, errorCode: error?.code, status: error?.status })
         throw error
      }
   }

   async function execute(callback, log) {
      const initial = await readSnapshot(database)
      log('snapshot_loaded', { rowCount: initial.rows.size })

      const { pending, value } = await runTransaction(initial.rows, schema, callback)
      log('callback_completed', { rowCount: pending.size })

      if (!pending.size) {
         log('completed_read_only')
         return { commitId: null, value }
      }

      const commitId = await commit(pending, log)
      return { commitId, value }
   }

   async function commit(pending, log) {
      // Each writer competes for the same next commit ID using a create-only put.
      // A losing writer validates against the winner before trying the next ID.
      let snapshot = await readSnapshot(database)
      for (;;) {
         if (snapshot.incomplete) throw new Error('Cannot commit while published row versions are missing')
         log('validation_started', { sequence: snapshot.sequence })
         validateInsertions(schema, snapshot.rows, pending)
         const sequence = snapshot.sequence + 1
         if (!Number.isSafeInteger(sequence)) throw new Error('Commit sequence exhausted')
         const transactionId = 'tx-' + String(sequence).padStart(16, '0')
         const commitId = commitPrefix + transactionId
         const attemptId = globalThis.crypto.randomUUID()
         log('validated', { commitId, attemptId, rowCount: pending.size })
         const documents = await stageVersions(pending, transactionId, attemptId)
         const proposalId = documents[0]
         log('versions_staged', { commitId, attemptId, proposalId, rowCount: documents.length })

         try {
            await database.put({ _id: commitId, documents })
            log('committed', { commitId, attemptId, proposalId })
            return commitId
         } catch (error) {
            if (error.status !== 409) throw error
            log('commit_conflict', { commitId, attemptId, proposalId })
            snapshot = await readSnapshot(database)
            if (snapshot.sequence < sequence) throw error
         }
      }
   }

   async function stageVersions(pending, transactionId, attemptId) {
      const documents = []

      for (const { name, row } of pending.values()) {
         const { _id: entityId, ...fields } = row
         const _id = versionId(name, entityId, attemptId)
         await database.put({ ...fields, _id, tableName: name, entityId, transactionId })
         documents.push(_id)
      }

      return documents
   }
}

export async function runTransaction(rows, schema, callback) {
   const pending = new Map()
   let active = true
   const tx = {
      table(name) {
         assertActive()
         if (typeof name !== 'string') throw new TypeError('Expected a table name string')
         if (!Object.hasOwn(schema, name)) throw new Error(`Unknown table: ${name}`)
         return {
            async get(id) {
               assertActive()
               const key = rowKey(name, id)
               const row = pending.get(key)?.row ?? rows.get(key)?.row
               return row ? structuredClone(row) : null
            },
            async insert(input) {
               assertActive()
               const row = normalizeRow(name, schema[name], input)
               const key = rowKey(name, row._id)
               if (pending.has(key) || rows.has(key)) throw duplicate(name, row._id)
               pending.set(key, { name, row })
               return structuredClone(row)
            },
         }
      },
   }

   function assertActive() {
      if (!active) throw new Error('Transaction callback has finished')
   }

   let value
   try {
      value = await callback(tx)
   } finally {
      active = false
   }
   return { pending, value }
}

export function versionId(table, entityId, attemptId) {
   return `version:${encodeIdPart(table)}:${encodeIdPart(entityId)}:${attemptId}`
}

function encodeIdPart(value) {
   return encodeURIComponent(JSON.stringify(value).slice(1, -1))
}

export function rowKey(name, id) {
   if (typeof id !== 'string' || id.length === 0) throw new TypeError('Expected a non-empty string _id')
   return JSON.stringify([name, id])
}

export function canonicalJson(value) {
   return JSON.stringify(value, (_key, item) => {
      if (!item || typeof item !== 'object' || Array.isArray(item)) return item
      return Object.fromEntries(Object.keys(item).sort().map(key => [key, item[key]]))
   })
}

function duplicate(name, id) {
   return new ConstraintError(`Row already exists: ${name}/${id}`)
}

export class ConstraintError extends Error {}


// Starts by scanning 'commit:' records, then fetches only the versions listed in their documents arrays.
// Staged versions become visible together once their commit record and every referenced version are present
// A staged version with no commit record referencing it never enters the snapshot
export async function readSnapshot(database) {
   const { rows: markers } = await database.allDocs({
      startkey: commitPrefix,
      endkey: commitPrefix + '\ufff0',
      include_docs: true,
   })
   const rows = new Map()
   let sequence = 0
   let incomplete = false
   const versionIds = new Set()
   const commits = []
   const complete = []
   for (const { doc } of markers) {
      const match = sequencePattern.exec(doc._id)
      if (match) sequence = Math.max(sequence, Number(match[1]))
      if (doc.decision) continue
      if (!Array.isArray(doc.documents) || !doc.documents.length ||
          !doc.documents.every(id => typeof id === 'string')) continue
      commits.push(doc)
      for (const id of doc.documents) versionIds.add(id)
   }
   if (!versionIds.size) return { rows, sequence, incomplete, commits: complete }
   
   const { rows: versions } = await database.allDocs({ keys: [...versionIds], include_docs: true })
   const byId = new Map(versions.filter(entry => entry.doc && entry.doc._id === entry.id && !entry.doc._deleted)
      .map(entry => [entry.id, entry.doc]))

   for (const commit of commits) {
      const documents = commit.documents.map(id => byId.get(id))
      if (documents.some(doc => !doc)) {
         incomplete = true
         // one referenced version is missing: skips the entire commit
         continue
      }
      const transactionId = commit._id.slice(commitPrefix.length)
      if (documents.some(doc => doc.transactionId !== transactionId || !matchesVersionId(doc))) continue
      const entries = documents.map(doc => {
         const { _id, _rev, tableName: name, entityId, transactionId, ...fields } = doc
         return { name, row: { _id: entityId, ...fields } }
      })
      const byRow = new Map(entries.map(entry => [rowKey(entry.name, entry.row._id), entry]))
      if (byRow.size !== entries.length) continue
      complete.push({ ...commit, entries })
      for (const [key, entry] of byRow) rows.set(key, entry)
   }
   return { rows, sequence, incomplete, commits: complete }
}

function matchesVersionId({ _id, tableName, entityId }) {
   if (typeof tableName !== 'string' || typeof entityId !== 'string' || !entityId) return false
   const separator = _id.lastIndexOf(':')
   return separator < _id.length - 1 && _id.slice(0, separator + 1) === versionId(tableName, entityId, '')
}

function normalizeRow(name, table, input) {
   if (!input || typeof input !== 'object' || Array.isArray(input)) {
      throw new TypeError(`Expected a row for ${name}`)
   }
   const id = Object.hasOwn(input, '_id') ? input._id : undefined
   rowKey(name, id)
   const json = JSON.stringify(input, function (key, value) {
      if (typeof value === 'number' && !Number.isFinite(value)) {
         throw new TypeError(`Expected a finite number for ${name}.${key}`)
      }
      if (typeof value === 'function' || typeof value === 'symbol') {
         throw new TypeError(`Expected a JSON-serializable value for ${name}.${key}`)
      }
      if (value === undefined && Array.isArray(this)) {
         throw new TypeError(`Array element ${key} in ${name} is missing or undefined`)
      }
      return value
   })
   if (json === undefined) throw new TypeError('Expected a serializable row')
   const row = JSON.parse(json)
   if (!row || typeof row !== 'object' || Array.isArray(row) || !Object.hasOwn(row, '_id') || row._id !== id) {
      throw new TypeError('Expected a serializable row')
   }
   for (const key of Object.keys(row)) {
      if (reservedFields.has(key) || (key.startsWith('_') && key !== '_id')) {
         throw new TypeError(`Reserved field: ${key}`)
      }
   }
   for (const [field, definition] of Object.entries(table.fields ?? {})) {
      const value = Object.hasOwn(row, field) ? row[field] : undefined
      if (value == null) {
         if (definition.required) throw new ConstraintError(`Missing required field: ${name}.${field}`)
         continue
      }
      if (!matchesType(definition.type, value) || !matchesEnum(definition.enum, value)) {
         throw new TypeError(`Invalid value for ${name}.${field}`)
      }
   }
   return row
}

function matchesType(type, value) {
   if (!type) return true
   if (type === 'date') return typeof value === 'string' && Number.isFinite(Date.parse(value))
   if (type === 'integer') return Number.isSafeInteger(value)

   const valueType = Array.isArray(value) ? 'array' : typeof value
   return valueType === type
}

function matchesEnum(choices, value) {
   if (!choices) return true
   if (typeof value !== 'object') return choices.includes(value)
   const expected = canonicalJson(value)
   return choices.some(choice => choice !== null && typeof choice === 'object' && canonicalJson(choice) === expected)
}

export function validateInsertions(schema, committed, pending) {
   for (const [key, { name, row }] of pending) {
      if (committed.has(key)) throw duplicate(name, row._id)
   }
   const finalRows = new Map([...committed, ...pending])
   const checkedTables = new Set()
   for (const { name, row } of pending.values()) {
      const table = schema[name]
      validateForeignKeys(name, table, row, finalRows)

      if (checkedTables.has(name)) continue
      checkedTables.add(name)
      validateUniqueness(name, table, finalRows, pending)
   }
}

function validateForeignKeys(name, table, row, finalRows) {
   for (const [field, definition] of Object.entries(table.fields ?? {})) {
      const target = definition.linkTo?.table
      if (target == null || !Object.hasOwn(row, field) || row[field] == null) continue

      if (!finalRows.has(rowKey(target, row[field]))) {
         throw new ConstraintError(`Missing referenced row for ${name}.${field}: ${row[field]}`)
      }
   }
}

function validateUniqueness(name, table, finalRows, pending) {
   const constraints = [
      ...(table.unique ?? []),
      ...Object.entries(table.fields ?? {}).filter(([, field]) => field.unique).map(([field]) => [field]),
   ]
   for (const fields of constraints) {
      const seen = new Set()
      for (const [id, entry] of finalRows) {
         if (entry.name !== name) continue
         const values = fields.map(field => Object.hasOwn(entry.row, field) ? entry.row[field] : undefined)
         if (values.some(value => value == null)) continue
         const key = canonicalJson(values)
         // Existing duplicates must not block inserts with unrelated values.
         if (seen.has(key) && pending.has(id)) {
            throw new ConstraintError(`Unique constraint failed: ${name}(${fields.join(', ')})`)
         }
         seen.add(key)
      }
   }
}
