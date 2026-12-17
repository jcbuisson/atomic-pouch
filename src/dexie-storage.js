import Dexie from 'dexie'

const localPrefix = '_local/'
export const clientSchemaId = localPrefix + 'atomic-pouch-schema'

export async function openDexieStorage(name) {
   const database = new Dexie('atomic-pouch-dexie-' + name)
   database.version(1).stores({ documents: 'id' })
   await database.open()

   const documents = database.table('documents')
   const pending = new Set()
   let closing

   function track(operation) {
      pending.add(operation)
      return operation.finally(() => pending.delete(operation))
   }

   function assertOpen() {
      if (closing) throw storageError(412, 'Database handle is closed')
   }

   return {
      async info() {
         assertOpen()
         return { db_name: name }
      },

      async get(id) {
         assertOpen()
         assertDocumentId(id)
         const doc = await track(documents.get(id))
         if (!doc) throw storageError(404, 'Document not found')
         return unwrap(doc)
      },

      async put(document) {
         assertOpen()
         if (!document || typeof document !== 'object' || Array.isArray(document)) {
            throw storageError(400, 'Expected a document object')
         }
         if (!Object.hasOwn(document, '_id')) {
            throw storageError(400, 'Expected the document to have its own _id')
         }
         if ('_rev' in document && !Object.hasOwn(document, '_rev')) {
            throw storageError(400, 'Expected the document to have its own _rev when supplied')
         }
         const { _id: id, _rev, ...fields } = document
         assertDocumentId(id)
         if (_rev !== undefined && (typeof _rev !== 'string' || !_rev.length)) {
            throw storageError(400, 'Expected a non-empty revision string')
         }
         try {
            const body = structuredClone(fields)
            assertAcyclic(body)
            const revision = globalThis.crypto.randomUUID()
            const record = { id, revision, body }
            if (_rev === undefined) {
               await track(documents.add(record))
            } else {
               await track(database.transaction('rw', documents, async () => {
                  const current = await documents.get(id)
                  if (!current || current.revision !== _rev) throw storageError(409, 'Document update conflict')
                  await documents.put(record)
               }))
            }
            return { ok: true, id, rev: revision }
         } catch (error) {
            if (error?.name === 'DataCloneError') throw storageError(400, 'Document contains values that cannot be stored')
            if (error?.name === 'ConstraintError') throw storageError(409, 'Document update conflict')
            throw error
         }
      },

      async installSnapshot(binding, versions, marker) {
         assertOpen()
         return track(database.transaction('rw', documents, async () => {
            // A second tab or an offline write may have won the race during download.
            if (await documents.get(binding._id) || await documents.where('id').startsWith('commit:').first()) {
               return false
            }
            const batch = versions.length ? [...versions, marker, binding] : [binding]
            await documents.bulkAdd(batch.map(({ _id: id, ...body }) => ({
               id, body, revision: globalThis.crypto.randomUUID(),
            })))
            return true
         }))
      },

      async allDocs(options = {}) {
         assertOpen()
         if (!options || typeof options !== 'object' || Array.isArray(options)) {
            throw storageError(400, 'Expected a document query options object')
         }
         const { keys, startkey, endkey, limit, include_docs } = options
         if (include_docs !== undefined && typeof include_docs !== 'boolean') {
            throw storageError(400, 'Expected include_docs to be a boolean')
         }
         if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {
            throw storageError(400, 'Expected limit to be a non-negative safe integer')
         }
         if (keys !== undefined) {
            if (!Array.isArray(keys) || keys.findIndex(key => typeof key !== 'string') !== -1) {
               throw storageError(400, 'Expected keys to be an array of strings')
            }
            if (startkey !== undefined || endkey !== undefined) {
               throw storageError(400, 'Cannot combine keys with startkey or endkey')
            }
            const requested = keys.slice(0, limit)
            if (!requested.length) return { rows: [] }
            const visible = requested.filter(key => !key.startsWith(localPrefix))
            const found = visible.length ? await track(documents.bulkGet(visible)) : []
            const byId = new Map(found.filter(Boolean).map(doc => [doc.id, doc]))
            return { rows: requested.map(key => {
               const doc = byId.get(key)
               return doc ? resultRow(doc, include_docs) : { key, error: 'not_found' }
            }) }
         }

         if ((startkey !== undefined && typeof startkey !== 'string') ||
             (endkey !== undefined && typeof endkey !== 'string')) {
            throw storageError(400, 'Expected startkey and endkey to be strings')
         }
         if (limit === 0 || (startkey !== undefined && endkey !== undefined && startkey > endkey)) {
            return { rows: [] }
         }
         const query = startkey === undefined && endkey === undefined
            ? documents.orderBy('id')
            : documents.where('id').between(startkey ?? Dexie.minKey, endkey ?? Dexie.maxKey, true, true)
         query.filter(doc => !doc.id.startsWith(localPrefix))
         if (limit !== undefined) query.limit(limit)
         const found = await track(query.toArray())
         return { rows: found.map(doc => resultRow(doc, include_docs)) }
      },

      close() {
         closing ??= Promise.allSettled(pending).then(() => database.close())
         return closing
      },
   }
}

function assertDocumentId(id) {
   if (typeof id !== 'string' || !id.length) throw storageError(400, 'Expected a non-empty document ID string')
}

function assertAcyclic(value, ancestors = new Set()) {
   if (!value || typeof value !== 'object') return
   if (ancestors.has(value)) throw storageError(400, 'Document contains a circular reference')
   ancestors.add(value)
   Object.values(value).forEach(child => assertAcyclic(child, ancestors))
   ancestors.delete(value)
}

function unwrap(doc) {
   return { ...doc.body, _id: doc.id, _rev: doc.revision }
}

function resultRow(doc, includeDoc) {
   const row = { id: doc.id, key: doc.id, value: { rev: doc.revision } }
   if (includeDoc) row.doc = unwrap(doc)
   return row
}

function storageError(status, message) {
   return Object.assign(new Error(message), { status })
}
