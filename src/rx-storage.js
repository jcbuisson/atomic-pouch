import { createRxDatabase } from 'rxdb/plugins/core'
import { getRxStorageDexie } from 'rxdb/plugins/storage-dexie'

const localPrefix = '_local/'
export const clientSchemaId = localPrefix + 'atomic-pouch-schema'

const databases = new Map()
const documentSchema = {
   version: 0,
   type: 'object',
   primaryKey: 'id',
   properties: {
      id: { type: 'string', maxLength: 4096 },
      body: { type: 'object' },
   },
   required: ['id', 'body'],
}

export async function openRxStorage(name) {
   let entry = databases.get(name)
   if (entry?.closing) {
      await entry.closing
      return openRxStorage(name)
   }
   if (!entry) {
      entry = { opening: createStorage(name), handles: 0 }
      databases.set(name, entry)
   }

   entry.handles++
   let rxdb
   try {
      rxdb = await entry.opening
   } catch (error) {
      if (databases.get(name) === entry) databases.delete(name)
      throw error
   }
   const { documents } = rxdb
   let closed = false
   let closing

   function assertOpen() {
      if (closed) throw storageError(412, 'Database handle is closed')
   }

   return {
      async info() {
         assertOpen()
         return { db_name: name }
      },
      async get(id) {
         assertOpen()
         assertDocumentId(id)
         const doc = await documents.findOne(id).exec()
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
            let doc
            if (_rev === undefined) {
               doc = await documents.insert({ id, body })
            } else {
               const current = await documents.findOne(id).exec()
               if (!current || current.revision !== _rev) throw storageError(409, 'Document update conflict')
               doc = await current.patch({ body })
            }
            return { ok: true, id, rev: doc.revision }
         } catch (error) {
            if (error?.name === 'DataCloneError') throw storageError(400, 'Document contains values that cannot be stored')
            if (error?.code === 'CONFLICT') throw storageError(409, 'Document update conflict')
            throw error
         }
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
            const found = visible.length ? await documents.findByIds(visible).exec() : new Map()
            return { rows: requested.map(key => {
               const doc = found.get(key)
               return doc ? resultRow(doc, include_docs) : { key, error: 'not_found' }
            }) }
         }

         if ((startkey !== undefined && typeof startkey !== 'string') ||
             (endkey !== undefined && typeof endkey !== 'string')) {
            throw storageError(400, 'Expected startkey and endkey to be strings')
         }
         const id = {}
         if (startkey !== undefined) id.$gte = startkey
         if (endkey !== undefined) id.$lte = endkey
         const found = await documents.find({
            selector: {
               ...(startkey !== undefined || endkey !== undefined ? { id } : {}),
               // '0' immediately follows '/' in document ID order.
               $or: [{ id: { $lt: localPrefix } }, { id: { $gte: '_local0' } }],
            },
            sort: [{ id: 'asc' }],
            ...(limit === undefined ? {} : { limit }),
         }).exec()
         return { rows: found.map(doc => resultRow(doc, include_docs)) }
      },
      async close() {
         if (!closed) {
            closed = true
            if (--entry.handles === 0) {
               closing = rxdb.close().finally(() => databases.delete(name))
               entry.closing = closing
            }
         }
         await closing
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

async function createStorage(name) {
   const bytes = new TextEncoder().encode(JSON.stringify(name))
   const hash = new Uint8Array(await globalThis.crypto.subtle.digest('SHA-256', bytes))
   const key = Array.from(hash, byte => byte.toString(16).padStart(2, '0')).join('')
   const rxdb = await createRxDatabase({ name: 'atomic-pouch-' + key, storage: getRxStorageDexie() })
   try {
      await rxdb.addCollections({ documents: { schema: documentSchema } })
      return rxdb
   } catch (error) {
      await rxdb.close().catch(() => {})
      throw error
   }
}

function unwrap(doc) {
   return { ...doc.toMutableJSON().body, _id: doc.id, _rev: doc.revision }
}

function resultRow(doc, includeDoc) {
   const row = { id: doc.id, key: doc.id, value: { rev: doc.revision } }
   if (includeDoc) row.doc = unwrap(doc)
   return row
}

function storageError(status, message) {
   return Object.assign(new Error(message), { status })
}
