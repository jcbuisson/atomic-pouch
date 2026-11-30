import PouchDB from 'pouchdb-browser'
import { openDatabase, validateOptions } from './open.js'

export async function openClient({ name, schema, schemaVersion = 1 }) {
   validateOptions(schema, schemaVersion)
   if (typeof name !== 'string' || !name.trim() || /^https?:\/\//i.test(name)) {
      throw new TypeError('A local PouchDB name is required')
   }

   const database = new PouchDB(name)
   return openDatabase(database, schema, schemaVersion, '_local/atomic-pouch-schema')
}
