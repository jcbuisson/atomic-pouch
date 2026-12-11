import { openDatabase, validateOptions } from './open.js'
import { clientSchemaId, openDexieStorage } from './dexie-storage.js'

export async function openClient({ name, schema, schemaVersion = 1 }) {
   validateOptions(schema, schemaVersion)
   if (typeof name !== 'string' || !name.trim() || /^https?:\/\//i.test(name)) {
      throw new TypeError('A local database name is required')
   }

   const database = await openDexieStorage(name)
   return openDatabase(database, schema, schemaVersion, clientSchemaId)
}
