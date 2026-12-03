import { openDatabase, validateOptions } from './open.js'
import { clientSchemaId, openRxStorage } from './rx-storage.js'

export async function openClient({ name, schema, schemaVersion = 1 }) {
   validateOptions(schema, schemaVersion)
   if (typeof name !== 'string' || !name.trim() || /^https?:\/\//i.test(name)) {
      throw new TypeError('A local RxDB name is required')
   }

   const database = await openRxStorage(name)
   return openDatabase(database, schema, schemaVersion, clientSchemaId)
}
