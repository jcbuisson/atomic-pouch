import { createTransaction } from './transaction.js'

export async function openDatabase(database, schema, schemaVersion, metadataId) {
   try {
      await database.info()

      let metadata
      try {
         metadata = await database.get(metadataId)
      } catch (error) {
         if (error.status !== 404) throw error

         metadata = { _id: metadataId, schemaVersion }
         try {
         await database.put(metadata)
         } catch (error) {
         if (error.status !== 409) throw error
         metadata = await database.get(metadataId)
         }
      }

      if (metadata.schemaVersion !== schemaVersion) {
         throw new Error(
         `Database schema version is ${metadata.schemaVersion}; expected ${schemaVersion}`,
         )
      }

      return { database, schema, schemaVersion, transaction: createTransaction(database, schema) }
   } catch (error) {
      await database.close().catch(() => {})
      throw error
   }
}

export function validateOptions(schema, schemaVersion) {
   if (!schema || typeof schema !== 'object' || Array.isArray(schema)) {
      throw new TypeError('A schema is required')
   }
   if (!Number.isSafeInteger(schemaVersion) || schemaVersion < 1) {
      throw new TypeError('schemaVersion must be a positive integer')
   }
}
