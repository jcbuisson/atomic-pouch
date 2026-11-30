import { defineSchema } from 'atomic-pouch'

export const schemaVersion = 1

export const schema = defineSchema({
   stables: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         name: { type: 'string', required: true },
      },
   },
   horses: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         name: { type: 'string', required: true },
         stable_id: {
            type: 'string',
            required: true,
            linkTo: { table: 'stables', onDelete: 'restrict' },
         },
      },
   },
})
