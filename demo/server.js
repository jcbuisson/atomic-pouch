import 'dotenv/config'
import express from 'express'
import { openServer } from 'atomic-pouch/server'
import { schema, schemaVersion } from './schema.js'

const url = process.env.COUCHDB_DATABASE_URL
if (!url) throw new Error('Set COUCHDB_DATABASE_URL to the CouchDB database URL')

const auth = process.env.COUCHDB_USER
   ? { username: process.env.COUCHDB_USER, password: process.env.COUCHDB_PASSWORD }
   : undefined
const port = Number(process.env.PORT ?? 3000)

const couch = await openServer({ url, auth, schema, schemaVersion })

const app = express()
app.disable('x-powered-by')

app.get('/api/status', async (_request, response) => {
   try {
      const info = await couch.database.info()
      response.json({ name: info.db_name, schemaVersion: couch.schemaVersion })
   } catch {
      response.status(503).json({ error: 'CouchDB is unavailable' })
   }
})

const server = app.listen(port, '127.0.0.1')
server.on('listening', () => {
   console.log(`Atomic Pouch demo API at http://127.0.0.1:${server.address().port}/api/status`)
})
