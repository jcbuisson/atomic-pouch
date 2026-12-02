import 'dotenv/config'
import express from 'express'
import { openServer } from 'atomic-pouch/server'
import { ConstraintError, readSnapshot, versionId } from '../src/transaction.js'
import { schema, schemaVersion } from './schema.js'

const url = process.env.COUCHDB_DATABASE_URL
if (!url) throw new Error('Set COUCHDB_DATABASE_URL to the CouchDB database URL')
const couchOrigin = new URL(url).origin

const auth = process.env.COUCHDB_USER
   ? { username: process.env.COUCHDB_USER, password: process.env.COUCHDB_PASSWORD }
   : undefined
const port = Number(process.env.PORT ?? 3000)

const couch = await openServer({ url, auth, schema, schemaVersion })

const app = express()
app.disable('x-powered-by')
app.use(express.json())

app.get('/api/status', async (_request, response) => {
   try {
      const info = await couch.database.info()
      response.json({ name: info.db_name, origin: couchOrigin, schemaVersion: couch.schemaVersion })
   } catch {
      response.status(503).json({ error: 'CouchDB is unavailable' })
   }
})

app.get('/api/commits', async (_request, response) => {
   const { commits } = await readSnapshot(couch.database)
   response.json(commits.map(({ _id, entries }) => ({ commitId: _id, entries })))
})

const submissions = new Map()

app.post('/api/commits', async (request, response) => {
   const { proposalId, entries } = request.body ?? {}
   if (!Array.isArray(entries) || !entries.length ||
       entries.some(entry => !entry || !Object.hasOwn(schema, entry.name)) ||
       !isProposalId(proposalId, entries[0])) {
      return response.status(400).json({ error: 'Invalid transaction proposal' })
   }

   if (!submissions.has(proposalId)) {
      submissions.set(proposalId, decide(proposalId, entries).finally(() => submissions.delete(proposalId)))
   }
   response.json(await submissions.get(proposalId))
})

function isProposalId(id, { name, row }) {
   if (typeof id !== 'string') return false
   if (/^version:[\da-f-]{36}:0$/i.test(id)) return true
   const attemptId = /:([\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12})$/i.exec(id)?.[1]
   return Boolean(attemptId && typeof name === 'string' && typeof row?._id === 'string' &&
      id === versionId(name, row._id, attemptId))
}

async function decide(proposalId, entries) {
   const decisionId = 'decision:' + proposalId
   try {
      const { reason } = await couch.database.get(decisionId)
      return { status: 'rejected', reason }
   } catch (error) {
      if (error.status !== 404) throw error
   }

   try {
      const { commitId } = await couch.transaction(async tx => {
         for (const { name, row } of entries) await tx.table(name).insert(row)
      }, { proposalId })
      return { status: 'accepted', commitId }
   } catch (error) {
      if (!(error instanceof ConstraintError || error instanceof TypeError)) throw error
      await couch.database.put({ _id: decisionId, reason: error.message })
      return { status: 'rejected', reason: error.message }
   }
}

const server = app.listen(port, '127.0.0.1')
server.on('listening', () => {
   console.log(`Atomic Pouch demo API at http://127.0.0.1:${server.address().port}/api/status`)
})
