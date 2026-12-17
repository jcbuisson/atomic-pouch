import 'dotenv/config'
import express from 'express'
import pg from 'pg'
import { commitChannel, openServer } from 'atomic-pouch/server'
import { versionId } from '../src/transaction.js'
import { schema, schemaVersion } from './schema.js'

const url = process.env.DATABASE_URL
if (!url) throw new Error('Set DATABASE_URL to the PostgreSQL database URL')
const location = new URL(url).host
const port = Number(process.env.PORT ?? 3000)
const postgres = await openServer({ url, schema, schemaVersion })

const app = express()
app.disable('x-powered-by')
app.use(['/api/commits', '/api/snapshot'], (request, response, next) => {
   response.set('X-Atomic-Pouch-Database', postgres.databaseId)
   const expected = request.get('X-Atomic-Pouch-Database')
   if (expected && expected !== postgres.databaseId) {
      return response.status(409).json({ error: 'The PostgreSQL database has changed' })
   }
   next()
})
app.use(express.json())

app.get('/api/status', async (_request, response) => {
   try {
      const { name } = await postgres.info()
      response.json({ name, location, schemaVersion: postgres.schemaVersion })
   } catch {
      response.status(503).json({ error: 'PostgreSQL is unavailable' })
   }
})

app.get('/api/snapshot', async (_request, response) => {
   response.json(await postgres.snapshot())
})

function isValidSequence(value) {
   return typeof value === 'string'
      && /^(0|[1-9]\d{0,18})$/.test(value)
      && BigInt(value) <= 9223372036854775807n
}

app.get('/api/commits', async (request, response) => {
   const { since = '0' } = request.query
   if (!isValidSequence(since)) {
      return response.status(400).json({ error: 'Invalid sequence' })
   }
   response.json(await postgres.commits(since))
})

const subscribers = new Set()

app.get('/api/events', (_request, response) => {
   response.set({
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'X-Accel-Buffering': 'no',
   })
   response.flushHeaders()
   subscribers.add(response)
   const keepAlive = setInterval(() => response.write(': keep-alive\n\n'), 20000)
   response.on('close', () => {
      clearInterval(keepAlive)
      subscribers.delete(response)
   })
})

function announceCommits() {
   for (const response of subscribers) response.write('event: commits\ndata: changed\n\n')
}

async function listenForCommits() {
   const client = new pg.Client({ connectionString: url })
   client.on('notification', announceCommits)
   client.on('error', () => { void client.end() })
   try {
      await client.connect()
      await client.query('LISTEN ' + commitChannel)
      client.once('end', reconnect)
      announceCommits()
   } catch (error) {
      console.error('PostgreSQL notification connection:', error.message)
      await client.end().catch(() => {})
      reconnect()
   }
}

function reconnect() {
   setTimeout(listenForCommits, 1000)
}

app.post('/api/commits', async (request, response) => {
   const { proposalId, entries } = request.body ?? {}
   if (!Array.isArray(entries) || !entries.length ||
       entries.some(entry => typeof entry?.name !== 'string' || !Object.hasOwn(schema, entry.name)) ||
       !isProposalId(proposalId, entries[0])) {
      return response.status(400).json({ error: 'Invalid transaction proposal' })
   }

   response.json(await postgres.submit(proposalId, entries))
})

function isProposalId(id, { name, row }) {
   if (typeof id !== 'string') return false
   const attemptId = /:([\da-f]{8}(?:-[\da-f]{4}){3}-[\da-f]{12})$/i.exec(id)?.[1]
   return Boolean(attemptId && typeof name === 'string' && typeof row?._id === 'string' &&
      id === versionId(name, row._id, attemptId))
}

const server = app.listen(port, '127.0.0.1')
server.on('listening', () => {
   console.log(`Atomic Pouch demo API at http://127.0.0.1:${server.address().port}/api/status`)
})

void listenForCommits()
