import pg from 'pg'
import { randomUUID } from 'node:crypto'
import { validateOptions } from './open.js'
import { ConstraintError, rowKey, runTransaction, validateInsertions } from './transaction.js'

const { Pool } = pg
export const commitChannel = 'atomic_pouch_commits'

export async function openServer({ url, schema, schemaVersion = 1 }) {
   validateOptions(schema, schemaVersion)
   const endpoint = new URL(url)
   if (!['postgres:', 'postgresql:'].includes(endpoint.protocol) || endpoint.pathname.length < 2) {
      throw new TypeError('A PostgreSQL database URL is required')
   }

   const pool = new Pool({ connectionString: url })
   pool.on('error', error => console.error('PostgreSQL connection error:', error.message))
   try {
      await writeTransaction(pool, async client => {
         await client.query(`
            CREATE TABLE IF NOT EXISTS atomic_pouch_schema (
               singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
               version bigint NOT NULL
            );
            CREATE TABLE IF NOT EXISTS atomic_pouch_commits (
               sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
               proposal_id text UNIQUE,
               entries json,
               rejection text,
               CHECK ((entries IS NULL) <> (rejection IS NULL))
            );
         `)
         await client.query(
            'INSERT INTO atomic_pouch_schema (version) VALUES ($1) ON CONFLICT DO NOTHING',
            [schemaVersion],
         )
         const { rows: [{ version }] } = await client.query('SELECT version FROM atomic_pouch_schema')
         if (Number(version) !== schemaVersion) {
            throw new Error(`Database schema version is ${version}; expected ${schemaVersion}`)
         }
      })
   } catch (error) {
      await pool.end()
      throw error
   }

   async function transaction(callback) {
      const log = transactionLogger('direct')
      log('started')
      try {
         const initial = await readRows(pool)
         log('snapshot_loaded', { rowCount: initial.size })
         const { pending, value } = await runTransaction(initial, schema, callback)
         log('callback_completed', { rowCount: pending.size })
         if (!pending.size) {
            log('completed_read_only')
            return { commitId: null, value }
         }

         const commitId = await writeTransaction(pool, async client => {
            log('validation_started')
            validateInsertions(schema, await readRows(client), pending)
            log('validated')
            return publish(client, [...pending.values()], null, log)
         }, log)
         log('completed', { commitId })
         return { commitId, value }
      } catch (error) {
         log('failed', errorFields(error))
         throw error
      }
   }

   return {
      database: { close: () => pool.end() },
      schema,
      schemaVersion,
      transaction,
      async get(tableName, entityId) {
         const { value } = await transaction(tx => tx.table(tableName).get(entityId))
         return value
      },
      async info() {
         const { rows: [info] } = await pool.query('SELECT current_database() AS name')
         return info
      },
      async commits() {
         const { rows } = await acceptedCommits(pool)
         return rows.map(({ sequence, entries }) => ({ commitId: commitIdFor(sequence), entries }))
      },
      async submit(proposalId, entries) {
         const log = transactionLogger('proposal', { proposalId })
         log('received', { rowCount: entries?.length })
         try {
            const decision = await writeTransaction(pool, async client => {
               const { rows: [previous] } = await client.query(
                  'SELECT sequence, rejection FROM atomic_pouch_commits WHERE proposal_id = $1',
                  [proposalId],
               )
               if (previous) {
                  log('decision_replayed')
                  return previous.rejection === null
                     ? { status: 'accepted', commitId: commitIdFor(previous.sequence) }
                     : { status: 'rejected', reason: previous.rejection }
               }

               const rows = await readRows(client)
               log('validation_started', { snapshotRowCount: rows.size })
               let pending
               try {
                  const result = await runTransaction(rows, schema, async tx => {
                     for (const { name, row } of entries) await tx.table(name).insert(row)
                  })
                  pending = result.pending
                  validateInsertions(schema, rows, pending)
                  log('validated', { rowCount: pending.size })
               } catch (error) {
                  if (!(error instanceof ConstraintError || error instanceof TypeError)) throw error
                  await client.query(
                     'INSERT INTO atomic_pouch_commits (proposal_id, rejection) VALUES ($1, $2)',
                     [proposalId, error.message],
                  )
                  log('rejection_staged', errorFields(error))
                  return { status: 'rejected', reason: error.message }
               }

               const commitId = await publish(client, [...pending.values()], proposalId, log)
               return { status: 'accepted', commitId }
            }, log)
            log(decision.status, { commitId: decision.commitId })
            return decision
         } catch (error) {
            log('failed', errorFields(error))
            throw error
         }
      },
   }
}

function acceptedCommits(client) {
   return client.query('SELECT sequence, entries FROM atomic_pouch_commits WHERE entries IS NOT NULL ORDER BY sequence')
}

async function readRows(client) {
   const { rows: commits } = await acceptedCommits(client)
   const rows = new Map()
   for (const { entries } of commits) {
      for (const entry of entries) rows.set(rowKey(entry.name, entry.row._id), entry)
   }
   return rows
}

function commitIdFor(sequence) {
   return 'commit:pg-' + sequence
}

function transactionLogger(kind, context) {
   const operationId = randomUUID()
   return (event, fields) => {
      console.log(JSON.stringify({ component: 'atomic-pouch', kind, operationId, ...context, event, ...fields }))
   }
}

function errorFields(error) {
   return { errorType: error?.name, errorCode: error?.code }
}

async function publish(client, entries, proposalId, log) {
   const { rows: [{ sequence }] } = await client.query(
      'INSERT INTO atomic_pouch_commits (entries, proposal_id) VALUES ($1, $2) RETURNING sequence',
      [JSON.stringify(entries), proposalId],
   )
   const commitId = commitIdFor(sequence)
   log('commit_staged', { commitId, rowCount: entries.length })
   await client.query('SELECT pg_notify($1, $2)', [commitChannel, String(sequence)])
   log('notification_queued', { commitId })
   return commitId
}

async function writeTransaction(pool, callback, log) {
   const client = await pool.connect()
   let discard = false
   try {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED')
      log?.('sql_started')
      // Serialize validation and publication across Express processes.
      log?.('waiting_for_write_lock')
      await client.query('SELECT pg_advisory_xact_lock(183120411, 1)')
      log?.('write_lock_acquired')
      const result = await callback(client)
      await client.query('COMMIT')
      log?.('sql_committed')
      return result
   } catch (error) {
      try {
         await client.query('ROLLBACK')
         log?.('sql_rolled_back')
      } catch (rollbackError) {
         discard = true
         log?.('rollback_failed', errorFields(rollbackError))
      }
      throw error
   } finally {
      client.release(discard)
   }
}
