import pg from 'pg'
import { createHash, randomUUID } from 'node:crypto'
import { validateOptions } from './open.js'
import { canonicalJson, ConstraintError, rowKey, runTransaction, validateInsertions } from './transaction.js'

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
   let databaseId
   try {
      databaseId = await writeTransaction(pool, async client => {
         await client.query(`
            CREATE TABLE IF NOT EXISTS atomic_pouch_schema (
               singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
               version bigint NOT NULL
            );
            CREATE TABLE IF NOT EXISTS atomic_pouch_commits (
               sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
               proposal_id text,
               entries json,
               rejection text,
               CHECK ((entries IS NULL) <> (rejection IS NULL))
            );
         `)
         await client.query('ALTER TABLE atomic_pouch_schema ADD COLUMN IF NOT EXISTS database_id uuid')
         await client.query('ALTER TABLE atomic_pouch_commits ADD COLUMN IF NOT EXISTS proposal_hash text')
         await client.query('ALTER TABLE atomic_pouch_commits ADD COLUMN IF NOT EXISTS proposal_key bytea')
         await client.query(`
            UPDATE atomic_pouch_commits SET proposal_key = sha256(convert_to(proposal_id, 'UTF8'))
            WHERE proposal_id IS NOT NULL AND proposal_key IS NULL
         `)
         // Proposal IDs contain row IDs and can exceed PostgreSQL's B-tree entry limit.
         await client.query('CREATE UNIQUE INDEX IF NOT EXISTS atomic_pouch_proposal_key ON atomic_pouch_commits (proposal_key)')
         await client.query('ALTER TABLE atomic_pouch_commits DROP CONSTRAINT IF EXISTS atomic_pouch_commits_proposal_id_key')
         await client.query(
            'INSERT INTO atomic_pouch_schema (version, database_id) VALUES ($1, $2) ON CONFLICT DO NOTHING',
            [schemaVersion, randomUUID()],
         )
         await client.query('UPDATE atomic_pouch_schema SET database_id = $1 WHERE database_id IS NULL', [randomUUID()])
         const { rows: [{ version, database_id }] } = await client.query(
            'SELECT version, database_id FROM atomic_pouch_schema',
         )
         if (Number(version) !== schemaVersion) {
            throw new Error(`Database schema version is ${version}; expected ${schemaVersion}`)
         }
         return database_id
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
            return publish(client, [...pending.values()], log)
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
      databaseId,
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
         return rows.filter(({ entries }) => entries.length > 0)
            .map(({ sequence, entries }) => ({ commitId: commitIdFor(sequence), entries }))
      },
      async submit(proposalId, entries) {
         if (typeof proposalId !== 'string' || !proposalId || !Array.isArray(entries) || !entries.length) {
            throw new TypeError('Expected a proposal ID and at least one entry')
         }
         const proposalKey = createHash('sha256').update(proposalId).digest()
         const proposalHash = hashProposal(entries)
         const log = transactionLogger('proposal', { proposalId })
         log('received', { rowCount: entries?.length })
         try {
            const decision = await writeTransaction(pool, async client => {
               const { rows: [previous] } = await client.query(
                  `SELECT sequence, entries, rejection, proposal_hash FROM atomic_pouch_commits
                   WHERE proposal_key = $1 AND proposal_id = $2`,
                  [proposalKey, proposalId],
               )
               if (previous) {
                  const previousHash = previous.proposal_hash ?? (previous.entries && hashProposal(previous.entries))
                  if (previousHash && previousHash !== proposalHash) {
                     log('proposal_payload_conflict')
                     return { status: 'rejected', reason: 'Proposal ID is already bound to different entries.' }
                  }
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
                     for (const entry of entries) {
                        if (typeof entry?.name !== 'string' || !Object.hasOwn(schema, entry.name)) {
                           throw new TypeError('Unknown proposal table')
                        }
                        await tx.table(entry.name).insert(entry.row)
                     }
                  })
                  pending = result.pending
                  validateInsertions(schema, rows, pending)
                  log('validated', { rowCount: pending.size })
               } catch (error) {
                  if (!(error instanceof ConstraintError || error instanceof TypeError)) throw error
                  await client.query(
                     `INSERT INTO atomic_pouch_commits (proposal_id, proposal_key, rejection, proposal_hash)
                      VALUES ($1, $2, $3, $4)`,
                     [proposalId, proposalKey, error.message, proposalHash],
                  )
                  log('rejection_staged', errorFields(error))
                  return { status: 'rejected', reason: error.message }
               }

               const commitId = await publish(client, [...pending.values()], log, { proposalId, proposalKey, proposalHash })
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

function hashProposal(entries) {
   const payload = entries.map(entry => entry == null ? null : { name: entry.name, row: entry.row })
   return createHash('sha256').update(canonicalJson(payload)).digest('hex')
}

async function publish(client, entries, log, { proposalId = null, proposalKey = null, proposalHash = null } = {}) {
   const { rows: [{ sequence }] } = await client.query(
      `INSERT INTO atomic_pouch_commits (entries, proposal_id, proposal_key, proposal_hash)
       VALUES ($1, $2, $3, $4) RETURNING sequence`,
      [JSON.stringify(entries), proposalId, proposalKey, proposalHash],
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
