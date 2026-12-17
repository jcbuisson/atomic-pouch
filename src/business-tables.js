import pg from 'pg'

const types = new Map([
   ['string', 'text'], ['date', 'text'], ['integer', 'bigint'],
   ['number', 'double precision'], ['boolean', 'boolean'],
])

function identifier(name) {
   if (!name || name.includes('\0') || Buffer.byteLength(name) > 63) {
      throw new TypeError(`Invalid PostgreSQL identifier: ${name}`)
   }
   return pg.escapeIdentifier(name)
}

export function businessTables(schema) {
   const tables = new Map()
   const selects = []
   for (const [name, definition] of Object.entries(schema)) {
      const table = identifier(name)
      const fields = new Set(['_id'])
      const columns = ['"_id" text NOT NULL']
      for (const [field, spec] of Object.entries(definition.fields ?? {})) {
         if (field === '_id') continue
         fields.add(field)
         columns.push(`${identifier(field)} ${types.get(spec.type) ?? 'json'}${spec.required ? ' NOT NULL' : ''}`)
      }
      columns.push('"_extra" json NOT NULL')
      tables.set(name, { table, fields, columns })
      selects.push(`SELECT ${pg.escapeLiteral(name)} AS name, row_to_json(t.*) AS data FROM ${table} AS t`)
   }

   async function insert(client, entries) {
      const groups = new Map()
      for (const { name, row } of entries) {
         const { fields } = tables.get(name)
         // Keep explicit nulls distinct from omitted optional fields.
         const extra = Object.fromEntries(Object.entries(row).filter(([key, value]) => !fields.has(key) || value === null))
         if (!groups.has(name)) groups.set(name, [])
         groups.get(name).push({ ...row, _extra: extra })
      }
      for (const [name, rows] of groups) {
         const { table } = tables.get(name)
         await client.query(`INSERT INTO ${table} SELECT * FROM json_populate_recordset(NULL::${table}, $1::json)`,
            [JSON.stringify(rows)])
      }
   }

   async function initialize(client) {
      for (const { table, columns } of tables.values()) {
         await client.query(`CREATE TABLE ${table} (${columns.join(', ')})`)
         // Arbitrarily long IDs cannot be indexed directly by a B-tree.
         await client.query(`CREATE UNIQUE INDEX ON ${table} (md5(_id))`)
      }
   }

   async function snapshot(client) {
      // One statement gives the watermark and every table the same MVCC snapshot.
      const source = selects.join(' UNION ALL ') || 'SELECT NULL::text AS name, NULL::json AS data WHERE false'
      const { rows } = await client.query(`
         SELECT watermark.sequence, items.*
         FROM (SELECT COALESCE(max(sequence), 0) AS sequence FROM atomic_pouch_commits) watermark
         LEFT JOIN (${source}) items ON true`)
      const entries = []
      for (const { name, data } of rows) {
         if (!data) continue
         const { _extra, ...row } = data
         for (const key of Object.keys(row)) if (row[key] === null) delete row[key]
         entries.push({ name, row: { ..._extra, ...row } })
      }
      return { sequence: rows[0].sequence, entries }
   }

   return { initialize, insert, snapshot }
}
