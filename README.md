# ATOMIC-SYNC

atomic-pouch est une librairie qui permet de simplifier la construction d’applications local-first avec base de données centralisée,
en fournissant aux clients une API analogue à celle d'un ORM relationnel et transactionnel.
Elle permet de lire et d’insérer des lignes dans des transactions atomiques, avec validation des contraintes d’unicité et des références entre tables.

Elle utilise PostgreSQL comme moteur de stockage sur le serveur, et Dexie / IndexedDB sur les clients web.
Il n'y a qu'une seule base PostgreSQL pour une application donnée.
Le client et le serveur synchronisent les transactions dans les deux sens.

Le serveur enregistre les lignes de chaque commit ensemble dans PostgreSQL. Le client stocke les versions de lignes dans IndexedDB.

atomic-pouch fournit une API JavaScript qui permet les opérations suivantes.
- de définir les tables manipulées, leurs relations et leurs contraintes
- de garantir leur cohérence relationnelle
- de fournir une persistance locale
- de fournir une synchronisation bidirectionnelle avec la base PostgreSQL centrale
- de conserver les propositions rejetées et leurs motifs pour permettre leur récupération

Le filtrage par permissions, les requêtes avec jointures et les suppressions en cascade ne sont pas implémentés.
Atomic Pouch utilise une forme simplifiée de MVCC (Multi-Version Concurrency Control).

Les exemples de la documentation font référence à un projet de gestion d'écuries, avec les tables:
- "users": un utilisateur, avec un attribut 'role' ('salesman' ou 'admin')
- "stables": une écurie, associée à un utilisateur
- "horses": un cheval, associé à une écurie
- "examinations": une visite d'écurie à une certaine date
- "horseExamination": l'examen d'un cheval lors d'une visite


JCB
- Plugin ExpressX : le backend surveille CouchDB '_changes' et envoie des événements aux clients concernés
- Conserver uniquement les commits des 30 derniers jours.
- Obliger les clients trop anciens à télécharger un nouveau snapshot, en préservant leurs transactions locales en attente.
- attention : les tables métier ne doivent pas être modifiées directement, les utiliser en lecture seule


# Schema definition

The same JavaScript schema module is imported by the browser and the backend.
To open the databases with the stable-management schema below:

```js
// Browser
import { openClient } from 'atomic-pouch/client'
import { schema } from './schema.js'

const client = await openClient({ name: 'stables', schema, schemaVersion: 1 })
```

```js
// Node.js backend
import { openServer } from 'atomic-pouch/server'
import { schema } from './schema.js'

const server = await openServer({
  url: process.env.DATABASE_URL,
  schema,
  schemaVersion: 1,
})
```

Both openers return `{ database, schema, schemaVersion, transaction, get }`.
Call `database.close()` to release the handle. The server handle also exposes
`databaseId`, `info()`, `snapshot()`, `commits(since)`, and `submit(proposalId, entries)` for
building a sync transport.

The client records the version in `_local/atomic-pouch-schema`, and the server
records it in the `atomic_pouch_schema` table. The openers initialize a missing marker and
reject version mismatches. Both handles support `transaction` with `get` and
`insert`.

The Dexie adapter opens a persistent IndexedDB database for the supplied client
name. The demo initializes an empty client from a PostgreSQL snapshot.

## Business tables and snapshots

On first open, the server creates one table per schema definition in the
current PostgreSQL schema, for example `stables` and `horses`. Use a dedicated
schema with those names available.

Declared fields use SQL columns. Dates retain their original text, and
structured values use JSON. The `_extra` JSON column preserves undeclared
fields and distinguishes explicit nulls from omitted values. The server
validates references and uniqueness. Write through `transaction()` or
`submit()` so business rows and the journal are committed together.
Direct SQL writes bypass synchronization.

`server.snapshot()` reads all tables and the journal watermark in one SQL
statement. It returns `{ databaseId, sequence, entries }`, where `sequence`
is a decimal string to preserve bigint precision. The demo exposes this
through `GET /api/snapshot`. Dexie installs the rows, a single marker for
a nonempty snapshot, and the cursor atomically. It then requests
`GET /api/commits?since=…` to catch concurrent writes. Later syncs resume
after the last successfully imported sequence. Clients with pending offline
commits before their first sync reconcile the full history once. The journal is retained.

Set `ATOMIC_POUCH_TEST_URL` to a PostgreSQL database URL when running
`npm test` to include integration tests in a temporary schema.

Examples of schema definitions follow.

```js
import { defineSchema } from 'atomic-pouch'

export const schema = defineSchema({
   users: {
      fields: {
         _id: { type: 'string' },
         role: { enum: ['salesman', 'admin'], required: true },
      },
   },

   stables: {
      fields: {
         _id: { type: 'string' },
         user_id: { type: 'string', required: true,         linkTo: { table: 'users' } },
      },
   },

   horses: {
      fields: {
         _id: { type: 'string' },
         stable_id: { type: 'string', required: true,        linkTo: { table: 'stables' } },
      },
   },

   examinations: {
      fields: {
         _id: { type: 'string' },
         stable_id: { type: 'string', required: true,       linkTo: { table: 'stables' } },
         date: { type: 'date', required: true },
      },
   },

   horseExamination: {
      fields: {
         _id: { type: 'string' },
         horse_id: { type: 'string', required: true,        linkTo: { table: 'horses' } },
         examination_id: { type: 'string', required: true,   linkTo: { table: 'examinations' } },
      },
      unique: [['horse_id', 'examination_id']],
   },
})
```

```js
import { defineSchema } from 'atomic-pouch'

export const schema = defineSchema({
   user: {
      fields: {
         _id: { type: 'string' },
         firstname: { type: 'string', required: false },
         lastname: { type: 'string', required: false },
         email: { type: 'string', required: false, unique: true },
      }
   },

   group: {
      fields: {
         _id: { type: 'string' },
         name: { type: 'string', required: false, unique: true },
      }
   },

   // many-to-many relation between `user` and `group` is explicitly defined in a separate table
   user_group_relation: {
      fields: {
         _id: { type: 'string' },
         user_id: { type: 'string', required: true,        linkTo: { table: 'user' } },
         group_id: { type: 'string', required: true,       linkTo: { table: 'group' } },
      },
      unique: [['user_id', 'group_id']],
   },
})
```

Every row uses a non-empty string `_id` as its primary key. The `linkTo.table`
setting validates references during inserts. Field-level `unique: true` and
table-level `unique` arrays define single-field and composite uniqueness
constraints. Missing or null values are skipped for uniqueness checks.

# Access API

## Standalone calls

Use `db.get(tableName, entityId)` for a standalone read on either a client or
a server handle. Pass the schema's table name and the row's original `_id`.
The method returns the row directly, or `null` if it is absent from the
current snapshot.

```js
const horse = await client.get('horses', 'horse-42')
```

## Transactions

Use `db.transaction(async tx => …)` to read and insert rows in one
transaction. The following methods are available on `tx.table(name)`.

| Method | Behavior |
|---|---|
| `get(id)` | Returns the row by primary key, or `null` if it is absent from the transaction's view. |
| `insert(row)` | Inserts and returns the row. Supply an `_id` that is unused in the table. |

The planned transaction methods are `find({ where, orderBy, limit })`,
`update(id, changes)`, and `delete(id)`.

This transaction uses the demo schema to insert a stable and a horse, then
reads the horse from within the same transaction.

```js
const { commitId, value: horse } = await client.transaction(async tx => {
   await tx.table('stables').insert({ _id: 'stable-17', name: 'North Stable' })
   await tx.table('horses').insert({
      _id: 'horse-42',
      name: 'Mistral',
      stable_id: 'stable-17',
   })
   return tx.table('horses').get('horse-42')
})
```

An insert is immediately visible to later reads in the callback. Commit
validation checks foreign keys and uniqueness against the transaction's
final state. If the callback throws or validation fails, none of its inserts
become visible outside the callback.

Reads use a snapshot taken before the callback starts. A transaction with no
inserts returns `{ commitId: null, value }`. Writers validate inserts against
the latest committed state. Browser writers compete to create the next commit
marker and revalidate after a conflict. Staged versions become visible together
once their commit marker and every valid referenced version are present.
The backend serializes write validation and publication in PostgreSQL.

Local commit and server acceptance are two distinct states.
A locally committed transaction is immediately visible on that device and stays
pending until the client records a sync decision. A recorded rejection removes
the transaction’s effects from the active view as a unit and retains the original
changes and reason. A recorded acceptance switches the active view to the
imported server commit.

1. The client commits locally and submits the transaction to the backend with a stable proposal ID.
2. The backend serializes validation and publication in PostgreSQL so two proposals cannot claim the same unique key.
3. PostgreSQL saves all accepted rows together in a single `atomic_pouch_commits` record. Rejections are recorded under the proposal ID, so a retry receives the same decision. The browser imports the accepted rows together into its IndexedDB snapshot.

That makes sync bidirectional at the application level. Clients send proposals upstream, and the backend sends accepted changes and commit decisions downstream. The backend is the sole publisher of authoritative commits.

Applications can import `createSync` from `atomic-pouch/sync` and pass their
client's `database` plus transport functions.

- Optional `fetchSnapshot()` returns the result of `server.snapshot()` and
  enables incremental synchronization on Dexie. If omitted, every
  synchronization downloads the server’s entire commit history, including
  previously synchronized commits.
- `fetchHistory(expectedId, since)` returns `{ databaseId, commits }`. Each commit
  has a `commitId` and `entries`. Return `server.commits(since)` in
  sequence order. Both arguments can be undefined on initial contact.
- `submitProposal(expectedId, { proposalId, entries })` returns
  `{ databaseId, decision }`. A decision has `status: 'accepted'` with a
  `commitId`, or `status: 'rejected'` with a `reason`.

Call the function returned by `createSync` to trigger synchronization. The
engine coalesces overlapping triggers and retries failures. Optional
`onSynced()`, `onRetry(error, delayMs)`, and `onRejection(localCommitId, reason)`
callbacks let the caller report progress. The demo supplies the HTTP transport
and triggers sync from browser events.


## Detailed example

This example inserts a stable and a horse in the same browser transaction.
The horse references the stable created in that transaction. Assume the
browser assigns local transaction ID `tx-0000000000000001` and PostgreSQL
assigns sequence `3`. These numbers come from separate sequences.

### 1. The browser commits locally

```js
await client.transaction(async tx => {
   await tx.table('stables').insert({ _id: 'stable_A', name: 'Stable A' })
   await tx.table('horses').insert({
      _id: 'horse_A',
      name: 'Mistral',
      stable_id: 'stable_A',
   })
})
```

The browser validates the rows, writes two version documents to IndexedDB,
then writes one commit marker. The UUID in each version ID identifies the
write attempt. The `_rev` values shown throughout are illustrative labels
for the revision tokens generated by the storage adapter.

```js
{
  _id: 'version:stables:stable_A:f60d6a82-749b-4363-b222-1a6e6805978d',
  _rev: '<local stable revision>',
  tableName: 'stables',
  entityId: 'stable_A',
  transactionId: 'tx-0000000000000001',
  name: 'Stable A'
}
{
  _id: 'version:horses:horse_A:f60d6a82-749b-4363-b222-1a6e6805978d',
  _rev: '<local horse revision>',
  tableName: 'horses',
  entityId: 'horse_A',
  transactionId: 'tx-0000000000000001',
  name: 'Mistral',
  stable_id: 'stable_A'
}
{
  _id: 'commit:tx-0000000000000001',
  _rev: '<initial local marker revision>',
  documents: [
    'version:stables:stable_A:f60d6a82-749b-4363-b222-1a6e6805978d',
    'version:horses:horse_A:f60d6a82-749b-4363-b222-1a6e6805978d'
  ]
}
```

A commit marker is a document that points to the transaction's row versions.
The snapshot reader exposes both rows together once the marker and all its
referenced versions are present and valid. This happens locally, even while
the browser is offline.

### 2. The browser sends the proposal

The demo posts the following body to `/api/commits`. It uses the first local
version ID as the proposal ID, so a retry can identify the same proposal.
The entries carry the original row IDs and application fields.

```json
{
  "proposalId": "version:stables:stable_A:f60d6a82-749b-4363-b222-1a6e6805978d",
  "entries": [
    { "name": "stables", "row": { "_id": "stable_A", "name": "Stable A" } },
    { "name": "horses", "row": { "_id": "horse_A", "name": "Mistral", "stable_id": "stable_A" } }
  ]
}
```

### 3. PostgreSQL records acceptance

The backend validates the proposal against the accepted state while holding
its write lock. On acceptance, it stores **one row** in
`atomic_pouch_commits` for the whole transaction.

| Column | Stored value |
|---|---|
| `sequence` | `3` |
| `proposal_id` | `version:stables:stable_A:f60d6a82-749b-4363-b222-1a6e6805978d` |
| `entries` | The two JSON entries from the proposal above, stored together in one array. |
| `rejection` | SQL `NULL` |
| `proposal_key` | Binary SHA-256 digest of `proposal_id`. |
| `proposal_hash` | Hex SHA-256 digest of the canonicalized proposal entries. |

The server builds the API ID `commit:pg-3` from the stored sequence. You can
see the same ID alongside the persisted columns with this query.

```sql
SELECT 'commit:pg-' || sequence AS commit_id,
       sequence, proposal_id, entries, rejection, proposal_key, proposal_hash
FROM atomic_pouch_commits
WHERE sequence = 3;
```

The POST returns `{"status":"accepted","commitId":"commit:pg-3"}`.
PostgreSQL stores the sequence and the JSON array in
the commit log. The demo schema's `stables` and `horses` are logical tables
represented by entries in that log.

### 4. The browser imports the accepted commit

The browser fetches the accepted history from `GET /api/commits`. It finds
the record with `commitId: 'commit:pg-3'` and the same two `entries`.
It stores both imported versions, then publishes
`commit:remote-pg-3` as their commit marker.

```js
{
  _id: 'version:stables:stable_A:remote-pg-3',
  _rev: '<imported stable revision>',
  tableName: 'stables',
  entityId: 'stable_A',
  transactionId: 'remote-pg-3',
  name: 'Stable A'
}
{
  _id: 'version:horses:horse_A:remote-pg-3',
  _rev: '<imported horse revision>',
  tableName: 'horses',
  entityId: 'horse_A',
  transactionId: 'remote-pg-3',
  name: 'Mistral',
  stable_id: 'stable_A'
}
{
  _id: 'commit:remote-pg-3',
  _rev: '<imported marker revision>',
  documents: [
    'version:stables:stable_A:remote-pg-3',
    'version:horses:horse_A:remote-pg-3'
  ]
}
```

### 5. The browser records the decision

After matching the imported rows to the proposal, sync updates the existing
local marker. It retains the two original version documents for inspection.
Application reads now use the imported commit for these rows.

```js
{
  _id: 'commit:tx-0000000000000001',
  _rev: '<updated local marker revision>',
  documents: [
    'version:stables:stable_A:f60d6a82-749b-4363-b222-1a6e6805978d',
    'version:horses:horse_A:f60d6a82-749b-4363-b222-1a6e6805978d'
  ],
  decision: { status: 'accepted', commitId: 'commit:pg-3' }
}
```

The originating browser now has **six transaction documents** in IndexedDB
and PostgreSQL has **one transaction row**. A second browser that syncs this
commit records only the three imported documents for it. In the demo's
**Local documents** inspector, search for `commit:tx-0000000000000001`
to see the original proposal's decision or `commit:remote-pg-3` to see the
imported version IDs.


## Initialization metadata

Initialization metadata is recorded once per database. For schema version
`1` and an illustrative server database ID of
`00000000-0000-4000-8000-000000000001`, PostgreSQL's `atomic_pouch_schema`
row has `singleton = true`, `version = 1`, and that UUID in `database_id`.
The browser records these two additional IndexedDB documents when it opens
the local database and first binds it to the server.

```js
{
  _id: '_local/atomic-pouch-schema',
  _rev: '<schema metadata revision>',
  schemaVersion: 1
}
{
  _id: '_local/atomic-pouch-sync',
  _rev: '<sync metadata revision>',
  databaseId: '00000000-0000-4000-8000-000000000001',
  lastSequence: '3'
}
```

If PostgreSQL rejects the proposal during validation, it records a row with
`entries = NULL` and the reason in `rejection`. It returns
`{ status: 'rejected', reason }`. The browser saves that decision on the
existing local marker, keeps the two staged versions, and removes both
rows from the active view. There are no imported documents for the rejected
proposal.


## Runnable demo

Install dependencies and start the frontend with Node.js 20.19+ or 22.12+.

```sh
npm install
npx vite
```

You can run `npx vite` from the project root or from `demo/`.

Open the URL Vite prints and use **Browser transactions**.

Choose an operation on each line and click **Run transaction**. The stable
operation runs first, so a horse insert can use a stable created in the same
transaction. The horse uses the **Stable ID** from the stable line.

| Stable operation | Horse operation | Result |
|---|---|---|
| Insert | Insert | Create a stable and a horse in one commit. |
| Get | Insert | Read an existing stable and create a horse linked to it. A missing stable prevents the insert. |
| Get | Skip | Read a stable by ID. |
| Skip | Get | Read a horse by ID. |

For example, enter `stable-17` and **North Stable** on the stable line,
then `horse-42` and **Mistral** on the horse line. Select **Insert** on both
lines to create them together. The result shows both rows and one commit ID.
Read-only transactions return a null commit ID.

Use **Local documents** to inspect raw local documents. Type the first
characters of an ID to see up to 30 matching suggestions, or paste the exact
`_id`. Look up the commit ID returned by **Run transaction**, then look up any ID in
that commit's `documents` array to view the corresponding row version.

To enable replication, create a PostgreSQL database and start the Express
API from the project root in a second terminal. The configured database user
needs permission to create and maintain the Atomic Pouch tables and indexes.

```sh
createdb atomic_pouch_demo
DATABASE_URL=postgresql://localhost/atomic_pouch_demo
npm run demo
```

You can set `DATABASE_URL` and `PORT` in the root `.env`. Vite proxies
`/api` to Express on port 3000 by default.

The browser submits local commits to Express and listens for commit events.
PostgreSQL sends a notification after a transaction commits, and Express
forwards it to connected browsers. Each browser catches up when it connects
or reconnects. Offline inserts stay in IndexedDB and are retried automatically.
Rejected inserts leave the active view, with the original proposal and
rejection reason retained in IndexedDB. The demo shares both tables across browsers
and is intended for local use.
