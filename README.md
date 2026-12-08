
atomic-pouch est une librairie qui permet de simplifier la construction d’applications local-first avec base de données centralisée,
en fournissant aux clients une API analogue à celle d'un ORM relationnel.
Elle garantit des contraintes d'unicité, permet des suppressions en cascades, des jointures efficaces, des transactions atomiques.

Elle utilise PostgreSQL comme moteur de stockage sur le serveur, et RxDB avec Dexie et IndexedDB sur les clients web.
Il n'y a qu'une seule base PostgreSQL pour une application donnée.
Le client et le serveur synchronisent les transactions dans les deux sens.

Le serveur enregistre les lignes de chaque commit ensemble dans PostgreSQL. Le client stocke les versions de lignes dans RxDB.
Les exemples de la documentation font référence à un projet de gestion d'écuries, avec les tables:
- "users": un utilisateur, avec un attribut 'role' ('salesman' ou 'admin')
- "stables": une écurie, associée à un utilisateur
- "horses": un cheval, associé à une écurie
- "examinations": une visite d'écurie à une certaine date
- "horseExamination": l'examen d'un cheval lors d'une visite

atomic-pouch fournit une API JavaScript qui permet les opérations suivantes.
- de définir les tables manipulées, leurs relations et leurs contraintes
- de garantir leur cohérence relationnelle
- de fournir une persistance locale
- de fournir une synchronisation bidirectionnelle avec la base PostgreSQL centrale
- de n'accéder qu'aux données auxquelles l'utilisateur est autorisé. En cas de changement d'autorisations, les données locales
qui ne sont plus autorisées sont supprimées
- de fournir des fonctions de gestion des conflits


atomic-pouch utilise MVCC (Multi-Version Concurrency Control), avec des documents versionnés et des commits atomiques.



Distinguer périmètre de réplication et périmètre d'autorisation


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
Call `database.close()` to release the handle.

The client records the version in `_local/atomic-pouch-schema`, and the server
records it in the `atomic_pouch_schema` table. The openers initialize a missing marker and
reject version mismatches. Both handles support `transaction` with `get` and
`insert`. The remaining access methods and reusable sync API are planned.

Examples of schema definitions:
```
import { defineSchema } from 'atomic-pouch'

export const schema = defineSchema({
   users: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         role: { enum: ['salesman', 'admin'], required: true },
      },
   },

   stables: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         user_id: { type: 'string', required: true,         linkTo: { table: 'users', onDelete: 'restrict' } },
      },
   },

   horses: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         stable_id: { type: 'string', required: true,        linkTo: { table: 'stables', onDelete: 'restrict' } },
      },
   },

   examinations: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         stable_id: { type: 'string', required: true,       linkTo: { table: 'stables', onDelete: 'restrict' } },
         date: { type: 'date', required: true },
      },
   },

   horseExamination: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         horse_id: { type: 'string', required: true,        linkTo: { table: 'horses', onDelete: 'restrict' } },
         examination_id: { type: 'string', required: true,   linkTo: { table: 'examinations', onDelete: 'restrict' } },
      },
      unique: [['horse_id', 'examination_id']],
   },
})
```

```
export const schema = defineSchema({
   user: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         firstname: { type: 'string', required: false },
         lastname: { type: 'string', required: false },
         email: { type: 'string', required: false, unique: true },
      }
   },

   group: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         name: { type: 'string', required: false, unique: true },
      }
   },

   // many-to-many relation between `user` and `group` is explicitely defined in a separate table
   user_group_relation: {
      fields: {
         _id: { type: 'string', primaryKey: true },
         user_id: { type: 'string', required: true,        linkTo: { table: 'user', onDelete: 'restrict' } },
         group_id: { type: 'string', required: true,       linkTo: { table: 'group', onDelete: 'restrict' } },
      },
      unique: [['user_id', 'group_id']],
   },
})
```

- `onDelete: 'restrict'` blocks deletion of the referenced record while another record points to it
- `onDelete: 'cascade'` deletes the records that point to the referenced record when it is deleted

# Access API

Use `db.get(tableName, entityId)` for a standalone read on either a client or
a server handle. Pass the schema's table name and the row's original `_id`.
The method returns the row directly, or `null` if it is absent from the
current snapshot.

```js
const horse = await client.get('horses', 'horse-42')
```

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
the latest committed state and compete to create the next commit record. A
writer that loses this race validates again against the winning commit before
retrying publication. Staged versions become visible together once their
commit record and every referenced version are present.

## Local commit and server acceptance

Local commit and server acceptance are two distinct states.
A locally committed transaction is immediately visible on that device and stays pending until the server records a decision.
If the server rejects it, Atomic Pouch removes its effects from the client’s active view as a unit and retains the original changes and rejection reason for recovery.

1. The client commits locally and submits the transaction with a stable proposal ID.
2. The backend serializes validation and publication in PostgreSQL so two proposals cannot claim the same unique key.
3. PostgreSQL saves all accepted rows together in a single `atomic_pouch_commits` record. Rejections are recorded under the proposal ID, so a retry receives the same decision. The browser imports the accepted rows together into its RxDB snapshot.

That makes sync bidirectional at the application level. Clients send proposals upstream, and the backend sends accepted changes and commit decisions downstream. The backend is the sole publisher of authoritative commits.


## Method

Le stockage RxDB utilise une forme simplifiée de MVCC (Multi-Version Concurrency Control).
Au lieu de modifier directement les documents existants, on écrit de nouvelles versions associées à une transaction.
```
{
  _id: 'version:accounts:account-A:4f7b2281-ef54-42dd-92dc-9ece3ff52723',
  tableName: 'accounts',
  entityId: 'account-A',
  transactionId: 'tx-123',
  balance: 900
}
```
```
{
  _id: 'version:accounts:account-B:4f7b2281-ef54-42dd-92dc-9ece3ff52723',
  tableName: 'accounts',
  entityId: 'account-B',
  transactionId: 'tx-123',
  balance: 600
}
```

Puis, lorsque toutes les écritures sont terminées, on publie un document de validation :
```
{
  _id: 'commit:tx-123',
  documents: [
    'version:accounts:account-A:4f7b2281-ef54-42dd-92dc-9ece3ff52723',
    'version:accounts:account-B:4f7b2281-ef54-42dd-92dc-9ece3ff52723'
  ]
}
```
Le document de commit étant unique, sa création est atomique.
Les identifiants des versions incluent la table et l'identifiant de la ligne.
Un UUID distingue les versions écrites par des tentatives concurrentes.

La couche de lecture ne considère une nouvelle version comme visible que si :
- Le document de commit existe.
- Tous les documents référencés sont présents.
- La transaction est valide selon les règles de concurrence retenues.


## Pouchdb documents

| Document ID | What it contains |
|---|---|
| version:\<table\>:\<row-id\>:\<attempt-uuid\> | A locally written row version. It holds the row’s fields plus tableName, entityId (the original row _id), and transactionId. The UUID distinguishes competing write attempts. |
| commit:tx-0000000000000001 | A local commit marker. Its documents array lists the exact IDs of all row versions in the transaction. The snapshot reader exposes those rows together once every referenced version is present and belongs to that transaction.|
| commit:remote-… and version:…:remote-… | The browser’s copy of a server-accepted transaction. Sync writes the imported row versions first, then writes a commit marker that references them.|
| _local/atomic-pouch-schema | The client’s schemaVersion record. Database open checks it against the configured version. You can fetch it by exact ID. Ordinary allDocs() listings omit it. |


## Runnable demo

Install dependencies and start the frontend with Node.js 20.19+ or 22.12+.

```sh
npm install
npx vite
```

You can run `npx vite` from the project root or from `demo/`.

Open the URL Vite prints and use **Browser transactions**.

1. Select **Stables**, enter `stable-17` as the **Row ID** and **North Stable**
   as the name, then click **Insert**.
2. Select **Horses**, enter `horse-42` as the **Row ID**, **Mistral** as the
   name, and `stable-17` as the **Stable ID for insert**. Click **Insert**.
3. Keep **Horses** selected and enter `horse-42` as the **Row ID**, then
   click **Get**. The demo calls `client.get('horses', 'horse-42')` and
   displays the row directly. Try an unused Row ID to see **Row not found**.

**Get** needs only the selected table and **Row ID**. **Stable ID for insert**
links a new horse to an existing stable. **Insert** displays the returned
row and commit ID. Rows are saved in the browser's local RxDB database.

Use **Local RxDB documents** to inspect raw local documents. Type the first
characters of an ID to see up to 30 matching suggestions, or paste the exact
`_id`. Look up the commit ID returned by **Insert**, then look up any ID in
that commit's `documents` array to view the corresponding row version.

To enable replication, create a PostgreSQL database and start the Express
API from the project root in a second terminal. The configured database user
needs permission to create the two Atomic Pouch tables in the database.

```sh
createdb atomic_pouch_demo
DATABASE_URL=postgresql://localhost/atomic_pouch_demo npm run demo
```

You can set `DATABASE_URL` and `PORT` in the root `.env`. Vite proxies
`/api` to Express on port 3000 by default. Existing CouchDB data requires a
separate migration.

The browser submits local commits to Express and listens for commit events.
PostgreSQL sends a notification after a transaction commits, and Express
forwards it to connected browsers. Each browser catches up when it connects
or reconnects. Offline inserts stay in RxDB and are retried automatically.
Rejected inserts leave the active view, with the original proposal and
rejection reason retained in RxDB. The demo shares both tables across browsers
and is intended for local use.
