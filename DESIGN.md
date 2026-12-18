# Scoped replication in Atomic Pouch

**Status — agreed architecture, proposed API.** This document describes a future extension. The scoped methods, options and protocol below are design proposals. Existing applications can keep using full replication.

A salesperson can preload the list of accessible stables, download horses on demand, and keep a complete stable available offline. The server decides which rows the salesperson may access. The client chooses which of those rows to replicate. Reads and transaction callbacks stay local.

## Compatibility and responsibilities

Today, `openClient()` opens a local Dexie database. `createSync()` accepts an injected transport. The server exposes a full snapshot, a commit journal and proposal submission. The demo supplies HTTP and live notifications.

Preserve these entry points and their current behavior for unconfigured applications. In particular, keep the existing full-history response shape and the existing `createSync()` callback contract. A server with permissions configured must prevent access through unscoped operations, including direct reads and legacy replication endpoints. A missing user must never select full replication.

| Component | Responsibility in scoped mode |
| --- | --- |
| Application | Authenticate requests, define access rules and entity trees, supply permission versions and choose subscriptions |
| Server | Authorize reads and inserts, resolve relationships, validate complete proposals and return consistent snapshots and filtered history |
| Client | Isolate users, persist local state, coordinate subscriptions and retries, and expose local reads and transactions |
| Transport | Carry snapshots, history and proposals, report failures and optionally signal that changes are available |

## Server configuration

Entity definitions live separately from the schema. Each branch names a child table. The server resolves the relationship through the child's existing `linkTo` field. Traversal stops at the leaves. An unrelated foreign key does not expand the tree.

The examples assume an application schema with `stables.user_id`, `horses.stable_id`, `examinations.stable_id` and `horseExaminations.examination_id`. The current demo has a smaller schema.

```js
// entities.js
export const entities = {
   stables: {
      horses: {},
      examinations: {
         horseExaminations: {},
      },
   },
}
```

Define read and insert rules independently. Missing rules deny access. In this example, an empty filter allows all rows for the operation, a field filter restricts access and `false` denies it. An inherited rule follows the named foreign key to the parent. Evaluate access to each included table, even when the root is authorized.

```js
// permissions.js
export const permissions = {
   stables: {
      read: user => user.role === 'admin' ? {} : { user_id: user.id },
      insert: user => ({ user_id: user.id }),
   },
   horses: {
      read: { inherit: 'stable_id' },
      insert: { inherit: 'stable_id' },
   },
   examinations: {
      read: { inherit: 'stable_id' },
      insert: { inherit: 'stable_id' },
   },
   horseExaminations: {
      read: { inherit: 'examination_id' },
      insert: { inherit: 'examination_id' },
   },
}
```

```js
import { openServer, createHttpHandler } from 'atomic-pouch/server'
import { entities } from './entities.js'
import { permissions } from './permissions.js'

const server = await openServer({
   url,
   schema,
   schemaVersion,
   entities,
   permissions,
   getPermissionsVersion: user => getAccessVersion(user.id),
})

const handler = createHttpHandler(server, {
   getUser: request => request.user,
})

app.use('/api/sync', handler)
```

The example assumes authentication middleware has already populated `request.user`. The handler uses Node.js request and response objects. Express is only an example host. Custom routes can call `server.forUser(user)` to obtain a request-specific context sharing the server's PostgreSQL pool.

Proposed context methods are `db.snapshot(subscriptions)`, `db.commits(since, subscriptions)` and `db.submit(proposalId, entries)`. The authenticated context supplies identity. A client-supplied database name, user ID or filter cannot grant access.

## Client API

```js
import { openClient } from 'atomic-pouch/client'
import { httpTransport } from 'atomic-pouch/sync'

const client = await openClient({ name: 'my-app', schema, schemaVersion, userId: user.id })

await client.connect({
   transport: httpTransport({ url: '/api/sync', credentials: 'include' }),
   preload: [{ table: 'stables' }],
   waitForSync: false,
   realtime: 'sse',
   onRejection: (commitId, reason) => console.warn(commitId, reason),
})
```

Each application name and user ID pair selects a distinct IndexedDB database with its own pending transactions, subscriptions and cursor. On account changes, disconnect the previous client and close its database before opening the next one. Browser storage isolation does not protect against someone inspecting the browser profile.

### Choosing what to load

| `preload` | Behavior |
| --- | --- |
| `'all'` | Load every authorized row |
| `[]` | Start without new subscriptions and restore persistent ones |
| Array of descriptors | Load the listed collections or entities and allow additional loads later |

Preload and on-demand loading share a descriptor format. For `load(table, options)` the table is a separate argument. All supplied `where` fields must match by equality. The server intersects the filter with read permissions. Omitting `include` selects the root table alone. `include: 'all'` follows the configured tree in a single server request and PostgreSQL snapshot.

```js
const horses = { where: { stable_id: stableId } }

if (!await client.isLoaded('horses', horses)) {
   await client.load('horses', horses)
}

const horse = await client.get('horses', horseId)
const stable = await client.load('stables', {
   where: { _id: stableId },
   include: 'all',
   persistent: true,
})

await client.transaction(async tx => {
   await tx.table('horses').insert({ _id: newId, name: 'Iris', stable_id: stableId })
})

await client.unload(stable, { purge: false })
await client.disconnect()
```

The example proposes that `load()` return a subscription handle. Repeated equivalent loads reuse the subscription. Overlapping subscriptions share stored rows. A local `get()` returns `null` for a missing row, which alone cannot establish absence on the server. An installed empty collection counts as loaded. Availability and freshness are separate questions.

### Subscription lifetime and connectivity

| Option | Meaning | Proposed default |
| --- | --- | --- |
| `persistent` | Restore the subscription after restart. A session subscription expires when the session ends. | `true` |
| `purge` | On unload, remove rows used exclusively by this subscription. Preserve rows needed by active subscriptions or pending writes. | `false` |
| `waitForSync` | Wait for initial synchronization and preload completion. Otherwise start synchronization in the background. | `false` |
| `realtime` | Choose `'sse'`, `'polling'` with `pollInterval` in milliseconds, or `false` for manual operation. | `'sse'` for HTTP |

Unloading ends synchronization of that subscription. Retained rows may become stale. Reopening a cached collection requires reconciliation of changes missed while it was inactive. Disconnecting stops network activity while local operations remain available.

The built-in HTTP transport and custom transports implement the same scoped operations. With SSE, the server broadcasts a change signal without row data to connected authenticated clients. Overlapping signals coalesce into an additional sync pass. Polling and manual sync use the same history protocol. The server keeps no durable subscription registry.

## Synchronization protocol

Maintain one cursor per local replica. Send the active subscription descriptors with each scoped history request. Use decimal strings for PostgreSQL sequence values to preserve exact integers. The following proposed response illustrates a request from sequence `100` where no accessible subscribed rows changed through sequence `150`.

```json
{
   "databaseId": "db-1",
   "permissionsVersion": "v7",
   "commits": [],
   "lastSequence": "150"
}
```

### Adding a subscription without losing writes

Serialize subscription changes with incremental sync. The following proposed ordering illustrates the required guarantee.

1. Keep the existing cursor at `100` while downloading the new collection. Read its authorized rows and watermark together, for example at `150`.
2. Catch up existing subscriptions through the same boundary. One possible implementation requests history bounded at `150`. Reject inconsistent database identities or permission versions.
3. Install the new snapshot, reconcile overlapping rows and apply the catch-up before advancing the shared cursor to `150`. Preserve pending local writes. A failed operation must be recoverable from the previous cursor.
4. Resume the combined subscriptions after `150`. This includes writes that arrived during the download.

Advancing directly to the new snapshot's watermark would skip changes for existing subscriptions. A new subscription needs its own snapshot even when the shared cursor is current.

### Incremental synchronization

- The server evaluates the subscriptions and permissions over a consistent journal range. It returns matching entries grouped by original commit ID and the highest sequence fully examined.
- Apply all matching authorized entries from each commit atomically across active subscriptions. Deduplicate rows matched by multiple subscriptions. Never import an unauthorized entry to complete a transaction.
- Advance the cursor only after successful local application, including an empty response. A failed pass must be safe to replay. Database identity changes remain distinct from permission changes.
- A later subscription can reveal additional rows from an earlier transaction. Existing full-commit equality checks cannot be reused unchanged for different projections of that transaction. Verify shared rows and preserve their identity across snapshots and replay.

### Offline writes and approvals

Validate required fields, types and enums locally. Reject locally detectable duplicates and constraint violations. Defer checks that require missing data, including unresolved foreign keys, to the server. The server validates all insert permissions and constraints against the complete transaction and authoritative data.

Preserve proposal IDs across retries. A successful insert can fall outside the active subscription or the user's read permissions. Scoped approval handling must distinguish that outcome from a missing server commit. The current full-history comparison assumes every approved row will be returned.

### Permission changes

The application supplies a fresh version through `getPermissionsVersion(user)` and changes it when roles, ownership or other access rules change. A disconnected device cannot detect revocation until it reconnects.

On detecting a changed version, stop serving the old replica, preserve subscription definitions and isolate pending proposals. Rebuild authorized data from active subscriptions and invalidate old cached rows, including unloaded collections. Automatically resubmit pending transactions with their original proposal IDs under the current user context. Keep them hidden until authorized and report rejections through `onRejection`. Recovery must survive interruption without duplicating accepted writes.

## Decisions still needed before implementation

- Define how a child selects a foreign key when several point to the same parent, and which parent permission an inherited insert checks.
- Specify whether `isLoaded()` recognizes broader subscriptions, inactive caches and partial overlap. Define session lifetime across tabs.
- Set offline behavior for `load()`, timeout and retry behavior for `waitForSync: true`, and the manual sync method.
- Finalize HTTP routes, custom transport signatures, errors and the snapshot handoff protocol. Decide how callbacks and data reads share a consistent permission version.
- Define local storage for partial commits, overlapping subscriptions and purges. Specify approval evidence for filtered writes and safe replay of previously accepted proposals after access changes.

## Incremental implementation roadmap

Each item is a work area to split into separately approved changes. No implementation is authorized by this document.

1. Capture current full-replication behavior in compatibility tests. Define descriptor validation and entity resolution with small schema fixtures.
2. Introduce user contexts and independent server permissions. Test denied access, inherited access and unscoped bypass attempts.
3. Add filtered snapshots and journal reads. Test overlapping filters, mixed transactions, empty responses and exact bigint watermarks.
4. Add per-user local storage and subscription metadata. Test restart, session expiration, retained caches and safe purging.
5. Coordinate snapshot installation, cursor advancement and proposal reconciliation. Exercise concurrent writes, retries, interrupted rebuilds and permission revocation.
6. Expose the client lifecycle, HTTP handler, transports and notification strategies. Verify custom transport compatibility and offline startup.
7. Update the demo and usage documentation. Exercise two users, preload and lazy loading against PostgreSQL and IndexedDB.
