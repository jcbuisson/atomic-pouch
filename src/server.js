import { openDatabase, validateOptions } from './open.js'

export async function openServer({ url, auth, schema, schemaVersion = 1 }) {
   validateOptions(schema, schemaVersion)
   const endpoint = new URL(url)
   if (!['http:', 'https:'].includes(endpoint.protocol) || !endpoint.pathname.replaceAll('/', '')) {
      throw new TypeError('A CouchDB database URL is required')
   }

   const credentials = auth ?? {
      username: decodeURIComponent(endpoint.username),
      password: decodeURIComponent(endpoint.password),
   }
   endpoint.username = ''
   endpoint.password = ''
   endpoint.pathname = endpoint.pathname.replace(/\/+$/, '')
   const database = couchDatabase(endpoint, credentials)
   return openDatabase(database, schema, schemaVersion, 'atomic-pouch:schema')
}

function couchDatabase(endpoint, { username, password }) {
   async function request(method, id, document, query) {
      const url = new URL(endpoint)
      if (id !== undefined) url.pathname += '/' + encodeURIComponent(id)
      for (const [key, value] of Object.entries(query ?? {})) {
         url.searchParams.set(key, JSON.stringify(value))
      }
      const headers = { Accept: 'application/json' }
      if (username || password) {
         headers.Authorization = 'Basic ' + Buffer.from(
            `${username ?? ''}:${password ?? ''}`,
         ).toString('base64')
      }
      if (document !== undefined) headers['Content-Type'] = 'application/json'

      const response = await fetch(url, { method, headers, body: JSON.stringify(document) })
      const result = await response.json().catch(() => null)
      if (!response.ok) {
         const error = new Error(result?.reason ?? `CouchDB request failed (HTTP ${response.status})`)
         error.status = response.status
         throw error
      }
      return result
   }

   return {
      async info() {
         try {
            return await request('GET')
         } catch (error) {
            if (error.status !== 404) throw error
            try {
               await request('PUT')
            } catch (error) {
               if (error.status !== 412) throw error
            }
            return request('GET')
         }
      },
      get: id => request('GET', id),
      put: document => request('PUT', document._id, document),
      allDocs({ keys, ...query }) {
         return keys === undefined
            ? request('GET', '_all_docs', undefined, query)
            : request('POST', '_all_docs', { keys }, query)
      },
      async close() {},
   }
}
