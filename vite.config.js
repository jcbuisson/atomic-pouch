import { config } from 'dotenv'
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'

const require = createRequire(import.meta.url)
const file = path => fileURLToPath(new URL(path, import.meta.url))
config({ path: file('./.env'), quiet: true })
const pouchdb = readFileSync(require.resolve('pouchdb/dist/pouchdb.min.js'))

export default defineConfig({
   root: file('./demo'),
   resolve: {
      alias: [
         { find: /^atomic-pouch$/, replacement: file('./src/schema.js') },
         { find: 'atomic-pouch/client', replacement: file('./src/client.js') },
         { find: 'pouchdb-browser', replacement: file('./demo/pouchdb-module.js') },
      ],
   },
   plugins: [{
      name: 'pouchdb-browser-script',
      configureServer(server) {
         server.middlewares.use((request, response, next) => {
            if (request.url !== '/pouchdb.js') return next()
            response.setHeader('Content-Type', 'text/javascript; charset=utf-8')
            response.end(pouchdb)
         })
      },
   }],
   server: {
      proxy: {
         '/api': 'http://127.0.0.1:' + (process.env.PORT ?? 3000),
      },
   },
})
