import { config } from 'dotenv'
import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'

const file = path => fileURLToPath(new URL(path, import.meta.url))
config({ path: file('./.env'), quiet: true })

export default defineConfig({
   root: file('./demo'),
   resolve: {
      alias: [
         { find: /^atomic-pouch$/, replacement: file('./src/schema.js') },
         { find: 'atomic-pouch/client', replacement: file('./src/client.js') },
      ],
   },
   server: {
      open: true,
      proxy: {
         '/api': 'http://127.0.0.1:' + (process.env.PORT ?? 3000),
      },
   },
})
