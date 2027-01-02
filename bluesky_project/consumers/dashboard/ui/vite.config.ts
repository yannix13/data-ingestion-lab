import { readFile } from 'node:fs/promises'
import { extname, join, sep } from 'node:path'
import { fileURLToPath } from 'node:url'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig, type Plugin } from 'vite'

// Sert le site de doc (bluesky_project/docs/site) sous /doc/ : une page http:// ne peut pas ouvrir un lien file://.
const SITE = fileURLToPath(new URL('../../../docs/site', import.meta.url))
const TYPES: Record<string, string> = { '.html': 'text/html', '.css': 'text/css', '.js': 'text/javascript', '.txt': 'text/plain' }
const doc: Plugin = {
  name: 'site-de-doc',
  configureServer(serveur) {
    serveur.middlewares.use('/doc', async (req, res, next) => {
      try {
        const fichier = join(SITE, decodeURIComponent((req.url ?? '/').split('?')[0]))
        const type = TYPES[extname(fichier)]
        if (!type || !fichier.startsWith(SITE + sep)) return next()   // seulement les fichiers du site
        const contenu = await readFile(fichier)
        res.setHeader('Content-Type', `${type}; charset=utf-8`)
        res.end(contenu)
      } catch { next() }
    })
  },
}

// Serveur de dev sur 127.0.0.1:5173 (jamais exposé). /ws et /api sont relayés vers le backend live.py (port 8001).
export default defineConfig({
  plugins: [react(), tailwindcss(), doc],
  server: {
    host: '127.0.0.1',
    port: 5173,
    proxy: { '/ws': { target: 'ws://127.0.0.1:8001', ws: true }, '/api': 'http://127.0.0.1:8001' },
  },
})
