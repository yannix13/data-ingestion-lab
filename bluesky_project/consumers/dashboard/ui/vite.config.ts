import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'
import { defineConfig } from 'vite'

// Serveur de dev sur 127.0.0.1:5173 (jamais exposé). /ws est relayé vers le backend live.py (port 8001).
export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    host: '127.0.0.1',
    port: 5173,
    proxy: { '/ws': { target: 'ws://127.0.0.1:8001', ws: true } },
  },
})
