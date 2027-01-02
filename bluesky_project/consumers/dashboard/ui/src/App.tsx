import { lazy, Suspense, useEffect, useState } from 'react'
import { useLive } from './useLive'
import { useJournal } from './etatPipeline'
import { Architecture } from './panneaux/Architecture'
import { Pouls } from './panneaux/Pouls'
import { Types } from './panneaux/Types'
import { Partitions } from './panneaux/Partitions'
import { SalleMachines } from './panneaux/SalleMachines'
import { Flux } from './panneaux/Flux'
import { Veille } from './panneaux/Veille'

const Vue3D = lazy(() => import('./trois/Vue3D'))   // Three.js est lourd : chargé seulement à l'ouverture de l'onglet

function duree(s: number) {
  const m = Math.floor(s / 60)
  return m ? `${m} min ${s % 60} s` : `${s} s`
}

export default function App() {
  const live = useLive()
  const journal = useJournal(live)          // ici et pas dans l'onglet : il continue quand on regarde le dashboard
  const [vue, setVue] = useState(location.hash.startsWith('#3d') ? '3d' : ['#architecture', '#veille'].includes(location.hash) ? location.hash.slice(1) : 'dashboard')
  useEffect(() => { history.replaceState(null, '', '#' + vue) }, [vue])
  return (
    <div className="min-h-screen">
      <header className="sticky top-0 z-10 bg-white/80 backdrop-blur border-b border-slate-200">
        <div className="max-w-[1400px] mx-auto px-6 h-16 flex items-center gap-4">
          <div className="text-xl font-extrabold tracking-tight">
            <span className="bg-gradient-to-r from-sky-500 via-violet-500 to-rose-500 bg-clip-text text-transparent">Bluesky × Kafka</span>
            <span className="text-slate-400 font-medium text-base ml-2">en direct</span>
          </div>
          <span className="text-xs font-mono bg-slate-100 text-slate-600 rounded-md px-2 py-1">bluesky.jetstream.v1 · 6 partitions</span>
          <nav className="flex gap-1 bg-slate-100 rounded-xl p-1 text-sm font-semibold">
            {[['dashboard', 'Dashboard'], ['architecture', 'Architecture'], ['veille', 'Veille'], ['3d', 'Vue 3D']].map(([id, nom]) => (
              <button key={id} onClick={() => setVue(id)} aria-pressed={vue === id}
                className={`px-3 py-1 rounded-lg cursor-pointer ${vue === id ? 'bg-white text-slate-900 shadow-sm' : 'text-slate-500 hover:text-slate-800'}`}>{nom}</button>
            ))}
            <a href="/doc/anatomie.html" target="_blank" className="px-3 py-1 rounded-lg text-slate-500 hover:text-slate-800">Anatomie ↗</a>
          </nav>
          <div className="ml-auto flex items-center gap-4 text-sm">
            {live.tick && <span className="text-slate-500">actif depuis {duree(live.tick.uptime)}</span>}
            <span className={`flex items-center gap-2 font-semibold px-3 py-1.5 rounded-full ${live.connecte ? 'bg-emerald-50 text-emerald-700' : 'bg-rose-50 text-rose-600'}`}>
              <span className={`w-2 h-2 rounded-full ${live.connecte ? 'bg-emerald-500 animate-pulse' : 'bg-rose-500'}`} />
              {live.connecte ? 'connecté' : 'déconnecté — live.py tourne ?'}
            </span>
          </div>
        </div>
      </header>

      {vue === '3d' && <Suspense fallback={<p className="p-10 text-center text-slate-600">Chargement de la 3D…</p>}><Vue3D live={live} /></Suspense>}
      {vue === 'architecture' && <main className="max-w-[1400px] mx-auto p-6"><Architecture live={live} journal={journal} /></main>}
      {vue === 'veille' && <main className="max-w-[1400px] mx-auto p-6"><Veille fichiers={live.tick?.minio?.fichiers} /></main>}
      {vue === 'dashboard' && <main className="max-w-[1400px] mx-auto p-6 grid gap-5 grid-cols-1 xl:grid-cols-3">
        <div className="xl:col-span-2 grid gap-5">
          <Pouls live={live} />
          <div className="grid gap-5 md:grid-cols-2">
            <Types live={live} />
            <Partitions live={live} />
          </div>
          <SalleMachines live={live} />
        </div>
        <Flux live={live} />
      </main>}
    </div>
  )
}
