import { useEffect, useState } from 'react'

// Les alertes calculées par live.py (alertes.py). a = heure en secondes, seulement pour un échec de tâche
type Alerte = { type: string; titre: string; detail: string; que_faire: string[]; a?: number; log?: string }
type Echec = { a: number; tache: string; erreur: string; resolu: boolean }
export type Alertes = { en_cours: Alerte[]; echecs: Echec[] }

const quand = (a: number) => new Date(a * 1000).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' })

// Relues toutes les 10 s, quelle que soit la page ouverte
export function useAlertes() {
  const [alertes, setAlertes] = useState<Alertes | null>(null)
  useEffect(() => {
    let ferme = false
    const lire = () => fetch('/api/alertes').then(r => r.ok ? r.json() : Promise.reject(new Error())).then(a => { if (!ferme) setAlertes(a) }).catch(() => { if (!ferme) setAlertes(null) })
    lire()
    const minuteur = setInterval(lire, 10000)
    return () => { ferme = true; clearInterval(minuteur) }
  }, [])
  return alertes
}

// Sur les autres pages : une ligne en haut, seulement s'il y a une alerte
export function Bandeau({ alertes, voir }: { alertes: Alertes | null; voir: () => void }) {
  if (!alertes?.en_cours.length) return null
  const [premiere, ...autres] = alertes.en_cours
  return <div role="alert" className="bg-red-700 text-sm text-white">
    <div className="max-w-[1400px] mx-auto flex flex-wrap items-center gap-x-3 gap-y-1 px-6 py-2">
      <b>{premiere.titre}</b><span className="min-w-0 truncate">{premiere.detail}</span>{autres.length > 0 && <span>et {autres.length} autre{autres.length > 1 && 's'}</span>}
      <button onClick={voir} className="ml-auto cursor-pointer font-semibold underline underline-offset-2">Voir quoi faire</button></div>
  </div>
}

// Dans Monitoring : chaque alerte avec son runbook, puis les derniers échecs de tâche
export function ListeAlertes({ alertes }: { alertes: Alertes | null }) {
  if (!alertes) return <p role="status" className="rounded-xl bg-slate-100 px-4 py-3 text-sm text-slate-700">Alertes inconnues : live.py ne répond pas.</p>
  return <section className="bg-white rounded-2xl shadow-sm p-5">
    <h2 className="font-bold">{alertes.en_cours.length ? `${alertes.en_cours.length} alerte${alertes.en_cours.length > 1 ? 's' : ''} en cours` : 'Aucune alerte en cours'}</h2>
    {alertes.en_cours.map(a => <div key={a.type + a.detail} role="alert" className="mt-3 rounded-xl bg-red-50 p-4 text-sm text-red-950">
      <p className="font-bold">{a.titre}{a.a && <span className="font-normal"> · {quand(a.a)}</span>}</p>
      <p className="mt-0.5 [overflow-wrap:anywhere]">{a.detail}</p>
      <p className="mt-3 font-semibold">Quoi faire</p>
      <ol className="mt-1 list-decimal space-y-0.5 pl-5">{a.que_faire.map(e => <li key={e}>{e}</li>)}</ol>
      {a.log && <a href={a.log} target="_blank" rel="noreferrer" className="mt-3 inline-block font-semibold underline underline-offset-2">Ouvrir le log dans Airflow ↗</a>}
    </div>)}
    {alertes.echecs.length > 0 && <details className="mt-3 text-sm"><summary className="cursor-pointer text-slate-600">Derniers échecs de tâche ({alertes.echecs.length})</summary>
      <ul className="mt-2">{alertes.echecs.map(e => <li key={e.a} className="flex gap-4 border-t border-slate-100 py-1.5"><span className="text-slate-500">{quand(e.a)}</span><b>{e.tache}</b><span className="min-w-0 flex-1 [overflow-wrap:anywhere]">{e.erreur}</span><span>{e.resolu ? 'réglé' : 'en cours'}</span></li>)}</ul></details>}
  </section>
}
