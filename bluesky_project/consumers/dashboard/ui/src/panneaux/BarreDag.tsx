import { useEffect, useState } from 'react'

type Dag = { etat: string | null; debut: string | null; taches: Record<string, string | null> }
const TACHES = ['bluesky', 'postgres', 'valider', 'silver']   // dans l'ordre du DAG : bluesky et postgres partent ensemble
const ETATS: Record<string, [texte: string, classe: string]> = {
  success: ['réussie', 'bg-emerald-100 text-emerald-800'], running: ['en cours', 'bg-blue-100 text-blue-800'],
  failed: ['en échec', 'bg-red-100 text-red-800'], upstream_failed: ['échec en amont', 'bg-orange-100 text-orange-900'],
  up_for_retry: ['à réessayer', 'bg-amber-100 text-amber-900'],
}
const ATTENTE: [string, string] = ['en attente', 'bg-slate-100 text-slate-600']

// Le DAG veille d'Airflow : un bouton pour le lancer, et l'état de ses 4 tâches au dernier lancement
export function BarreDag() {
  const [dag, setDag] = useState<Dag | null>(null)
  const [message, setMessage] = useState('')
  const [demande, setDemande] = useState(false)   // le clic est parti, Airflow n'a pas encore répondu
  const enCours = dag?.etat === 'queued' || dag?.etat === 'running'

  const lire = () => fetch('/api/dag').then(r => r.ok ? r.json() : Promise.reject(new Error())).then((d: Dag) => { setDag(d); setMessage('') })
    .catch(() => { setDag(null); setMessage('Airflow ne répond pas : vérifie que bluesky-airflow et live.py tournent.') })

  // Toutes les 2 s pendant un lancement, sinon toutes les 15 s (pour voir aussi ceux de 8 h et 20 h)
  useEffect(() => {
    lire()
    const minuteur = setInterval(lire, enCours ? 2000 : 15000)
    return () => clearInterval(minuteur)
  }, [enCours])

  const lancer = async () => {
    setDemande(true)
    try {
      const r = await fetch('/api/dag', { method: 'POST', headers: { 'X-Dashboard': '1' } })
      await lire()
      if (!r.ok) setMessage(r.status === 409 ? 'Un lancement est déjà en cours.' : "Airflow n'a pas accepté le lancement.")
    } catch { setMessage('live.py ne répond pas.') }
    setDemande(false)
  }

  return (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-2 mb-5 rounded-xl bg-slate-50 border border-slate-200 px-4 py-3 text-sm">
      <span><b>Airflow</b> · DAG veille</span>
      <button onClick={lancer} disabled={!dag || enCours || demande} title="Utilise une connexion Bluesky (10 au maximum par 24 h)"
        className="cursor-pointer rounded-lg bg-blue-600 px-3 py-1.5 font-semibold text-white hover:bg-blue-700 disabled:cursor-not-allowed disabled:bg-slate-300">{enCours || demande ? 'En cours…' : 'Lancer le DAG'}</button>
      {dag?.etat && <span className="flex flex-wrap items-center gap-1.5">{TACHES.map((tache, i) => {
        const [texte, classe] = ETATS[dag.taches[tache] ?? ''] ?? ATTENTE
        return <span key={tache} className="flex items-center gap-1.5">{i > 0 && <span className="text-slate-400">{i === 1 ? '+' : '→'}</span>}
          <span className={`rounded-md px-2 py-0.5 text-xs font-semibold ${classe}`}>{tache} : {texte}</span></span>
      })}</span>}
      {dag?.debut && <span className="text-xs text-slate-500">dernier lancement : {new Date(dag.debut).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' })}</span>}
      {message && <span role="status" className="text-xs text-red-700">{message}</span>}
      <a href="http://127.0.0.1:8082/dags/veille" target="_blank" rel="noreferrer" className="ml-auto text-xs font-semibold text-blue-600 hover:underline">Ouvrir Airflow</a>
    </div>
  )
}
