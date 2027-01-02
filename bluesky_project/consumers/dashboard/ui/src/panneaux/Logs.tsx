import { useEffect, useState } from 'react'

// Les logs JSON de tous les scripts (journal.py), filtrés par live.py
type Ligne = { ts: string; level: string; script: string; lancement: string | null; event: string; message: string; [champ: string]: unknown }
type Reponse = { total: number; scripts: string[]; lignes: Ligne[] }
const NIVEAUX: Record<string, string> = { INFO: 'bg-slate-100 text-slate-700', WARNING: 'bg-amber-100 text-amber-900', ERROR: 'bg-red-100 text-red-800' }
const champ = 'rounded-lg border border-slate-300 bg-white px-3 py-1.5 text-sm'

export function Logs() {
  const [reponse, setReponse] = useState<Reponse | null>(null)
  const [erreur, setErreur] = useState(false)
  const [niveau, setNiveau] = useState('')
  const [script, setScript] = useState('')
  const [lancement, setLancement] = useState('')
  const [texte, setTexte] = useState('')
  const [ouverte, setOuverte] = useState('')   // la ligne dont on montre le JSON complet

  useEffect(() => {
    const demande = new AbortController()
    const lire = () => fetch('/api/logs?' + new URLSearchParams({ niveau, script, lancement, texte }), { signal: demande.signal })
      .then(r => r.ok ? r.json() : Promise.reject(new Error())).then(d => { setReponse(d); setErreur(false) }).catch(() => { if (!demande.signal.aborted) setErreur(true) })
    const attente = setTimeout(lire, 200), minuteur = setInterval(lire, 5000)
    return () => { demande.abort(); clearTimeout(attente); clearInterval(minuteur) }
  }, [niveau, script, lancement, texte])

  return <section className="bg-white rounded-2xl shadow-sm p-5">
    <div className="flex flex-wrap items-center gap-2">
      <h2 className="mr-3 font-bold">Logs</h2>
      <input value={texte} onChange={e => setTexte(e.target.value)} placeholder="Chercher" aria-label="Chercher dans les logs" className={champ} />
      <select value={niveau} onChange={e => setNiveau(e.target.value)} aria-label="Niveau" className={champ}><option value="">Tous les niveaux</option>{Object.keys(NIVEAUX).map(x => <option key={x}>{x}</option>)}</select>
      <select value={script} onChange={e => setScript(e.target.value)} aria-label="Script" className={champ}><option value="">Tous les scripts</option>{reponse?.scripts.map(x => <option key={x}>{x}</option>)}</select>
      {lancement && <button onClick={() => setLancement('')} className="cursor-pointer rounded-lg bg-blue-50 px-3 py-1.5 text-sm font-semibold text-blue-800">Un seul lancement : tout réafficher</button>}
      {reponse && <span className="ml-auto text-xs text-slate-500">{reponse.total.toLocaleString('fr-FR')} ligne{reponse.total > 1 && 's'}{reponse.total > reponse.lignes.length && `, les ${reponse.lignes.length} dernières`}</span>}
    </div>
    {erreur && <p role="status" className="mt-3 text-sm text-red-700">Impossible de lire les logs : live.py ne répond pas.</p>}
    {reponse?.lignes.length === 0 && <p className="mt-4 text-sm text-slate-600">Aucune ligne. Les logs arrivent au prochain lancement du DAG ou d'un script.</p>}
    <ul className="mt-3 max-h-[28rem] overflow-y-auto text-sm">{reponse?.lignes.map((l, i) => {
      const cle = l.ts + l.script + l.event + l.message
      return <li key={cle + i} className="border-t border-slate-100">
        <button onClick={() => setOuverte(ouverte === cle ? '' : cle)} aria-expanded={ouverte === cle} className="flex w-full cursor-pointer items-baseline gap-3 py-1.5 text-left hover:bg-slate-50">
          <span className="shrink-0 text-xs tabular-nums text-slate-500">{new Date(l.ts).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' })}</span>
          <span className={`w-20 shrink-0 rounded px-1.5 text-center text-xs font-semibold ${NIVEAUX[l.level] ?? ''}`}>{l.level}</span>
          <span className="w-24 shrink-0 font-semibold">{l.script}</span><span className="min-w-0 [overflow-wrap:anywhere]">{l.message}</span></button>
        {ouverte === cle && <div className="pb-3">
          <pre className="overflow-x-auto rounded-lg bg-slate-900 p-3 text-xs text-slate-100">{JSON.stringify(l, null, 2)}</pre>
          {l.lancement && !lancement && <button onClick={() => setLancement(l.lancement!)} className="mt-2 cursor-pointer text-xs font-semibold text-blue-700 hover:underline">Voir tout ce lancement</button>}</div>}
      </li>
    })}</ul>
  </section>
}
