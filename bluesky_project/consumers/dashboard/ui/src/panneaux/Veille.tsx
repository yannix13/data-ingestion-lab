import { useEffect, useMemo, useState } from 'react'

// L'onglet Veille : les données nettoyées (silver), demandées à live.py. Les filtres et les comptes se font ici, dans le navigateur.
type Ligne = { id: string; source: string; mot: string; date: string; auteur: string | null; texte: string; langue: string | null; likes: number | null; lien: string | null }
type Donnees = { maj: string; lignes: Ligne[] }

const SOURCES: Record<string, string> = { 'bluesky-recherche': 'Bluesky', 'postgres-mentions': 'PostgreSQL' }
const PAR_PAGE = 50
const n = (v: number) => v.toLocaleString('fr-FR')
// Le jour en heure locale, au format AAAA-MM-JJ : il se trie comme du texte
const jourDe = (date: string) => new Date(date).toLocaleDateString('sv-SE')
const jourCourt = (jour: string) => new Date(jour + 'T12:00').toLocaleDateString('fr-FR', { weekday: 'short', day: 'numeric', month: 'short' })

// Tous les jours du premier au dernier, même vides : un jour sans post doit se voir
function compterParJour(lignes: Ligne[], debut: string, fin: string) {
  const comptes = new Map<string, number>()
  for (let d = new Date(debut + 'T12:00'); jourDe(d.toISOString()) <= fin; d.setDate(d.getDate() + 1)) comptes.set(jourDe(d.toISOString()), 0)
  for (const l of lignes) { const j = jourDe(l.date); comptes.set(j, (comptes.get(j) ?? 0) + 1) }
  return [...comptes].slice(-31)
}

export function Veille({ fichiers }: { fichiers: number | undefined }) {
  const [donnees, setDonnees] = useState<Donnees | null>(null)
  const [erreur, setErreur] = useState<number | null>(null)
  const [essai, setEssai] = useState(0)
  const [texte, setTexte] = useState('')
  const [mot, setMot] = useState('')
  const [source, setSource] = useState('')
  const [jour, setJour] = useState('')
  const [combien, setCombien] = useState(PAR_PAGE)

  useEffect(() => {
    const demande = new AbortController()
    const charger = () => fetch('/api/veille', { signal: demande.signal })
      .then(r => r.ok ? r.json() : Promise.reject(r.status)).then(d => { setDonnees(d); setErreur(null) })
      .catch(e => { if (!demande.signal.aborted) setErreur(typeof e === 'number' ? e : 0) })
    charger()
    // Un nouveau fichier brut vient d'arriver : silver tourne juste après, on recharge un peu plus tard
    const plusTard = setTimeout(charger, 10000)
    return () => { demande.abort(); clearTimeout(plusTard) }
  }, [fichiers, essai])

  const toutes = useMemo(() => donnees?.lignes ?? [], [donnees])
  const mots = useMemo(() => [...new Set(toutes.map(l => l.mot))].sort(), [toutes])
  const filtrees = useMemo(() => {
    const cherche = texte.trim().toLowerCase()
    return toutes.filter(l => (!mot || l.mot === mot) && (!source || l.source === source)
      && (!cherche || l.texte.toLowerCase().includes(cherche) || (l.auteur ?? '').toLowerCase().includes(cherche)))
  }, [toutes, texte, mot, source])
  const jours = useMemo(() => toutes.length ? compterParJour(filtrees, jourDe(toutes[toutes.length - 1].date), jourDe(toutes[0].date)) : [], [filtrees, toutes])
  const visibles = jour ? filtrees.filter(l => jourDe(l.date) === jour) : filtrees
  const max = Math.max(1, ...jours.map(([, v]) => v))

  if (erreur !== null && !donnees) return <div className="bg-white rounded-2xl shadow-sm p-8 text-slate-600">
    <p>{erreur === 404 ? "Pas encore de données nettoyées : lance le DAG veille dans Airflow." : 'Impossible de lire les données : vérifie que bluesky-minio et live.py tournent.'}</p>
    <button onClick={() => setEssai(essai + 1)} className="mt-3 cursor-pointer rounded-lg border border-slate-300 px-3 py-1.5 text-sm font-semibold">Réessayer</button>
  </div>
  if (!donnees) return <p className="p-10 text-center text-slate-600">Chargement…</p>

  const champ = 'rounded-lg border border-slate-300 bg-white px-3 py-2 text-sm'
  const filtrer = (action: () => void) => { action(); setCombien(PAR_PAGE); setJour('') }
  return <div className="grid gap-5">
    <div className="flex flex-wrap items-center gap-3">
      <input type="search" aria-label="Chercher" placeholder="Chercher dans les textes et les auteurs" value={texte} onChange={e => filtrer(() => setTexte(e.target.value))} className={`${champ} w-80`} />
      <select aria-label="Mot suivi" value={mot} onChange={e => filtrer(() => setMot(e.target.value))} className={champ}>
        <option value="">Tous les mots</option>{mots.map(m => <option key={m}>{m}</option>)}
      </select>
      <select aria-label="Source" value={source} onChange={e => filtrer(() => setSource(e.target.value))} className={champ}>
        <option value="">Toutes les sources</option>{Object.entries(SOURCES).map(([id, nom]) => <option key={id} value={id}>{nom}</option>)}
      </select>
      <span className="ml-auto text-sm text-slate-500">mis à jour le {new Date(donnees.maj).toLocaleString('fr-FR', { day: 'numeric', month: 'long', hour: '2-digit', minute: '2-digit' })}</span>
    </div>

    <section className="bg-white rounded-2xl shadow-sm p-5">
      <h2 className="font-bold">{n(filtrees.length)} publication{filtrees.length > 1 ? 's' : ''} par jour</h2>
      <p className="text-sm text-slate-500">Sans doublons. Clique sur un jour pour ne voir que lui.</p>
      <div className="mt-5 flex h-48 items-end border-b border-slate-200">
        {jours.map(([j, v]) => <button key={j} onClick={() => { setJour(jour === j ? '' : j); setCombien(PAR_PAGE) }} aria-pressed={jour === j} aria-label={`${jourCourt(j)} : ${v}`}
          className="group flex h-full flex-1 cursor-pointer flex-col items-center justify-end">
          <span className="mb-1 text-xs font-semibold tabular-nums text-slate-700">{n(v)}</span>
          <span className={`w-6 max-w-[70%] rounded-t transition-colors ${!jour || jour === j ? 'bg-blue-600 group-hover:bg-blue-700' : 'bg-blue-200 group-hover:bg-blue-300'}`} style={{ height: `${v / max * 85}%` }} />
        </button>)}
      </div>
      <div className="mt-2 flex" aria-hidden>{jours.map(([j], i) => <span key={j} className="flex-1 text-center text-xs text-slate-500">{jours.length <= 12 || i % 4 === 0 ? jourCourt(j) : ''}</span>)}</div>
    </section>

    <section className="bg-white rounded-2xl shadow-sm p-5">
      <div className="flex items-center gap-3"><h2 className="font-bold">{jour ? `${jourCourt(jour)} : ${n(visibles.length)}` : `Les plus récentes`}</h2>
        {jour && <button onClick={() => setJour('')} className="cursor-pointer text-sm font-semibold text-blue-700 hover:underline">Voir tous les jours</button>}</div>
      {visibles.length === 0 && <p className="mt-3 text-slate-500">Aucune publication ne correspond.</p>}
      <ul className="mt-2 divide-y divide-slate-100">{visibles.slice(0, combien).map(l => <li key={l.id} className="py-3.5">
        <div className="flex flex-wrap items-center gap-x-3 text-xs text-slate-500">
          <b className="text-sm text-slate-800">{l.auteur ?? SOURCES[l.source]}</b>
          <span>{new Date(l.date).toLocaleString('fr-FR', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' })}</span>
          <span className="rounded-md bg-slate-100 px-1.5 py-0.5 font-semibold text-slate-700">{l.mot}</span>
          {l.langue && <span>{l.langue}</span>}
          {l.likes != null && l.likes > 0 && <span>{n(l.likes)} j'aime</span>}
          {l.lien && <a href={l.lien} target="_blank" rel="noreferrer" className="ml-auto font-semibold text-blue-700 hover:underline">Voir sur Bluesky ↗</a>}
        </div>
        <p className="mt-1 max-w-[75ch] whitespace-pre-line text-sm text-slate-800 [overflow-wrap:anywhere]">{l.texte || '(sans texte)'}</p>
      </li>)}</ul>
      {visibles.length > combien && <button onClick={() => setCombien(combien + PAR_PAGE)} className="mt-3 cursor-pointer rounded-lg border border-slate-300 px-3 py-1.5 text-sm font-semibold hover:bg-slate-50">Afficher {Math.min(PAR_PAGE, visibles.length - combien)} de plus</button>}
    </section>
  </div>
}
