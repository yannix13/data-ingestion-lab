import { useEffect, useState, type ReactNode } from 'react'
import { ListeAlertes, type Alertes } from '../Alertes'
import { Logs } from './Logs'

// L'onglet Monitoring : les 4 métriques de metriques.py, et l'historique des passages de valider.py
type Etat = 'ok' | 'attention' | 'alerte' | 'inconnu'
type Mesure = { valeur: number | null; etat: Etat; seuils?: [number, number] }
type Passage = { a: number; nouveaux: number; relus: number; rejets: number; latence_h: number | null }
type Metriques = { fraicheur: Mesure; volume: Mesure; latence: Mesure; rejet: Mesure & { rejets: number; lus: number }; passages: Passage[] }

const ETATS: Record<Etat, [texte: string, signe: string, classe: string]> = {
  ok: ['normal', '✓', 'bg-emerald-50 text-emerald-800'], attention: ['à surveiller', '!', 'bg-amber-100 text-amber-900'],
  alerte: ['alerte', '✕', 'bg-red-100 text-red-800'], inconnu: ['pas de donnée', '?', 'bg-slate-100 text-slate-600'],
}
const NOUVEAUX = '#257de0', REJETES = '#ec4647'
const n = (v: number, decimales = 0) => v.toLocaleString('fr-FR', { maximumFractionDigits: decimales })
const duree = (h: number | null) => h === null ? '—' : h < 1 ? `${Math.round(h * 60)} min` : h < 48 ? `${Math.floor(h)} h ${String(Math.floor(h % 1 * 60)).padStart(2, '0')}` : `${n(h / 24, 1)} jours`
const seuils = (m: Mesure, unite: string) => m.seuils ? `À surveiller après ${m.seuils[0]} ${unite}, alerte après ${m.seuils[1]} ${unite}` : ''
const quand = (a: number) => new Date(a * 1000).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' })

// Une carte se déplie au clic : d'où viennent ses seuils
function Carte({ nom, mesure, valeur, aide, seuil, children }: { nom: string; mesure: Mesure; valeur: string; aide: string; seuil: string; children: ReactNode }) {
  const [texte, signe, classe] = ETATS[mesure.etat]
  return <details className="group bg-white rounded-2xl shadow-sm">
    <summary className="cursor-pointer list-none rounded-2xl p-5 hover:bg-slate-50 [&::-webkit-details-marker]:hidden">
      <div className="flex items-center justify-between gap-2"><h2 className="font-bold">{nom}</h2>
        <span className={`rounded-md px-2 py-0.5 text-xs font-semibold ${classe}`}><span aria-hidden>{signe}</span> {texte}</span></div>
      <p className="mt-3 text-3xl font-extrabold">{valeur}</p>
      <p className="mt-1 text-sm text-slate-600 xl:min-h-10">{aide}</p>
      <p className="mt-3 flex items-center justify-between gap-2 text-xs text-slate-500">{seuil}
        <svg width="10" height="6" viewBox="0 0 10 6" aria-hidden className="shrink-0 group-open:rotate-180"><path d="M1 1l4 4 4-4" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" /></svg></p>
    </summary>
    <div className="grid gap-2 border-t border-slate-100 px-5 py-4 text-sm text-slate-700">{children}</div>
  </details>
}

export function Monitoring({ alertes }: { alertes: Alertes | null }) {
  const [m, setM] = useState<Metriques | null>(null)
  const [erreur, setErreur] = useState(false)
  const [survol, setSurvol] = useState<number | null>(null)
  useEffect(() => {
    let ferme = false
    const lire = () => fetch('/api/metriques').then(r => r.ok ? r.json() : Promise.reject(new Error())).then(d => { if (!ferme) { setM(d); setErreur(false) } }).catch(() => { if (!ferme) setErreur(true) })
    lire()
    const minuteur = setInterval(lire, 10000)
    return () => { ferme = true; clearInterval(minuteur) }
  }, [])

  const panne = <p role="status" className="rounded-xl bg-red-50 px-4 py-3 text-sm text-red-800">Mesure impossible : vérifie que bluesky-minio et live.py tournent.{m && ' Les chiffres ci-dessous datent de la dernière mesure réussie.'}</p>
  if (!m) return erreur ? <div className="grid gap-5"><ListeAlertes alertes={alertes} />{panne}</div> : <p className="p-10 text-center text-slate-600">Calcul des métriques…</p>
  const max = Math.max(1, ...m.passages.map(p => p.nouveaux + p.rejets)), vu = survol === null ? null : m.passages[survol]
  return <div className="grid gap-5">
    <ListeAlertes alertes={alertes} />
    {erreur && panne}
    <div className="grid items-start gap-5 sm:grid-cols-2 xl:grid-cols-4">
      <Carte nom="Fraîcheur" mesure={m.fraicheur} valeur={duree(m.fraicheur.valeur)} aide="Âge du message le plus récent." seuil={seuils(m.fraicheur, 'h')}>
        <p>Le DAG passe toutes les 12 h. Juste avant un passage, le message le plus récent a donc environ 12 h : c'est normal.</p>
        <p><b>13 h</b> : 12 h plus 1 h de tolérance. Au-delà, un passage a sans doute été manqué.</p>
        <p><b>25 h</b> : deux passages manqués.</p>
        <p className="text-slate-500">Le cours alerte à 2 h, pour un flux continu. Ce seuil sonnerait ici tous les jours pour rien.</p>
      </Carte>
      <Carte nom="Volume" mesure={m.volume} valeur={n(m.volume.valeur ?? 0)} aide="Nouveaux messages sur 24 h." seuil="Alerte si aucun nouveau message">
        <p>En 24 h, il y a toujours quelques posts sur notre mot-clé. Zéro veut donc dire que quelque chose est cassé, même si le DAG est vert.</p>
        <p className="text-slate-500">Seuil provisoire : 1 seul message serait encore « normal ». Le cours compare au volume habituel, à ± 20 % près. Il nous faut une ou deux semaines de passages réguliers pour le connaître.</p>
      </Carte>
      <Carte nom="Latence" mesure={m.latence} valeur={duree(m.latence.valeur)} aide="Entre la date d'un message et son rangement dans MinIO, médiane du dernier passage." seuil={seuils(m.latence, 'h')}>
        <p>Un message attend le passage suivant, entre 0 et 12 h. La moitié attend donc moins de 6 h environ : c'est la médiane normale.</p>
        <p><b>9 h</b> : entre 6 h (normal) et 12 h (un passage manqué).</p>
        <p><b>15 h</b> : entre 12 h (un passage manqué) et 18 h (deux).</p>
        <p className="text-slate-500">Estimation pour des posts répartis sur toute la journée, à ajuster avec de vrais passages.</p>
      </Carte>
      <Carte nom="Taux de rejet" mesure={m.rejet} valeur={m.rejet.valeur === null ? '—' : `${n(m.rejet.valeur, 1)} %`} aide={`${n(m.rejet.rejets)} rejetés sur ${n(m.rejet.lus)} lus en 24 h.`} seuil={seuils(m.rejet, '%')}>
        <p>Ces deux seuils viennent du cours : moins de 1 % est normal, plus de 5 % déclenche une alerte.</p>
        <p>Au-delà de 5 %, la source a souvent changé de format sans prévenir, ou une de nos règles est trop stricte.</p>
        <p className="text-slate-500">Les motifs sont dans Architecture, case bluesky.veille.v1.dlq.</p>
      </Carte>
    </div>

    <section className="bg-white rounded-2xl shadow-sm p-5">
      <div className="flex flex-wrap items-baseline gap-x-5 gap-y-1"><h2 className="font-bold">Les {m.passages.length} derniers passages</h2>
        <span className="flex items-center gap-1.5 text-xs text-slate-600"><i className="h-2.5 w-2.5 rounded-sm" style={{ background: NOUVEAUX }} />nouveaux</span>
        <span className="flex items-center gap-1.5 text-xs text-slate-600"><i className="h-2.5 w-2.5 rounded-sm" style={{ background: REJETES }} />rejetés</span>
        <span className="ml-auto min-h-4 text-xs text-slate-600">{vu && `${quand(vu.a)} : ${n(vu.nouveaux)} nouveaux, ${n(vu.relus)} déjà connus, ${n(vu.rejets)} rejetés`}</span></div>
      <div className="mt-5 flex h-44 items-end border-b border-slate-300" onPointerLeave={() => setSurvol(null)}>
        {m.passages.map((p, i) => <div key={p.a} onPointerEnter={() => setSurvol(i)} className={`flex h-full flex-1 flex-col items-center justify-end gap-0.5 rounded-t ${survol === i ? 'bg-slate-100' : ''}`}>
          <span className="text-xs text-slate-600">{n(p.nouveaux + p.rejets)}</span>
          {p.rejets > 0 && <i className="w-6 shrink-0 rounded-t" style={{ background: REJETES, height: `${Math.max(2, 82 * p.rejets / max)}%` }} />}
          {p.nouveaux > 0 && <i className={`w-6 shrink-0 ${p.rejets ? '' : 'rounded-t'}`} style={{ background: NOUVEAUX, height: `${Math.max(2, 82 * p.nouveaux / max)}%` }} />}
        </div>)}
      </div>
      <div className="flex">{m.passages.map(p => <span key={p.a} className="flex-1 pt-1.5 text-center text-xs text-slate-500">{quand(p.a).split(' ').map(x => <span key={x} className="block">{x}</span>)}</span>)}</div>

      <div className="mt-6 overflow-x-auto"><table className="w-full text-sm tabular-nums">
        <thead><tr className="text-left text-xs text-slate-500">{['Passage', 'Nouveaux', 'Déjà connus', 'Rejetés', 'Latence médiane'].map(c => <th key={c} className="py-1.5 pr-4 font-medium">{c}</th>)}</tr></thead>
        <tbody>{[...m.passages].reverse().map(p => <tr key={p.a} className="border-t border-slate-100">
          <td className="py-1.5 pr-4">{quand(p.a)}</td><td>{n(p.nouveaux)}</td><td>{n(p.relus)}</td><td className={p.rejets ? 'font-semibold text-red-700' : ''}>{n(p.rejets)}</td><td>{duree(p.latence_h)}</td></tr>)}</tbody>
      </table></div>
    </section>
    <Logs />
  </div>
}
