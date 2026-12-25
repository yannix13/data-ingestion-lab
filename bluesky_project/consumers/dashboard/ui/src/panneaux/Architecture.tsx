import { useState, type ReactNode } from 'react'
import type { Live } from '../useLive'
import { etats, NOMS, AGE_MAX, LAG_ALERTE, type Couleur, type Ligne, type Noeud } from '../etatPipeline'
import { COULEUR_PARTITION, COULEUR_TYPE } from '../types'

const TEINTE: Record<Couleur, string> = { vert: '#10b981', orange: '#f59e0b', rouge: '#ef4444', gris: '#94a3b8' }
const n = (v: number | null | undefined) => v == null ? '—' : v.toLocaleString('fr-FR')

// Position des cases, en pixels, sur un plan de 1300 × 470
const PLACE: Record<Noeud, [x: number, y: number, l: number, h: number]> = {
  jetstream: [0, 150, 180, 170], producer: [230, 150, 190, 170], kafka: [470, 60, 330, 350],
  stockage: [860, 10, 210, 210], sqlite: [1120, 10, 180, 210],
  live: [860, 260, 210, 200], navigateur: [1120, 260, 180, 200],
}

const DETAIL: Record<Noeud, { texte: string; commandes: [string, string][] }> = {
  jetstream: { texte: "Non mesuré directement. Vert = des messages arrivent dans Kafka, donc la source fonctionne. Gris = rien n'arrive, sans savoir pourquoi.", commandes: [] },
  producer: { texte: "Déduit de Kafka : si la fin des partitions avance, quelqu'un écrit. À l'arrêt, impossible de distinguer un producer éteint d'une source coupée : il faudrait qu'il publie ses propres métriques.",
    commandes: [['Envoyer 60 s', 'python bluesky_project/producer/producer.py --duree 60']] },
  kafka: { texte: `Leader = le broker qui reçoit les lectures et écritures de la partition. ISR = les répliques à jour. Rouge si aucune mesure n'a réussi depuis ${AGE_MAX} s.`,
    commandes: [['Couper le broker', 'docker stop bluesky-kafka'], ['Le relancer', 'docker start bluesky-kafka']] },
  stockage: { texte: `Lag = fin de la partition − dernier commit. Orange au-delà de ${LAG_ALERTE} messages de retard. Après un kill -9, le groupe reste STABLE jusqu'à l'expiration de la session (45 s par défaut).`,
    commandes: [['Lancer un consumer', 'mkdir -p bluesky_project/data && python bluesky_project/consumers/stockage/consumer.py'], ['Tuer tous les consumers', 'pkill -9 -f stockage/consumer.py']] },
  sqlite: { texte: 'Le nombre de lignes de la table evenements. Il se lit même quand Kafka est arrêté.', commandes: [] },
  live: { texte: 'Le backend de cette page. Il lit en « latest » et ne commite rien : pas de lag à mesurer, il ne voit que le direct.', commandes: [] },
  navigateur: { texte: 'Chaque onglet reçoit un tick par seconde en WebSocket. Tous reçoivent le même.', commandes: [] },
}

function Fleche({ de, vers, debit, mesure = true }: { de: Noeud; vers: Noeud; debit: number; mesure?: boolean }) {
  const [x1, y1, l1, h1] = PLACE[de], [x2, y2, , h2] = PLACE[vers]
  const ax = x1 + l1, bx = x2
  const by = y2 + h2 / 2, ay = de === 'kafka' ? by : y1 + h1 / 2
  const d = `M${ax},${ay} C${(ax + bx) / 2},${ay} ${(ax + bx) / 2},${by} ${bx - 6},${by}`
  const [duree, points] = debit <= 0 ? [0, 0] : debit < 50 ? [2.4, 2] : debit < 250 ? [1.6, 3] : [1, 4]
  return (
    <g>
      <path d={d} fill="none" stroke={debit > 0 ? '#93c5fd' : '#cbd5e1'} strokeWidth={3} strokeDasharray={mesure ? undefined : '5 6'} markerEnd="url(#pointe)" />
      <g key={duree} className="motion-reduce:hidden">
        {Array.from({ length: points }, (_, i) => (
          <circle key={i} r={5} fill="#3b82f6" opacity={0}>
            <set attributeName="opacity" to="1" begin={`${i * duree / points}s`} />
            <animateMotion path={d} dur={`${duree}s`} begin={`${i * duree / points}s`} repeatCount="indefinite" />
          </circle>))}
      </g>
    </g>
  )
}

const Chiffre = ({ v, u }: { v: string; u: string }) => (
  <div className="mt-2"><span className="text-2xl font-extrabold tabular-nums">{v}</span><span className="text-xs text-slate-500 ml-1.5">{u}</span></div>
)

export function Architecture({ live, journal }: { live: Live; journal: Ligne[] }) {
  const [choix, setChoix] = useState<Noeud>('kafka')
  const [copie, setCopie] = useState('')
  const t = live.tick
  const e = etats(live)
  const frais = e.kafka.couleur !== 'gris' && e.kafka.texte !== 'ne répond pas'   // les mesures Kafka sont récentes
  const ecriture = frais ? t?.debits?.ecriture ?? 0 : 0
  const lecture = frais ? t?.debits?.lecture ?? 0 : 0
  const direct = live.connecte ? t?.msg_s ?? 0 : 0
  const lagMax = Math.max(1, ...(t?.lag.partitions.map(p => p.lag ?? 0) ?? []))
  const types = Object.entries(t?.par_type_s ?? {}).sort((a, b) => b[1] - a[1]).slice(0, 3)

  const contenu: Record<Noeud, ReactNode> = {
    jetstream: <p className="text-xs text-slate-500 mt-2">Serveur public, WebSocket.<br />Il pousse les événements.</p>,
    producer: <Chiffre v={frais ? n(ecriture) : '—'} u="msg/s écrits" />,
    kafka: <>
      <p className="text-xs text-slate-500 mt-1 font-mono">bluesky.jetstream.v1</p>
      <div className={`grid grid-cols-2 gap-2 mt-3 ${frais ? '' : 'opacity-40'}`}>
        {(t?.lag.partitions ?? []).map(p => {
          const b = t?.broker?.find(x => x.p === p.p)
          return <div key={p.p} className="rounded-lg px-2.5 py-1.5" style={{ background: COULEUR_PARTITION[p.p % 6] + '1c' }}>
            <div className="flex justify-between text-xs"><b style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</b>
              <span className="text-slate-500">{b ? (b.leader < 0 ? 'sans leader' : `leader ${b.leader}`) : ''}</span></div>
            <div className="font-mono font-bold tabular-nums">{n(p.fin - p.debut)}</div>
          </div>
        })}
      </div>
      <p className="text-xs text-slate-500 mt-3">{frais ? `${n(t?.lag.partitions.reduce((s, p) => s + p.fin - p.debut, 0))} messages gardés dans le topic` : t?.mesure_age != null ? `dernière mesure il y a ${Math.round(t.mesure_age)} s` : 'aucune mesure'}</p>
    </>,
    stockage: <>
      <Chiffre v={frais ? n(t?.lag.total) : '—'} u="de lag" />
      <p className="text-xs text-slate-500 mt-1">{frais ? `${n(lecture)} msg/s · ${t?.lag.membres} consumer(s)` : ''}</p>
      <div className="flex items-end gap-1 h-12 mt-2" title="Lag par partition">
        {frais && t?.lag.partitions.map(p => <div key={p.p} className="flex-1 rounded-t" style={{ background: COULEUR_PARTITION[p.p % 6], height: `${Math.max(4, 100 * (p.lag ?? 0) / lagMax)}%` }} />)}
      </div>
    </>,
    sqlite: <><Chiffre v={n(t?.lignes)} u="lignes" /><p className="text-xs text-slate-500 mt-1">INSERT OR IGNORE sur event_id</p></>,
    live: <><Chiffre v={n(direct)} u="msg/s lus" />
      <div className="mt-2 text-xs text-slate-600">{types.map(([k, v]) => <div key={k} className="flex items-center gap-1.5"><i className="w-2 h-2 rounded-full" style={{ background: COULEUR_TYPE[k] }} />{k}<b className="ml-auto tabular-nums">{v}</b></div>)}</div></>,
    navigateur: <><Chiffre v={n(t?.onglets)} u="onglet(s)" /><p className="text-xs text-slate-500 mt-1">1 tick par seconde</p></>,
  }

  return (
    <div className="grid gap-5">
      <section className="bg-white rounded-2xl shadow-sm p-5 overflow-x-auto">
        <div className="flex flex-wrap gap-x-5 gap-y-1 text-xs text-slate-600 mb-5">
          {([['vert', 'fonctionne'], ['orange', 'à surveiller'], ['rouge', 'arrêté'], ['gris', 'on ne sait pas, ou inactif']] as [Couleur, string][]).map(([c, l]) =>
            <span key={c} className="flex items-center gap-1.5"><i className="w-2.5 h-2.5 rounded-full" style={{ background: TEINTE[c] }} />{l}</span>)}
          <span>Pointillés : déduit, pas mesuré. Clique sur une case pour le détail.</span>
        </div>
        <div className="relative mx-auto" style={{ width: 1300, height: 470 }}>
          <svg width={1300} height={470} className="absolute inset-0" aria-hidden>
            <defs><marker id="pointe" viewBox="0 0 8 8" refX={5} refY={4} markerWidth={4} markerHeight={4} orient="auto"><path d="M0,0L8,4L0,8z" fill="#94a3b8" /></marker></defs>
            <Fleche de="jetstream" vers="producer" debit={ecriture} mesure={false} />
            <Fleche de="producer" vers="kafka" debit={ecriture} />
            <Fleche de="kafka" vers="stockage" debit={lecture} />
            <Fleche de="stockage" vers="sqlite" debit={lecture} />
            <Fleche de="kafka" vers="live" debit={direct} />
            <Fleche de="live" vers="navigateur" debit={live.connecte ? 1 : 0} />
          </svg>
          {(Object.keys(PLACE) as Noeud[]).map(id => {
            const [x, y, l, h] = PLACE[id]
            return <button key={id} onClick={() => setChoix(id)} aria-pressed={choix === id}
              className="absolute text-left bg-white rounded-2xl border-2 p-3.5 cursor-pointer overflow-hidden flex flex-col justify-start"
              style={{ left: x, top: y, width: l, height: h, borderColor: TEINTE[e[id].couleur], boxShadow: choix === id ? `0 0 0 4px ${TEINTE[e[id].couleur]}33` : undefined }}>
              <span className="font-bold">{NOMS[id]}</span>
              <span className="flex items-center gap-1.5 text-xs font-semibold text-slate-700"><i className="shrink-0 w-2.5 h-2.5 rounded-full" style={{ background: TEINTE[e[id].couleur] }} />{e[id].texte}</span>
              <div className="w-full">{contenu[id]}</div>
            </button>
          })}
        </div>
      </section>

      <div className="grid gap-5 lg:grid-cols-2">
        <section className="bg-white rounded-2xl shadow-sm p-5">
          <h2 className="font-bold">{NOMS[choix]} : {e[choix].texte}</h2>
          <p className="text-sm text-slate-600 mt-1">{DETAIL[choix].texte}</p>
          {(choix === 'kafka' || choix === 'stockage') && t && <table className={`w-full text-xs mt-4 tabular-nums ${frais ? '' : 'opacity-40'}`}>
            <thead><tr className="text-left text-slate-500">{(choix === 'kafka' ? ['Partition', 'Début', 'Fin', 'Leader', 'ISR'] : ['Partition', 'Commit', 'Fin', 'Lag', 'Lue par']).map(c => <th key={c} className="font-medium py-1">{c}</th>)}</tr></thead>
            <tbody>{t.lag.partitions.map(p => {
              const b = t.broker?.find(x => x.p === p.p)
              const cells = choix === 'kafka' ? [n(p.debut), n(p.fin), b?.leader ?? '—', b ? `${b.isr.length} / ${b.repliques.length}` : '—']
                : [p.commit == null ? 'aucun' : n(p.commit), n(p.fin), n(p.lag), t.lag.consumers?.find(c => c.partitions.includes(p.p))?.id ?? 'personne']
              return <tr key={p.p} className="border-t border-slate-100"><td className="py-1.5 font-bold" style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</td>{cells.map((c, i) => <td key={i} className="font-mono">{c}</td>)}</tr>
            })}</tbody></table>}
          {DETAIL[choix].commandes.map(([nom, cmd]) => <div key={cmd} className="mt-4">
            <div className="flex justify-between text-xs font-semibold text-slate-600"><span>{nom}</span>
              <button className="cursor-pointer text-blue-600 hover:underline" onClick={() => navigator.clipboard.writeText(cmd).then(() => setCopie(cmd))}>{copie === cmd ? 'copié' : 'copier'}</button></div>
            <pre className="mt-1 bg-slate-900 text-slate-100 text-xs rounded-lg p-2.5 whitespace-pre-wrap break-all">{cmd}</pre>
          </div>)}
        </section>

        <section className="bg-white rounded-2xl shadow-sm p-5">
          <h2 className="font-bold">Journal</h2>
          {journal.length === 0 && <p className="text-sm text-slate-500 mt-1">Aucun changement d'état depuis l'ouverture de la page.</p>}
          <ul className="mt-2 max-h-80 overflow-y-auto text-sm">{journal.map(l => (
            <li key={l.id} className="flex gap-3 py-1.5 border-t border-slate-100 first:border-0"><span className="font-mono text-xs text-slate-500 pt-0.5">{l.heure}</span>
              <span><b>{NOMS[l.noeud]}</b> : {l.avant} → <b className="inline-flex items-center gap-1.5"><i className="w-2 h-2 rounded-full" style={{ background: TEINTE[l.apres.couleur] }} />{l.apres.texte}</b></span></li>))}</ul>
        </section>
      </div>
    </div>
  )
}
