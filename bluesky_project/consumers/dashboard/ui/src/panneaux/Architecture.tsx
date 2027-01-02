import { Fragment, useEffect, useState, type ReactNode } from 'react'
import type { Live } from '../useLive'
import { etats, ajoutsRecents, vientDeSilver, passageValider, NOMS, AGE_MAX, LAG_ALERTE, type Couleur, type Ligne, type NoeudSchema as Noeud } from '../etatPipeline'
import { COULEUR_PARTITION, COULEUR_TYPE } from '../types'
import { BarreDag } from './BarreDag'

const TEINTE: Record<Couleur, string> = { vert: '#10b981', orange: '#f59e0b', rouge: '#ef4444', gris: '#94a3b8' }
const n = (v: number | null | undefined) => v == null ? '—' : v.toLocaleString('fr-FR')

// Les colonnes du schéma : titre, position et largeur, en pixels
const COLONNES: [titre: string, x: number, l: number][] = [
  ['Sources', 0, 204], ['Producers', 234, 200], ['Broker Kafka', 464, 322], ['Consumers', 816, 224], ['Destinations', 1070, 200],
]
const LARGEUR = 1270, HAUTEUR_KAFKA = 964
// Sous les colonnes, une zone à part pour ce qui ne touche plus à Kafka : silver.py lit et écrit des fichiers MinIO
const ZONE_APRES = { y: 992, h: 232 }
const HAUTEUR = ZONE_APRES.y + ZONE_APRES.h
// Position des cases dans ces colonnes
const PLACE: Record<Noeud, [x: number, y: number, l: number, h: number]> = {
  jetstream: [12, 157, 180, 180], producer: [246, 157, 176, 180], kafka: [476, 52, 298, 390],
  stockage: [828, 52, 200, 238], sqlite: [1082, 52, 176, 238],
  live: [828, 304, 200, 200], navigateur: [1082, 304, 176, 200],
  recherche: [12, 466, 180, 180], connecteur: [246, 466, 176, 180], veille: [476, 466, 298, 302],
  valider: [828, 518, 200, 250], quarantaine: [1082, 518, 176, 176], minio: [1082, 708, 176, 244], dlq: [476, 782, 298, 170],
  postgres: [12, 660, 180, 180], pgconnecteur: [246, 660, 176, 180],
  silverpy: [828, 1036, 200, 176], silver: [1082, 1036, 176, 176],
}
const TOPICS: Noeud[] = ['kafka', 'veille', 'dlq']
// Le consumer group de chaque script : GROUPE_SURVEILLE, GROUPE et GROUPE_ARCHIVE dans live.py
const GROUPES: Partial<Record<Noeud, string>> = { stockage: 'g_stockage', live: 'dashboard-live', valider: 'g_validation' }

// Le bouton « Voir les détails » : comment chaque case REÇOIT ses données (une source n'en reçoit pas : pas d'étiquette).
type Mode = 'push' | 'pull' | 'streaming' | 'batch'
const TEINTE_MODE: Record<Mode, string> = {
  push: 'bg-rose-100 text-rose-800', pull: 'bg-sky-100 text-sky-800', streaming: 'bg-teal-100 text-teal-800', batch: 'bg-amber-100 text-amber-900',
}
const CIRCULATION: Record<Noeud, { modes: Mode[]; texte: string }> = {
  jetstream: { modes: [], texte: "Envoie chaque événement dès qu'il arrive." },
  producer: { modes: ['push', 'streaming'], texte: 'Reçoit en continu, tourne sans fin.' },
  kafka: { modes: ['push', 'streaming'], texte: "producer.py lui envoie, on vient y lire." },
  stockage: { modes: ['pull', 'streaming'], texte: 'poll() en boucle, sans fin.' },
  sqlite: { modes: ['push', 'streaming'], texte: 'consumer.py lui envoie des INSERT.' },
  live: { modes: ['pull', 'streaming'], texte: 'poll() en boucle, sans fin.' },
  navigateur: { modes: ['push', 'streaming'], texte: 'live.py lui envoie les ticks.' },
  recherche: { modes: [], texte: 'Ne répond que si on lui demande.' },
  connecteur: { modes: ['pull', 'batch'], texte: "Demande page par page, puis s'arrête." },
  postgres: { modes: [], texte: 'Ne répond que si on lui envoie un SELECT.' },
  pgconnecteur: { modes: ['pull', 'batch'], texte: "Fait un SELECT, puis s'arrête." },
  minio: { modes: ['push', 'batch'], texte: 'valider.py lui envoie un fichier (PUT).' },
  valider: { modes: ['pull', 'batch'], texte: "Trie, puis s'arrête." },
  dlq: { modes: ['push', 'batch'], texte: 'valider.py y met les messages rejetés.' },
  quarantaine: { modes: ['push', 'batch'], texte: 'Un fichier par passage avec rejet.' },
  silverpy: { modes: ['pull', 'batch'], texte: "Lit raw, puis s'arrête." },
  silver: { modes: ['push', 'batch'], texte: 'silver.py remplace le fichier.' },
  veille: { modes: ['push', 'batch'], texte: 'bluesky.py et postgres.py lui envoient.' },
}
const Pastille = ({ m }: { m: Mode }) => <span className={`rounded-md px-1.5 py-0.5 text-[11px] font-bold ${TEINTE_MODE[m]}`}>{m}</span>

const DETAIL: Record<Noeud, { texte: string; commandes: [string, string][] }> = {
  jetstream: { texte: "Non mesuré directement. Vert = des messages arrivent dans Kafka, donc la source fonctionne. Gris = rien n'arrive, sans savoir pourquoi.", commandes: [] },
  producer: { texte: "Déduit de Kafka : si la fin des partitions avance, quelqu'un écrit. À l'arrêt, impossible de distinguer un producer éteint d'une source coupée : il faudrait qu'il publie ses propres métriques.",
    commandes: [['Envoyer 60 s', 'python bluesky_project/producer/producer.py --duree 60']] },
  kafka: { texte: `Leader = le broker qui reçoit les lectures et écritures de la partition. ISR = les répliques à jour. Rouge si aucune mesure n'a réussi depuis ${AGE_MAX} s.`,
    commandes: [['Couper le broker', 'docker stop bluesky-kafka'], ['Le relancer', 'docker start bluesky-kafka']] },
  stockage: { texte: `Script : bluesky_project/consumers/stockage/consumer.py. Il copie chaque message du topic dans SQLite. Lancé plusieurs fois, les consumers du groupe se partagent les partitions (colonne « Lue par »). Lag = fin de la partition − dernier commit. Orange au-delà de ${LAG_ALERTE} messages de retard. Après un kill -9, le groupe reste STABLE jusqu'à l'expiration de la session (45 s par défaut).`,
    commandes: [['Lancer un consumer', 'mkdir -p bluesky_project/data && python bluesky_project/consumers/stockage/consumer.py'], ['Tuer tous les consumers', 'pkill -9 -f stockage/consumer.py']] },
  sqlite: { texte: 'Le nombre de lignes de la table evenements. Il se lit même quand Kafka est arrêté.', commandes: [] },
  live: { texte: 'Script : bluesky_project/consumers/dashboard/live.py. Le backend de cette page. Il lit en « latest » et ne commite rien : pas de lag à mesurer, il ne voit que le direct.', commandes: [] },
  recherche: { texte: "API REST : elle ne répond que si on l'interroge, page par page. Non mesurée directement : verte quand des posts viennent d'arriver dans Kafka.", commandes: [] },
  connecteur: { texte: "Travaille quelques secondes, puis s'arrête : « au repos » est normal, ce n'est pas une panne. La date affichée est celle notée dans etat_connecteurs.json, d'où il repartira (moins 1 h de marge).",
    commandes: [['Lancer (depuis la dernière date notée)', 'python bluesky_project/connecteurs/bluesky.py kafka']] },
  postgres: { texte: "La table mentions, dans le conteneur bluesky-postgres. Le nombre de lignes est mesuré toutes les 2 s. Une ligne ajoutée apparaît ici tout de suite, mais n'arrive dans Kafka qu'au prochain lancement de postgres.py.",
    commandes: [['Ajouter une ligne', `docker exec bluesky-postgres psql -U veille -c "INSERT INTO mentions (mot, texte) VALUES ('kafka', 'Ma nouvelle ligne')"`], ['Voir la table', 'docker exec bluesky-postgres psql -U veille -c "SELECT * FROM mentions ORDER BY updated_at"']] },
  pgconnecteur: { texte: "Prend les lignes dont updated_at est après la date affichée (moins 5 min de marge), les envoie, note la nouvelle date, puis s'arrête. « Au repos » est normal. Il passe au vert quand des messages avec source = postgres-mentions viennent d'arriver.",
    commandes: [['Lancer (depuis la dernière date notée)', 'python bluesky_project/connecteurs/postgres.py']] },
  veille: { texte: 'Un seul topic pour les deux connecteurs : le champ « source » de chaque message dit d\'où il vient. Les doublons dus à la marge de 1 h de bluesky.py y restent, et valider.py les laisse passer : silver.py les écarte ensuite.', commandes: [] },
  minio: { texte: 'Clique sur un fichier pour lire ses messages. Le bucket raw, dans le conteneur bluesky-minio. Les messages acceptés par valider.py : un fichier par lancement, un message JSON par ligne. Kafka efface ses messages au bout de 7 jours, ces fichiers restent. Page web : http://127.0.0.1:9001 (utilisateur veille, mot de passe MINIO_PASSWORD dans bluesky_project/.env).',
    commandes: [] },
  valider: { texte: "Script : bluesky_project/consumers/validation/valider.py. Il vérifie chaque message : champs, types, dates, cohérence. Valide : il est déposé dans MinIO (raw). Invalide : il va dans la DLQ et en quarantaine, avec le motif, et les autres continuent.",
    commandes: [['Envoyer 5 messages piégés', 'python bluesky_project/consumers/validation/envoyer_pieges.py'], ['Trier les nouveaux messages', 'python bluesky_project/consumers/validation/valider.py']] },
  dlq: { texte: "Dead-Letter Queue : les messages rejetés, complets, avec le motif. Kafka les garde 30 jours. Orange = il y a des rejets à examiner.", commandes: [] },
  quarantaine: { texte: "Les mêmes rejets que dans la DLQ, mais en fichiers, gardés sans limite de temps. Après avoir corrigé une règle, on les renvoie dans le topic d'origine : ils repassent par la validation.",
    commandes: [["Rejouer les rejets d'aujourd'hui (jour en UTC)", `python bluesky_project/consumers/validation/valider.py --rejouer ${new Date().toISOString().slice(0, 10)}`]] },
  silver: { texte: "La version propre de raw, écrite par silver.py : une seule ligne par post ou mention, dans un fichier Parquet. C'est ce fichier que lit l'onglet Veille.", commandes: [] },
  silverpy: { texte: "Script : bluesky_project/transformation/silver.py, la dernière tâche du DAG. Ce n'est pas un consumer : il ne lit pas Kafka, il lit tous les fichiers de raw dans MinIO. Il garde une ligne par post ou mention (la plus récente), puis remplace le fichier de silver. Il recalcule tout : relancer ne crée pas de doublon.",
    commandes: [['Recalculer silver', 'python bluesky_project/transformation/silver.py']] },
  navigateur: { texte: 'Chaque onglet reçoit un tick par seconde en WebSocket. Tous reçoivent le même.', commandes: [] },
}

const taille = (o: number) => o < 1000 ? `${o} o` : o < 1e6 ? `${n(Math.round(o / 1000))} Ko` : `${(o / 1e6).toLocaleString('fr-FR', { maximumFractionDigits: 1 })} Mo`
const heure = (a: number) => new Date(a * 1000).toLocaleTimeString('fr-FR')

type Apercu = { total: number; messages: { date: string; source: string; type: string; mot: string | null; texte: string }[] }
// Le contenu d'un fichier de MinIO, demandé à live.py au moment du clic
function ApercuFichier({ cle }: { cle: string }) {
  const [apercu, setApercu] = useState<Apercu | null>(null)
  const [erreur, setErreur] = useState(false)
  useEffect(() => {
    const demande = new AbortController()
    fetch(`/api/fichier?cle=${encodeURIComponent(cle)}`, { signal: demande.signal })
      .then(r => r.ok ? r.json() : Promise.reject(new Error(String(r.status)))).then(setApercu)
      .catch(() => { if (!demande.signal.aborted) setErreur(true) })
    return () => demande.abort()
  }, [cle])
  if (erreur) return <p className="text-sm text-red-700 mt-4">Impossible de lire ce fichier : vérifie que bluesky-minio et live.py tournent.</p>
  if (!apercu) return <p className="text-sm text-slate-500 mt-4">Lecture du fichier…</p>
  return <div className="mt-4">
    <p className="text-xs font-semibold text-slate-600">{cle.split('/').pop()} : {n(apercu.total)} messages{apercu.total > apercu.messages.length && `, les ${apercu.messages.length} plus récents`}</p>
    <div className="mt-1 max-h-96 overflow-y-auto rounded-lg border border-slate-200"><table className="w-full text-xs">
      <thead className="sticky top-0 bg-slate-50"><tr className="text-left text-slate-500">{['Date', 'Envoyé par', 'Mot', 'Texte'].map(c => <th key={c} className="font-medium px-2 py-1.5">{c}</th>)}</tr></thead>
      <tbody>{apercu.messages.map((m, i) => <tr key={i} className="border-t border-slate-100 align-top">
        <td className="px-2 py-1.5 whitespace-nowrap tabular-nums">{new Date(m.date).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' })}</td>
        <td className="px-2 py-1.5 whitespace-nowrap">{SCRIPT[m.source] ?? m.source}</td><td className="px-2 py-1.5">{m.mot}</td>
        <td className="px-2 py-1.5 [overflow-wrap:anywhere]">{m.type.endsWith('.supprimee') && <b>(supprimée) </b>}{m.texte}</td></tr>)}</tbody>
    </table></div>
  </div>
}

type Rejet = { motif: string; a: string; origine: string; original: string }
// Les derniers messages de la DLQ, demandés à live.py quand on clique sur la case
function Rejets() {
  const [rejets, setRejets] = useState<Rejet[] | null>(null)
  const [erreur, setErreur] = useState(false)
  useEffect(() => {
    let ferme = false
    fetch('/api/rejets').then(r => r.ok ? r.json() : Promise.reject(new Error())).then(l => { if (!ferme) setRejets(l) }).catch(() => { if (!ferme) setErreur(true) })
    return () => { ferme = true }
  }, [])
  if (erreur) return <p className="text-sm text-red-700 mt-4">Impossible de lire la DLQ : vérifie que bluesky-kafka et live.py tournent.</p>
  if (!rejets) return <p className="text-sm text-slate-500 mt-4">Lecture de la DLQ…</p>
  if (!rejets.length) return <p className="text-sm text-slate-500 mt-4">Aucun message rejeté.</p>
  return <ul className="mt-4 max-h-96 overflow-y-auto text-xs">{rejets.map(r => <li key={r.origine + r.a} className="border-t border-slate-100 py-2">
    <b className="text-red-700 [overflow-wrap:anywhere]">{r.motif}</b>
    <p className="text-slate-500 mt-0.5">{new Date(r.a).toLocaleString('fr-FR')}, lu dans {r.origine}</p>
    <p className="font-mono mt-0.5 [overflow-wrap:anywhere]">{r.original}</p></li>)}</ul>
}

function Fleche({ de, vers, debit, mesure = true }: { de: Noeud; vers: Noeud; debit: number; mesure?: boolean }) {
  const [x1, y1, l1, h1] = PLACE[de], [x2, y2, l2, h2] = PLACE[vers]
  const ax = x1 + l1, bx = x2
  const descend = vers === 'silverpy'   // de MinIO · raw vers la zone du dessous
  // Une grande case a plusieurs flèches : chacune arrive ou part en face de la petite case
  const retour = vers === 'dlq'   // valider.py réécrit dans Kafka : la flèche repart vers la gauche, puis descend
  const depart = y1 + h1 - 40, arrivee = y2 + 46
  const by = vers === 'veille' ? Math.min(y1 + h1 / 2, y2 + h2 - 30) : y2 + h2 / 2, ay = de === 'kafka' ? by : y1 + h1 / 2
  const d = retour ? `M${x1},${depart} C${x1 - 34},${depart} ${x2 + l2 + 34},${arrivee} ${x2 + l2 + 6},${arrivee}` : descend ? `M${x1 + l1 / 2},${y1 + h1} C${x1 + l1 / 2},${y2 - 50} ${x2 + l2 / 2},${y2 - 110} ${x2 + l2 / 2},${y2 - 6}` : `M${ax},${ay} C${(ax + bx) / 2},${ay} ${(ax + bx) / 2},${by} ${bx - 6},${by}`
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

// Les pointillés autour d'une case. pathLength arrondi à un nombre entier de motifs (16) : pas de raccord visible
const Pointilles = ({ l, h, r = 15 }: { l: number; h: number; r?: number }) => (
  <svg width={l} height={h} className="absolute inset-0 overflow-visible pointer-events-none" aria-hidden>
    <rect className="pointilles" x={1} y={1} width={l - 2} height={h - 2} rx={r} pathLength={16 * Math.round((2 * (l + h) - 1.72 * r) / 16)} />
  </svg>
)

const Chiffre = ({ v, u }: { v: string; u: string }) => (
  <div className="mt-2"><span className="text-2xl font-extrabold tabular-nums">{v}</span><span className="text-xs text-slate-500 ml-1.5">{u}</span></div>
)

// Gardés = fin − début (ce que la rétention n'a pas encore effacé). Écrits = fin (tout depuis la création du topic).
function Topic({ partitions = [], frais }: { partitions?: { debut: number; fin: number }[]; frais: boolean }) {
  const gardes = partitions.reduce((s, p) => s + p.fin - p.debut, 0), ecrits = partitions.reduce((s, p) => s + p.fin, 0)
  return <div className={frais ? '' : 'opacity-40'}>
    <Chiffre v={n(gardes)} u="messages gardés" />
    <p className="text-xs text-slate-500">{n(ecrits)} écrits depuis la création</p>
  </div>
}

// Les dates notées par un connecteur, reconnues au début de leur nom (« bluesky-recherche:kafka », « postgres:mentions »)
function Dates({ dates = {}, prefixe }: { dates?: Record<string, string>; prefixe: string }) {
  const notees = Object.entries(dates).filter(([nom]) => nom.startsWith(prefixe)).slice(0, 2)
  if (!notees.length) return <p className="text-xs text-slate-500 mt-2">aucune date notée</p>
  return notees.map(([nom, date]) => <div key={nom} className="mt-2 text-xs text-slate-500">
    « {nom.slice(prefixe.length)} » jusqu'au<div className="text-sm font-bold text-slate-800 tabular-nums">{new Date(date).toLocaleString('fr-FR', { day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' })}</div></div>)
}
const SCRIPT: Record<string, string> = { 'bluesky-recherche': 'bluesky.py', 'postgres-mentions': 'postgres.py' }

export function Architecture({ live, journal }: { live: Live; journal: Ligne[] }) {
  const [choix, setChoix] = useState<Noeud>('kafka')
  const [fichier, setFichier] = useState('')       // le fichier MinIO dont on affiche le contenu
  const [copie, setCopie] = useState('')
  const [details, setDetails] = useState(false)
  const t = live.tick
  const e = etats(live)
  const frais = e.kafka.couleur !== 'gris' && e.kafka.texte !== 'ne répond pas'   // les mesures Kafka sont récentes
  const ecriture = frais ? t?.debits?.ecriture ?? 0 : 0
  const lecture = frais ? t?.debits?.lecture ?? 0 : 0
  const direct = live.connecte ? t?.msg_s ?? 0 : 0
  const ajoutsBluesky = frais ? ajoutsRecents(live, 'bluesky-recherche') : 0
  const ajoutsPostgres = frais ? ajoutsRecents(live, 'postgres-mentions') : 0
  const validation = frais ? t?.validation : undefined, passage = frais ? passageValider(live) : null
  const acceptes = passage ? passage.n - passage.rejets : 0, rejetes = passage?.rejets ?? 0
  const nettoyage = live.connecte && vientDeSilver(live) ? 1 : 0
  // Les cases où des données passent en ce moment : des pointillés tournent autour (≠ vert simple = ça répond)
  const enTravail: Partial<Record<Noeud, boolean>> = {
    jetstream: ecriture > 0, producer: ecriture > 0, kafka: ecriture > 0, stockage: lecture > 0, sqlite: lecture > 0, live: direct > 0,
    recherche: ajoutsBluesky > 0, connecteur: ajoutsBluesky > 0, postgres: ajoutsPostgres > 0, pgconnecteur: ajoutsPostgres > 0,
    veille: ajoutsBluesky + ajoutsPostgres > 0, minio: acceptes > 0, valider: !!passage || (validation?.lag.membres ?? 0) > 0, dlq: rejetes > 0, quarantaine: rejetes > 0,
    silverpy: nettoyage > 0, silver: nettoyage > 0,
  }
  const dernier = t?.veille?.dernier_ajout
  const rebalance = journal.find(l => l.rebalance)?.rebalance
  const lagMax = Math.max(1, ...(t?.lag.partitions.map(p => p.lag ?? 0) ?? []))
  const types = Object.entries(t?.par_type_s ?? {}).sort((a, b) => b[1] - a[1]).slice(0, 3)

  const contenu: Record<Noeud, ReactNode> = {
    jetstream: !details && <p className="text-xs text-slate-500 mt-2">Serveur public, WebSocket.<br />Il pousse les événements.</p>,
    producer: <Chiffre v={frais ? n(ecriture) : '—'} u="msg/s écrits" />,
    kafka: <>
      <Topic partitions={t?.lag.partitions} frais={frais} />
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
      {!frais && <p className="text-xs text-slate-500 mt-3">{t?.mesure_age != null ? `dernière mesure il y a ${Math.round(t.mesure_age)} s` : 'aucune mesure'}</p>}
    </>,
    stockage: <>
      <Chiffre v={frais ? n(t?.lag.total) : '—'} u="de lag" />
      <p className="text-xs text-slate-500 mt-1">{frais ? `${n(lecture)} msg/s · ${t?.lag.membres} consumer(s)` : ''}</p>
      {/* Un cadre par consumer du groupe, avec les partitions qu'il lit */}
      <div className="flex flex-wrap gap-1 mt-1.5">
        {frais && (t?.lag.consumers ?? []).map(c => <span key={c.id} title={`consumer …${c.id}`} className="flex gap-0.5 rounded-md border border-slate-300 p-0.5">
          {c.partitions.map(p => <i key={p} className="not-italic grid place-items-center w-4 h-4 rounded text-[10px] font-bold text-white" style={{ background: COULEUR_PARTITION[p % 6] }}>{p}</i>)}
          {c.partitions.length === 0 && <i className="not-italic text-[10px] text-slate-500 px-1">en attente</i>}
        </span>)}
      </div>
      {!details && <div className="flex items-end gap-1 h-7 mt-2" title="Lag par partition">
        {frais && t?.lag.partitions.map(p => <div key={p.p} className="flex-1 rounded-t" style={{ background: COULEUR_PARTITION[p.p % 6], height: `${Math.max(4, 100 * (p.lag ?? 0) / lagMax)}%` }} />)}
      </div>}
    </>,
    sqlite: <><Chiffre v={n(t?.lignes)} u="lignes" /><p className="text-xs text-slate-500 mt-1">INSERT OR IGNORE sur event_id</p></>,
    live: <><Chiffre v={n(direct)} u="msg/s lus" />
      <div className="mt-2 text-xs text-slate-600">{!details && types.map(([k, v]) => <div key={k} className="flex items-center gap-1.5"><i className="w-2 h-2 rounded-full" style={{ background: COULEUR_TYPE[k] }} />{k}<b className="ml-auto tabular-nums">{v}</b></div>)}</div></>,
    recherche: !details && <p className="text-xs text-slate-500 mt-2">API REST, searchPosts.<br />On lui demande les posts.</p>,
    connecteur: <Dates dates={t?.dates} prefixe="bluesky-recherche:" />,
    postgres: <><Chiffre v={n(t?.mentions)} u="lignes" /><p className="text-xs text-slate-500 mt-1">table mentions</p></>,
    pgconnecteur: <Dates dates={t?.dates} prefixe="postgres:" />,
    veille: <>
      <Topic partitions={t?.veille?.partitions} frais={frais} />
      <div className={`grid grid-cols-3 gap-2 mt-3 ${frais ? '' : 'opacity-40'}`}>
        {(t?.veille?.partitions ?? []).map(p => <div key={p.p} className="rounded-lg px-2.5 py-1.5" style={{ background: COULEUR_PARTITION[p.p % 6] + '1c' }}>
          <b className="text-xs" style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</b>
          <div className="font-mono font-bold tabular-nums">{n(p.fin - p.debut)}</div></div>)}
      </div>
      {!details && <p className="text-xs text-slate-500 mt-3">{dernier ? `dernier ajout : +${n(dernier.n)} à ${new Date(dernier.a * 1000).toLocaleTimeString('fr-FR')}${dernier.sources ? ` par ${Object.keys(dernier.sources).map(s => SCRIPT[s] ?? s).join(' et ')}` : ''}` : 'aucun ajout depuis le lancement de live.py'}</p>}
    </>,
    valider: <>
      <Chiffre v={n(validation?.lag.total)} u="à trier" />
      {!details && <p className="text-xs text-slate-500 mt-1">{validation?.dernier ? <>dernier passage à {heure(validation.dernier.a)} :<br />{n(validation.dernier.n - validation.dernier.rejets)} valides, {n(validation.dernier.rejets)} rejetés</> : 'aucun passage depuis le lancement de live.py'}</p>}
    </>,
    dlq: <Chiffre v={n(validation?.rejets)} u="messages rejetés" />,
    quarantaine: <>
      <Chiffre v={n(validation?.quarantaine?.fichiers)} u="fichier(s)" />
      {!details && <p className="text-xs text-slate-500 mt-1">{validation?.quarantaine?.a ? `dernier à ${heure(validation.quarantaine.a)}` : 'aucun rejet'}</p>}
    </>,
    minio: <>
      <Chiffre v={n(t?.minio?.fichiers)} u="fichier(s)" />
      {!details && <p className="text-xs text-slate-500 mt-1">{t?.minio?.derniers[0] ? <>{taille(t.minio.octets)}<br />dernier à {heure(t.minio.derniers[0].a)}</> : 'bucket raw'}</p>}
    </>,
    silverpy: !details && <p className="text-xs text-slate-500 mt-2">Lit tout raw, garde une ligne<br />par message, remplace silver.</p>,
    silver: <>
      <Chiffre v={n(t?.minio?.silver?.lignes)} u="lignes" />
      {!details && t?.minio?.silver && <p className="text-xs text-slate-500 mt-1">sans doublon, {taille(t.minio.silver.octets)}<br />mis à jour à {heure(t.minio.silver.a)}</p>}
    </>,
    navigateur: <><Chiffre v={n(t?.onglets)} u="onglet(s)" /><p className="text-xs text-slate-500 mt-1">1 tick par seconde</p></>,
  }

  return (
    <div className="grid gap-5">
      <section className="bg-white rounded-2xl shadow-sm p-5 overflow-x-auto">
        <div className="flex flex-wrap items-center gap-x-5 gap-y-1 text-xs text-slate-600 mb-5">
          {([['vert', 'fonctionne'], ['orange', 'à surveiller'], ['rouge', 'arrêté'], ['gris', 'on ne sait pas, ou inactif']] as [Couleur, string][]).map(([c, l]) =>
            <span key={c} className="flex items-center gap-1.5"><i className="w-2.5 h-2.5 rounded-full" style={{ background: TEINTE[c] }} />{l}</span>)}
          <span className="flex items-center gap-1.5"><span className="relative w-8 h-4"><Pointilles l={32} h={16} r={5} /></span>des données passent</span>
          <span>Pointillés : déduit, pas mesuré. Clique sur une case pour le détail.</span>
          <button onClick={() => setDetails(!details)} aria-pressed={details}
            className="ml-auto cursor-pointer rounded-lg border border-slate-300 px-3 py-1.5 text-sm font-semibold text-slate-700 hover:bg-slate-50">{details ? 'Masquer les détails' : 'Voir les détails'}</button>
        </div>
        {details && <div className="flex flex-wrap items-center gap-x-6 gap-y-2 text-xs text-slate-600 mb-5">
          <b>Comment chaque case reçoit ses données :</b>
          {([['push', "celui qui a les données les envoie"], ['pull', 'celui qui les veut vient les demander'], ['streaming', 'en continu, sans fin'], ['batch', "par paquets, puis ça s'arrête"]] as [Mode, string][]).map(([m, l]) =>
            <span key={m} className="flex items-center gap-1.5"><Pastille m={m} />{l}</span>)}
        </div>}
        <BarreDag />
        <div className="relative mx-auto" style={{ width: LARGEUR, height: HAUTEUR }}>
          {COLONNES.map(([titre, x, l]) => {
            const broker = titre === 'Broker Kafka'
            return <div key={titre} className={`absolute top-0 rounded-2xl ${broker ? 'bg-blue-50 border border-blue-200' : 'bg-slate-50 border border-slate-100'}`} style={{ left: x, width: l, height: HAUTEUR_KAFKA }}>
              <h3 className={`px-3 pt-3.5 text-sm font-bold ${broker ? 'text-blue-900' : 'text-slate-600'}`}>{titre}{broker && <span className="font-medium"> · 3 topics</span>}</h3>
            </div>
          })}
          <div className="absolute inset-x-0 rounded-2xl border border-dashed border-slate-300" style={{ top: ZONE_APRES.y, height: ZONE_APRES.h }}>
            <h3 className="px-4 pt-3.5 text-sm font-bold text-slate-600">Après Kafka : transformation</h3>
            <p className="px-4 mt-1 max-w-md text-sm text-slate-500">Ici, plus de topic ni de consumer. silver.py lit les fichiers de raw, garde une ligne par message et range le résultat dans silver, que l'onglet Veille affiche.</p>
          </div>
          {rebalance && (t?.t ?? 0) * 1000 - rebalance.a < 5000 && <div role="status" className="absolute z-10 rounded-full bg-amber-400 text-amber-950 text-xs font-bold px-3 py-1 shadow" style={{ left: 840, top: 38 }}>
            Rebalance : {rebalance.avant} → {rebalance.apres} consumer{rebalance.apres > 1 ? 's' : ''}
          </div>}
          <svg width={LARGEUR} height={HAUTEUR} className="absolute inset-0" aria-hidden>
            <defs><marker id="pointe" viewBox="0 0 8 8" refX={5} refY={4} markerWidth={4} markerHeight={4} orient="auto"><path d="M0,0L8,4L0,8z" fill="#94a3b8" /></marker></defs>
            <Fleche de="jetstream" vers="producer" debit={ecriture} mesure={false} />
            <Fleche de="producer" vers="kafka" debit={ecriture} />
            <Fleche de="kafka" vers="stockage" debit={lecture} />
            <Fleche de="stockage" vers="sqlite" debit={lecture} />
            <Fleche de="kafka" vers="live" debit={direct} />
            <Fleche de="recherche" vers="connecteur" debit={ajoutsBluesky} mesure={false} />
            <Fleche de="connecteur" vers="veille" debit={ajoutsBluesky} />
            <Fleche de="postgres" vers="pgconnecteur" debit={ajoutsPostgres} />
            <Fleche de="pgconnecteur" vers="veille" debit={ajoutsPostgres} />
            <Fleche de="veille" vers="valider" debit={passage ? 1 : 0} />
            <Fleche de="valider" vers="minio" debit={acceptes} />
            <Fleche de="valider" vers="dlq" debit={rejetes} />
            <Fleche de="valider" vers="quarantaine" debit={rejetes} />
            <Fleche de="minio" vers="silverpy" debit={nettoyage} />
            <Fleche de="silverpy" vers="silver" debit={nettoyage} />
            <Fleche de="live" vers="navigateur" debit={live.connecte ? 1 : 0} />
          </svg>
          {(Object.keys(PLACE) as Noeud[]).map(id => {
            const [x, y, l, h] = PLACE[id]
            return <Fragment key={id}><button onClick={() => setChoix(id)} aria-pressed={choix === id}
              className={`absolute text-left rounded-2xl border-2 p-3.5 cursor-pointer overflow-hidden flex flex-col justify-start bg-white ${choix === id ? 'outline-2 outline-offset-3 outline-slate-400' : ''}`}
              style={{ left: x, top: y, width: l, height: h, borderColor: enTravail[id] ? 'transparent' : TEINTE[e[id].couleur] }}>
              {TOPICS.includes(id)
                ? <span className="flex items-center gap-2"><span className="rounded-md bg-blue-600 text-white text-[11px] font-bold px-1.5 py-0.5">topic</span><span className={`font-mono font-bold ${NOMS[id].length > 20 ? 'text-sm' : ''}`}>{NOMS[id]}</span></span>
                : <span className="font-bold">{NOMS[id]}</span>}
              {GROUPES[id] && <span className="flex items-center gap-1.5 my-1"><span className="rounded-md bg-violet-600 text-white text-[11px] font-bold px-1.5 py-0.5">group</span><span className="font-mono text-xs font-semibold">{GROUPES[id]}</span></span>}
              <span className="flex items-center gap-1.5 text-xs font-semibold text-slate-700"><i className="shrink-0 w-2.5 h-2.5 rounded-full" style={{ background: TEINTE[e[id].couleur] }} />{e[id].texte}</span>
              <div className="w-full">{contenu[id]}</div>
              {details && <div className="mt-auto pt-2 w-full">
                {CIRCULATION[id].modes.length > 0 && <div className="flex gap-1 mb-1">{CIRCULATION[id].modes.map(m => <Pastille key={m} m={m} />)}</div>}
                <p className="text-xs text-slate-600">{CIRCULATION[id].texte}</p>
              </div>}
            </button>
            {enTravail[id] && <div className="absolute pointer-events-none" style={{ left: x, top: y }}><Pointilles l={l} h={h} /></div>}
            </Fragment>
          })}
        </div>
      </section>

      <div className="grid gap-5 lg:grid-cols-2">
        <section className="bg-white rounded-2xl shadow-sm p-5">
          <h2 className="font-bold">{NOMS[choix]} : {e[choix].texte}</h2>
          {GROUPES[choix] && <p className="text-sm mt-1">Consumer group : <b className="font-mono">{GROUPES[choix]}</b></p>}
          <p className="text-sm text-slate-600 mt-1">{DETAIL[choix].texte}</p>
          {(choix === 'kafka' || choix === 'stockage') && t && <table className={`w-full text-xs mt-4 tabular-nums ${frais ? '' : 'opacity-40'}`}>
            <thead><tr className="text-left text-slate-500">{(choix === 'kafka' ? ['Partition', 'Début', 'Fin', 'Leader', 'ISR'] : ['Partition', 'Commit', 'Fin', 'Lag', 'Lue par']).map(c => <th key={c} className="font-medium py-1">{c}</th>)}</tr></thead>
            <tbody>{t.lag.partitions.map(p => {
              const b = t.broker?.find(x => x.p === p.p)
              const cells = choix === 'kafka' ? [n(p.debut), n(p.fin), b?.leader ?? '—', b ? `${b.isr.length} / ${b.repliques.length}` : '—']
                : [p.commit == null ? 'aucun' : n(p.commit), n(p.fin), n(p.lag), t.lag.consumers?.find(c => c.partitions.includes(p.p))?.id ?? 'personne']
              return <tr key={p.p} className="border-t border-slate-100"><td className="py-1.5 font-bold" style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</td>{cells.map((c, i) => <td key={i} className="font-mono">{c}</td>)}</tr>
            })}</tbody></table>}
          {choix === 'veille' && t?.veille && <table className={`w-full text-xs mt-4 tabular-nums ${frais ? '' : 'opacity-40'}`}>
            <thead><tr className="text-left text-slate-500">{['Partition', 'Début', 'Fin'].map(c => <th key={c} className="font-medium py-1">{c}</th>)}</tr></thead>
            <tbody>{t.veille.partitions.map(p => <tr key={p.p} className="border-t border-slate-100"><td className="py-1.5 font-bold" style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</td><td className="font-mono">{n(p.debut)}</td><td className="font-mono">{n(p.fin)}</td></tr>)}</tbody></table>}
          {choix === 'valider' && t?.validation && <table className={`w-full text-xs mt-4 tabular-nums ${frais ? '' : 'opacity-40'}`}>
            <thead><tr className="text-left text-slate-500">{['Partition', 'Commit', 'Fin', 'Lag'].map(c => <th key={c} className="font-medium py-1">{c}</th>)}</tr></thead>
            <tbody>{t.validation.lag.partitions.map(p => <tr key={p.p} className="border-t border-slate-100"><td className="py-1.5 font-bold" style={{ color: COULEUR_PARTITION[p.p % 6] }}>P{p.p}</td><td className="font-mono">{p.commit == null ? 'aucun' : n(p.commit)}</td><td className="font-mono">{n(p.fin)}</td><td className="font-mono">{n(p.lag)}</td></tr>)}</tbody></table>}
          {choix === 'minio' && t?.minio && (t.minio.fichiers === 0 ? <p className="text-sm text-slate-500 mt-4">Aucun fichier pour l'instant.</p> : <table className="w-full text-xs mt-4 tabular-nums">
            <thead><tr className="text-left text-slate-500">{[t.minio.fichiers > 8 ? 'Les 8 derniers fichiers' : 'Fichier', 'Taille', 'Déposé à'].map(c => <th key={c} className="font-medium py-1 pr-3">{c}</th>)}</tr></thead>
            <tbody>{t.minio.derniers.map(f => <tr key={f.cle} className="border-t border-slate-100"><td className="py-1.5 pr-3 font-mono break-all"><button aria-expanded={fichier === f.cle} onClick={() => setFichier(fichier === f.cle ? '' : f.cle)} className="cursor-pointer text-left text-blue-600 hover:underline">{f.cle}</button></td><td className="whitespace-nowrap pr-3">{taille(f.octets)}</td><td>{heure(f.a)}</td></tr>)}</tbody></table>)}
          {choix === 'dlq' && <Rejets key={validation?.rejets} />}
          {choix === 'minio' && fichier && <ApercuFichier key={fichier} cle={fichier} />}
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
