import { CatmullRomCurve3, Vector3 } from 'three'
import type { Live } from '../useLive'
import { AGE_MAX, ajoutsDe, passageValider, type Couleur, type Noeud } from '../etatPipeline'

export const TEINTE: Record<Couleur, string> = { vert: '#10b981', orange: '#f59e0b', rouge: '#ef4444', gris: '#94a3b8' }
// Tout est blanc, la seule couleur est celle des messages
export const PAPIER = '#e3e6ea', ROUGE = '#ee3a14'
export const n = (v: number | null | undefined) => v == null ? '—' : Math.round(v).toLocaleString('fr-FR')
export const CALME = matchMedia('(prefers-reduced-motion: reduce)').matches   // réglage système « réduire les animations »

// Où poser chaque élément, et ce qu'on en dit
export const PLACE: Record<Noeud, [x: number, z: number]> = {
  jetstream: [-10.5, -4.4], producer: [-5.8, -4.4], kafka: [0, -4.4], stockage: [5.8, -6.4], sqlite: [10.5, -6.4],
  live: [5.8, -1.2], navigateur: [10.5, -1.2],
  recherche: [-10.5, 1], connecteur: [-5.8, 1], postgres: [-10.5, 6], pgconnecteur: [-5.8, 6], veille: [0, 3.5],
  valider: [5.8, 3.5], minio: [10.5, 3.5],
}
export const TEXTES: Record<Noeud, string> = {
  jetstream: "Le serveur public de Bluesky. Il pousse chaque événement par WebSocket, sans qu'on le demande.",
  producer: "Reçoit le flux et écrit chaque événement dans Kafka, avec l'auteur (did) comme clé.",
  kafka: "Le journal, découpé en 6 partitions. Lire un message ne l'efface pas : c'est la rétention qui supprime les plus anciens.",
  stockage: 'Le groupe g_stockage. Il lit à son rythme, écrit en base, puis commite sa position.',
  sqlite: "La base finale. INSERT OR IGNORE sur event_id : un message relu ne crée pas de doublon.",
  live: "Le groupe dashboard-live. Il lit le même topic que consumer.py sans le gêner : chaque groupe a ses propres offsets.",
  navigateur: 'Cette page. Elle reçoit un tick par seconde en WebSocket.',
  recherche: "L'API de recherche. Elle ne répond que si on l'interroge, page par page.",
  connecteur: "Interroge l'API, écrit les posts trouvés, note la date atteinte, puis s'arrête.",
  postgres: 'La table mentions. Elle ne prévient personne : il faut aller la lire.',
  pgconnecteur: 'Lit les lignes modifiées depuis la dernière date notée, les envoie, puis s\'arrête.',
  veille: 'Le topic des deux connecteurs, en 3 partitions. valider.py vient le lire de temps en temps.',
  valider: "Le groupe g_validation. Il vérifie ce qui est arrivé depuis son dernier commit, dépose les messages valides dans MinIO, commite, puis s'arrête.",
  minio: "Le stockage des fichiers. Kafka finit par effacer ses messages, ces fichiers restent : on peut toujours les relire.",
}

// Ce que la scène affiche, tiré du dernier tick. Une mesure Kafka trop vieille compte comme « rien ne circule ».
export function mesures(live: Live) {
  const t = live.tick
  const frais = live.connecte && t?.mesure_age != null && t.mesure_age <= AGE_MAX
  const ecriture = frais ? t.debits?.ecriture ?? 0 : 0, lecture = frais ? t.debits?.lecture ?? 0 : 0
  const directs = live.connecte ? t?.msg_s ?? 0 : 0
  const bsky = frais ? ajoutsDe(live, 'bluesky-recherche') : 0, pg = frais ? ajoutsDe(live, 'postgres-mentions') : 0
  const gardes = t?.lag.partitions.length ? t.lag.partitions.map(p => p.fin - p.debut) : Array<number>(6).fill(0)
  const gardesVeille = t?.veille?.partitions.map(p => p.fin - p.debut) ?? [0, 0, 0]
  // valider.py travaille par lot : on étale son dernier lot sur les quelques secondes où il est affiché
  const archives = frais && passageValider(live) ? Math.max(1, (t.validation?.dernier?.n ?? 0) / 6) : 0
  const fichiers = t?.minio?.fichiers ?? 0
  const somme = (l: number[]) => n(l.reduce((a, b) => a + b, 0))
  // La part de chaque partition, mesurée par live.py ; à défaut, on suppose un partage égal
  const parts = gardes.map((_, p) => directs > 0 ? (t?.par_partition_s[p] ?? 0) / directs : 1 / gardes.length)
  const valeur: Partial<Record<Noeud, string>> = {
    producer: `${n(ecriture)} msg/s`, kafka: `${somme(gardes)} messages`, stockage: `lag ${n(t?.lag.total)}`, sqlite: `${n(t?.lignes)} lignes`,
    live: `${n(directs)} msg/s`, veille: `${somme(gardesVeille)} messages`, postgres: `${n(t?.mentions)} lignes`,
    valider: `lag ${n(t?.validation?.lag.total)}`, minio: t?.minio ? `${n(fichiers)} fichier${fichiers > 1 ? 's' : ''}` : '—',
  }
  return { t, ecriture, lecture, directs, bsky, pg, archives, fichiers, gardes, gardesVeille, parts, valeur }
}

export type Point = [x: number, y: number, z: number]
// Une ligne qui passe par des points ; entre deux points, elle part et arrive à l'horizontale
export function tracer(points: Point[]) {
  const trace: Vector3[] = []
  for (let i = 1; i < points.length; i++) {
    const [x1, y1, z1] = points[i - 1], [x2, y2, z2] = points[i]
    for (let k = i > 1 ? 1 : 0; k <= 16; k++) {
      const t = k / 16, s = t * t * (3 - 2 * t)
      trace.push(new Vector3(x1 + (x2 - x1) * t, y1 + (y2 - y1) * s, z1 + (z2 - z1) * s))
    }
  }
  return { courbe: new CatmullRomCurve3(trace), pas: trace.length * 3 }
}
