import { useEffect, useRef, useState } from 'react'
import type { Live } from '../useLive'
import type { Evt, Tick } from '../types'

// Un faux live.py : il fabrique chaque seconde un tick de la même forme que le vrai.
// La scène ne sait donc pas d'où viennent les données.
export type Reglages = { ecriture: number; consumers: number }
export const REGLAGES: Reglages = { ecriture: 240, consumers: 3 }
export const CAPACITE = 100          // messages/s qu'un consumer simulé sait traiter
const DUREE_REBALANCE = 3            // secondes pendant lesquelles personne ne lit
const NB = 6

// Un hash simple : même clé → même nombre → même partition (Kafka utilise un autre algorithme, même principe)
const hash = (s: string) => { let h = 2166136261; for (const c of s) h = Math.imul(h ^ c.charCodeAt(0), 16777619); return h >>> 0 }
const LETTRES = 'abcdefghijklmnopqrstuvwxyz234567'
const AUTEURS = Array.from({ length: 60 }, (_, i) =>
  'did:plc:' + Array.from({ length: 12 }, (_, j) => LETTRES[hash(`${i}-${j}`) % 32]).join(''))
const CATS = ['like', 'like', 'like', 'like', 'like', 'post', 'post', 'repost', 'follow', 'follow', 'block', 'autre']

// Partage « range » : des blocs de partitions voisines. Au-delà de 6 consumers, les suivants n'ont rien.
function partager(nb: number) {
  let suivante = 0
  return Array.from({ length: nb }, (_, i) => {
    const combien = Math.floor(NB / nb) + (i < NB % nb ? 1 : 0)
    return { id: `c${i + 1}`, partitions: Array.from({ length: combien }, () => suivante++) }
  })
}

type Fichier = { cle: string; octets: number; a: number }
type Monde = { s: number; fin: number[]; commit: number[]; veille: number[]; total: number; rebalanceJusqua: number; consumers: number; tries: number[]; dernier: { n: number; rejets: number; a: number } | null; fichiers: Fichier[]; nbFichiers: number }
const nouveauMonde = (consumers: number): Monde => ({
  s: 0, fin: [57160, 54655, 52496, 54388, 52524, 55082], commit: [57130, 54630, 52470, 54360, 52500, 55050],
  veille: [223, 213, 252], total: 0, rebalanceJusqua: 0, consumers,
  tries: [223, 213, 252], dernier: null, fichiers: [], nbFichiers: 3,
})

function avancer(m: Monde, r: Reglages): Tick {
  m.s++
  if (m.consumers !== r.consumers) { m.consumers = r.consumers; m.rebalanceJusqua = m.s + DUREE_REBALANCE }
  const rebalance = m.s < m.rebalanceJusqua && r.consumers > 0

  const ecrits = m.fin.map(() => Math.round(r.ecriture / NB * (0.9 + Math.random() * 0.2)))
  ecrits.forEach((e, p) => { m.fin[p] += e })

  const groupe = partager(r.consumers).map(c => rebalance ? { ...c, partitions: [] } : c)
  let lus = 0
  for (const c of groupe) {
    let reste = CAPACITE
    // Il sert d'abord la partition la moins en retard, pour que sa capacité inutilisée profite aux autres
    const ordre = [...c.partitions].sort((a, b) => (m.fin[a] - m.commit[a]) - (m.fin[b] - m.commit[b]))
    ordre.forEach((p, i) => {
      const pris = Math.min(m.fin[p] - m.commit[p], Math.floor(reste / (ordre.length - i)))
      m.commit[p] += pris; reste -= pris; lus += pris
    })
  }

  const ecriture = ecrits.reduce((a, b) => a + b, 0)
  m.total += ecriture
  const derniers: Evt[] = Array.from({ length: Math.min(24, Math.ceil(ecriture / 12)) }, (_, i) => {
    const did = AUTEURS[Math.floor(Math.random() * AUTEURS.length)]
    const p = hash(did) % NB, cat = CATS[Math.floor(Math.random() * CATS.length)]
    return { p, o: m.fin[p] - i - 1, cat, op: 'create', type: cat, did, texte: null }
  })

  // Les deux connecteurs travaillent par à-coups (batch), puis s'arrêtent
  const sources: Record<string, number> = {}
  if (m.s % 12 < 3) sources['bluesky-recherche'] = 8
  if (m.s % 17 < 2) sources['postgres-mentions'] = 1
  const ajoutes = Object.values(sources).reduce((a, b) => a + b, 0)
  for (let i = 0; i < ajoutes; i++) m.veille[(m.s + i) % 3]++

  // valider.py : lancé toutes les 20 s, il prend tout ce qui est nouveau, dépose un fichier, puis commite
  if (m.s % 20 === 8) {
    const nouveaux = m.veille.reduce((a, f, p) => a + f - m.tries[p], 0), a = Date.now() / 1000
    if (nouveaux > 0) {
      m.dernier = { n: nouveaux, rejets: 0, a }; m.tries = [...m.veille]; m.nbFichiers++
      const d = new Date(), deux = (v: number) => String(v).padStart(2, '0')
      m.fichiers = [{ cle: `bluesky/veille/date=${d.toISOString().slice(0, 10)}/messages-${deux(d.getHours())}h${deux(d.getMinutes())}m${deux(d.getSeconds())}.jsonl`, octets: nouveaux * 3000, a }, ...m.fichiers].slice(0, 5)
    }
  }
  const enAttente = m.veille.map((fin, p) => ({ p, fin, commit: m.tries[p], debut: 0, lag: fin - m.tries[p] }))

  const partitions = m.fin.map((fin, p) => ({ p, fin, commit: m.commit[p], debut: 25000, lag: fin - m.commit[p] }))
  return {
    type: 'tick', t: Date.now() / 1000, uptime: m.s, total: m.total, msg_s: ecriture,
    par_type_s: {}, par_type_total: {}, par_op_total: {}, par_partition_s: ecrits, dernier_offset: m.fin.map(f => f - 1), derniers,
    lag: {
      groupe: 'g_stockage', etat: r.consumers === 0 ? 'EMPTY' : rebalance ? 'PREPARING_REBALANCING' : 'STABLE',
      membres: r.consumers, partitions, total: partitions.reduce((a, x) => a + x.lag, 0), consumers: groupe,
    },
    broker: partitions.map(({ p }) => ({ p, leader: 1, repliques: [1], isr: [1] })),
    debits: { ecriture, lecture: lus }, lignes: m.commit.reduce((a, b) => a + b, 0), mesure_age: 0, onglets: 1,
    veille: { partitions: m.veille.map((fin, p) => ({ p, debut: 0, fin })), ajoutes, sources, dernier_ajout: null }, mentions: 6,
    validation: { rejets: 0, quarantaine: { fichiers: 0, a: null }, lag: { groupe: 'g_validation', etat: 'EMPTY', membres: 0, partitions: enAttente, total: enAttente.reduce((a, x) => a + x.lag, 0), consumers: [] }, dernier: m.dernier },
    minio: { fichiers: m.nbFichiers, octets: 0, derniers: m.fichiers },
  }
}

export function useSimulation(actif: boolean, reglages: Reglages): Live {
  const [tick, setTick] = useState<Tick | null>(null)
  const monde = useRef<Monde | null>(null)
  const courants = useRef(reglages)
  useEffect(() => { courants.current = reglages }, [reglages])
  useEffect(() => {
    if (!actif) return
    const pas = () => {
      monde.current ??= nouveauMonde(courants.current.consumers)
      setTick(avancer(monde.current, courants.current))
    }
    pas()
    const id = setInterval(pas, 1000)
    return () => clearInterval(id)
  }, [actif])
  return { connecte: true, tick, debit: [], lagHisto: [] }
}
