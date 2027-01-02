import { useEffect, useRef, useState } from 'react'
import type { Live } from './useLive'

// Les règles « tick → couleur ». Gris = on ne sait pas (≠ rouge = on sait que c'est arrêté).
export type Couleur = 'vert' | 'orange' | 'rouge' | 'gris'
export type Noeud = 'jetstream' | 'producer' | 'kafka' | 'stockage' | 'sqlite' | 'live' | 'navigateur' | 'recherche' | 'connecteur' | 'postgres' | 'pgconnecteur' | 'veille' | 'valider' | 'minio'
export type NoeudSchema = Noeud | 'dlq' | 'quarantaine' | 'silverpy' | 'silver'      // l'onglet Architecture a plus de cases que la Vue 3D
export type Etat = { couleur: Couleur; texte: string }

export const AGE_MAX = 6          // secondes : au-delà, les mesures Kafka sont considérées comme périmées
export const LAG_ALERTE = 1000

// Combien de messages ce connecteur vient d'écrire, d'après le champ « source » des messages
export const ajoutsDe = (live: Live, source: string) => live.tick?.veille?.sources?.[source] ?? 0

// Un script batch travaille parfois moins d'une seconde : sa case reste allumée ce temps-là après son dernier envoi
const ALLUME = 6   // secondes
// Comme ajoutsDe, mais la valeur reste visible ALLUME secondes
export const ajoutsRecents = (live: Live, source: string) => {
  const t = live.tick, vu = t?.veille?.dernier_ajout?.par_source?.[source]
  return t && vu && t.t - vu.a < ALLUME ? vu.n : ajoutsDe(live, source)
}
// Le dernier passage de valider.py, pendant ALLUME secondes
export const passageValider = (live: Live) => {
  const t = live.tick, dernier = t?.validation?.dernier
  return t && dernier && t.t - dernier.a < ALLUME ? dernier : null
}
// Vrai pendant ALLUME secondes après que silver.py a remplacé son fichier
export const vientDeSilver = (live: Live) => {
  const t = live.tick, a = t?.minio?.silver?.change_a
  return !!t && !!a && t.t - a < ALLUME
}

export function etats(live: Live): Record<NoeudSchema, Etat> {
  const t = live.tick
  const inconnu: Etat = { couleur: 'gris', texte: 'inconnu' }
  const veilleInconnue = { recherche: inconnu, connecteur: inconnu, postgres: inconnu, pgconnecteur: inconnu, veille: inconnu, valider: inconnu, minio: inconnu, silverpy: inconnu, silver: inconnu, dlq: inconnu, quarantaine: inconnu }
  if (!live.connecte || !t) return {
    ...veilleInconnue,
    jetstream: inconnu, producer: inconnu, kafka: inconnu, stockage: inconnu, sqlite: inconnu,
    live: { couleur: 'rouge', texte: 'live.py injoignable' }, navigateur: { couleur: 'orange', texte: 'déconnecté' },
  }
  const lignes: Etat = t.lignes == null ? { couleur: 'gris', texte: 'pas de base lisible' } : { couleur: 'vert', texte: 'base lisible' }
  const navigateur: Etat = { couleur: 'vert', texte: 'connecté' }
  if (t.mesure_age === undefined) return {
    ...veilleInconnue,
    jetstream: inconnu, producer: inconnu, kafka: inconnu, stockage: inconnu, sqlite: inconnu,
    live: { couleur: 'orange', texte: 'ancienne version : relance live.py' }, navigateur,
  }
  const postgres: Etat = t.mentions === undefined ? { couleur: 'gris', texte: 'ancienne version : relance live.py' }
    : t.mentions === null ? { couleur: 'rouge', texte: 'ne répond pas' } : { couleur: 'vert', texte: 'répond' }
  const minio: Etat = t.minio === undefined ? { couleur: 'gris', texte: 'ancienne version : relance live.py' }
    : t.minio === null ? { couleur: 'rouge', texte: 'ne répond pas' } : { couleur: 'vert', texte: 'répond' }
  const silver: Etat = !t.minio || t.minio.silver === undefined ? minio
    : t.minio.silver === null ? { couleur: 'gris', texte: 'pas encore de fichier' }
    : { couleur: 'vert', texte: vientDeSilver(live) ? 'vient d\'être mis à jour' : 'fichier présent' }
  const silverpy: Etat = !t.minio?.silver ? inconnu
    : vientDeSilver(live) ? { couleur: 'vert', texte: 'vient de nettoyer' } : { couleur: 'gris', texte: 'au repos' }
  if (t.mesure_age === null || t.mesure_age > AGE_MAX) return {
    ...veilleInconnue, postgres, minio, silverpy, silver, veille: { couleur: 'rouge', texte: 'ne répond pas' },
    jetstream: inconnu, producer: inconnu, stockage: inconnu, sqlite: lignes, navigateur,
    kafka: { couleur: 'rouge', texte: 'ne répond pas' }, live: { couleur: 'orange', texte: 'attend Kafka' },
  }

  const ecrit = (t.debits?.ecriture ?? 0) > 0
  const sansLeader = (t.broker ?? []).some(p => p.leader < 0)
  const { etat, membres, total } = t.lag
  let stockage: Etat
  if (etat.includes('REBALANCING')) stockage = { couleur: 'orange', texte: 'rebalance en cours' }
  else if (membres === 0 && total === null) stockage = { couleur: 'gris', texte: 'jamais lancé' }
  else if (membres === 0) stockage = total ? { couleur: 'rouge', texte: 'arrêté, avec du retard' } : { couleur: 'gris', texte: 'arrêté, à jour' }
  else if ((total ?? 0) > LAG_ALERTE) stockage = { couleur: 'orange', texte: 'en retard' }
  else stockage = { couleur: 'vert', texte: 'suit le flux' }

  // Un connecteur travaille quelques secondes puis s'arrête : gris « au repos » est son état normal
  const ajoute = ajoutsRecents(live, 'bluesky-recherche') > 0
  const veille: Etat = t.veille === undefined ? { couleur: 'gris', texte: 'ancienne version : relance live.py' }
    : t.veille === null ? { couleur: 'gris', texte: 'topic pas encore créé' } : { couleur: 'vert', texte: 'répond' }

  // valider.py est un batch : arrêté entre deux lancements, donc gris, même s'il reste des messages à trier
  const validation = t.validation
  const tri: Record<'valider' | 'dlq' | 'quarantaine', Etat> = !validation ? { valider: inconnu, dlq: inconnu, quarantaine: inconnu } : {
    valider: validation.lag.membres > 0 ? { couleur: 'vert', texte: 'en cours' }
      : passageValider(live) ? { couleur: 'vert', texte: 'vient de trier' }
      : { couleur: 'gris', texte: (validation.lag.total ?? 0) > 0 ? 'au repos, à relancer' : 'au repos, à jour' },
    dlq: validation.rejets > 0 ? { couleur: 'orange', texte: 'des rejets à examiner' } : { couleur: 'vert', texte: 'vide' },
    quarantaine: validation.quarantaine ? { couleur: 'vert', texte: 'répond' } : { couleur: 'rouge', texte: 'ne répond pas' },
  }

  return {
    ...tri, minio, silverpy, silver,
    recherche: ajoute ? { couleur: 'vert', texte: 'déduit : elle répond' } : { couleur: 'gris', texte: 'attend une demande' },
    connecteur: ajoute ? { couleur: 'vert', texte: 'déduit : il écrit' } : { couleur: 'gris', texte: 'au repos' },
    postgres,
    pgconnecteur: ajoutsRecents(live, 'postgres-mentions') > 0 ? { couleur: 'vert', texte: 'il vient d\'écrire' } : { couleur: 'gris', texte: 'au repos' },
    veille,
    jetstream: ecrit ? { couleur: 'vert', texte: 'déduit : ça arrive' } : inconnu,
    producer: ecrit ? { couleur: 'vert', texte: 'déduit : il écrit' } : { couleur: 'gris', texte: 'aucune écriture' },
    kafka: sansLeader ? { couleur: 'rouge', texte: 'partition sans leader' } : { couleur: 'vert', texte: 'répond' },
    stockage, sqlite: lignes, live: { couleur: 'vert', texte: 'abonné' }, navigateur,
  }
}

export const NOMS: Record<NoeudSchema, string> = {
  jetstream: 'Bluesky Jetstream', producer: 'producer.py', kafka: 'bluesky.jetstream.v1', stockage: 'consumer.py',
  sqlite: 'SQLite', live: 'live.py', navigateur: 'Navigateur',
  recherche: 'Bluesky recherche', connecteur: 'bluesky.py', postgres: 'PostgreSQL', pgconnecteur: 'postgres.py', veille: 'bluesky.veille.v1',
  valider: 'valider.py', minio: 'MinIO · raw', dlq: 'bluesky.veille.v1.dlq', quarantaine: 'MinIO · quarantine',
  silverpy: 'silver.py', silver: 'MinIO · silver',
}

// rebalance : présent si la ligne signale un nouveau partage des partitions (a = heure en ms, pour la vignette)
export type Ligne = { id: number; heure: string; noeud: NoeudSchema; avant: string; apres: Etat; rebalance?: { a: number; avant: number; apres: number } }

const nbConsumers = (nb: number) => `${nb} consumer${nb > 1 ? 's' : ''}`

// Une ligne à chaque changement d'état
export function useJournal(live: Live): Ligne[] {
  const [lignes, setLignes] = useState<Ligne[]>([])
  const precedent = useRef<Record<NoeudSchema, Etat> | null>(null)
  const numero = useRef(0)
  const partage = useRef<{ cle: string; nb: number } | null>(null)   // qui lit quoi, à la dernière mesure stable
  useEffect(() => {
    if (!live.tick) return
    const e = etats(live)
    // Rebalance = le groupe est stable, mais ses partitions ne sont plus réparties comme avant.
    // On compare le résultat, car le rebalance lui-même est souvent trop court pour être vu entre deux mesures.
    const { etat, consumers = [] } = live.tick.lag
    if (etat === 'STABLE' || etat === 'EMPTY') {
      const cle = consumers.map(c => `${c.id}:${c.partitions.join()}`).sort().join('|')
      const ancien = partage.current
      partage.current = { cle, nb: consumers.length }
      if (ancien && ancien.cle !== cle && consumers.length > 0) {
        const ligne: Ligne = {
          id: ++numero.current, heure: new Date().toLocaleTimeString('fr-FR'), noeud: 'stockage', avant: nbConsumers(ancien.nb),
          apres: { couleur: 'orange', texte: `rebalance, ${nbConsumers(consumers.length)}` },
          rebalance: { a: Date.now(), avant: ancien.nb, apres: consumers.length },
        }
        setLignes(l => [ligne, ...l].slice(0, 40))
      }
    }
    const avant = precedent.current
    precedent.current = e
    if (!avant) return
    const nouvelles = (Object.keys(e) as NoeudSchema[]).filter(n => e[n].texte !== avant[n].texte).map(n => ({
      id: ++numero.current, heure: new Date().toLocaleTimeString('fr-FR'), noeud: n, avant: avant[n].texte, apres: e[n],
    }))
    if (nouvelles.length) setLignes(l => [...nouvelles, ...l].slice(0, 40))
  }, [live])
  return lignes
}
