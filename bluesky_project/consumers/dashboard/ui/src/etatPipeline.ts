import { useEffect, useRef, useState } from 'react'
import type { Live } from './useLive'

// Les règles « tick → couleur ». Gris = on ne sait pas (≠ rouge = on sait que c'est arrêté).
export type Couleur = 'vert' | 'orange' | 'rouge' | 'gris'
export type Noeud = 'jetstream' | 'producer' | 'kafka' | 'stockage' | 'sqlite' | 'live' | 'navigateur' | 'recherche' | 'connecteur' | 'postgres' | 'pgconnecteur' | 'veille' | 'archiver' | 'minio'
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
// Vrai pendant ALLUME secondes après un commit d'archiver.py : le temps de voir passer les points
export const vientDArchiver = (live: Live) => {
  const t = live.tick, dernier = t?.archive?.dernier
  return !!t && !!dernier && t.t - dernier.a < ALLUME
}

export function etats(live: Live): Record<Noeud, Etat> {
  const t = live.tick
  const inconnu: Etat = { couleur: 'gris', texte: 'inconnu' }
  const veilleInconnue = { recherche: inconnu, connecteur: inconnu, postgres: inconnu, pgconnecteur: inconnu, veille: inconnu, archiver: inconnu, minio: inconnu }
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
  if (t.mesure_age === null || t.mesure_age > AGE_MAX) return {
    ...veilleInconnue, postgres, minio, veille: { couleur: 'rouge', texte: 'ne répond pas' },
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

  // archiver.py est un batch : arrêté entre deux lancements, donc gris, même s'il reste des messages à archiver
  const groupe = t.archive?.lag
  const archiver: Etat = !groupe ? inconnu
    : groupe.membres > 0 ? { couleur: 'vert', texte: 'en cours' }
    : vientDArchiver(live) ? { couleur: 'vert', texte: 'vient d\'archiver' }
    : groupe.total === null ? { couleur: 'gris', texte: 'jamais lancé' }
    : { couleur: 'gris', texte: groupe.total > 0 ? 'au repos, à relancer' : 'au repos, à jour' }

  return {
    archiver, minio,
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

export const NOMS: Record<Noeud, string> = {
  jetstream: 'Bluesky Jetstream', producer: 'producer.py', kafka: 'bluesky.jetstream.v1', stockage: 'consumer.py',
  sqlite: 'SQLite', live: 'live.py', navigateur: 'Navigateur',
  recherche: 'Bluesky recherche', connecteur: 'bluesky.py', postgres: 'PostgreSQL', pgconnecteur: 'postgres.py', veille: 'bluesky.veille.v1',
  archiver: 'archiver.py', minio: 'MinIO',
}

// rebalance : présent si la ligne signale un nouveau partage des partitions (a = heure en ms, pour la vignette)
export type Ligne = { id: number; heure: string; noeud: Noeud; avant: string; apres: Etat; rebalance?: { a: number; avant: number; apres: number } }

const nbConsumers = (nb: number) => `${nb} consumer${nb > 1 ? 's' : ''}`

// Une ligne à chaque changement d'état
export function useJournal(live: Live): Ligne[] {
  const [lignes, setLignes] = useState<Ligne[]>([])
  const precedent = useRef<Record<Noeud, Etat> | null>(null)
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
    const nouvelles = (Object.keys(e) as Noeud[]).filter(n => e[n].texte !== avant[n].texte).map(n => ({
      id: ++numero.current, heure: new Date().toLocaleTimeString('fr-FR'), noeud: n, avant: avant[n].texte, apres: e[n],
    }))
    if (nouvelles.length) setLignes(l => [...nouvelles, ...l].slice(0, 40))
  }, [live])
  return lignes
}
