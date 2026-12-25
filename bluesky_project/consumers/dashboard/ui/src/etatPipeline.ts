import { useEffect, useRef, useState } from 'react'
import type { Live } from './useLive'

// Les règles « tick → couleur ». Gris = on ne sait pas (≠ rouge = on sait que c'est arrêté).
export type Couleur = 'vert' | 'orange' | 'rouge' | 'gris'
export type Noeud = 'jetstream' | 'producer' | 'kafka' | 'stockage' | 'sqlite' | 'live' | 'navigateur'
export type Etat = { couleur: Couleur; texte: string }

export const AGE_MAX = 6          // secondes : au-delà, les mesures Kafka sont considérées comme périmées
export const LAG_ALERTE = 1000

export function etats(live: Live): Record<Noeud, Etat> {
  const t = live.tick
  const inconnu: Etat = { couleur: 'gris', texte: 'inconnu' }
  if (!live.connecte || !t) return {
    jetstream: inconnu, producer: inconnu, kafka: inconnu, stockage: inconnu, sqlite: inconnu,
    live: { couleur: 'rouge', texte: 'live.py injoignable' }, navigateur: { couleur: 'orange', texte: 'déconnecté' },
  }
  const lignes: Etat = t.lignes == null ? { couleur: 'gris', texte: 'pas de base lisible' } : { couleur: 'vert', texte: 'base lisible' }
  const navigateur: Etat = { couleur: 'vert', texte: 'connecté' }
  if (t.mesure_age === undefined) return {
    jetstream: inconnu, producer: inconnu, kafka: inconnu, stockage: inconnu, sqlite: inconnu,
    live: { couleur: 'orange', texte: 'ancienne version : relance live.py' }, navigateur,
  }
  if (t.mesure_age === null || t.mesure_age > AGE_MAX) return {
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

  return {
    jetstream: ecrit ? { couleur: 'vert', texte: 'déduit : ça arrive' } : inconnu,
    producer: ecrit ? { couleur: 'vert', texte: 'déduit : il écrit' } : { couleur: 'gris', texte: 'aucune écriture' },
    kafka: sansLeader ? { couleur: 'rouge', texte: 'partition sans leader' } : { couleur: 'vert', texte: 'répond' },
    stockage, sqlite: lignes, live: { couleur: 'vert', texte: 'abonné' }, navigateur,
  }
}

export const NOMS: Record<Noeud, string> = {
  jetstream: 'Bluesky Jetstream', producer: 'producer.py', kafka: 'Kafka', stockage: 'g_stockage',
  sqlite: 'SQLite', live: 'live.py', navigateur: 'Navigateur',
}

export type Ligne = { id: number; heure: string; noeud: Noeud; avant: string; apres: Etat }

// Une ligne à chaque changement d'état
export function useJournal(live: Live): Ligne[] {
  const [lignes, setLignes] = useState<Ligne[]>([])
  const precedent = useRef<Record<Noeud, Etat> | null>(null)
  const numero = useRef(0)
  useEffect(() => {
    if (!live.tick) return
    const e = etats(live)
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
