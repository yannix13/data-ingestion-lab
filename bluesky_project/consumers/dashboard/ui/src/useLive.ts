import { useEffect, useRef, useState } from 'react'
import type { Tick } from './types'

const HISTO = 90   // nombre de secondes gardées pour les courbes

export type Point = { t: number; v: number }
export type Live = {
  connecte: boolean
  tick: Tick | null
  debit: Point[]                 // messages/s, une valeur par seconde
  lagHisto: { t: number; parts: (number | null)[]; total: number | null }[]
}

// Ouvre le WebSocket /ws (relayé par Vite vers live.py), se reconnecte tout seul, et garde un historique.
export function useLive(): Live {
  const [etat, setEtat] = useState<Live>({ connecte: false, tick: null, debit: [], lagHisto: [] })
  const wsRef = useRef<WebSocket | null>(null)

  useEffect(() => {
    let stop = false
    let relance: number | undefined
    const ouvrir = () => {
      const ws = new WebSocket(`ws://${location.host}/ws`)
      wsRef.current = ws
      ws.onopen = () => setEtat(e => ({ ...e, connecte: true }))
      ws.onclose = () => {
        setEtat(e => ({ ...e, connecte: false }))
        if (!stop) relance = window.setTimeout(ouvrir, 2000)   // le backend redémarre ? on réessaie toutes les 2 s
      }
      ws.onmessage = ev => {
        const tick: Tick = JSON.parse(ev.data)
        setEtat(e => ({
          connecte: true,
          tick,
          debit: [...e.debit, { t: tick.t, v: tick.msg_s }].slice(-HISTO),
          lagHisto: [...e.lagHisto, { t: tick.t, parts: tick.lag.partitions.map(p => p.lag), total: tick.lag.total }].slice(-HISTO),
        }))
      }
    }
    ouvrir()
    return () => { stop = true; clearTimeout(relance); wsRef.current?.close() }
  }, [])

  return etat
}
