// La forme du message « tick » envoyé chaque seconde par live.py
export type Evt = { p: number; o: number; cat: string; op: string; type: string; did: string; texte: string | null }
export type LagPartition = { p: number; commit: number | null; fin: number; debut: number; lag: number | null }
export type Lag = { groupe: string; etat: string; membres: number; partitions: LagPartition[]; total: number | null }
export type Tick = {
  type: 'tick'; t: number; uptime: number; total: number; msg_s: number
  par_type_s: Record<string, number>; par_type_total: Record<string, number>; par_op_total: Record<string, number>
  par_partition_s: number[]; dernier_offset: (number | null)[]
  derniers: Evt[]; lag: Lag
}

// Couleurs partagées par tous les panneaux
export const COULEUR_TYPE: Record<string, string> = {
  like: '#f43f5e', repost: '#10b981', post: '#3b82f6', follow: '#8b5cf6',
  block: '#f97316', compte: '#eab308', autre: '#94a3b8',
}
export const EMOJI_TYPE: Record<string, string> = {
  like: '❤️', repost: '🔁', post: '📝', follow: '➕', block: '⛔', compte: '👤', autre: '🧩',
}
export const COULEUR_PARTITION = ['#f97316', '#ec4899', '#0ea5e9', '#10b981', '#8b5cf6', '#eab308']
