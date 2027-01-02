// La forme du message « tick » envoyé chaque seconde par live.py
export type Evt = { p: number; o: number; cat: string; op: string; type: string; did: string; texte: string | null }
export type LagPartition = { p: number; commit: number | null; fin: number; debut: number; lag: number | null }
export type Lag = { groupe: string; etat: string; membres: number; partitions: LagPartition[]; total: number | null; consumers?: { id: string; partitions: number[] }[] }
// valider.py : son lag, son dernier passage, et ce qui a été rejeté (quarantaine null = MinIO injoignable)
export type Validation = { lag: Lag; rejets: number; dernier: { n: number; rejets: number; a: number } | null; quarantaine: { fichiers: number; a: number | null } | null }
export type Tick = {
  type: 'tick'; t: number; uptime: number; total: number; msg_s: number
  par_type_s: Record<string, number>; par_type_total: Record<string, number>; par_op_total: Record<string, number>
  par_partition_s: number[]; dernier_offset: (number | null)[]
  derniers: Evt[]; lag: Lag
  // Mesures du thread de surveillance (absentes si live.py n'a pas été relancé depuis le 25/12)
  broker?: { p: number; leader: number; repliques: number[]; isr: number[] }[]
  debits?: { ecriture: number | null; lecture: number | null }
  lignes?: number | null
  mesure_age?: number | null      // secondes depuis la dernière mesure Kafka réussie
  onglets?: number
  // Le topic des connecteurs (absent si live.py n'a pas été relancé depuis le 30/12). null = topic absent
  veille?: { partitions: { p: number; debut: number; fin: number }[]; ajoutes: number; sources?: Record<string, number>; dernier_ajout: { n: number; a: number; sources?: Record<string, number>; par_source?: Record<string, { n: number; a: number }> } | null } | null
  dates?: Record<string, string>  // la date notée par chaque connecteur
  // valider.py (absent si live.py n'a pas été relancé). null = topic absent
  validation?: Validation | null
  minio?: { fichiers: number; octets: number; derniers: { cle: string; octets: number; a: number }[]; silver?: { lignes: number; octets: number; a: number; change_a: number | null } | null } | null   // null = MinIO injoignable (silver : pas encore de fichier)
  mentions?: number | null        // lignes de la table PostgreSQL (null = base injoignable)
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
