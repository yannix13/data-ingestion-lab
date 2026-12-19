import type { Live } from '../useLive'
import { Carte } from '../Carte'
import { Graphique } from '../Graphique'
import { COULEUR_PARTITION } from '../types'

export function Partitions({ live }: { live: Live }) {
  const s = live.tick?.par_partition_s ?? [0, 0, 0, 0, 0, 0]
  const off = live.tick?.dernier_offset ?? []
  return (
    <Carte titre="Partitions" emoji="🧩" couleur="#0ea5e9" aide="Messages/s par partition. La clé did répartit les comptes : les 6 barres restent proches.">
      <Graphique hauteur={170} option={{
        grid: { left: 36, right: 8, top: 10, bottom: 24 },
        xAxis: { type: 'category', data: s.map((_, p) => `P${p}`), axisLabel: { color: '#64748b', fontWeight: 'bold' }, axisLine: { lineStyle: { color: '#e2e8f0' } } },
        yAxis: { type: 'value', axisLabel: { color: '#94a3b8' }, splitLine: { lineStyle: { color: '#f1f5f9' } } },
        series: [{ type: 'bar', barWidth: '55%', data: s.map((v, p) => ({ value: v, itemStyle: { color: COULEUR_PARTITION[p], borderRadius: [6, 6, 0, 0] } })) }],
        animationDurationUpdate: 400,
      }} />
      <div className="grid grid-cols-6 gap-2 mt-2">
        {s.map((_, p) => (
          <div key={p} className="text-center rounded-lg py-1.5" style={{ background: COULEUR_PARTITION[p] + '18' }}>
            <div className="text-[10px] uppercase tracking-wide text-slate-500">offset P{p}</div>
            <div className="font-mono text-xs font-bold tabular-nums" style={{ color: COULEUR_PARTITION[p] }}>{off[p]?.toLocaleString('fr-FR') ?? '—'}</div>
          </div>
        ))}
      </div>
    </Carte>
  )
}
