import type { Live } from '../useLive'
import { Carte } from '../Carte'
import { Graphique } from '../Graphique'
import { COULEUR_PARTITION } from '../types'

const STYLE_ETAT: Record<string, string> = {
  STABLE: 'bg-emerald-100 text-emerald-700', EMPTY: 'bg-slate-100 text-slate-600',
  PREPARING_REBALANCING: 'bg-amber-100 text-amber-700', COMPLETING_REBALANCING: 'bg-amber-100 text-amber-700',
}

export function SalleMachines({ live }: { live: Live }) {
  const lag = live.tick?.lag
  const h = live.lagHisto
  return (
    <Carte titre={`Salle des machines · ${lag?.groupe ?? 'g_stockage'}`} emoji="⚙️" couleur="#f97316"
      aide="Lag = fin de partition − dernier commit du groupe. Lance / arrête consumer.py et regarde la courbe (M3)."
      droite={<div className="flex items-center gap-2">
        <span className={`text-xs font-bold px-2.5 py-1 rounded-full ${STYLE_ETAT[lag?.etat ?? ''] ?? 'bg-slate-100 text-slate-500'}`}>{lag?.etat ?? '…'}</span>
        <span className="text-xs text-slate-500">{lag?.membres ?? 0} membre(s)</span>
        <div className="text-right ml-2"><div className="text-3xl font-extrabold text-orange-500 tabular-nums">{lag?.total?.toLocaleString('fr-FR') ?? '—'}</div><div className="text-xs text-slate-400">lag total</div></div>
      </div>}>
      <Graphique hauteur={210} option={{
        grid: { left: 52, right: 12, top: 26, bottom: 24 },
        legend: { top: 0, right: 0, itemWidth: 10, itemHeight: 10, textStyle: { color: '#64748b' } },
        tooltip: { trigger: 'axis' },
        xAxis: { type: 'category', data: h.map(x => new Date(x.t * 1000).toLocaleTimeString('fr-FR')), axisLabel: { color: '#94a3b8', interval: 14 }, axisLine: { lineStyle: { color: '#e2e8f0' } } },
        yAxis: { type: 'value', axisLabel: { color: '#94a3b8' }, splitLine: { lineStyle: { color: '#f1f5f9' } } },
        series: COULEUR_PARTITION.map((c, p) => ({ name: `P${p}`, type: 'line', stack: 'lag', showSymbol: false, smooth: true,
          lineStyle: { width: 0 }, itemStyle: { color: c }, areaStyle: { color: c, opacity: .75 }, data: h.map(x => x.parts[p] ?? 0) })),
        animation: false,
      }} />
      <table className="w-full text-xs mt-2 tabular-nums">
        <thead><tr className="text-slate-400 text-left"><th className="font-medium py-1">Partition</th><th className="font-medium">Commit</th><th className="font-medium">Fin</th><th className="font-medium text-right">Lag</th></tr></thead>
        <tbody>{lag?.partitions.map(x => (
          <tr key={x.p} className="border-t border-slate-100">
            <td className="py-1"><span className="inline-block w-2.5 h-2.5 rounded-full mr-1.5" style={{ background: COULEUR_PARTITION[x.p] }} />P{x.p}</td>
            <td className="font-mono">{x.commit?.toLocaleString('fr-FR') ?? 'aucun'}</td>
            <td className="font-mono">{x.fin.toLocaleString('fr-FR')}</td>
            <td className={`font-mono text-right font-bold ${x.lag ? 'text-orange-500' : 'text-emerald-600'}`}>{x.lag?.toLocaleString('fr-FR') ?? '—'}</td>
          </tr>))}</tbody>
      </table>
    </Carte>
  )
}
