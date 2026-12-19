import type { Live } from '../useLive'
import { Carte } from '../Carte'
import { Graphique } from '../Graphique'

export function Pouls({ live }: { live: Live }) {
  const d = live.debit
  const moy = d.length ? Math.round(d.reduce((s, x) => s + x.v, 0) / d.length) : 0
  const max = d.length ? Math.max(...d.map(x => x.v)) : 0
  return (
    <Carte titre="Pouls" emoji="💓" couleur="#f43f5e" aide="Messages lus par seconde dans bluesky.jetstream.v1 (90 dernières secondes)"
      droite={<div className="text-right"><div className="text-3xl font-extrabold text-rose-500 tabular-nums">{live.tick?.msg_s ?? '—'}</div><div className="text-xs text-slate-400">msg/s maintenant</div></div>}>
      <Graphique hauteur={200} option={{
        grid: { left: 40, right: 12, top: 10, bottom: 24 },
        xAxis: { type: 'category', data: d.map(x => new Date(x.t * 1000).toLocaleTimeString('fr-FR')), axisLabel: { color: '#94a3b8', interval: 14 }, axisLine: { lineStyle: { color: '#e2e8f0' } } },
        yAxis: { type: 'value', axisLabel: { color: '#94a3b8' }, splitLine: { lineStyle: { color: '#f1f5f9' } } },
        tooltip: { trigger: 'axis' },
        series: [{ type: 'line', data: d.map(x => x.v), smooth: true, showSymbol: false, lineStyle: { width: 3, color: '#f43f5e' },
          areaStyle: { color: { type: 'linear', x: 0, y: 0, x2: 0, y2: 1, colorStops: [{ offset: 0, color: 'rgba(244,63,94,.35)' }, { offset: 1, color: 'rgba(244,63,94,0)' }] } } }],
        animation: false,
      }} />
      <div className="flex gap-6 text-sm text-slate-500 mt-1">
        <span>moyenne <b className="text-slate-800 tabular-nums">{moy}</b>/s</span>
        <span>pic <b className="text-slate-800 tabular-nums">{max}</b>/s</span>
        <span>total depuis le démarrage <b className="text-slate-800 tabular-nums">{live.tick?.total.toLocaleString('fr-FR') ?? 0}</b></span>
      </div>
    </Carte>
  )
}
