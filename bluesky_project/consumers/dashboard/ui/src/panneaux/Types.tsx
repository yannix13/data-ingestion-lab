import type { Live } from '../useLive'
import { Carte } from '../Carte'
import { Graphique } from '../Graphique'
import { COULEUR_TYPE, EMOJI_TYPE } from '../types'

export function Types({ live }: { live: Live }) {
  const tot = live.tick?.par_type_total ?? {}
  const somme = Object.values(tot).reduce((a, b) => a + b, 0) || 1
  const lignes = Object.entries(tot).sort((a, b) => b[1] - a[1])
  return (
    <Carte titre="Types d'événements" emoji="🍩" couleur="#8b5cf6" aide="Depuis le démarrage. Le déséquilibre explique pourquoi on triera par type en M4.">
      <div className="grid grid-cols-[180px_1fr] gap-4 items-center">
        <Graphique hauteur={180} option={{
          series: [{ type: 'pie', radius: ['55%', '88%'], avoidLabelOverlap: true, label: { show: false }, itemStyle: { borderColor: '#fff', borderWidth: 2 },
            data: lignes.map(([k, v]) => ({ name: k, value: v, itemStyle: { color: COULEUR_TYPE[k] } })) }],
          tooltip: { trigger: 'item', formatter: '{b} : {c} ({d} %)' }, animationDuration: 300,
        }} />
        <ul className="space-y-1.5">
          {lignes.map(([k, v]) => (
            <li key={k} className="text-sm">
              <div className="flex justify-between"><span>{EMOJI_TYPE[k]} <b className="capitalize">{k}</b></span>
                <span className="tabular-nums text-slate-500">{(100 * v / somme).toFixed(1)} % · {live.tick?.par_type_s[k] ?? 0}/s</span></div>
              <div className="h-1.5 rounded-full bg-slate-100 mt-1"><div className="h-full rounded-full transition-all duration-500" style={{ width: `${100 * v / somme}%`, background: COULEUR_TYPE[k] }} /></div>
            </li>
          ))}
        </ul>
      </div>
    </Carte>
  )
}
