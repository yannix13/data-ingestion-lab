import type { Live } from '../useLive'
import { Carte } from '../Carte'
import { COULEUR_PARTITION, COULEUR_TYPE, EMOJI_TYPE } from '../types'

export function Flux({ live }: { live: Live }) {
  const evts = live.tick?.derniers ?? []
  return (
    <Carte titre="Flux en direct" emoji="📜" couleur="#10b981" aide="Les derniers événements reçus (rafraîchi chaque seconde). Les posts montrent leur texte.">
      <ul className="space-y-1.5 max-h-[520px] overflow-auto pr-1">
        {evts.map(e => (
          <li key={`${e.p}-${e.o}`} className="entree flex items-start gap-2 text-sm rounded-xl px-2.5 py-1.5" style={{ background: COULEUR_TYPE[e.cat] + '12' }}>
            <span className="text-base leading-6">{EMOJI_TYPE[e.cat]}</span>
            <div className="min-w-0 flex-1">
              <div className="flex items-center gap-2 text-xs">
                <b className="capitalize" style={{ color: COULEUR_TYPE[e.cat] }}>{e.cat}</b>
                <span className="text-slate-400">{e.op}</span>
                <span className="ml-auto font-mono font-bold px-1.5 rounded text-white" style={{ background: COULEUR_PARTITION[e.p] }}>P{e.p}</span>
                <span className="font-mono text-slate-400">#{e.o}</span>
              </div>
              {e.texte && <p className="text-slate-700 mt-0.5 break-words">{e.texte}</p>}
            </div>
          </li>
        ))}
        {!evts.length && <li className="text-sm text-slate-400">En attente de messages… (le producer tourne ?)</li>}
      </ul>
    </Carte>
  )
}
