import type { ReactNode } from 'react'

// Une carte de panneau : bandeau de couleur en haut, titre, sous-titre « ce que tu y apprends »
export function Carte({ titre, emoji, couleur, aide, droite, children, className = '' }: {
  titre: string; emoji: string; couleur: string; aide?: string; droite?: ReactNode; children: ReactNode; className?: string
}) {
  return (
    <section className={`bg-white rounded-2xl shadow-[0_1px_2px_rgba(15,23,42,.06),0_8px_24px_-12px_rgba(15,23,42,.18)] overflow-hidden ${className}`}>
      <div className="h-1.5" style={{ background: couleur }} />
      <div className="p-5">
        <div className="flex items-start justify-between gap-3 mb-3">
          <div>
            <h2 className="font-bold text-slate-800 flex items-center gap-2">
              <span className="grid place-items-center w-8 h-8 rounded-xl text-base" style={{ background: couleur + '1f' }}>{emoji}</span>
              {titre}
            </h2>
            {aide && <p className="text-xs text-slate-500 mt-1 ml-10">{aide}</p>}
          </div>
          {droite}
        </div>
        {children}
      </div>
    </section>
  )
}
