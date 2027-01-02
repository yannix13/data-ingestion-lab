import { useEffect, useRef, useState } from 'react'

// Les pages, rangées par sujet. id = page du dashboard ; href = page de doc, ouverte dans un nouvel onglet
type Page = { id?: string; href?: string; nom: string; aide: string }
const GROUPES: [titre: string, pages: Page[]][] = [
  ['Pipeline de veille', [{ id: 'monitoring', nom: 'Monitoring', aide: 'fraîcheur, volume, latence, rejets' }, { id: 'veille', nom: 'Veille', aide: 'les posts et mentions récupérés' }]],
  ['Streaming', [{ id: 'dashboard', nom: 'Dashboard', aide: 'le flux Jetstream en direct' }]],
  ['Schémas', [{ id: 'architecture', nom: 'Architecture', aide: 'tout le pipeline, avec les vraies mesures' }, { id: '3d', nom: 'Vue 3D', aide: 'le même en maquette' }]],
  ['Aide', [{ href: '/doc/notions.html', nom: 'Documentation', aide: 'notions, cheminement, schémas' }]],
]
export const PAGES = GROUPES.flatMap(([, pages]) => pages).flatMap(p => p.id ?? [])

export function Menu({ vue, choisir }: { vue: string; choisir: (id: string) => void }) {
  const [ouvert, setOuvert] = useState(false)
  const boite = useRef<HTMLDivElement>(null), bouton = useRef<HTMLButtonElement>(null)
  // Un clic ailleurs ou Échap ferme le menu
  useEffect(() => {
    if (!ouvert) return
    const clic = (e: PointerEvent) => { if (!boite.current?.contains(e.target as Node)) setOuvert(false) }
    const touche = (e: KeyboardEvent) => { if (e.key === 'Escape') { setOuvert(false); bouton.current?.focus() } }
    document.addEventListener('pointerdown', clic); document.addEventListener('keydown', touche)
    return () => { document.removeEventListener('pointerdown', clic); document.removeEventListener('keydown', touche) }
  }, [ouvert])

  const actuelle = GROUPES.flatMap(([, pages]) => pages).find(p => p.id === vue)
  const ligne = (active: boolean) => `block w-full cursor-pointer rounded-lg px-3 py-2 text-left ${active ? 'bg-blue-50' : 'hover:bg-slate-100'}`
  const texte = (p: Page) => <><span className={`font-semibold ${p.id === vue ? 'text-blue-700' : 'text-slate-900'}`}>{p.nom}{p.href && ' ↗'}</span><span className="block text-xs text-slate-500">{p.aide}</span></>
  return (
    <nav ref={boite} className="relative text-sm">
      <button ref={bouton} onClick={() => setOuvert(!ouvert)} aria-expanded={ouvert}
        className="flex cursor-pointer items-center gap-2 rounded-lg border border-slate-300 bg-white px-3 py-1.5 font-semibold text-slate-900 hover:bg-slate-50">
        {actuelle?.nom}
        <svg width="10" height="6" viewBox="0 0 10 6" aria-hidden className={ouvert ? 'rotate-180' : ''}><path d="M1 1l4 4 4-4" fill="none" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" /></svg>
      </button>
      {ouvert && <div className="absolute left-0 top-full z-20 mt-2 grid w-[34rem] max-sm:fixed max-sm:inset-x-4 max-sm:top-16 max-sm:w-auto grid-cols-2 gap-x-3 gap-y-4 rounded-xl border border-slate-200 bg-white p-3 shadow-lg">
        {GROUPES.map(([titre, pages]) => <div key={titre}>
          <p className="px-3 pb-1 text-xs text-slate-500">{titre}</p>
          {pages.map(p => p.href
            ? <a key={p.nom} href={p.href} target="_blank" rel="noreferrer" onClick={() => setOuvert(false)} className={ligne(false)}>{texte(p)}</a>
            : <button key={p.nom} onClick={() => { choisir(p.id!); setOuvert(false) }} aria-current={p.id === vue ? 'page' : undefined} className={ligne(p.id === vue)}>{texte(p)}</button>)}
        </div>)}
      </div>}
    </nav>
  )
}
