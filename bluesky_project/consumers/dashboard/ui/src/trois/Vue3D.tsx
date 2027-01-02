import { Component, useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { Canvas, useThree } from '@react-three/fiber'
import { CameraControls } from '@react-three/drei'
import * as THREE from 'three'
import type { Live } from '../useLive'
import { etats, NOMS, type Noeud } from '../etatPipeline'
import { CALME, n, PAPIER, PLACE, TEINTE, TEXTES } from './constantes'
import { CAPACITE, REGLAGES, useSimulation, type Reglages } from './simulation'
import { SceneMaquette } from './SceneMaquette'

// FORMAT : rapport largeur/hauteur pour lequel la distance de OEIL suffit à tout voir. PRES : d'où on regarde un élément de près.
const OEIL = [-1.6, 19, 20.5], CIBLE = [0.1, 0.2, 0.7], FORMAT = 2.08, PRES = [-3.4, 5.6, 8]
const LARGEUR_PANNEAU = 344   // px occupés par le panneau de droite sur grand écran

function Camera({ choix, recentrage }: { choix: Noeud | null; recentrage: number }) {
  const ref = useRef<CameraControls>(null)
  const premiere = useRef(true)
  const { width, height } = useThree(s => s.size)
  useEffect(() => {
    const c = ref.current
    if (!c) return
    // La scène se centre dans la place laissée libre par le panneau, et recule si cette place est étroite
    const panneau = width >= 900 ? LARGEUR_PANNEAU : 0
    c.camera.setViewOffset(width, height, panneau / 2, 0, width, height)
    const recul = Math.max(1, FORMAT / ((width - panneau) / height))
    const anime = !premiere.current && !CALME
    premiere.current = false
    if (choix) {
      const [x, z] = PLACE[choix]
      c.setLookAt(x + PRES[0], 0.8 + PRES[1], z + PRES[2], x, 0.8, z, anime)
    } else {
      const [x, y, z] = CIBLE
      c.setLookAt(x + (OEIL[0] - x) * recul, y + (OEIL[1] - y) * recul, z + (OEIL[2] - z) * recul, x, y, z, anime)
    }
  }, [choix, recentrage, width, height])
  return <CameraControls ref={ref} makeDefault maxPolarAngle={1.45} minDistance={5} maxDistance={60} smoothTime={0.45} />
}

class SansWebGL extends Component<{ children: ReactNode }, { erreur: boolean }> {
  state = { erreur: false }
  static getDerivedStateFromError() { return { erreur: true } }
  render() {
    return this.state.erreur ? <p className="p-10 text-center text-zinc-700">La 3D n'a pas pu démarrer : vérifie que l'accélération matérielle (WebGL) est activée dans ton navigateur.</p> : this.props.children
  }
}

const Bouton = ({ actif, ...p }: React.ComponentProps<'button'> & { actif: boolean }) =>
  <button aria-pressed={actif} {...p} className={`cursor-pointer rounded-lg px-3 py-1.5 text-sm font-semibold transition-colors ${actif ? 'bg-zinc-800 text-white' : 'text-zinc-600 hover:text-zinc-900'}`} />

export default function Vue3D({ live }: { live: Live }) {
  const [mode, setMode] = useState<'direct' | 'simulation' | null>(null)     // null : pas encore choisi à la main
  const [auto, setAuto] = useState<'direct' | 'simulation' | null>(null)
  const [reglages, setReglages] = useState<Reglages>(REGLAGES)
  const [choix, setChoix] = useState<Noeud | null>(null)
  const [recentrage, setRecentrage] = useState(0)

  // Au premier tick : direct si des messages circulent, sinon simulation (une scène à l'arrêt ne montre rien)
  if (auto === null && live.tick) setAuto((live.tick.debits?.ecriture ?? 0) + live.tick.msg_s > 0 ? 'direct' : 'simulation')
  const simule = (mode ?? auto ?? 'simulation') === 'simulation'
  const simulation = useSimulation(simule, reglages)
  const donnees = simule ? simulation : live
  const e = etats(donnees)
  const recentrer = useCallback(() => { setChoix(null); setRecentrage(r => r + 1) }, [])
  const regler = (r: Partial<Reglages>) => setReglages(x => ({ ...x, ...r }))

  return <main className="relative isolate flex flex-col overflow-hidden min-[900px]:block min-[900px]:h-[calc(100vh-65px)]" style={{ background: PAPIER }}>
    <div className="relative isolate h-[62vh] min-[900px]:absolute min-[900px]:inset-0 min-[900px]:h-auto">
      <SansWebGL>
        <Canvas shadows="percentage" dpr={[1, 2]} camera={{ fov: 30, near: 0.5, far: 150, position: [0, 15, 18] }} gl={{ toneMapping: THREE.NeutralToneMapping }} onPointerMissed={() => setChoix(null)}>
          <SceneMaquette live={donnees} choix={choix} choisir={setChoix} />
          <Camera choix={choix} recentrage={recentrage} />
        </Canvas>
      </SansWebGL>
    </div>

    <aside className="z-10 m-4 space-y-4 rounded-xl bg-white/95 p-5 text-sm text-zinc-700 ring-1 ring-black/10 backdrop-blur-md min-[900px]:absolute min-[900px]:right-2 min-[900px]:top-0 min-[900px]:max-h-[calc(100%-2rem)] min-[900px]:w-80 min-[900px]:overflow-y-auto">
      <div>
        <div className="flex gap-1 rounded-xl bg-zinc-200/60 p-1">
          <Bouton actif={!simule} onClick={() => setMode('direct')} style={{ flex: 1 }}>Direct</Bouton>
          <Bouton actif={simule} onClick={() => setMode('simulation')} style={{ flex: 1 }}>Simulation</Bouton>
        </div>
        <p className="mt-2 text-xs text-zinc-600">
          {simule ? <>Données inventées.{mode === null && auto === 'simulation' && ' Ton pipeline est au repos en ce moment.'}</>
            : !live.connecte ? 'live.py est injoignable.'
            : (live.tick?.debits?.ecriture ?? 0) > 0 ? 'Mesures réelles de ton pipeline.' : 'Mesures réelles. Rien ne circule : lance producer.py pour animer la scène.'}
        </p>
      </div>

      {simule && <div className="space-y-3 border-t border-black/10 pt-4">
        <label className="block">
          <span className="flex justify-between"><span className="font-semibold">Écriture</span><span className="tabular-nums">{reglages.ecriture} msg/s</span></span>
          <input type="range" min={0} max={900} step={30} value={reglages.ecriture} onChange={ev => regler({ ecriture: +ev.target.value })} className="mt-1 w-full accent-zinc-800" />
        </label>
        <div className="flex items-center justify-between">
          <span><span className="font-semibold">Consumers</span><span className="block text-xs text-zinc-600">{CAPACITE} msg/s chacun</span></span>
          <span className="flex items-center gap-2">
            <button aria-label="Retirer un consumer" disabled={reglages.consumers === 0} onClick={() => regler({ consumers: reglages.consumers - 1 })} className="h-8 w-8 cursor-pointer rounded-lg bg-black/10 font-bold hover:bg-black/20 disabled:cursor-default disabled:opacity-40">−</button>
            <b className="w-5 text-center tabular-nums">{reglages.consumers}</b>
            <button aria-label="Ajouter un consumer" disabled={reglages.consumers === 8} onClick={() => regler({ consumers: reglages.consumers + 1 })} className="h-8 w-8 cursor-pointer rounded-lg bg-black/10 font-bold hover:bg-black/20 disabled:cursor-default disabled:opacity-40">+</button>
          </span>
        </div>
      </div>}

      <div className="space-y-3 border-t border-black/10 pt-4">
        {choix ? <>
          <h2 className="flex items-center gap-2 text-base font-bold text-zinc-900"><i className="h-2.5 w-2.5 rounded-full" style={{ background: TEINTE[e[choix].couleur] }} />{NOMS[choix]}</h2>
          <p className="font-medium">{e[choix].texte}</p>
          <p>{TEXTES[choix]}</p>
          {choix === 'minio' && !!donnees.tick?.minio?.derniers.length && <div>
            <h3 className="font-semibold">Derniers fichiers</h3>
            <ul className="mt-1 space-y-1 font-mono text-xs">{donnees.tick.minio.derniers.map(f => <li key={f.cle} className="flex justify-between gap-2" title={f.cle}>
              <span className="truncate">{f.cle.split('/').pop()}</span><span className="shrink-0 tabular-nums text-zinc-600">{n(f.octets / 1000)} Ko</span></li>)}</ul>
          </div>}
        </> : <>
          <h2 className="text-base font-bold text-zinc-900">De Bluesky à la base</h2>
          <p>Chaque cube rouge est un groupe de messages. Plus ils sont nombreux et rapides, plus le débit est élevé.</p>
          <p>Dans les halles, chaque nef est une partition. La bande rose au sol montre les messages gardés. Dans MinIO, une plaque rose est un fichier.</p>
          <p>Clique sur un élément pour t'en approcher.</p>
        </>}
      </div>

      <div className="flex items-center justify-between border-t border-black/10 pt-3 text-xs text-zinc-600">
        <span>Glisser : tourner · molette : zoomer</span>
        <button onClick={recentrer} className="cursor-pointer font-semibold text-zinc-900 underline">Recentrer</button>
      </div>
    </aside>
  </main>
}
