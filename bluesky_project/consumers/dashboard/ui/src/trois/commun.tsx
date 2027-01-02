import { useEffect, useLayoutEffect, useMemo, useRef, type ReactNode } from 'react'
import { createRoot, type Root } from 'react-dom/client'
import { useFrame, useThree } from '@react-three/fiber'
import * as THREE from 'three'
import { NOMS, type Etat, type Noeud } from '../etatPipeline'
import { CALME, ROUGE, TEINTE, tracer, type Point } from './constantes'

// Du texte HTML accroché à un point de la scène : toujours net et face à l'écran.
// Fait main : le <Html> de drei démonte sa racine React pendant un rendu, ce que React 19 refuse.
export function Etiquette({ position, children }: { position: [number, number, number]; children: ReactNode }) {
  const ancre = useRef<THREE.Group>(null)
  const bloc = useRef<{ el: HTMLDivElement; racine: Root } | null>(null)
  const get = useThree(s => s.get)
  useLayoutEffect(() => {
    const el = document.createElement('div')
    el.style.cssText = 'position:absolute;left:0;top:0;pointer-events:none;white-space:nowrap;visibility:hidden'
    get().gl.domElement.parentElement?.appendChild(el)
    const racine = createRoot(el)
    bloc.current = { el, racine }
    return () => { bloc.current = null; el.remove(); setTimeout(() => racine.unmount()) }
  }, [get])
  useEffect(() => { bloc.current?.racine.render(children) })
  useFrame(({ camera, size }) => {
    const el = bloc.current?.el
    if (!el || !ancre.current) return
    ancre.current.getWorldPosition(point).project(camera)
    const devant = point.z < 1
    el.style.visibility = devant ? 'visible' : 'hidden'
    if (!devant) return
    el.style.transform = `translate(-50%,-50%) translate(${((point.x + 1) / 2 * size.width).toFixed(1)}px,${((1 - point.y) / 2 * size.height).toFixed(1)}px)`
    el.style.zIndex = String(Math.round((1 - point.z) * 10000))     // la plus proche passe devant
  })
  return <group ref={ancre} position={position} />
}
const point = new THREE.Vector3()

const objet = new THREE.Object3D()
const NB_MAX = 44, cible = new THREE.Vector3()
// Des cubes rouges qui suivent une ligne gravée au sol. hauteur : celle à laquelle ils roulent.
export function Convoi({ points, debit, hauteur }: { points: Point[]; debit: number; hauteur: number }) {
  const cubes = useRef<THREE.InstancedMesh>(null), avance = useRef(0), taille = useRef(0), nb = useRef(1)
  const cle = JSON.stringify(points)
  const { courbe, ligne, longueur } = useMemo(() => {
    const { courbe, pas } = tracer(JSON.parse(cle) as Point[])
    return { courbe, longueur: courbe.getLength(), ligne: new THREE.TubeGeometry(courbe, pas, 0.014, 6) }
  }, [cle])
  useEffect(() => () => ligne.dispose(), [ligne])
  useFrame((_, brut) => {
    const m = cubes.current
    if (!m) return
    const dt = Math.min(brut, 0.1), niveau = debit > 0 ? Math.log2(debit + 1) : 0      // échelle log : 1 et 1000 msg/s restent lisibles
    if (debit > 0) nb.current = Math.min(NB_MAX, Math.max(2, Math.round(longueur * (0.3 + Math.ceil(niveau / 2) * 0.22))))
    taille.current = THREE.MathUtils.damp(taille.current, debit > 0 ? 1 : 0, 4, dt)
    avance.current = (avance.current + dt * (CALME ? 0.4 : 0.7 + niveau * 0.2) / longueur) % 1
    for (let i = 0; i < NB_MAX; i++) {
      const u = (avance.current + (i + 0.55 * Math.abs(Math.sin(i * 12.9))) / nb.current) % 1
      if (i < nb.current) {
        courbe.getPointAt(u, objet.position); courbe.getTangentAt(u, cible)
        objet.lookAt(cible.add(objet.position))
      }
      objet.scale.setScalar(i < nb.current ? Math.max(0.001, taille.current * Math.min(1, u * 14, (1 - u) * 14)) : 0.001)
      objet.updateMatrix()
      m.setMatrixAt(i, objet.matrix)
    }
    m.instanceMatrix.needsUpdate = true
  })
  return <>
    <mesh geometry={ligne} position-y={0.008 - hauteur}><meshBasicMaterial color="#8f959d" /></mesh>
    <instancedMesh ref={cubes} args={[undefined, undefined, NB_MAX]} castShadow frustumCulled={false}>
      <boxGeometry args={[0.15, 0.15, 0.15]} /><meshStandardMaterial color={ROUGE} roughness={0.95} />
    </instancedMesh>
  </>
}

// Le nom d'un élément et sa mesure principale
export const Nom = ({ id, etat, valeur, actif }: { id: Noeud; etat: Etat; valeur?: string; actif: boolean }) =>
  <div className="text-center leading-tight" style={{ textShadow: '0 0 4px #fff, 0 0 4px #fff, 0 0 2px #fff' }}>
    <div className={`flex items-center justify-center gap-1.5 text-[13px] font-semibold text-zinc-900 ${actif ? 'underline underline-offset-4' : ''}`}>
      <i className="h-1.5 w-1.5 rounded-full" style={{ background: TEINTE[etat.couleur] }} />{NOMS[id]}</div>
    {valeur && <div className="mt-0.5 text-xs tabular-nums text-zinc-600 max-[900px]:hidden">{valeur}</div>}
  </div>
