import { useEffect, useMemo, useRef, useState, type ReactNode } from 'react'
import { useFrame } from '@react-three/fiber'
import { useCursor } from '@react-three/drei'
import * as THREE from 'three'
import type { Live } from '../useLive'
import { etats, type Noeud } from '../etatPipeline'
import { Convoi, Etiquette, Nom } from './commun'
import { mesures, PAPIER, PLACE, ROUGE, type Point } from './constantes'

// Style « maquette d'architecte » : carton blanc mat, arêtes vives, ombres longues. Seuls les messages ont une couleur.
const SOL = 0.09                    // hauteur à laquelle roulent les messages
const HAUT: Record<Noeud, number> = {
  jetstream: 2.75, producer: 2.4, kafka: 1.6, stockage: 2.4, sqlite: 2.75, live: 2.4, navigateur: 3,
  recherche: 2.75, connecteur: 2.45, postgres: 2.75, pgconnecteur: 2.45, veille: 1.65,
  archiver: 2.45, minio: 2.15,
}

// Un soleil bas. Trois lumières presque confondues : leurs ombres se superposent et donnent un bord doux.
const SOLEILS: Point[] = [[-13, 11.5, 6], [-13.4, 11.2, 6.9], [-12.6, 11.9, 5.2]]
const Lumiere = () => <>
  <color attach="background" args={[PAPIER]} />
  <hemisphereLight args={['#f4f8ff', '#c9ced8', 1.75]} />
  {SOLEILS.map((p, i) => <directionalLight key={i} position={p} intensity={0.95} color="#fffdfa" castShadow shadow-mapSize={[2048, 2048]} shadow-bias={-0.0004} shadow-normalBias={0.02} shadow-radius={4}>
    <orthographicCamera attach="shadow-camera" args={[-16, 16, 13, -13, 1, 42]} />
  </directionalLight>)}
</>

const Carton = ({ c = '#fbfbfc' }: { c?: string }) => <meshStandardMaterial color={c} roughness={0.95} />
type Boite = [largeur: number, hauteur: number, profondeur: number, x: number, bas: number, z: number]
// Un volume de carton, posé par sa base
const Volume = ({ b: [l, h, p, x, bas, z], c }: { b: Boite; c?: string }) => <mesh position={[x, bas + h / 2, z]} castShadow receiveShadow><boxGeometry args={[l, h, p]} /><Carton c={c} /></mesh>
const suite = (nb: number, de: number, a: number) => Array.from({ length: nb }, (_, i) => de + (a - de) * i / (nb - 1))

// Une source : une porte monumentale, trois arches emboîtées, tournées vers la caméra pour rester lisibles
const arche = (l: number, h: number, r: number) => {
  const s = new THREE.Shape([new THREE.Vector2(-l / 2, 0), new THREE.Vector2(l / 2, 0), new THREE.Vector2(l / 2, h), new THREE.Vector2(-l / 2, h)])
  const trou = new THREE.Path()
  trou.moveTo(-r, 0); trou.lineTo(-r, h - r - 0.25); trou.absarc(0, h - r - 0.25, r, Math.PI, 0, true); trou.lineTo(r, 0); trou.lineTo(-r, 0)
  s.holes.push(trou)
  return new THREE.ExtrudeGeometry(s, { depth: 0.24, bevelEnabled: false, curveSegments: 40 })
}
const ARCHES = [arche(2.2, 2.2, 0.82), arche(1.9, 1.85, 0.66), arche(1.6, 1.5, 0.5)]
const Porte = () => <group rotation-y={0.62}>
  {ARCHES.map((g, i) => <mesh key={i} geometry={g} position-z={-0.6 + i * 0.44} castShadow receiveShadow><Carton /></mesh>)}
</group>

// Un script : un pavillon sur pilotis. Les messages passent dessous ; à l'étage, une façade de lamelles.
const Pavillon = () => <group>
  {[-0.72, 0.72].flatMap(z => suite(4, -0.78, 0.78).map(x => <Volume key={`${x}${z}`} b={[0.06, 0.62, 0.06, x, 0, z]} />))}
  <Volume b={[1.9, 0.08, 1.75, 0, 0.62, 0]} />
  <Volume b={[1.3, 0.72, 1.2, -0.1, 0.7, 0]} />
  {suite(13, -0.86, 0.86).map(x => <Volume key={x} b={[0.035, 0.72, 0.16, x, 0.7, 0.76]} />)}
  {suite(11, -0.62, 0.66).map(z => <Volume key={z} b={[0.16, 0.72, 0.035, 0.84, 0.7, z]} />)}
  <Volume b={[1.98, 0.07, 1.82, 0, 1.42, 0]} />
  <Volume b={[0.6, 0.24, 0.5, -0.4, 1.49, -0.3]} />
</group>

// Une base : un silo en plateaux, chacun un peu en retrait
const Silo = () => <group>
  {[1.02, 0.95, 0.88, 0.81].map((r, i) => <group key={r} position-y={i * 0.5}>
    <mesh position-y={0.18} castShadow receiveShadow><cylinderGeometry args={[r - 0.13, r - 0.13, 0.36, 72]} /><Carton /></mesh>
    <mesh position-y={0.43} castShadow receiveShadow><cylinderGeometry args={[r, r, 0.14, 72]} /><Carton /></mesh>
  </group>)}
  <mesh position-y={2.06} castShadow receiveShadow><cylinderGeometry args={[0.3, 0.3, 0.12, 48]} /><Carton /></mesh>
</group>

// Le navigateur : une façade, dont les barres montrent le débit de chaque partition
function Facade({ valeurs }: { valeurs: number[] }) {
  const max = Math.max(1, ...valeurs), barres = useRef<(THREE.Mesh | null)[]>([])
  useFrame((_, dt) => valeurs.forEach((v, p) => {
    const m = barres.current[p]
    if (!m) return
    m.scale.y = THREE.MathUtils.damp(m.scale.y, 0.03 + v / max * 1.15, 4, dt)
    m.position.y = 0.75 + m.scale.y / 2
  }))
  return <group rotation-y={-0.35}>
    <Volume b={[2.4, 0.12, 0.9, 0, 0, 0]} />
    <Volume b={[2.3, 2.1, 0.16, 0, 0.12, -0.1]} />
    <Volume b={[2.3, 0.08, 0.34, 0, 2.18, 0]} /><Volume b={[2.3, 0.08, 0.34, 0, 0.62, 0]} />
    {[-1.11, 1.11].map(x => <Volume key={x} b={[0.08, 1.5, 0.34, x, 0.7, 0]} />)}
    {valeurs.map((_, p) => <mesh key={p} ref={m => { barres.current[p] = m }} position={[(p - (valeurs.length - 1) / 2) * 0.32, 0.76, 0.06]} scale-y={0.03} castShadow>
      <boxGeometry args={[0.18, 1, 0.14]} /><Carton c={ROUGE} /></mesh>)}
  </group>
}

// MinIO : un casier ouvert, une plaque par fichier, rangées depuis la droite (le bord gauche cacherait la première). Roses comme les bandes des halles : ce sont des messages rangés.
const PLAQUES = 14
const Casier = ({ fichiers }: { fichiers: number }) => <group>
  <Volume b={[2.3, 0.12, 1.7, 0, 0, 0]} />
  <Volume b={[2.3, 1.15, 0.08, 0, 0.12, -0.81]} /><Volume b={[2.3, 0.34, 0.08, 0, 0.12, 0.81]} />
  {[-1.11, 1.11].map(x => <Volume key={x} b={[0.08, 1.15, 1.7, x, 0.12, 0]} />)}
  {Array.from({ length: Math.min(fichiers, PLAQUES) }, (_, i) => <Volume key={i} c="#f3b3a3" b={[0.07, 0.86, 1.36, 0.97 - i * 0.149, 0.12, 0]} />)}
</group>

const DEMI = 2.3, NEF = 0.66, zDe = (p: number, nb: number) => (p - (nb - 1) / 2) * NEF
// Un topic : une halle sans toit, une nef par partition. Au sol, la bande rouge : messages gardés, comparés à la nef la plus remplie.
function Halle({ gardes }: { gardes: number[] }) {
  const nb = gardes.length, max = Math.max(1, ...gardes), large = nb * NEF
  return <group>
    {/* Zone de clic invisible : sans elle, un clic entre deux murs passe à travers */}
    <mesh position-y={0.4}><boxGeometry args={[DEMI * 2, 0.8, large + 0.3]} /><meshBasicMaterial transparent opacity={0} depthWrite={false} /></mesh>
    {Array.from({ length: nb + 1 }, (_, i) => <Volume key={i} b={[DEMI * 2, 0.26, 0.05, 0, 0, i * NEF - large / 2]} />)}
    {/* Des portiques fins : ils disent « halle » sans cacher ce qui circule */}
    {suite(5, -DEMI + 0.04, DEMI - 0.04).map(x => <group key={x}>
      <Volume b={[0.06, 0.07, large + 0.3, x, 0.78, 0]} />
      {[-1, 1].map(c => <Volume key={c} b={[0.06, 0.78, 0.06, x, 0, c * (large / 2 + 0.12)]} />)}
    </group>)}
    {gardes.map((g, p) => { const l = Math.max(0.02, (DEMI * 2 - 0.1) * g / max)
      return <mesh key={p} position={[-DEMI + 0.05 + l / 2, 0.012, zDe(p, nb)]} scale-x={l} receiveShadow><boxGeometry args={[1, 0.02, 0.5]} /><Carton c="#f3b3a3" /></mesh> })}
  </group>
}

// Les colonnes de l'onglet Architecture : une dalle chacune, séparées par une rainure
const COLONNES: [titre: string, gauche: number, droite: number][] = [
  ['Sources', -13.3, -8.3], ['Producers', -8.1, -3.6], ['Broker Kafka', -3.4, 3.4], ['Consumers', 3.6, 8.1], ['Destinations', 8.3, 13.3],
]
const AVANT = 9.2, ARRIERE = -9

// Un texte imprimé à plat sur le sol
function Imprime({ texte, x, z }: { texte: string; x: number; z: number }) {
  const image = useMemo(() => {
    const toile = document.createElement('canvas')
    toile.width = 1024; toile.height = 160
    const t = new THREE.CanvasTexture(toile)
    t.colorSpace = THREE.SRGBColorSpace; t.anisotropy = 8
    return t
  }, [])
  useEffect(() => {
    let annule = false
    const police = '700 104px Inter'
    // On attend la police du site, sinon le texte serait dessiné avec celle par défaut
    document.fonts.load(police).catch(() => {}).then(() => {
      const c = (image.image as HTMLCanvasElement).getContext('2d')
      if (annule || !c) return
      c.clearRect(0, 0, 1024, 160)
      c.font = `${police}, sans-serif`; c.fillStyle = '#4b5260'; c.textAlign = 'center'; c.textBaseline = 'middle'
      c.fillText(texte, 512, 84)
      image.needsUpdate = true
    })
    return () => { annule = true }
  }, [image, texte])
  useEffect(() => () => image.dispose(), [image])
  return <mesh position={[x, 0.012, z]} rotation-x={-Math.PI / 2}><planeGeometry args={[4.6, 0.72]} /><meshBasicMaterial map={image} transparent depthWrite={false} toneMapped={false} /></mesh>
}

export function SceneMaquette({ live, choix, choisir }: { live: Live; choix: Noeud | null; choisir: (n: Noeud) => void }) {
  const [survol, setSurvol] = useState<Noeud | null>(null)
  useCursor(survol !== null)
  const e = etats(live)
  const { t, ecriture, lecture, directs, bsky, pg, archives, fichiers, gardes, gardesVeille, parts, valeur } = mesures(live)
  const nb = gardes.length, nbVeille = gardesVeille.length

  const forme: Record<Noeud, ReactNode> = {
    jetstream: <Porte />, recherche: <Porte />, postgres: <Silo />, sqlite: <Silo />,
    producer: <Pavillon />, connecteur: <Pavillon />, pgconnecteur: <Pavillon />, stockage: <Pavillon />, live: <Pavillon />, archiver: <Pavillon />,
    minio: <Casier fichiers={fichiers} />,
    kafka: <Halle gardes={gardes} />, veille: <Halle gardes={gardesVeille} />,
    navigateur: <Facade valeurs={Array.from({ length: nb }, (_, p) => t?.par_partition_s[p] ?? 0)} />,
  }
  const pt = (id: Noeud, dx: number, dz = 0): Point => [PLACE[id][0] + dx, SOL, PLACE[id][1] + dz]

  return <>
    <Lumiere />
    {/* Le plateau, et les dalles posées dessus : leur dessus est à y = 0 */}
    <Volume c="#b9bec6" b={[27, 0.3, AVANT - ARRIERE + 0.4, 0, -0.36, (AVANT + ARRIERE) / 2]} />
    {COLONNES.map(([titre, gauche, droite]) => <group key={titre}>
      <Volume c="#d6d9de" b={[droite - gauche, 0.06, AVANT - ARRIERE, (gauche + droite) / 2, -0.06, (AVANT + ARRIERE) / 2]} />
      <Imprime texte={titre} x={(gauche + droite) / 2} z={AVANT - 0.75} />
    </group>)}
    <mesh rotation-x={-Math.PI / 2} position-y={-0.36} receiveShadow><planeGeometry args={[200, 200]} /><shadowMaterial color="#3b4048" opacity={0.28} /></mesh>

    <Convoi hauteur={SOL} debit={ecriture} points={[pt('jetstream', -0.5), pt('producer', 0)]} />
    <Convoi hauteur={SOL} debit={lecture} points={[pt('stockage', 0), pt('sqlite', -0.8)]} />
    <Convoi hauteur={SOL} debit={live.connecte ? 1 : 0} points={[pt('live', 0), pt('navigateur', -0.9)]} />
    <Convoi hauteur={SOL} debit={bsky} points={[pt('recherche', -0.5), pt('connecteur', 0)]} />
    <Convoi hauteur={SOL} debit={pg} points={[pt('postgres', 0.8), pt('pgconnecteur', 0)]} />
    <Convoi hauteur={SOL} debit={archives} points={[pt('archiver', 0), pt('minio', -1.1)]} />
    {/* Le producer répartit entre les partitions ; ensuite chaque groupe lit toutes les partitions, à son rythme */}
    {parts.map((part, p) => { const z = zDe(p, nb), sortie = pt('kafka', DEMI, z)
      return <group key={p}>
        <Convoi hauteur={SOL} debit={ecriture * part} points={[pt('producer', 0), pt('producer', 1), pt('kafka', -DEMI, z), sortie]} />
        <Convoi hauteur={SOL} debit={lecture * part} points={[sortie, pt('stockage', -1), pt('stockage', 0)]} />
        <Convoi hauteur={SOL} debit={directs * part} points={[sortie, pt('live', -1), pt('live', 0)]} />
      </group> })}
    {gardesVeille.map((_, p) => { const z = zDe(p, nbVeille), nef = [pt('veille', -DEMI, z), pt('veille', DEMI, z)]
      return <group key={p}>
        <Convoi hauteur={SOL} debit={bsky / nbVeille} points={[pt('connecteur', 0), pt('connecteur', 1), ...nef]} />
        <Convoi hauteur={SOL} debit={pg / nbVeille} points={[pt('pgconnecteur', 0), pt('pgconnecteur', 1), ...nef]} />
        <Convoi hauteur={SOL} debit={archives / nbVeille} points={[nef[1], pt('archiver', -1), pt('archiver', 0)]} />
      </group> })}

    {(Object.keys(PLACE) as Noeud[]).map(id => <group key={id} position={[PLACE[id][0], 0, PLACE[id][1]]}
      onClick={ev => { ev.stopPropagation(); choisir(id) }}
      onPointerOver={ev => { ev.stopPropagation(); setSurvol(id) }} onPointerOut={() => setSurvol(null)}>
      {forme[id]}
      <Etiquette position={[0, HAUT[id], id === 'kafka' ? -2 : id === 'veille' ? -1 : 0]}>
        <Nom id={id} etat={e[id]} valeur={valeur[id]} actif={survol === id || choix === id} />
      </Etiquette>
    </group>)}
  </>
}
