import { useEffect, useRef } from 'react'
import * as echarts from 'echarts'

// Petit enveloppe autour d'ECharts : crée le graphique une fois, puis lui donne la nouvelle option à chaque rendu.
export function Graphique({ option, hauteur = 220 }: { option: echarts.EChartsOption; hauteur?: number }) {
  const div = useRef<HTMLDivElement>(null)
  const chart = useRef<echarts.ECharts | null>(null)

  useEffect(() => {
    chart.current = echarts.init(div.current!)
    const ro = new ResizeObserver(() => chart.current?.resize())
    ro.observe(div.current!)
    return () => { ro.disconnect(); chart.current?.dispose() }
  }, [])

  useEffect(() => { chart.current?.setOption(option, { notMerge: false, lazyUpdate: true }) }, [option])

  return <div ref={div} style={{ height: hauteur, width: '100%' }} />
}
