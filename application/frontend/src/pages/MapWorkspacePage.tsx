import React, { useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import 'leaflet-draw'
import 'leaflet-draw/dist/leaflet.draw.css'
import * as turf from '@turf/turf'
import { api, request, Summary } from '../api/client'

import { MapLocationTools } from '../components/MapLocationTools'

const elevationBands = [{ max: 200, color: '#edf8e9', label: '<200 m' }, { max: 400, color: '#c7e9c0', label: '200–<400 m' }, { max: 600, color: '#a1d99b', label: '400–<600 m' }, { max: 800, color: '#74c476', label: '600–<800 m' }, { max: 1000, color: '#41ab5d', label: '800–<1.000 m' }, { max: 1500, color: '#238b45', label: '1.000–<1.500 m' }, { max: Infinity, color: '#005a32', label: '≥1.500 m' }]
const elevationColor = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? elevationBands.find(band => v < band.max)?.color || '#005a32' : '#94a3b8'
const colors: Record<string, string> = { S1: '#166534', S2: '#65a30d', S3: '#d97706', N: '#b91c1c' }
const value = (v: unknown) => v == null ? 'Chưa có dữ liệu' : typeof v === 'number' ? v.toLocaleString('vi-VN', { maximumFractionDigits: 3 }) : String(v)
const states: Record<string, string> = {
  RECOMMENDED_WITH_EVIDENCE: 'Có bằng chứng khuyến nghị',
  RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION: 'Hạn chế — xác minh hiện trạng đất, không mở rộng',
  EXCLUDED_NO_CROPPING_DATA_OR_SLOPE: 'Loại trừ do dữ liệu canh tác hoặc độ dốc',
  NO_SUITABLE_CROP_BELOW_THRESHOLD: 'Không có cây vượt ngưỡng phù hợp',
}
export const MapWorkspacePage: React.FC = () => {
  const element = useRef<HTMLDivElement>(null)
  const map = useRef<L.Map | null>(null)
  const points = useRef<L.LayerGroup>(L.layerGroup())
  const selection = useRef<L.LayerGroup>(L.layerGroup())
  const drawn = useRef<L.FeatureGroup>(L.featureGroup())
  const manualPickRef = useRef<((position: { lat: number; lon: number }) => void) | null>(null)
  const [locationReset, setLocationReset] = useState(0)
  const [regionData, setRegionData] = useState<any>(null)
  const elevationValues = (regionData?.features || []).map((feature: any) => feature.properties?.avg_elevation_m).filter((v: any) => typeof v === 'number' && Number.isFinite(v))
  const boundary = useRef<L.GeoJSON | null>(null)
  const pending = useRef<AbortController | null>(null)
  const listPending = useRef<AbortController | null>(null)
  const loadedBounds = useRef<L.LatLngBounds | null>(null)
  const [dataLayer, setDataLayer] = useState('fao')
  const [catalog, setCatalog] = useState<Summary | null>(null)
  const [crop, setCrop] = useState('')
  const [water, setWater] = useState('rainfed')
  const [rows, setRows] = useState<any[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [grid, setGrid] = useState('')
  const [geometry, setGeometry] = useState<any>(null)
  const [result, setResult] = useState<any>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [resultOpen, setResultOpen] = useState(true)
  const [listBusy, setListBusy] = useState(false)
  const [ready, setReady] = useState(false)
  const chooseRef = useRef<(payload: any) => void>(() => {})

  const analyze = async (payload: any, polygon = false) => {
    pending.current?.abort()
    const control = new AbortController()
    pending.current = control
    setError(''); setResult(null); setBusy(true); setResultOpen(true)
    selection.current.clearLayers()
    if (payload.lat != null) L.circleMarker([payload.lat, payload.lon], { radius: 10, color: '#14532d', weight: 4 }).addTo(selection.current)
    try {
      const data = await request<any>(polygon ? '/analyze-polygon' : '/recommendations', {
        method: 'POST', signal: control.signal,
        body: JSON.stringify({ ...payload, crop_code: polygon ? crop : 'all', water_regime: water }),
      })
      if (!control.signal.aborted) {
        setResult(data)
        if (data.centroid_lat != null && data.centroid_lon != null) {
          selection.current.clearLayers()
          L.circleMarker([data.centroid_lat, data.centroid_lon], { radius: 11, color: '#14532d', weight: 4 }).addTo(selection.current)
          map.current?.panTo([data.centroid_lat, data.centroid_lon])
        }
      }
    } catch (failure) {
      if (!control.signal.aborted) setError((failure as Error).message + ' Kiểm tra vị trí trong vùng nghiên cứu hoặc giới hạn vùng phân tích.')
    } finally { if (!control.signal.aborted) setBusy(false) }
  }
  chooseRef.current = payload => { setGeometry(null); drawn.current.clearLayers(); void analyze(payload) }

  useEffect(() => {
    if (!element.current) return
    const control = new AbortController()
    const instance = L.map(element.current, { zoomControl: true })
    map.current = instance
    points.current.addTo(instance); selection.current.addTo(instance); drawn.current.addTo(instance)
    instance.attributionControl.addAttribution('Ranh giới và ô nghiên cứu: AgriPulse Serving · EPSG:4326')
    instance.addControl(new L.Control.Draw({
      edit: { featureGroup: drawn.current, edit: false, remove: true },
      draw: { polygon: { allowIntersection: false, showArea: false }, rectangle: false, circle: false, circlemarker: false, marker: false, polyline: false },
    }))
    instance.on(L.Draw.Event.CREATED, (event: any) => {
      pending.current?.abort(); setBusy(false); setResult(null); selection.current.clearLayers()
      drawn.current.clearLayers(); drawn.current.addLayer(event.layer)
      setGeometry(event.layer.toGeoJSON().geometry); setError('')
    })
    instance.on(L.Draw.Event.DELETED, () => { setGeometry(null); setResult(null); pending.current?.abort(); setBusy(false) })
    request<any>('/regions', { signal: control.signal }).then(data => {
      if (control.signal.aborted) return
      boundary.current = L.geoJSON(data.geojson, { style: { color: '#14532d', weight: 1, fillColor: '#dcebcf', fillOpacity: .08 } }).addTo(instance)
      instance.fitBounds(boundary.current.getBounds())
      setRegionData(data.geojson)
      setReady(true)
    }).catch(failure => { if (!control.signal.aborted) setError(failure.message) })
    api.getSummary(control.signal).then(data => { if (!control.signal.aborted) { setCatalog(data); setCrop(Object.keys(data.supported_crops)[0] || '') } })
      .catch(failure => { if (!control.signal.aborted) setError(failure.message) })
    const observer = new ResizeObserver(() => instance.invalidateSize())
    observer.observe(element.current)
    return () => { control.abort(); pending.current?.abort(); listPending.current?.abort(); observer.disconnect(); instance.remove(); map.current = null }
  }, [])

  useEffect(() => {
    pending.current?.abort(); listPending.current?.abort()
    setResult(null); setRows([]); setTotal(0); setPage(1); setBusy(false); setListBusy(false)
    points.current.clearLayers(); selection.current.clearLayers()
  }, [crop, water])

  useEffect(() => {
    if (!ready || !boundary.current) return
    boundary.current.setStyle((feature: any) => ({
      color: '#14532d', weight: 1,
      fillColor: dataLayer === 'elevation' ? elevationColor(feature.properties?.avg_elevation_m) : '#dcebcf',
      fillOpacity: dataLayer === 'elevation' ? .7 : .08,
    }))
    boundary.current.eachLayer((layer: any) => {
      const properties = layer.feature?.properties || {}
      const element = document.createElement('span')
      element.textContent = String(properties.NAME_2 || properties.district_name || '') + (dataLayer === 'elevation' ? ' · Độ cao trung bình: ' + value(properties.avg_elevation_m) + ' m' : '')
      layer.unbindTooltip(); layer.bindTooltip(element)
    })
    if (dataLayer === 'elevation') { listPending.current?.abort(); setListBusy(false); points.current.clearLayers(); setRows([]); setTotal(0) }
  }, [dataLayer, ready])

  const load = async (next: number) => {
    if (!map.current || !crop) return
    listPending.current?.abort()
    const control = new AbortController(); listPending.current = control
    setListBusy(true); setError('')
    const b = next === 1 || !loadedBounds.current ? map.current.getBounds() : loadedBounds.current
    loadedBounds.current = b
    const params = new URLSearchParams({ crop_code: crop, water_regime: water, page: String(next), limit: '250',
      min_lon: String(Math.max(-180, b.getWest())), max_lon: String(Math.min(180, b.getEast())),
      min_lat: String(Math.max(-90, b.getSouth())), max_lat: String(Math.min(90, b.getNorth())) })
    try {
      const data = await request<any>('/grid?' + params, { signal: control.signal })
      if (control.signal.aborted) return
      setRows(data.data); setTotal(data.total); setPage(next); points.current.clearLayers()
      for (const row of data.data) {
        L.circleMarker([row.centroid_lat, row.centroid_lon], { radius: 5, bubblingMouseEvents: false, color: colors[row.dss_fao_class] || '#64748b', fillOpacity: .8 })
          .bindTooltip(row.grid_id).on('click', event => { L.DomEvent.stopPropagation(event); manualPickRef.current?.({ lat: row.centroid_lat, lon: row.centroid_lon }) }).addTo(points.current)
      }
    } catch (failure) { if (!control.signal.aborted) setError((failure as Error).message) }
    finally { if (!control.signal.aborted) setListBusy(false) }
  }

  const clear = () => { setLocationReset(value => value + 1); pending.current?.abort(); setBusy(false); setGeometry(null); setResult(null); setError(''); drawn.current.clearLayers(); selection.current.clearLayers() }
  const polygon = () => {
    if (!geometry) return
    const coords = geometry.coordinates.flat()
    if (coords.length > 2000 || new TextEncoder().encode(JSON.stringify(geometry)).length > 100000 || turf.kinks(turf.polygon(geometry.coordinates)).features.length) { setError('Polygon không hợp lệ hoặc vượt 2.000 đỉnh / 100.000 byte.'); return }
    const area = turf.area(turf.polygon(geometry.coordinates)) / 1000000
    if (area <= 0 || area > 2500) { setError('Diện tích polygon phải lớn hơn 0 và không vượt 2.500 km². Backend kiểm tra lại theo hệ chiếu nghiên cứu.'); return }
    void analyze({ geometry }, true)
  }

  return <div className="page-stack">
    <div className="page-heading"><div><p className="eyebrow">ĐỊA ĐIỂM · CÂY TRỒNG</p><h1>Bản đồ và gợi ý canh tác</h1><p>Chọn cách xác định vị trí, kiểm tra ghim trên bản đồ rồi xác nhận để xem gợi ý cho khu đất.</p></div></div>
    <MapLocationTools researchResult={result?.grid_id ? result : null} resetSequence={locationReset} map={ready ? map.current : null} regions={regionData} manualPickRef={manualPickRef} onCandidateChange={() => { pending.current?.abort(); setBusy(false); setResult(null); selection.current.clearLayers(); drawn.current.clearLayers(); setGeometry(null) }} onConfirm={position => chooseRef.current({ lat: position.lat, lon: position.lon })} />
    <div className="panel gis-filters">
      <label>Lớp dữ liệu<select aria-label="Lớp dữ liệu" value={dataLayer} onChange={event => setDataLayer(event.target.value)}><option value="fao">Mức phù hợp cây trồng</option><option value="elevation">Độ cao trung bình theo ranh giới huyện (m)</option></select></label>
      <label>Cây trồng<select aria-label="Cây trồng" disabled={!catalog} value={crop} onChange={e => setCrop(e.target.value)}>{!catalog && <option value="">Đang tải danh mục…</option>}{Object.entries(catalog?.supported_crops || {}).map(([code, name]) => <option key={code} value={code}>{name}</option>)}</select></label>
      <label>Chế độ nước<select aria-label="Chế độ nước" disabled={!catalog} value={water} onChange={e => setWater(e.target.value)}>{!catalog && <option value="rainfed">Đang tải chế độ nước…</option>}{(catalog?.water_regimes || []).map(code => <option key={code} value={code}>{code === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</option>)}</select></label>
      <details className="advanced-grid"><summary>Tra cứu nâng cao: mã ô lưới và tọa độ</summary><form onSubmit={e => { e.preventDefault(); chooseRef.current({ grid_id: grid }) }}><label>Mã ô lưới<input aria-label="Mã ô lưới" value={grid} onChange={e => setGrid(e.target.value)} placeholder="GL1K_…" pattern="GL1K_[0-9]{6}" required /></label><button className="button" disabled={!crop}>Phân tích ô</button></form><form onSubmit={event => { event.preventDefault(); const form = new FormData(event.currentTarget); const lon = Number(form.get('lon')); const lat = Number(form.get('lat')); if (String(form.get('lon') || '').trim() && String(form.get('lat') || '').trim() && Number.isFinite(lon) && Number.isFinite(lat) && Math.abs(lon) <= 180 && Math.abs(lat) <= 90) manualPickRef.current?.({ lat, lon }) }}><label>Kinh độ (longitude)<input name="lon" type="number" step="any" min="-180" max="180" required /></label><label>Vĩ độ (latitude)<input name="lat" type="number" step="any" min="-90" max="90" required /></label><button className="button secondary" disabled={!ready}>Đặt ghim để kiểm tra</button></form></details>
      <button className="button secondary" onClick={() => { clear(); listPending.current?.abort(); setListBusy(false); setRows([]); setTotal(0); setPage(1); points.current.clearLayers(); setCrop(Object.keys(catalog?.supported_crops || {})[0] || ''); setWater(catalog?.water_regimes[0] || 'rainfed'); setGrid(''); if (boundary.current) map.current?.fitBounds(boundary.current.getBounds()) }}>Đặt lại</button>
    </div>
    {error && <div role="alert" className="notice error">{error}</div>}
    <div className="gis-workspace"><section className="panel gis-map-panel">
      <div ref={element} className="gis-map" aria-label="Bản đồ vùng nghiên cứu" />
      <div className="gis-legend" aria-label="Chú giải">{(dataLayer === 'elevation' ? elevationBands.map(band => [band.label, band.color]) : Object.entries(colors)).map(([name, color]) => <span key={name}><i style={{ background: color }} />{name}</span>)}<span><i style={{ background: '#64748b' }} />Chưa có dữ liệu</span></div>
      {dataLayer === 'elevation' && <><p className="notice">Độ cao trung bình theo từng huyện trong vùng nghiên cứu: {elevationValues.length} khu vực có dữ liệu, từ {elevationValues.length ? value(Math.min(...elevationValues)) : 'chưa có'} đến {elevationValues.length ? value(Math.max(...elevationValues)) : 'chưa có'} m ({elevationValues.filter((v: number) => v >= 1000).length} huyện từ 1.000 m trở lên). Chọn vị trí cụ thể để xem độ cao ô đất tương ứng.</p><details><summary>Thông tin kỹ thuật lớp độ cao</summary><p className="muted">Dữ liệu tô màu lấy từ trường avg_elevation_m trong API /regions (trung bình theo ranh giới huyện). Không phải raster DEM, đường đồng mức hoặc độ cao từng điểm, và không nội suy từ GPS.</p></details></>}
<details><summary>Giải thích các điểm dữ liệu</summary><p className="muted">Phân hạng FAO của cây/chế độ nước đã chọn, hiển thị tại tâm ô lưới khoảng 1 km. Ranh giới lấy từ API; bản đồ nền chỉ để tham chiếu. Không tự tải lưới toàn vùng.</p></details>
      <div className="gis-actions"><button className="button secondary" disabled={!ready} onClick={() => map.current?.getContainer().querySelector<HTMLElement>('.leaflet-draw-draw-polygon')?.click()}>Vẽ vùng đất</button><button className="button" disabled={!ready || !crop || listBusy || dataLayer !== 'fao'} onClick={() => load(1)}>{listBusy ? 'Đang tải điểm dữ liệu…' : 'Tải điểm dữ liệu đang xem'}</button><button className="button secondary" onClick={clear}>Xóa lựa chọn</button><button className="button" disabled={!geometry || busy || !crop} onClick={polygon}>Phân tích vùng đã vẽ</button></div>
      <p className="muted">Vẽ quanh khu đất rồi bấm “Phân tích vùng đã vẽ”. Diện tích chỉ để tham khảo, không có giá trị địa chính.</p>
      {total > 0 && <div className="gis-actions"><span>{rows.length} / {total.toLocaleString('vi-VN')} tâm ô · trang {page}</span><button className="button secondary" disabled={page <= 1 || listBusy} onClick={() => load(page - 1)}>Trước</button><button className="button secondary" disabled={page * 250 >= total || listBusy} onClick={() => load(page + 1)}>Sau</button></div>}
      {ready && !listBusy && rows.length === 0 && <p className="muted">Chưa tải điểm dữ liệu. Bạn có thể chọn vị trí trực tiếp hoặc bấm “Tải điểm dữ liệu đang xem”.</p>}
    </section><section className="panel gis-result" aria-live="polite">
      <button className="button secondary" aria-expanded={resultOpen} onClick={() => setResultOpen(!resultOpen)}>{resultOpen ? 'Thu gọn kết quả' : 'Mở kết quả'}</button>
      <div hidden={!resultOpen}>
      {busy ? <p role="status">Đang tải gợi ý canh tác…</p> : !result ? <><h2>Kết quả phân tích</h2><p>Chọn khu đất trên bản đồ và xác nhận để xem kết quả.</p></> : <>
        <h2>{result.grid_id ? 'Gợi ý cho vị trí đã chọn' : 'Gợi ý cho khu vực đã vẽ'}</h2>
        <p className="notice">{states[result.dss_decision_status] || 'Vùng có nhiều trạng thái quyết định hoặc chưa có kết luận chung.'}</p>
        {result.district_name && <p>{result.district_name} · {result.province_name}</p>}
        <details><summary>Thông tin nâng cao của kết quả</summary><p>Mã ô dữ liệu: {result.grid_id || 'Phân tích theo vùng'}.</p><p>Độ tin cậy: {value(result.confidence_tier)} · Chế độ nước: {result.water_regime === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</p></details>
        {result.polygon_area_km2 != null && <dl className="details">{[['Diện tích vẽ (km²)',result.polygon_area_km2],['Trong vùng (km²)',result.covered_area_km2],['Ngoài vùng (km²)',result.outside_study_area_km2],['Số ô giao',result.intersection_cell_count]].map(([key, v]) => <div key={String(key)}><dt>{key}</dt><dd>{value(v)}</dd></div>)}</dl>}
        {result.environment && <details><summary>Chi tiết dữ liệu đất và địa hình</summary><dl className="details">{Object.entries(result.environment).map(([key,v]) => <div key={key}><dt>{({elevation_mean_m:'Độ cao (m)',slope_mean_deg:'Độ dốc (°)',phh2o_0_15cm_pH:'pH đất 0–15 cm',soc_0_15cm_g_kg:'Carbon hữu cơ (g/kg)',sand_0_15cm_pct:'Cát (%)',clay_0_15cm_pct:'Sét (%)'} as Record<string,string>)[key] || key}</dt><dd>{value(v)}</dd></div>)}</dl></details>}
        {result.environment && <p className="muted">Độ cao và độ dốc lấy theo ô dữ liệu nghiên cứu, không dùng thông số độ cao đo từ điện thoại.</p>}
        <h2>So sánh cây trồng</h2><div className="table-scroll"><table><thead><tr><th>Cây</th><th>Điểm đánh giá</th><th>Phân hạng / diện tích hỗ trợ</th></tr></thead><tbody>{(result.comparison || []).map((row: any) => <tr key={row.crop_id}><td>{catalog?.supported_crops[row.crop_id] || row.crop_id}</td><td>{value(row.dss_actionable_score ?? row.score_on_supported_area_only)}</td><td>{row.supported_area_km2 != null ? value(row.supported_area_km2) + ' km²' : value(row.dss_fao_class)}</td></tr>)}</tbody></table></div>
        {result.comparison?.length === 0 && <p>Không có dữ liệu cây trồng cho lựa chọn này.</p>}
        <details><summary>ML bổ trợ và yếu tố giới hạn từ API</summary>{(result.comparison || []).map((row:any) => <div key={row.crop_id}><h3>{catalog?.supported_crops[row.crop_id] || row.crop_id}</h3><dl className="details">{Object.entries(row).filter(([k]) => /ml_|limit|confidence|exclusion|constraint/.test(k)).map(([key,v]) => <div key={key}><dt>{key}</dt><dd>{value(v)}</dd></div>)}</dl></div>)}</details>
        <h2>Gợi ý tham khảo</h2><p>{result.recommendation ? 'Cây ưu tiên: ' + (catalog?.supported_crops[result.recommendation.top1_crop] || value(result.recommendation.top1_crop)) : 'Chưa đủ căn cứ để chọn một cây ưu tiên cho khu đất này.'}</p>
        <p className="notice">{result.notice}</p><p className="muted">{result.lc_legal_caveat}</p>
        <p className="muted">ML chỉ bổ trợ, không quyết định thứ hạng DSS. Năng suất tiềm năng kg DW/ha không phải năng suất thu hoạch; điểm không phải phần trăm thành công hoặc bảo đảm lợi nhuận. NULL được giữ là chưa có dữ liệu.</p>
      </>}
      </div>
    </section></div>
  </div>
}
