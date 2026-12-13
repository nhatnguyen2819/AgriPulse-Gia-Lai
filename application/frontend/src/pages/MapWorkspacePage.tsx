import React, { useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import 'leaflet/dist/leaflet.css'
import { api, request, Summary, ApiError, NearbySite, findNearbyReferences } from '../api/client'
import { Link, useLocation, useNavigate } from 'react-router-dom'
import { useAuth } from '../auth'
import { MapLocationTools } from '../components/MapLocationTools'
import { useSelectedPosition, confirmCultivationPosition, clearLocationState, localPosition } from '../components/LocationSearch'

const elevationBands = [{ max: 200, color: '#edf8e9', label: '<200 m' }, { max: 400, color: '#c7e9c0', label: '200–<400 m' }, { max: 600, color: '#a1d99b', label: '400–<600 m' }, { max: 800, color: '#74c476', label: '600–<800 m' }, { max: 1000, color: '#41ab5d', label: '800–<1.000 m' }, { max: 1500, color: '#238b45', label: '1.000–<1.500 m' }, { max: Infinity, color: '#005a32', label: '≥1.500 m' }]
const elevationColor = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? elevationBands.find(band => v < band.max)?.color || '#005a32' : '#94a3b8'
const colors: Record<string, string> = { S1: '#166534', S2: '#65a30d', S3: '#d97706', N: '#b91c1c' }
const classLabels: Record<string, string> = { S1: 'Phù hợp cao', S2: 'Phù hợp trung bình', S3: 'Phù hợp thấp', N: 'Không phù hợp' }
const value = (v: unknown) => v == null ? 'Chưa có dữ liệu' : typeof v === 'number' ? v.toLocaleString('vi-VN', { maximumFractionDigits: 3 }) : String(v)
const environmentLabels: Record<string, string> = {
  elevation_mean_m: 'Độ cao trung bình (m)',
  slope_mean_deg: 'Độ dốc trung bình (°)',
  phh2o_0_15cm_pH: 'pH đất 0–15 cm',
  soc_0_15cm_g_kg: 'Carbon hữu cơ (g/kg)',
  sand_0_15cm_pct: 'Cát (%)',
  clay_0_15cm_pct: 'Sét (%)',
}
const states: Record<string, string> = {
  MISSING_DATA: 'Chưa có dữ liệu đánh giá tại vị trí này.',
  RECOMMENDED_WITH_EVIDENCE: 'Có dữ liệu phù hợp để đánh giá.',
  RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION: 'Cần xác minh hiện trạng đất trước khi canh tác.',
  EXCLUDED_NO_CROPPING_DATA_OR_SLOPE: 'Vị trí này không đủ điều kiện canh tác.',
  NO_SUITABLE_CROP_BELOW_THRESHOLD: 'Ngô và lạc chưa đạt mức phù hợp tại vị trí này.',
}
const needsAlternative=(result:any)=>!!result&&result.dss_decision_status!=='RECOMMENDED_WITH_EVIDENCE'
const exclusionReason = (result: any) => {
  const status = String(result.dss_exclusion_status || '').toUpperCase()
  if (status === 'VERIFIED_WATER_BODY') return 'Dữ liệu hiện trạng cho thấy vị trí này là mặt nước thường xuyên, không phù hợp trồng ngô hoặc lạc.'
  if (/BUILT|URBAN/.test(status)) return 'Dữ liệu hiện trạng cho thấy khu vực đã xây dựng, không phù hợp trồng ngô hoặc lạc.'
  if (/UNDETERMINED|UNKNOWN|MISSING/.test(status)) return 'Chưa đủ dữ liệu hiện trạng để xác nhận vị trí này phù hợp canh tác.'
  return 'Dữ liệu hiện trạng đất hoặc địa hình không xác nhận điều kiện canh tác tại vị trí này.'
}
export const MapWorkspacePage: React.FC = () => {
  const location = useLocation()
  const [sharedPosition] = useSelectedPosition()
  const navigate = useNavigate()
  const homePositionApplied = useRef(false)
  const { user } = useAuth()
  const element = useRef<HTMLDivElement>(null)
  const map = useRef<L.Map | null>(null)
  const selection = useRef<L.LayerGroup>(L.layerGroup())
  const nearbyMarkers = useRef<L.LayerGroup>(L.layerGroup())
  const manualPickRef = useRef<((position: { lat: number; lon: number }) => void) | null>(null)
  const [locationReset, setLocationReset] = useState(0)
  const [regionData, setRegionData] = useState<any>(null)
  const elevationValues = (regionData?.features || []).map((feature: any) => feature.properties?.avg_elevation_m).filter((v: any) => typeof v === 'number' && Number.isFinite(v))
  const boundary = useRef<L.GeoJSON | null>(null)
  const pending = useRef<AbortController | null>(null)
  const [dataLayer, setDataLayer] = useState('fao')
  const [catalog, setCatalog] = useState<Summary | null>(null)
  const [crop, setCrop] = useState('')
  const [water, setWater] = useState('rainfed')
  const [result, setResult] = useState<any>(null)
  const [lastParameters, setLastParameters] = useState<Record<string, unknown> | null>(null)
  const [nearbySites, setNearbySites] = useState<NearbySite[]>([])
  const [nearbyLoading, setNearbyLoading] = useState(false)
  const [nearbyError, setNearbyError] = useState('')
  const [saveBusy, setSaveBusy] = useState(false)
  const [saveMessage, setSaveMessage] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [unsupported, setUnsupported] = useState(false)
  const [resultOpen, setResultOpen] = useState(true)
  const [ready, setReady] = useState(false)
  const confirmedPayload=useRef<any>(null)
  const chooseRef = useRef<(payload: any) => void>(() => {})

  const analyze = async (payload: any) => {
    // Synchronous guard also catches a second click before React commits busy state.
    if (pending.current && !pending.current.signal.aborted) return
    confirmedPayload.current=payload
    const control = new AbortController()
    pending.current = control
    setError(''); setResult(null); setLastParameters(null); setNearbySites([]); setSaveMessage(''); setBusy(true); setResultOpen(true)
    selection.current.clearLayers()
    if (payload.lat != null) L.circleMarker([payload.lat, payload.lon], { radius: 10, color: '#14532d', weight: 4 }).addTo(selection.current)
    try {
      const data = await request<any>('/recommendations', {
        method: 'POST', signal: control.signal,
        body: JSON.stringify({ ...payload, crop_code: 'all', water_regime: water }),
      })
      if (!control.signal.aborted) {
        setResult(data)
        setLastParameters({ ...payload, crop_code: 'all', water_regime: water })
        if (data.centroid_lat != null && data.centroid_lon != null) {
          selection.current.clearLayers()
          L.circleMarker([payload.lat ?? data.centroid_lat, payload.lon ?? data.centroid_lon], { radius: 11, color: '#14532d', weight: 4 }).addTo(selection.current)
          map.current?.panTo([payload.lat ?? data.centroid_lat, payload.lon ?? data.centroid_lon])
        }
      }
    } catch (failure) {
      if (!control.signal.aborted) {
        if(failure instanceof ApiError&&[404,422].includes(failure.status)&&payload.lat!=null&&payload.lon!=null){
          try{
            const scope=await localPosition(payload.lat,payload.lon)
            if(control.signal.aborted)return
            if(scope.in_study_area)setResult({dss_decision_status:'MISSING_DATA',district_name:scope.labels.join(' / '),water_regime:water,selected_lat:payload.lat,selected_lon:payload.lon})
            else{setUnsupported(true);setError('Vị trí nằm ngoài phạm vi nghiên cứu.')}
          }catch{if(!control.signal.aborted)setError('Chưa tải được dữ liệu vị trí. Vui lòng thử lại.')}
        }else setError((failure as Error).message)
      }
    } finally {
      if (pending.current === control) { pending.current = null; setBusy(false) }
    }
  }
  chooseRef.current = payload => { void analyze(payload) }

  const saveSnapshot = async () => {
    if (!lastParameters || saveBusy) return
    setSaveBusy(true); setError(''); setSaveMessage('')
    try {
      await api.saveAnalysis({ request_id: crypto.randomUUID(), parameters: lastParameters })
      setSaveMessage('Đã lưu kết quả vào lịch sử tài khoản của bạn.')
    } catch (failure) { setError((failure as Error).message) }
    finally { setSaveBusy(false) }
  }

  useEffect(() => {
    if (!element.current) return
    const control = new AbortController()
    const instance = L.map(element.current, { zoomControl: true })
    map.current = instance
    selection.current.addTo(instance)
    nearbyMarkers.current.addTo(instance)
    instance.attributionControl.addAttribution('Dữ liệu nghiên cứu: AgriPulse Gia Lai')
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
    return () => { control.abort(); pending.current?.abort(); observer.disconnect(); instance.remove(); map.current = null }
  }, [])

  useEffect(() => {
    const control = new AbortController()
    const excluded = needsAlternative(result)
    if (!excluded) {
      setNearbySites([])
      setNearbyError('')
      setNearbyLoading(false)
      nearbyMarkers.current.clearLayers()
      return () => control.abort()
    }

    const latValue = lastParameters?.lat ?? result.selected_lat ?? result.centroid_lat
    const lonValue = lastParameters?.lon ?? result.selected_lon ?? result.centroid_lon
    const lat = typeof latValue === 'number' ? latValue : Number(latValue)
    const lon = typeof lonValue === 'number' ? lonValue : Number(lonValue)
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) return () => control.abort()

    setNearbySites([])
    setNearbyError('')
    setNearbyLoading(false)
    setNearbyLoading(true)
    const load = async () => {
      try {
        const references = await findNearbyReferences(lat, lon, result.water_regime || water, result, control.signal)
        const sites = references.map(reference => reference.site)
        if (!control.signal.aborted) setNearbySites(sites.slice(0, 5))
      } catch {
        if (!control.signal.aborted) setNearbyError('Không tải được gợi ý vị trí lân cận. Hãy chọn điểm khác trên bản đồ.')
      } finally {
        if (!control.signal.aborted) setNearbyLoading(false)
      }
    }
    void load()
    return () => control.abort()
  }, [result, lastParameters, water])

  useEffect(() => {
    nearbyMarkers.current.clearLayers()
    if (!ready) return
    for (const site of nearbySites) {
      const label=document.createElement('span')
      label.textContent=`Điểm tham chiếu: ${site.label||'Vị trí lân cận'} · ${site.distanceKm.toLocaleString('vi-VN',{maximumFractionDigits:2})} km`
      const marker = L.circleMarker([site.lat, site.lon], {
        radius: 8, color: '#1d4ed8', weight: 2, fillColor: '#60a5fa', fillOpacity: .9,
      }).bindTooltip(label)
      marker.on('click', event => {
        if (event.originalEvent) L.DomEvent.stopPropagation(event.originalEvent)
        manualPickRef.current?.({ lat: site.lat, lon: site.lon })
      })
      marker.addTo(nearbyMarkers.current)
    }
    return () => { nearbyMarkers.current.clearLayers() }
  }, [nearbySites, ready])

  useEffect(() => {
    pending.current?.abort()
    pending.current=null
    setResult(null); setLastParameters(null); setSaveMessage(''); setBusy(false)
    selection.current.clearLayers()
    if(confirmedPayload.current)void analyze(confirmedPayload.current)
  }, [water])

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
  }, [dataLayer, ready])

  useEffect(() => {
    const position = sharedPosition
    if(!position){
      homePositionApplied.current=false;pending.current?.abort();setBusy(false);setResult(null);setLastParameters(null);setNearbySites([]);setSaveMessage('');selection.current.clearLayers()
      return
    }
    if (!ready || !regionData || homePositionApplied.current || !position || !Number.isFinite(position.lat) || !Number.isFinite(position.lon)) return
    homePositionApplied.current = true
    map.current?.setView([position.lat, position.lon], 13)
    manualPickRef.current?.(position)
  }, [ready, regionData, sharedPosition])

  const chooseNearby = (site: NearbySite) => {
    map.current?.setView([site.lat, site.lon], 15)
    manualPickRef.current?.({ lat: site.lat, lon: site.lon })
  }
  const clear = () => { confirmedPayload.current=null; clearLocationState(); setLocationReset(value => value + 1); pending.current?.abort(); setBusy(false); setResult(null); setLastParameters(null); setNearbySites([]); setSaveMessage(''); setError(''); selection.current.clearLayers() }

  return <div className="page-stack">
    <div className="page-heading"><h1>Bản đồ và gợi ý canh tác</h1></div>
    <MapLocationTools processing={busy} unsupported={unsupported} privatePosition={sharedPosition?.source === 'gps'} researchResult={result?.grid_id ? result : null} resetSequence={locationReset} map={ready ? map.current : null} regions={regionData} manualPickRef={manualPickRef} onCandidateChange={() => { confirmedPayload.current=null; homePositionApplied.current = true; pending.current?.abort(); setUnsupported(false); setBusy(false); setResult(null); setLastParameters(null); setSaveMessage(''); selection.current.clearLayers() }} onConfirm={position => { confirmCultivationPosition(position); if(location.state?.returnTo === '/calendar') navigate('/calendar'); else chooseRef.current({ lat: position.lat, lon: position.lon }) }} />
    <div className="panel gis-filters">
      <label>Lớp dữ liệu<select aria-label="Lớp dữ liệu" value={dataLayer} onChange={event => setDataLayer(event.target.value)}><option value="fao">Mức phù hợp cây trồng</option><option value="elevation">Độ cao trung bình theo ranh giới huyện (m)</option></select></label>
      <label>Cây trồng<select aria-label="Cây trồng" disabled={!catalog} value={crop} onChange={e => setCrop(e.target.value)}>{!catalog && <option value="">Đang tải danh mục…</option>}{Object.entries(catalog?.supported_crops || {}).map(([code, name]) => <option key={code} value={code}>{name}</option>)}</select></label>
      <label>Chế độ nước<select aria-label="Chế độ nước" disabled={!catalog} value={water} onChange={e => setWater(e.target.value)}>{!catalog && <option value="rainfed">Đang tải chế độ nước…</option>}{(catalog?.water_regimes || []).map(code => <option key={code} value={code}>{code === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</option>)}</select></label>

      <button className="button secondary" onClick={() => { clear(); setCrop(Object.keys(catalog?.supported_crops || {})[0] || ''); setWater(catalog?.water_regimes[0] || 'rainfed'); if (boundary.current) map.current?.fitBounds(boundary.current.getBounds()) }}>Đặt lại</button>
    </div>
    {error && <div role="alert" className="notice error">{error}</div>}
    <div className="gis-workspace"><section className="panel gis-map-panel">
      <div ref={element} className="gis-map" aria-label="Bản đồ vùng nghiên cứu" />
      <div className="gis-legend" aria-label="Chú giải">{(dataLayer === 'elevation' ? elevationBands.map(band => [band.label, band.color]) : Object.entries(colors).map(([code, color]) => [classLabels[code], color])).map(([name, color]) => <span key={name}><i style={{ background: color }} />{name}</span>)}{nearbySites.length > 0 && <span><i style={{ background: '#2563eb' }} />Vị trí gợi ý</span>}<span><i style={{ background: '#64748b' }} />Chưa có dữ liệu</span></div>
      {dataLayer === 'elevation' && <p className="muted">{elevationValues.length ? `Độ cao: ${value(Math.min(...elevationValues))}–${value(Math.max(...elevationValues))} m · ${elevationValues.length} khu vực` : 'Chưa có dữ liệu độ cao.'}</p>}
    </section>    <section className="panel gis-result" aria-live="polite">
      <button className="button secondary" aria-expanded={resultOpen} onClick={() => setResultOpen(!resultOpen)}>{resultOpen ? 'Thu gọn kết quả' : 'Mở kết quả'}</button>
      <div hidden={!resultOpen}>
      {busy ? <p role="status">Đang tải gợi ý canh tác…</p> : !result ? <><h2>Kết quả phân tích</h2><p>Chọn khu đất trên bản đồ và xác nhận để xem kết quả.</p></> : <>
        <h2>Gợi ý cho vị trí đã chọn</h2>
        <p className="notice">{result.dss_decision_status === 'EXCLUDED_NO_CROPPING_DATA_OR_SLOPE'
          ? exclusionReason(result)
          : states[result.dss_decision_status] || 'Chưa đủ dữ liệu để kết luận cho vị trí này.'}</p>
        {result.district_name && <p>{result.district_name} · {result.province_name}</p>}
        <details><summary>Điều kiện nước</summary><p>{result.water_regime === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</p></details>
        {result.environment && <details><summary>Chi tiết đất và địa hình</summary><dl className="details">{Object.entries(result.environment).filter(([key]) => key in environmentLabels).map(([key,v]) => <div key={key}><dt>{environmentLabels[key]}</dt><dd>{value(v)}</dd></div>)}</dl></details>}
        {needsAlternative(result) ? <>
          <h2>Địa điểm khác</h2>
          {nearbyLoading ? <p role="status">Đang tìm vị trí phù hợp…</p> : nearbyError ? <p role="alert">{nearbyError}</p> : nearbySites.length ? <ul className="nearby-sites">{nearbySites.map(site => <li key={site.grid_id}>
            <div><strong>{site.label} · {site.distanceKm.toLocaleString('vi-VN', { maximumFractionDigits: 2 })} km</strong>
              <span>{Object.entries(site.crops).map(([code, cropResult]) => `${catalog?.supported_crops[code] || code}: ${cropResult.suitability.toLowerCase()}`).join(' · ')}</span></div>
            <button className="button secondary" onClick={() => chooseNearby(site)}>Chọn vị trí</button>
          </li>)}</ul> : <p>Không tìm thấy vị trí phù hợp gần đây. Hãy chọn điểm khác trên bản đồ.</p>}
        </> : <>
          {result.comparison?.some((row: any) => row.dss_fao_class && row.dss_fao_class !== 'EXCLUDED') ? <>
            <h2>Kết quả Ngô và Lạc</h2><div className="table-scroll"><table><thead><tr><th>Cây trồng</th><th>Điểm đánh giá</th><th>Mức phù hợp</th></tr></thead><tbody>{result.comparison.filter((row: any) => row.dss_fao_class && row.dss_fao_class !== 'EXCLUDED').map((row: any) => <tr key={row.crop_id}><td>{catalog?.supported_crops[row.crop_id] || 'Cây trồng'}</td><td>{value(row.dss_actionable_score)}</td><td>{classLabels[row.dss_fao_class] || 'Chưa đủ dữ liệu'}</td></tr>)}</tbody></table></div>
            <p className="muted">Kết quả tham khảo; điểm đánh giá không phải xác suất. Hãy đối chiếu thực địa.</p>
            {result.recommendation && <p className="notice">Cây ưu tiên: {catalog?.supported_crops[result.recommendation.top1_crop] || 'Ngô hoặc Lạc'}.</p>}
          </> : <p>Chưa đủ dữ liệu để đánh giá ngô và lạc tại vị trí này.</p>}
        </>}
        {saveMessage && <p className="notice" role="status">{saveMessage}</p>}
        {lastParameters && (user
          ? <button className="button" disabled={saveBusy} onClick={() => void saveSnapshot()}>{saveBusy ? 'Đang lưu…' : 'Lưu kết quả phân tích'}</button>
          : <p className="muted"><Link to="/account">Đăng nhập</Link> để lưu kết quả vào lịch sử cá nhân.</p>)}
      </>}
      </div>
    </section></div>
  </div>
}
