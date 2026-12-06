import React, { useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import { booleanPointInPolygon, booleanIntersects, bbox, circle, difference, featureCollection, point } from '@turf/turf'
import { LocateFixed, Search } from 'lucide-react'
import { request, ApiError } from '../api/client'
import { accuracyQuality, gpsFixIsFresh, locationPolicy } from '../api/locationPolicy'
import { basemaps, BasemapKey } from '../api/mapProviders'

type Candidate = { lat: number; lon: number; source: 'gps' | 'geocoding' | 'manual'; accuracy?: number; timestamp?: number; label?: string; kind?: string; needsRefinement?: boolean }
type BoundaryCheck = { centerIds: string[]; intersections: number; exits: boolean; status: 'checked' | 'unavailable' | 'too-wide' }
export function MapLocationTools({ map, regions, onConfirm, onCandidateChange, manualPickRef, resetSequence, researchResult }: {
  map: L.Map | null; regions: any; resetSequence: number
  researchResult: { grid_id: string; environment?: { elevation_mean_m?: number | null } } | null
  onConfirm: (position: Candidate) => void
  onCandidateChange: () => void
  manualPickRef: React.MutableRefObject<((position: { lat: number; lon: number }) => void) | null>
}) {
  const [method, setMethod] = useState<'gps' | 'place'>('place')
  const [reviewed, setReviewed] = useState(false)
  const [boundaryCheck, setBoundaryCheck] = useState<BoundaryCheck | null>(null)
  const [boundaryBusy, setBoundaryBusy] = useState(false)
  const gridCache = useRef<{ feature: any; bounds: number[] }[] | null>(null)
  const boundaryRequest = useRef<AbortController | null>(null)
  const revision = useRef(0)
  const outlines = useRef<L.LayerGroup>(L.layerGroup())
  const cells = useRef<L.LayerGroup>(L.layerGroup())
  const ignoreClicksUntil = useRef(0)
  const [base, setBase] = useState<BasemapKey>('osm')
  const [tileError, setTileError] = useState('')
  const [source, setSource] = useState('internal')
  const [publicOnly, setPublicOnly] = useState(false)
  const [remotePlaces, setRemotePlaces] = useState<any[] | null>(null)
  const [searchBusy, setSearchBusy] = useState(false)
  const searchRequest = useRef<AbortController | null>(null)
  const tile = useRef<L.TileLayer | null>(null)
  const [query, setQuery] = useState('')
  const [matches, setMatches] = useState<any[] | null>(null)
  const [candidate, setCandidate] = useState<Candidate | null>(null)
  const [gpsExpired, setGpsExpired] = useState(false)
  const [boundaryPhase, setBoundaryPhase] = useState('')
  const [gpsBusy, setGpsBusy] = useState(false)
  const [message, setMessage] = useState('')
  const marker = useRef<L.Marker | null>(null)
  const accuracy = useRef<L.Circle | null>(null)
  const drawing = useRef(false)
  const mounted = useRef(true)
  const gpsSequence = useRef(0)
  const callbacks = useRef({ onConfirm, onCandidateChange })
  callbacks.current = { onConfirm, onCandidateChange }
  const features = regions?.features || []
  const inside = (position: { lat: number; lon: number }) => features.some((feature: any) => booleanPointInPolygon(point([position.lon, position.lat]), feature))
  const insideRef = useRef(inside); insideRef.current = inside

  const invalidateCheck = () => {
    revision.current++; boundaryRequest.current?.abort()
    setBoundaryCheck(null); setBoundaryBusy(false); setBoundaryPhase(''); setReviewed(false)
    cells.current.clearLayers()
  }
  const clearCandidate = (notify = true) => {
    gpsSequence.current++; setGpsBusy(false); setGpsExpired(false); setCandidate(null); setMessage('')
    marker.current?.remove(); accuracy.current?.remove(); outlines.current.clearLayers()
    invalidateCheck()
    if (notify) callbacks.current.onCandidateChange()
  }
  const updateCandidate = (position: Candidate) => {
    invalidateCheck(); setCandidate(position); callbacks.current.onCandidateChange()
  }
  const place = (position: Candidate) => {
    if (!map) return
    if (!Number.isFinite(position.lat) || !Number.isFinite(position.lon) || Math.abs(position.lat) > 90 || Math.abs(position.lon) > 180) { setMessage('Tọa độ không hợp lệ.'); return }
    if (position.source !== 'gps') { gpsSequence.current++; setGpsBusy(false) }
    updateCandidate(position)
    marker.current?.remove(); accuracy.current?.remove(); outlines.current.clearLayers()
    marker.current = L.marker([position.lat, position.lon], {
      draggable: true,
      icon: L.divIcon({ className: 'location-pin', html: '<span></span>', iconSize: [26, 26], iconAnchor: [13, 13] }),
    }).addTo(map)
    marker.current.on('dragend', () => {
      const coord = marker.current!.getLatLng()
      gpsSequence.current++; setGpsBusy(false)
      accuracy.current?.remove(); outlines.current.clearLayers()
      updateCandidate({ lat: coord.lat, lon: coord.lng, source: 'manual', timestamp: Date.now() })
      setMessage(insideRef.current({ lat: coord.lat, lon: coord.lng }) ? 'Đã điều chỉnh ghim thủ công. Không còn gán sai số GPS cũ; vui lòng kiểm tra và xác nhận.' : 'Vị trí nằm ngoài vùng nghiên cứu; hãy kéo marker vào trong ranh giới.')
    })
    if (position.source === 'gps' && accuracyQuality(position.accuracy).valid)
      accuracy.current = L.circle([position.lat, position.lon], { radius: position.accuracy!, color: '#2563eb', fillOpacity: .1, interactive: false }).addTo(map)
    setMessage(insideRef.current(position)
      ? position.needsRefinement ? 'Kết quả chỉ đại diện địa danh hoặc vùng rộng. Bắt buộc kéo ghim hoặc chọn đúng khu đất trên bản đồ trước khi xác nhận.' : 'Kiểm tra ghim và xác nhận vị trí trước khi phân tích.'
      : 'Vị trí nằm ngoài vùng nghiên cứu. Không tự chuyển sang ô gần nhất.')
  }
  const placeRef = useRef(place); placeRef.current = place
  manualPickRef.current = position => placeRef.current({ ...position, source: 'manual', timestamp: Date.now() })
  const changeMethod = (next: 'gps' | 'place') => {
    clearCandidate()
    searchRequest.current?.abort(); setSearchBusy(false); setMatches(null); setRemotePlaces(null); setPublicOnly(false)
    map?.getContainer().querySelector<HTMLElement>('.leaflet-draw-toolbar-button-enabled')?.click()
    setMethod(next)
  }
  useEffect(() => { clearCandidate(false) }, [resetSequence])
  useEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false; gpsSequence.current++; revision.current++
      searchRequest.current?.abort(); boundaryRequest.current?.abort()
      marker.current?.remove(); accuracy.current?.remove(); outlines.current.remove(); cells.current.remove()
      manualPickRef.current = null
    }
  }, [])
  useEffect(() => {
    if (!map) return
    outlines.current.addTo(map); cells.current.addTo(map)
    const click = (event: L.LeafletMouseEvent) => {
      if (!drawing.current && Date.now() > ignoreClicksUntil.current)
        placeRef.current({ lat: event.latlng.lat, lon: event.latlng.lng, source: 'manual', timestamp: Date.now() })
    }
    const start = () => { drawing.current = true; clearCandidate() }
    const stop = () => { drawing.current = false; ignoreClicksUntil.current = Date.now() + 500 }
    map.on('click', click); map.on('draw:drawstart', start); map.on('draw:drawstop', stop)
    return () => { map.off('click', click); map.off('draw:drawstart', start); map.off('draw:drawstop', stop) }
  }, [map])

  useEffect(() => {
    if (!map || base === 'none') return
    const provider = basemaps[base]
    const layer = L.tileLayer(provider.url, { attribution: provider.attribution, maxZoom: 20, maxNativeZoom: provider.maxZoom, updateWhenIdle: true, keepBuffer: 0 })
    let errors = 0
    layer.on('tileerror', () => {
      errors++
      if (errors >= 2) {
        layer.remove()
        setTileError('Nguồn bản đồ nền không tải được. Ranh giới và chức năng DSS vẫn sử dụng được; có thể chọn lại nguồn nền.')
      }
    })
    setTileError('')
    tile.current = layer
    layer.addTo(map)
    return () => { layer.remove(); layer.off() }
  }, [map, base])

  const locate = () => {
    if (gpsBusy) return
    if (!window.isSecureContext) { setMessage('GPS cần HTTPS hoặc localhost an toàn. Không tắt bảo mật trình duyệt.'); return }
    if (!navigator.geolocation) { setMessage('Trình duyệt không hỗ trợ định vị. Hãy chọn vị trí trên bản đồ.'); return }
    searchRequest.current?.abort(); setSearchBusy(false)
    if (candidate?.source === 'gps' && !gpsFixIsFresh(candidate.timestamp)) clearCandidate()
    setMethod('gps')
    map?.getContainer().querySelector<HTMLElement>('.leaflet-draw-toolbar-button-enabled')?.click()
    const sequence = ++gpsSequence.current
    setGpsBusy(true); setMessage('Đang xác định vị trí, vui lòng cho phép trình duyệt truy cập vị trí…')
    // Avoid requesting external tiles around a private GPS position automatically.
    tile.current?.remove()
    setBase('none')
    navigator.geolocation.getCurrentPosition(position => {
      if (!mounted.current || sequence !== gpsSequence.current) return
      setGpsBusy(false)
      if (!Number.isFinite(position.coords.latitude) || !Number.isFinite(position.coords.longitude) || Math.abs(position.coords.latitude) > 90 || Math.abs(position.coords.longitude) > 180) { setMessage('Thiết bị trả tọa độ không hợp lệ. Hãy định vị lại hoặc chọn thủ công.'); return }
      if (!accuracyQuality(position.coords.accuracy).valid) { setMessage('Thiết bị chưa báo sai số hợp lệ. Hãy giữ nguyên vị trí hợp lệ trước đó, định vị lại hoặc chọn trên bản đồ.'); return }
      if (!gpsFixIsFresh(position.timestamp)) { setMessage('Vị trí mới nhận đã cũ hoặc thiếu thời điểm hợp lệ nên không được chọn. Hãy định vị lại hoặc chọn trên bản đồ.'); return }
      placeRef.current({ lat: position.coords.latitude, lon: position.coords.longitude, accuracy: position.coords.accuracy, timestamp: Number.isFinite(position.timestamp) && position.timestamp > 0 ? position.timestamp : undefined, source: 'gps' })
      const currentMap = map
      currentMap?.setView([position.coords.latitude, position.coords.longitude], 15)
    }, failure => {
      if (!mounted.current || sequence !== gpsSequence.current) return
      setGpsBusy(false)
      setMessage(failure.code === 1 ? 'Bạn đã từ chối quyền vị trí. Hãy chọn trên bản đồ hoặc tìm địa danh.'
        : failure.code === 3 ? 'Định vị quá thời gian chờ. Bạn có thể thử lại hoặc chọn trên bản đồ.'
        : 'Không xác định được vị trí. Hãy kiểm tra định vị thiết bị hoặc chọn trên bản đồ.')
    }, locationPolicy.gps)
  }
  useEffect(() => {
    setGpsExpired(false)
    if (candidate?.source !== 'gps') return
    const remaining = candidate.timestamp! + locationPolicy.maxFixAgeMs - Date.now()
    const timer = window.setTimeout(() => setGpsExpired(true), Math.max(0, remaining))
    return () => window.clearTimeout(timer)
  }, [candidate])

  const locateAction = useRef(locate)
  locateAction.current = locate
  useEffect(() => {
    if (!map) return
    const Control = L.Control.extend({
      onAdd() {
        const container = L.DomUtil.create('div', 'leaflet-bar gps-map-control')
        const button = L.DomUtil.create('button', '', container)
        button.type = 'button'; button.textContent = 'GPS'
        button.setAttribute('aria-label', 'Vị trí của tôi trên bản đồ')
        button.title = 'Vị trí của tôi'
        button.onclick = () => locateAction.current()
        L.DomEvent.disableClickPropagation(container)
        return container
      },
    })
    const control = new Control({ position: 'topright' })
    control.addTo(map)
    return () => { control.remove() }
  }, [map])

  const normalize = (value: string) => value.normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/đ/g, 'd').replace(/Đ/g, 'D').toLowerCase()
  const name = (feature: any) => String(feature.properties?.district_name || feature.properties?.NAME_2 || feature.properties?.name || feature.properties?.district_id || 'Khu vực nghiên cứu')

  const search = async () => {
    searchRequest.current?.abort()
    const controller = new AbortController()
    searchRequest.current = controller
    setMatches(null); setRemotePlaces(null); setMessage('')
    if (source === 'internal') {
      const text = normalize(query.trim())
      setMatches(text ? features.filter((feature: any) => normalize(name(feature)).includes(text)) : [])
      return
    }
    if (!publicOnly) { setMessage('Chỉ gửi tên địa danh công khai khi bạn xác nhận, không gửi địa chỉ riêng tư.'); return }
    setSearchBusy(true)
    try {
      const data = await request<any>('/geocoding/search?' + new URLSearchParams({ q: query.trim(), public_place_only: 'true' }), { signal: controller.signal, timeout: 12000 })
      if (!controller.signal.aborted) setRemotePlaces(data.results)
    } catch (failure) {
      if (!controller.signal.aborted) {
        const error = failure as ApiError
        setMessage(error.status === 429 ? 'Nguồn tra cứu đang giới hạn. Vui lòng đợi ' + (error.retryAfter || 2) + ' giây, không gửi lại liên tục.'
          : error.code === 'GEOCODING_TIMEOUT' || error.code === 'TIMEOUT' ? 'Tra cứu quá thời gian chờ. Dùng tra cứu nội bộ, GPS hoặc chọn ghim, không gửi lại liên tục.'
          : error.status === 422 ? 'Chỉ gửi tên địa danh công khai; không nhập địa chỉ nhà riêng, email hoặc tọa độ GPS.'
          : 'Geocoding chưa được cấu hình hoặc tạm không khả dụng. Chọn tra cứu nội bộ, GPS hoặc chọn ghim trên bản đồ.')
      }
    } finally { if (!controller.signal.aborted) setSearchBusy(false) }
  }

  const checkBoundary = async () => {
    if (!candidate) return
    const position = candidate
    if (position.source === 'gps' && accuracyQuality(position.accuracy).valid && position.accuracy! > locationPolicy.maxCircleCheckMeters) {
      setBoundaryCheck({ status: 'too-wide', centerIds: [], intersections: 0, exits: false }); return
    }
    const version = revision.current
    boundaryRequest.current?.abort()
    const controller = new AbortController(); boundaryRequest.current = controller
    setBoundaryBusy(true); setBoundaryPhase(gridCache.current ? 'Đang kiểm tra khu vực đã chọn…' : 'Đang tải dữ liệu bản đồ ô đất (khoảng 15 MB)…')
    try {
      if (!gridCache.current) {
        const data = await request<any>('/map/grid.geojson', { signal: controller.signal, timeout: 90000 })
        if (controller.signal.aborted || version !== revision.current) return
        if (data.type !== 'FeatureCollection' || !Array.isArray(data.features)) throw new Error('INVALID_GEOMETRY')
        const indexed: { feature: any; bounds: number[] }[] = []
        for (let start = 0; start < data.features.length; start += 500) {
          if (controller.signal.aborted || version !== revision.current) return
          indexed.push(...data.features.slice(start, start + 500).map((feature: any) => ({ feature, bounds: bbox(feature) })))
          setBoundaryPhase('Đang chuẩn bị bản đồ: ' + indexed.length.toLocaleString('vi-VN') + '/' + data.features.length.toLocaleString('vi-VN') + ' ô…')
          await new Promise<void>(resolve => window.setTimeout(resolve, 0))
        }
        gridCache.current = indexed
      }
      setBoundaryPhase('Đang kiểm tra khu vực đã chọn…')
      await new Promise<void>(resolve => window.setTimeout(resolve, 0))
      if (controller.signal.aborted || version !== revision.current) return
      const center = point([position.lon, position.lat])
      const hasRadius = position.source === 'gps' && accuracyQuality(position.accuracy).valid
      const mask: any = hasRadius ? circle([position.lon, position.lat], position.accuracy! / 1000, { steps: locationPolicy.circleSteps, units: 'kilometers' }) : center
      const bounds = bbox(mask)
      const nearby = gridCache.current!.filter(row => row.bounds[0] <= bounds[2] && row.bounds[2] >= bounds[0] && row.bounds[1] <= bounds[3] && row.bounds[3] >= bounds[1])
      const hits = nearby.filter(row => booleanIntersects(mask, row.feature))
      const centerIds = hits.filter(row => booleanPointInPolygon(center, row.feature)).map(row => String(row.feature.properties.grid_id))
      const exits = hasRadius ? difference(featureCollection([mask, ...features])) !== null : !inside(position)
      if (controller.signal.aborted || version !== revision.current) return
      setBoundaryCheck({ status: 'checked', centerIds, intersections: hits.length, exits })
      setReviewed(false); cells.current.clearLayers()
      L.geoJSON(featureCollection(hits.slice(0, 50).map(row => row.feature)), { style: { color: '#b45309', weight: 2, fillOpacity: .06 }, interactive: false }).addTo(cells.current)
    } catch {
      if (!controller.signal.aborted && version === revision.current)
        setBoundaryCheck({ status: 'unavailable', centerIds: [], intersections: 0, exits: false })
    } finally { if (version === revision.current) setBoundaryBusy(false) }
  }
  const quality = candidate?.source === 'gps' ? accuracyQuality(candidate.accuracy) : null
  const boundaryRisk = boundaryCheck?.status === 'checked' && (boundaryCheck.intersections > 1 || boundaryCheck.exits || boundaryCheck.centerIds.length !== 1)
  const needsReview = !!quality?.review || !!boundaryRisk
  const canConfirm = !!candidate && inside(candidate) && !candidate.needsRefinement && (!quality || quality.valid) && (!needsReview || reviewed) && !gpsExpired
    && (!quality || quality.valid) && (!needsReview || reviewed)
    && (candidate.source !== 'gps' || (!gpsExpired && gpsFixIsFresh(candidate.timestamp)))
    && (boundaryCheck?.status !== 'checked' || boundaryCheck.centerIds.length > 0)

  return <section className="panel location-tools">
    <h2>Xác định vị trí canh tác</h2>
    <div className="location-methods" role="group" aria-label="Phương thức xác định vị trí">
      <button type="button" className={'location-method ' + (method === 'gps' ? 'selected' : '')} aria-pressed={method === 'gps'} onClick={() => changeMethod('gps')}><strong>1. Sử dụng vị trí hiện tại</strong><span>Chia sẻ vị trí từ thiết bị khi bạn đang có mặt tại vùng đất cần phân tích.</span></button>
      <button type="button" className={'location-method ' + (method === 'place' ? 'selected' : '')} aria-pressed={method === 'place'} onClick={() => changeMethod('place')}><strong>2. Nhập địa điểm cần tra cứu</strong><span>Tìm theo tên địa phương, thôn, làng, xã, phường hoặc địa danh.</span></button>
    </div>
    {method === 'place' && <div className="location-search-section">
    <label>Nguồn tìm kiếm<select aria-label="Nguồn tìm kiếm" value={source} onChange={event => { searchRequest.current?.abort(); setSearchBusy(false); setSource(event.target.value); setMatches(null); setRemotePlaces(null); setMessage('') }}><option value="internal">Danh mục xã/huyện trong vùng nghiên cứu (nhanh, riêng tư)</option><option value="public">Tìm địa danh mở rộng (OpenStreetMap)</option></select></label>
    {source === 'public' && <label className="check-label"><input type="checkbox" checked={publicOnly} onChange={event => { setPublicOnly(event.target.checked); if (!event.target.checked) { searchRequest.current?.abort(); setSearchBusy(false); setRemotePlaces(null) } }} />Tôi chỉ gửi tên địa danh công khai, không nhập địa chỉ nhà riêng hoặc thông tin cá nhân.</label>}
    <form onSubmit={event => { event.preventDefault(); void search() }}>
      <label htmlFor="place-search">Tìm địa danh công khai</label>
      <div className="location-search"><input id="place-search" placeholder="Nhập tên xã, phường, thôn, làng hoặc địa danh..." value={query} maxLength={200} onChange={event => { searchRequest.current?.abort(); setSearchBusy(false); setMatches(null); setRemotePlaces(null); setQuery(event.target.value) }} /><button className="button" disabled={!regions || !query.trim() || searchBusy || (source === 'public' && !publicOnly)}><Search size={18} />{searchBusy ? 'Đang tìm…' : 'Tìm kiếm'}</button></div>
    </form>
    <p className="muted">Chỉ nhập địa danh công khai. Với khu đất riêng, hãy chọn ghim trên bản đồ hoặc dùng vị trí hiện tại.</p>
    {remotePlaces && <div role="status">{remotePlaces.length ? <ul className="place-results">{remotePlaces.map((place: any, index: number) => <li key={place.id + ':' + index}><button className="button secondary" onClick={() => {
      if (!map) return
      map.setView([place.lat, place.lon], 14)
      placeRef.current({ lat: place.lat, lon: place.lon, source: 'geocoding', timestamp: Date.now(), label: place.label, kind: 'Nominatim · ' + place.kind, needsRefinement: true })
      if (Array.isArray(place.bbox) && place.bbox.length === 4) {
        const [south, north, west, east] = place.bbox
        if (south >= -90 && north <= 90 && west >= -180 && east <= 180 && south <= north && west <= east) {
          const bounds = L.latLngBounds([south, west], [north, east])
          L.rectangle(bounds, { color: '#64748b', weight: 1, dashArray: '4', fillOpacity: 0, interactive: false }).addTo(outlines.current)
          map.fitBounds(bounds, { maxZoom: 15 })
        }
      }
      setMessage(place.in_study_area ? 'Địa danh có thể chỉ đến khu dân cư. Hãy điều chỉnh ghim tới đúng khu đất và xác nhận.' : 'Địa danh nằm ngoài vùng nghiên cứu. Không phân tích hoặc gán sang ô gần nhất.')
      setRemotePlaces(null)
    }}>{place.label} · {place.in_study_area ? 'Trong vùng nghiên cứu' : 'Ngoài vùng nghiên cứu'}</button></li>)}</ul> : <p>Không tìm thấy địa danh. Hãy thử tên rõ hơn hoặc chạm chọn trên bản đồ.</p>}</div>}
    {source === 'public' && <p className="muted">Tra cứu mở rộng: © <a href="https://www.openstreetmap.org/copyright" target="_blank" rel="noreferrer">OpenStreetMap contributors</a>, ODbL. <a href="https://operations.osmfoundation.org/policies/nominatim/" target="_blank" rel="noreferrer">Chính sách Nominatim</a>.</p>}
    {matches && <div role="status">{matches.length ? <ul className="place-results">{matches.map((feature: any, index: number) => <li key={index}><button className="button secondary" onClick={() => {
      if (!map) return
      const bounds = L.geoJSON(feature).getBounds()
      map.fitBounds(bounds)
      const center = bounds.getCenter()
      place({ lat: center.lat, lon: center.lng, source: 'geocoding', timestamp: Date.now(), label: name(feature) + ' · ' + String(feature.properties?.NAME_1 || ''), kind: 'AgriPulse · ' + String(feature.properties?.TYPE_2 || 'Ranh giới nghiên cứu'), needsRefinement: true })
      L.geoJSON(feature, { style: { color: '#64748b', weight: 2, dashArray: '4', fillOpacity: .04 }, interactive: false }).addTo(outlines.current)
      setMessage('Đây là trung tâm khung nhìn địa danh, không phải địa chỉ chính xác. Hãy kéo ghim hoặc nhấp đúng khu đất, rồi xác nhận.')
      setMatches(null)
    }}>{name(feature)} · {feature.properties?.NAME_1} ({feature.properties?.TYPE_2 || 'Khu vực nghiên cứu'})</button></li>)}</ul> : <p>Không tìm thấy trong danh mục địa phương. Hãy thử tên khác hoặc chạm chọn trực tiếp trên bản đồ.</p>}</div>}
    </div>}
    <div className="gis-actions">
      <button className="button secondary gps-button" disabled={!map || gpsBusy} onClick={locate}><LocateFixed size={20} />{gpsBusy ? 'Đang định vị…' : candidate?.source === 'gps' ? 'Định vị lại' : 'Lấy vị trí hiện tại'}</button>
      <label>Bản đồ nền<select aria-label="Bản đồ nền" value={base} onChange={event => setBase(event.target.value as BasemapKey)}><option value="osm">Đường và địa danh — OpenStreetMap</option><option value="topo">Địa hình — OpenTopoMap</option><option value="none">Chỉ ranh giới — không gọi tile ngoài</option></select></label>
      
    </div>
    <details className="location-help"><summary>Về vị trí và dữ liệu bản đồ</summary><p className="muted">Bản đồ nền là dữ liệu tham chiếu bên ngoài, không thay DEM/DSS. GPS chỉ được yêu cầu khi bấm nút, không lưu tọa độ hoặc gửi reverse geocoding. Khi dùng GPS, nền chuyển về ranh giới để không tự tải tile quanh vị trí riêng tư.</p><p className="muted">Định vị trình duyệt có thể dùng GPS, Wi-Fi hoặc mạng di động; không bảo đảm luôn là GPS phần cứng. Dữ liệu DSS là lưới nghiên cứu khoảng 1 km (UTM 49N / EPSG:32649), không phải ranh giới thửa đất. Tọa độ GeoJSON là kinh độ, vĩ độ WGS84 / EPSG:4326.</p></details>
    {tileError && <p className="notice error" role="status">{tileError}</p>}
    {message && <p className="notice" role="status">{message}</p>}
    
    {candidate && <section className="location-confirm" aria-label="Xác nhận vị trí canh tác">
      <h3>Kiểm tra và xác nhận vị trí</h3>
      <dl className="details">
        <div><dt>Phương thức đang chọn</dt><dd>{method === 'gps' ? 'Sử dụng vị trí hiện tại' : 'Nhập địa điểm / chọn trên bản đồ'}</dd></div>
        {candidate.label && <div><dt>Địa danh</dt><dd>{candidate.label}</dd></div>}
        {quality && <><div><dt>Sai số ước tính</dt><dd>{quality.valid ? valueInMeters(candidate.accuracy!) : 'Sai số không hợp lệ'}</dd></div><div><dt>Mức sai số</dt><dd>{quality.label}</dd></div></>}
        <div><dt>Phạm vi nghiên cứu</dt><dd>{inside(candidate) ? 'Trong vùng nghiên cứu' : 'Ngoài vùng nghiên cứu — chưa thể phân tích'}</dd></div>
      </dl>
      {candidate.needsRefinement && <p className="notice error" role="status">Địa danh chỉ xác định vùng rộng, chưa phải thửa đất cụ thể. Hãy kéo ghim hoặc nhấp đúng khu đất trên bản đồ trước khi xác nhận.</p>}
      {quality?.review && <p className="notice error" role="status">Sai số định vị còn lớn hoặc chưa rõ. Hãy ra nơi thoáng để định vị lại, hoặc kéo ghim đúng khu đất trên bản đồ.</p>}
      {quality && !quality.valid && <p className="notice error">Cần định vị lại với sai số hợp lệ hoặc chạm chọn vị trí trên bản đồ trước khi xác nhận.</p>}
        {boundaryCheck?.status === 'checked' && boundaryCheck.centerIds.length === 0 && <p className="notice error">Ghim không nằm trong hình học ô dữ liệu đã cung cấp. Hãy điều chỉnh vị trí; không tự chọn ô gần nhất.</p>}
        {boundaryRisk && <p className="notice error" role="status">Vị trí nằm gần ranh giới các ô dữ liệu. Vui lòng kiểm tra và xác nhận lại khu vực cần phân tích.</p>}
        {boundaryCheck?.exits && <p className="notice error">Vòng sai số có phần vượt ranh giới vùng nghiên cứu, dù tâm ghim có thể nằm trong vùng.</p>}
      {gpsExpired && <p className="notice error" role="status">Vị trí này đã cũ. Hãy định vị lại hoặc chọn ghim thủ công trước khi phân tích.</p>}
      <details className="location-grid-check">
        <summary>Thông tin nâng cao</summary>
        <dl className="details">
        <div><dt>Nguồn vị trí hiện tại</dt><dd>{candidate.source === 'gps' ? 'Định vị trình duyệt (GPS/Wi-Fi/mạng)' : candidate.source === 'geocoding' ? candidate.kind : 'Ghim thủ công — không còn gán sai số GPS'}</dd></div>
        <div><dt>{candidate.source === 'gps' ? 'Thời điểm định vị từ thiết bị' : 'Thời điểm chọn vị trí'}</dt><dd>{candidate.timestamp ? new Date(candidate.timestamp).toLocaleString('vi-VN') : 'Không nhận được timestamp hợp lệ'}</dd></div>
        <div><dt>Độ cao nghiên cứu</dt><dd>{researchResult ? researchResult.environment?.elevation_mean_m != null ? researchResult.environment.elevation_mean_m.toLocaleString('vi-VN') + ' m (thống kê ô nghiên cứu)' : 'Ô này chưa có dữ liệu độ cao' : 'Chưa truy vấn; xem dữ liệu ô sau khi xác nhận. Không dùng GPS altitude.'}</dd></div>
          <div><dt>Tọa độ ghim (kinh độ, vĩ độ)</dt><dd>{candidate.lon.toFixed(6)}, {candidate.lat.toFixed(6)}</dd></div>
        </dl>
        <p>Ô Backend đã xác định: {researchResult?.grid_id || 'Chưa xác nhận và phân tích'}.</p>
        <p>Chỉ có tâm ô khi tải danh sách. Để kiểm tra sai số cắt nhiều ô, tải hình học GeoJSON thật một lần (khoảng 15 MB). Không dựng ô vuông giả, không nội suy và không gọi chi tiết từng ô.</p>
        <button className="button secondary" disabled={boundaryBusy || !inside(candidate)} onClick={() => void checkBoundary()}>{boundaryBusy ? 'Đang kiểm tra…' : 'Kiểm tra ranh giới ô dữ liệu'}</button>
        {boundaryBusy && <p role="status" aria-live="polite">{boundaryPhase}</p>}
        {!boundaryCheck && <p>Chưa kiểm tra vòng sai số với hình học ô. Không thể khẳng định vị trí chỉ thuộc một ô dữ liệu.</p>}
        {boundaryCheck?.status === 'checked' && <p>Ô chứa ghim: {boundaryCheck.centerIds.join(', ') || 'Chưa xác định'}; số ô giao {candidate.source === 'gps' && quality?.valid ? 'vòng sai số' : 'ghim'}: {boundaryCheck.intersections}. Hiển thị tối đa 50 hình học giao. Backend xác định ô từ tọa độ sau xác nhận, không dùng ô gần nhất.</p>}
        {boundaryCheck?.status === 'unavailable' && <p>Không tải hoặc kiểm tra được hình học. Chưa xác minh nguy cơ giao nhiều ô; không tạo hình học thay thế.</p>}
        {boundaryCheck?.status === 'too-wide' && <p>Sai số quá rộng để kiểm tra chi tiết trên thiết bị. Hãy định vị lại hoặc chọn thủ công; chưa thể xác nhận chỉ một ô.</p>}
        <p>Vòng kiểm tra dùng {locationPolicy.circleSteps} đoạn geodesic để mô tả sai số, không phải chứng nhận đo đạc. Nếu điểm giao nhiều ô ở cạnh chung, Backend chọn mã ô nhỏ nhất để tái lập; không thay đổi quy tắc này.</p>
      <details><summary>Thang đánh giá sai số GPS (hướng dẫn UX)</summary><ul>{locationPolicy.accuracyBands.map((band, index) => <li key={band.label}>{index === 0 ? 'Lớn hơn 0 đến ' + band.max + ' m' : band.max === Infinity ? 'Trên ' + locationPolicy.accuracyBands[index - 1].max + ' m' : 'Trên ' + locationPolicy.accuracyBands[index - 1].max + ' đến ' + band.max + ' m'}: {band.label}</li>)}</ul></details>
      <p className="muted">Các ngưỡng Rất tốt/Tốt/Trung bình/Thấp/Rất thấp chỉ là hướng dẫn UX theo mét, không phải phần trăm chính xác hoặc chứng nhận đo đạc.</p>
      <p className="muted">Một vị trí thiết bị chỉ được dùng khi còn mới (tối đa {locationPolicy.maxFixAgeMs / 1000} giây), có sai số hợp lệ. Mỗi lần bấm định vị chỉ lấy một kết quả; không theo dõi liên tục.</p>
      </details>
      {needsReview && <label className="check-label"><input type="checkbox" checked={reviewed} onChange={event => setReviewed(event.target.checked)} />Tôi đã kiểm tra lại ghim và đồng ý phân tích vị trí này.</label>}
      <div className="gis-actions confirm-actions">
        <button className="button confirm-primary" disabled={!canConfirm || gpsBusy || boundaryBusy} onClick={() => { if (candidate.source === 'gps' && !gpsFixIsFresh(candidate.timestamp)) { setGpsExpired(true); return } if (canConfirm) callbacks.current.onConfirm(candidate) }}>Xác nhận vị trí và phân tích</button>
        <button className="button secondary" disabled={gpsBusy} onClick={locate}>Định vị lại</button>
        <button className="button secondary" onClick={() => { marker.current?.getElement()?.scrollIntoView({ block: 'center' }); setMessage('Kéo ghim hoặc nhấp vị trí chính xác trên bản đồ. Sau điều chỉnh, nguồn là thủ công và không dùng lại sai số GPS cũ.') }}>Điều chỉnh vị trí</button>
        <button className="button secondary" onClick={() => changeMethod(method === 'gps' ? 'place' : 'gps')}>Thay đổi phương thức</button>
        <button className="button secondary" onClick={() => clearCandidate()}>Hủy vị trí</button>
      </div>
    </section>}
  </section>
}
function valueInMeters(value: number) { return value.toLocaleString('vi-VN', { maximumFractionDigits: 1 }) + ' m' }
