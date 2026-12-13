import React, { useEffect, useRef, useState } from 'react'
import L from 'leaflet'
import { booleanPointInPolygon, point } from '@turf/turf'
import { accuracyQuality, gpsFixIsFresh, requestDevicePosition, gpsFailureMessage } from '../api/locationPolicy'
import { LocationSearch, SelectedPosition, setSelectedPosition, useLocationOwnerVersion } from './LocationSearch'
import { basemaps, BasemapKey } from '../api/mapProviders'

type Candidate = SelectedPosition
export function MapLocationTools({ map, regions, onConfirm, onCandidateChange, manualPickRef, resetSequence, researchResult, privatePosition = false, processing = false, unsupported = false }: {
  processing?: boolean; unsupported?: boolean
  privatePosition?: boolean
  map: L.Map | null; regions: any; resetSequence: number
  researchResult: { grid_id: string; district_name?: string; environment?: { elevation_mean_m?: number | null } } | null
  onConfirm: (position: Candidate) => void
  onCandidateChange: () => void
  manualPickRef: React.MutableRefObject<((position: Partial<SelectedPosition> & { lat: number; lon: number }) => void) | null>
}) {
  const revision = useRef(0)
  const ownerVersion=useLocationOwnerVersion()
  const outlines = useRef<L.LayerGroup>(L.layerGroup())
  const [base, setBase] = useState<BasemapKey>(privatePosition ? 'none' : 'osm')
  const [tileError, setTileError] = useState('')
  const tile = useRef<L.TileLayer | null>(null)
  const [candidate, setCandidate] = useState<Candidate | null>(null)
  const [gpsBusy, setGpsBusy] = useState(false)
  const [message, setMessage] = useState('')
  const marker = useRef<L.Marker | null>(null)
  const accuracy = useRef<L.Circle | null>(null)
  const mounted = useRef(true)
  const gpsSequence = useRef(0)
  const callbacks = useRef({ onConfirm, onCandidateChange })
  callbacks.current = { onConfirm, onCandidateChange }
  const features = regions?.features || []
  const inside = (position: { lat: number; lon: number }) => features.some((feature: any) => booleanPointInPolygon(point([position.lon, position.lat]), feature))
  const insideRef = useRef(inside); insideRef.current = inside

  const clearCandidate = (notify = true) => {
    gpsSequence.current++; setGpsBusy(false); setCandidate(null); setMessage('')
    marker.current?.remove(); accuracy.current?.remove(); outlines.current.clearLayers()
    revision.current++
    if (notify) callbacks.current.onCandidateChange()
  }
  const updateCandidate = (position: Candidate) => {
    revision.current++; setCandidate(position); setSelectedPosition(position); callbacks.current.onCandidateChange()
  }
  const place = (position: Candidate) => {
    if (!map || processing) return
    if (!Number.isFinite(position.lat) || !Number.isFinite(position.lon) || Math.abs(position.lat) > 90 || Math.abs(position.lon) > 180) { setMessage('Tọa độ không hợp lệ.'); return }
    if (position.source !== 'gps') { gpsSequence.current++; setGpsBusy(false) }
    const feature = features.find((feature: any) => booleanPointInPolygon(point([position.lon, position.lat]), feature))
    const properties = feature?.properties
    if (!position.label && properties) position = { ...position, label: [properties.NAME_2 || properties.district_name, properties.NAME_1 || properties.province_name].filter(Boolean).join(', ') }
    updateCandidate(position)
    if (position.source === 'gps') { tile.current?.remove(); setBase('none') }
    marker.current?.remove(); accuracy.current?.remove(); outlines.current.clearLayers()
    marker.current = L.marker([position.lat, position.lon], {
      draggable: true,
      icon: L.divIcon({ className: 'location-pin', html: '<span></span>', iconSize: [26, 26], iconAnchor: [13, 13] }),
    }).addTo(map)
    marker.current.on('dragend', () => {
      const coord = marker.current!.getLatLng()
      gpsSequence.current++; setGpsBusy(false)
      accuracy.current?.remove(); outlines.current.clearLayers()
      placeRef.current({ lat: coord.lat, lon: coord.lng, source: 'manual', timestamp: Date.now() })

    })
    if (position.source === 'gps' && accuracyQuality(position.accuracy).valid)
      accuracy.current = L.circle([position.lat, position.lon], { radius: position.accuracy!, color: '#2563eb', fillOpacity: .1, interactive: false }).addTo(map)
    setMessage('')
  }
  const placeRef = useRef(place); placeRef.current = place
  manualPickRef.current = position => placeRef.current({ ...position, source: position.source || 'manual', timestamp: position.timestamp || Date.now() })
  useEffect(() => { clearCandidate(false) }, [resetSequence,ownerVersion])
  useEffect(() => {
    mounted.current = true
    return () => {
      mounted.current = false; gpsSequence.current++; revision.current++
      marker.current?.remove(); accuracy.current?.remove(); outlines.current.remove()
      manualPickRef.current = null
    }
  }, [])
  useEffect(() => {
    if (!map) return
    outlines.current.addTo(map)
    const click = (event: L.LeafletMouseEvent) => placeRef.current({ lat: event.latlng.lat, lon: event.latlng.lng, source: 'manual', timestamp: Date.now() })
    map.on('click', click)
    return () => { map.off('click', click) }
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
        setTileError('Chưa tải được nền bản đồ. Hãy chọn nguồn khác.')
      }
    })
    setTileError('')
    tile.current = layer
    layer.addTo(map)
    return () => { layer.remove(); layer.off() }
  }, [map, base])

  const locate = () => {
    if (gpsBusy || processing) return
    if (!window.isSecureContext) { setMessage('Định vị cần HTTPS hoặc localhost.'); return }
    if (!navigator.geolocation) { setMessage('Trình duyệt không hỗ trợ định vị. Hãy chọn vị trí trên bản đồ.'); return }
    if (candidate?.source === 'gps' && !gpsFixIsFresh(candidate.timestamp)) clearCandidate()
    const sequence = ++gpsSequence.current
    setGpsBusy(true); setMessage('Đang xác định vị trí, vui lòng cho phép trình duyệt truy cập vị trí…')
    // Avoid requesting external tiles around a private GPS position automatically.
    tile.current?.remove()
    setBase('none')
    requestDevicePosition().then(position => {
      if (!mounted.current || sequence !== gpsSequence.current) return
      setGpsBusy(false)
      if (!Number.isFinite(position.coords.latitude) || !Number.isFinite(position.coords.longitude) || Math.abs(position.coords.latitude) > 90 || Math.abs(position.coords.longitude) > 180) { setMessage('Thiết bị trả tọa độ không hợp lệ. Hãy định vị lại hoặc chọn thủ công.'); return }
      if (!accuracyQuality(position.coords.accuracy).valid) { setMessage('Thiết bị chưa báo sai số hợp lệ. Hãy giữ nguyên vị trí hợp lệ trước đó, định vị lại hoặc chọn trên bản đồ.'); return }
      if (!gpsFixIsFresh(position.timestamp)) { setMessage('Vị trí mới nhận đã cũ hoặc thiếu thời điểm hợp lệ nên không được chọn. Hãy định vị lại hoặc chọn trên bản đồ.'); return }
      placeRef.current({ lat: position.coords.latitude, lon: position.coords.longitude, accuracy: position.coords.accuracy, timestamp: Number.isFinite(position.timestamp) && position.timestamp > 0 ? position.timestamp : undefined, source: 'gps' })
      const currentMap = map
      currentMap?.setView([position.coords.latitude, position.coords.longitude], 15)
    }).catch(failure => {
      if (!mounted.current || sequence !== gpsSequence.current) return
      setGpsBusy(false)
      setMessage(gpsFailureMessage(failure))
    })
  }
  const locateAction = useRef(locate)
  locateAction.current = locate
  useEffect(() => {
    if (!map) return
    const Control = L.Control.extend({
      onAdd() {
        const container = L.DomUtil.create('div', 'leaflet-bar gps-map-control')
        const button = L.DomUtil.create('button', '', container)
        button.type = 'button'; button.textContent = 'GPS'
        button.setAttribute('aria-label', 'Vị trí hiện tại')
        button.title = 'Vị trí hiện tại'
        button.onclick = () => locateAction.current()
        L.DomEvent.disableClickPropagation(container)
        return container
      },
    })
    const control = new Control({ position: 'topright' })
    control.addTo(map)
    return () => { control.remove() }
  }, [map])

  const quality = candidate?.source === 'gps' ? accuracyQuality(candidate.accuracy) : null
  const canConfirm = !!candidate && Number.isFinite(candidate.lat) && Number.isFinite(candidate.lon)
    && Math.abs(candidate.lat) <= 90 && Math.abs(candidate.lon) <= 180 && inside(candidate) && !unsupported

  useEffect(() => {
    if (processing) marker.current?.dragging?.disable()
    else marker.current?.dragging?.enable()
  }, [processing])

  return <section className="panel location-tools">
    <h2>Vị trí canh tác</h2>
    <LocationSearch confirmation={false} disabled={!map || gpsBusy || processing} gpsAction={locate} onMap={() => { map?.getContainer().scrollIntoView({ block: 'center' }); setMessage('Chọn vị trí trên bản đồ và kiểm tra ghim.') }} onSelect={position => {
      if (position.source === 'gps') { tile.current?.remove(); setBase('none') }
      place(position); map?.setView([position.lat, position.lon], position.needsRefinement ? 12 : 15)
    }} />
    <div className="gis-actions">
      <label>Bản đồ nền<select aria-label="Bản đồ nền" value={base} onChange={event => setBase(event.target.value as BasemapKey)}><option value="osm">Đường và địa danh — OpenStreetMap</option><option value="topo">Địa hình — OpenTopoMap</option><option value="none">Chỉ ranh giới</option></select></label>
      
    </div>
    {tileError && <p className="notice error" role="status">{tileError}</p>}
    {message && <p className="notice" role="status">{message}</p>}
    {candidate && <section className="location-confirm" aria-label="Xác nhận vị trí canh tác">
      <strong>{candidate.label || researchResult?.district_name || 'Vị trí đã chọn'}</strong>
      <p className="muted">{candidate.lat.toFixed(6)}, {candidate.lon.toFixed(6)}
        {quality?.valid && ` · Sai số GPS khoảng ${candidate.accuracy!.toLocaleString('vi-VN')} m`}</p>
      {candidate.source === 'geocoding' && <p className="muted">Phân tích tại tọa độ đại diện địa danh, không phải vị trí chính xác của thửa đất.</p>}
      {!inside(candidate) && <p role="status">Vị trí nằm ngoài phạm vi nghiên cứu.</p>}
      {unsupported && <p role="status">Chưa có dữ liệu hỗ trợ cho vị trí này.</p>}
      <div className="gis-actions confirm-actions">
        <button className="button confirm-primary" aria-busy={processing} disabled={!canConfirm || processing || gpsBusy} onClick={() => { if (canConfirm && !processing && !gpsBusy) callbacks.current.onConfirm(candidate) }}>{processing ? 'Đang phân tích...' : 'Xác nhận'}</button>
        <button className="button secondary" disabled={processing} onClick={() => map?.getContainer().scrollIntoView({ block: 'center' })}>Điều chỉnh vị trí</button>
      </div>
    </section>}
  </section>
}
