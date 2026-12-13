import React, { useEffect, useRef, useState, useSyncExternalStore } from 'react'
import { LocateFixed, Map, MapPin, Search } from 'lucide-react'
import { request } from '../api/client'
import { accuracyQuality, gpsFixIsFresh, gpsFailureMessage, requestDevicePosition, clearDevicePosition } from '../api/locationPolicy'

export type SelectedPosition = { lat: number; lon: number; source: 'gps' | 'geocoding' | 'manual'; accuracy?: number; timestamp?: number; label?: string; kind?: string; needsRefinement?: boolean }

// Keep the user's selection across routes in this tab, without persisting GPS coordinates.
let selectedPosition: SelectedPosition | null = null
let cultivationPosition: SelectedPosition | null = null
let locationOwnerVersion=0
const positionListeners = new Set<() => void>()
export function setSelectedPosition(position: SelectedPosition | null) {
  if (position && (!Number.isFinite(position.lat) || !Number.isFinite(position.lon) || Math.abs(position.lat)>90 || Math.abs(position.lon)>180)) return
  if (selectedPosition === position) return
  selectedPosition = position
  positionListeners.forEach(notify => notify())
}
export function confirmCultivationPosition(position: SelectedPosition) {
  if (!Number.isFinite(position.lat)||!Number.isFinite(position.lon)||Math.abs(position.lat)>90||Math.abs(position.lon)>180) return
  cultivationPosition={...position}
  setSelectedPosition(position)
  positionListeners.forEach(notify=>notify())
}
export function clearLocationState() {
  locationOwnerVersion++
  cultivationPosition=null
  clearDevicePosition()
  setSelectedPosition(null)
  positionListeners.forEach(notify=>notify())
}
export function useLocationOwnerVersion(){return useSyncExternalStore(notify=>{positionListeners.add(notify);return()=>{positionListeners.delete(notify)}},()=>locationOwnerVersion)}
export function useCultivationPosition() {
  return useSyncExternalStore(notify=>{positionListeners.add(notify);return()=>{positionListeners.delete(notify)}},()=>cultivationPosition)
}
export function useSelectedPosition(): [SelectedPosition | null, typeof setSelectedPosition] {
  const position = useSyncExternalStore(notify => { positionListeners.add(notify); return () => { positionListeners.delete(notify) } }, () => selectedPosition)
  return [position, setSelectedPosition]
}
type Place = { id: string; label: string; lat: number; lon: number; kind: string; in_study_area: boolean }
export const localPosition = (lat: number, lon: number) => request<{ in_study_area: boolean; labels: string[] }>(`/geocoding/locate?latitude=${lat}&longitude=${lon}`)

/** The same explicit-submit search/GPS/manual controls for every role and page. */
export function LocationSearch({ onSelect, onMap, disabled = false, gpsAction, confirmation = true }: {
  onSelect: (position: SelectedPosition) => void; onMap: () => void; disabled?: boolean; gpsAction?: () => void; confirmation?: boolean
}) {
  const [selected]=useSelectedPosition(),confirmed=useCultivationPosition()
  const ownerVersion=useLocationOwnerVersion()
  const [query, setQuery] = useState(''), [manual, setManual] = useState(false)
  const [lat, setLat] = useState(''), [lon, setLon] = useState('')
  const [results, setResults] = useState<Place[] | null>(null), [attribution, setAttribution] = useState('')
  const [message, setMessage] = useState(''), [busy, setBusy] = useState(false)
  const revision = useRef(0), mounted = useRef(true)
  useEffect(()=>{revision.current++;setBusy(false);setMessage('');setResults(null);setQuery('');setLat('');setLon('')},[ownerVersion])
  useEffect(() => { mounted.current = true; return () => { mounted.current = false; revision.current++ } }, [])
  const select = async (position: SelectedPosition, version: number, known?: { in_study_area: boolean; labels: string[] }) => {
    const result = known || await localPosition(position.lat, position.lon)
    if (!mounted.current || revision.current !== version) return
    if (position.source === 'gps' && !gpsFixIsFresh(position.timestamp)) { setMessage('Vị trí đã cũ. Hãy định vị lại.'); return }
    const label = position.label || result.labels.join(' / ') || 'Vị trí đã chọn'
    setMessage(result.in_study_area ? (position.source === 'gps' && accuracyQuality(position.accuracy).review ? '' : label) : 'Vị trí nằm ngoài phạm vi nghiên cứu, chưa thể phân tích.')
    // Keep the actual position for inspection; never snap it to a default/nearest cell.
    onSelect({ ...position, label, needsRefinement: position.needsRefinement || (position.source === 'gps' && accuracyQuality(position.accuracy).review) })
  }
  const submit = async (event: React.FormEvent) => {
    event.preventDefault(); if (busy || disabled) return
    const version = ++revision.current; setBusy(true); setMessage(''); setResults(null)
    try {
      if (manual) {
        const latitude = Number(lat), longitude = Number(lon)
        if (!lat.trim() || !lon.trim() || !Number.isFinite(latitude) || !Number.isFinite(longitude) || Math.abs(latitude) > 90 || Math.abs(longitude) > 180) { setMessage('Vui lòng nhập tọa độ hợp lệ.'); return }
        await select({ lat: latitude, lon: longitude, source: 'manual', timestamp: Date.now() }, version)
      } else {
        if(query.trim().length<2){setMessage('Nhập ít nhất 2 ký tự của tên địa phương.');return}
        const data = await request<{ results: Place[]; attribution: string }>(`/geocoding/search?q=${encodeURIComponent(query.trim())}&public_place_only=true`)
        if (mounted.current && version === revision.current) { setResults(data.results); setAttribution(data.attribution) }
      }
    } catch { if (mounted.current && version === revision.current) setMessage('Chưa tìm được vị trí. Hãy thử lại hoặc chọn trên bản đồ.') }
    finally { if (mounted.current && version === revision.current) setBusy(false) }
  }
  const gps = async () => {
    if (busy || disabled) return
    if (gpsAction) { gpsAction(); return }
    const version = ++revision.current; setBusy(true); setMessage('Đang xác định vị trí…'); setResults(null)
    try {
      const fix = await requestDevicePosition()
      if (!mounted.current || version !== revision.current) return
      if (!accuracyQuality(fix.coords.accuracy).valid || !gpsFixIsFresh(fix.timestamp)) { setMessage('Vị trí chưa đủ chính xác. Hãy định vị lại hoặc chọn trên bản đồ.'); return }
      await select({ lat: fix.coords.latitude, lon: fix.coords.longitude, accuracy: fix.coords.accuracy, timestamp: fix.timestamp, source: 'gps' }, version)
    } catch (error) { if (mounted.current && version === revision.current) setMessage(gpsFailureMessage(error)) }
    finally { if (mounted.current && version === revision.current) setBusy(false) }
  }
  return <div className="shared-location-search">
    <form className="home-search" onSubmit={submit} noValidate>
      {manual ? <div className="home-coordinates"><label>Vĩ độ<input value={lat} onChange={e => setLat(e.target.value)} type="number" step="any" min="-90" max="90" required /></label><label>Kinh độ<input value={lon} onChange={e => setLon(e.target.value)} type="number" step="any" min="-180" max="180" required /></label></div>
        : <label className="home-place-label"><span className="sr-only">Tìm kiếm địa phương</span><MapPin size={18} /><input placeholder="Nhập tên địa phương" value={query} onChange={e => { revision.current++; setBusy(false); setQuery(e.target.value); setResults(null) }} required minLength={2} maxLength={160} /></label>}
      <button className="button" disabled={busy || disabled}><Search size={17} />{busy ? 'Đang tìm…' : 'Tra cứu'}</button>
    </form>
    <div className="location-search-actions"><button type="button" className="text-button" onClick={() => void gps()} disabled={busy || disabled}><LocateFixed size={17} />Vị trí hiện tại</button><button type="button" className="text-button" onClick={onMap}><Map size={17} />Chọn trên bản đồ</button><button type="button" className="text-button" onClick={() => { revision.current++; setBusy(false); setManual(!manual); setResults(null); setMessage('') }}><MapPin size={17} />{manual ? 'Tìm kiếm địa phương' : 'Nhập tọa độ'}</button></div>
    {results && <div className="home-place-results">{results.length ? results.map(place => <button key={place.id} type="button" disabled={busy} onClick={async () => {
      const version = ++revision.current; setBusy(true)
      try { await select({ lat: place.lat, lon: place.lon, source: 'geocoding', timestamp: Date.now(), label: place.label, kind: place.kind, needsRefinement: ['administrative','city','town','village','municipality','county','suburb'].includes(place.kind) }, version, { in_study_area: place.in_study_area, labels: [place.label] }); if (mounted.current && version === revision.current) setResults(null) }
      catch { if (mounted.current) setMessage('Chưa xác nhận được phạm vi. Hãy chọn trên bản đồ.') }
      finally { if (mounted.current && version === revision.current) setBusy(false) }
    }}>{place.label}{!place.in_study_area && ' · Ngoài vùng nghiên cứu'}</button>) : <p>Không tìm thấy trong danh mục hiện có. Hãy thử tên khác hoặc chọn trên bản đồ.</p>}<small>{attribution}</small></div>}
    {message && <p className="location-search-message" role="status">{message}</p>}
    {confirmation&&selected&&(confirmed?.lat!==selected.lat||confirmed?.lon!==selected.lon)&&<div className="location-search-actions"><span>Vị trí canh tác: {selected.label||`${selected.lat.toFixed(6)}, ${selected.lon.toFixed(6)}`}{selected.source==='geocoding'?' (vị trí đại diện)':''}</span><button type="button" className="text-button" aria-label="Xác nhận vị trí canh tác" disabled={busy||disabled} onClick={()=>confirmCultivationPosition(selected)}>Xác nhận</button></div>}
  </div>
}
