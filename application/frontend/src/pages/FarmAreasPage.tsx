import React, { useEffect, useState } from 'react'
import { Layers3, Plus, Save, Trash2 } from 'lucide-react'
import { api, FarmArea, Summary } from '../api/client'

const created = (value: string) => new Date(value).toLocaleString('vi-VN')
const locationText = (area: FarmArea) => {
  const coordinates = area.geometry.coordinates
  if (area.geometry.type === 'Point' && Array.isArray(coordinates)
    && typeof coordinates[0] === 'number' && typeof coordinates[1] === 'number') {
    return `Vĩ độ ${coordinates[1].toFixed(5)} · Kinh độ ${coordinates[0].toFixed(5)}`
  }
  return 'Ranh giới khu vực đã lưu'
}

export default function FarmAreasPage() {
  const [areas, setAreas] = useState<FarmArea[]>([])
  const [summary, setSummary] = useState<Summary | null>(null)
  const [water, setWater] = useState('rainfed')
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [name, setName] = useState('')
  const [notes, setNotes] = useState('')
  const [lat, setLat] = useState('')
  const [lon, setLon] = useState('')
  const [editing, setEditing] = useState<string | null>(null)
  const [editName, setEditName] = useState('')
  const [editNotes, setEditNotes] = useState('')
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)

  const load = async (targetPage = page) => {
    try {
      const result = await api.getFarmAreas(targetPage)
      setAreas(result.data)
      setTotal(result.total)
      setPage(result.page)
    } catch (failure) {
      setError((failure as Error).message)
    }
  }

  useEffect(() => {
    void load(1)
    api.getSummary().then(data => { setSummary(data); setWater(data.water_regimes[0] || 'rainfed') })
      .catch(failure => setError((failure as Error).message))
  }, [])

  const create = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (busy) return
    const latitude = Number(lat)
    const longitude = Number(lon)
    if (!lat.trim() || !lon.trim() || !Number.isFinite(latitude) || !Number.isFinite(longitude)
      || Math.abs(latitude) > 90 || Math.abs(longitude) > 180) {
      setError('Nhập vĩ độ và kinh độ hợp lệ.')
      return
    }
    setBusy(true); setError(''); setMessage('')
    try {
      await api.createFarmArea({ name: name.trim(), notes, geometry: { type: 'Point', coordinates: [longitude, latitude] } })
      setName(''); setNotes(''); setLat(''); setLon('')
      setMessage('Đã lưu vùng dạng điểm vào tài khoản của bạn.')
      await load(1)
    } catch (failure) {
      setError((failure as Error).message)
    } finally { setBusy(false) }
  }

  const save = async (area: FarmArea) => {
    setBusy(true); setError(''); setMessage('')
    try {
      await api.updateFarmArea(area.id, { expected_version: area.version, name: editName.trim(), notes: editNotes })
      setEditing(null)
      setMessage('Đã cập nhật vùng canh tác.')
      await load()
    } catch (failure) {
      setError((failure as Error).message)
    } finally { setBusy(false) }
  }

  const remove = async (area: FarmArea) => {
    if (!window.confirm(`Xóa vùng “${area.name}”? Hãy kiểm tra các kế hoạch đang liên kết với vùng này trước khi xóa.`)) return
    setBusy(true); setError(''); setMessage('')
    try {
      await api.deleteFarmArea(area.id, area.version)
      setMessage('Đã xóa vùng canh tác.')
      await load()
    } catch (failure) {
      setError((failure as Error).message)
    } finally { setBusy(false) }
  }

  const analyzeArea = async (area: FarmArea) => {
    setBusy(true); setError(''); setMessage('')
    try {
      await api.saveAnalysis({
        request_id: crypto.randomUUID(),
        area_id: area.id,
        parameters: { crop_code: 'all', water_regime: water },
      })
      setMessage(`Đã phân tích và lưu kết quả cho “${area.name}”. Bạn có thể dùng kết quả này để tạo bản nháp kế hoạch.`)
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  return <div className="page-stack">
    <header className="page-heading"><div><p className="eyebrow">KHÔNG GIAN CÁ NHÂN</p><h1>Vùng canh tác</h1>
      <p>Các vị trí đã lưu chỉ hiển thị trong tài khoản của bạn. Tọa độ chỉ được gửi khi bạn bấm lưu.</p>
    </div><Layers3 aria-hidden="true" /></header>
    {error && <div className="notice error" role="alert">{error}</div>}
    {message && <div className="notice" role="status">{message}</div>}
    <form className="panel form-stack" onSubmit={create}>
      <h2><Plus size={18} /> Thêm vị trí dạng điểm</h2>
      <p className="muted">Thêm vị trí theo tọa độ để dùng trong các lần phân tích. Đây không phải ranh giới địa chính.</p>
      <label>Tên vùng<input value={name} onChange={event => setName(event.target.value)} required maxLength={120} /></label>
      <div className="form-grid">
        <label>Vĩ độ (latitude)<input type="number" step="any" min="-90" max="90" value={lat} onChange={event => setLat(event.target.value)} required /></label>
        <label>Kinh độ (longitude)<input type="number" step="any" min="-180" max="180" value={lon} onChange={event => setLon(event.target.value)} required /></label>
      </div>
      <label>Ghi chú (tùy chọn)<textarea value={notes} onChange={event => setNotes(event.target.value)} maxLength={2000} rows={3} /></label>
      <button className="button" type="submit" disabled={busy}>{busy ? 'Đang lưu…' : 'Lưu vùng'}</button>
    </form>
    <div className="panel form-grid"><label>Điều kiện nước cho kết quả phân tích<select value={water} onChange={event => setWater(event.target.value)} disabled={!summary}>
      {(summary?.water_regimes || []).map(regime => <option key={regime} value={regime}>{regime === 'rainfed' ? 'Nhờ mưa' : regime === 'irrigated' ? 'Có tưới (giả định)' : regime}</option>)}
    </select></label><p className="muted">Dùng “Phân tích và lưu kết quả” trên một vùng bên dưới để chuẩn bị căn cứ cho kế hoạch.</p></div>
    <section className="page-stack">
      <div className="section-heading"><h2>Vùng của tôi</h2><span className="badge">{total.toLocaleString('vi-VN')} vùng</span></div>
      {areas.length ? areas.map(area => <article className="panel page-stack" key={area.id}>
        <div className="section-heading"><div><h2>{area.name}</h2><small className="muted">Tạo lúc {created(area.created_at)}</small></div>
          <div className="inline-actions"><button className="button secondary" disabled={busy || !summary} onClick={() => void analyzeArea(area)}>Phân tích và lưu kết quả</button>
            <button className="button secondary" disabled={busy} onClick={() => { setEditing(editing === area.id ? null : area.id); setEditName(area.name); setEditNotes(area.notes || '') }}>Chỉnh sửa</button>
            <button className="button danger" disabled={busy} onClick={() => void remove(area)}><Trash2 size={15} /> Xóa</button></div>
        </div>
        {editing === area.id && <div className="form-stack">
          <label>Tên vùng<input value={editName} onChange={event => setEditName(event.target.value)} maxLength={120} /></label>
          <label>Ghi chú<textarea value={editNotes} onChange={event => setEditNotes(event.target.value)} maxLength={2000} rows={3} /></label>
          <button className="button" disabled={busy || !editName.trim()} onClick={() => void save(area)}><Save size={15} /> Lưu thay đổi</button>
        </div>}
        <dl className="details"><div><dt>Vị trí</dt><dd>{locationText(area)}</dd></div>
          <div><dt>Ghi chú</dt><dd>{area.notes || 'Không có ghi chú'}</dd></div></dl>
      </article>) : <div className="panel"><p>{total ? 'Trang này không có bản ghi.' : 'Bạn chưa lưu vùng canh tác nào.'}</p></div>}
      {total > 20 && <div className="pagination">
        <button className="button secondary" disabled={busy || page <= 1} onClick={() => void load(page - 1)}>Trước</button>
        <span>Trang {page}</span>
        <button className="button secondary" disabled={busy || page * 20 >= total} onClick={() => void load(page + 1)}>Sau</button>
      </div>}
    </section>
  </div>
}
