import React, { useEffect, useMemo, useState } from 'react'
import { api, AnalysisRecord, CultivationPlan, FarmArea, Summary } from '../api/client'

const stateLabels: Record<string, string> = {
  DRAFT: 'Bản nháp',
  PLANNED: 'Đã lập kế hoạch',
  IN_PROGRESS: 'Đang thực hiện',
  COMPLETED: 'Hoàn tất',
  CANCELLED: 'Đã hủy',
}
const evidenceLabel = (value: unknown) => {
  const status = String(value || '').toUpperCase()
  if (status === 'VERIFIED_LOCAL_WINDOW') return 'Đã đối chiếu dữ liệu địa phương'
  if (status) return 'Chưa xác minh tại địa phương'
  return 'Chưa có thông tin'
}

export default function PlansPage() {
  const [areas, setAreas] = useState<FarmArea[]>([])
  const [analyses, setAnalyses] = useState<AnalysisRecord[]>([])
  const [analysisDetail, setAnalysisDetail] = useState<AnalysisRecord | null>(null)
  const [plans, setPlans] = useState<CultivationPlan[]>([])
  const [summary, setSummary] = useState<Summary | null>(null)
  const [areaId, setAreaId] = useState('')
  const [analysisId, setAnalysisId] = useState('')
  const [crop, setCrop] = useState('')
  const [month, setMonth] = useState(1)
  const [year, setYear] = useState(new Date().getFullYear())
  const [notes, setNotes] = useState('')
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)

  const load = async () => {
    const [areaPage, analysisPage, planPage, catalog] = await Promise.all([
      api.getFarmAreas(1),
      api.getAnalysisHistory(1),
      api.getPlans(1),
      api.getSummary(),
    ])
    setAreas(areaPage.data)
    setAnalyses(analysisPage.data)
    setPlans(planPage.data)
    setSummary(catalog)
    setAreaId(current => current || areaPage.data[0]?.id || '')
    setCrop(current => current || Object.keys(catalog.supported_crops)[0] || '')
  }

  useEffect(() => {
    load().catch(failure => setError((failure as Error).message))
  }, [])

  const eligibleAnalyses = useMemo(() => analyses.filter(row => row.area_id === areaId), [analyses, areaId])
  const selectedAnalysis = eligibleAnalyses.find(row => row.id === analysisId) || eligibleAnalyses[0]
  const selectedWater = String(analysisDetail?.parameters.water_regime || selectedAnalysis?.parameters.water_regime || 'rainfed')
  const areaNames = new Map(areas.map(area => [area.id, area.name]))
  const result = analysisDetail?.result || {}
  const comparisonRows = Array.isArray(result.comparison)
    ? result.comparison.filter((row): row is Record<string, unknown> => typeof row === 'object' && row !== null)
    : []
  const cropRows = comparisonRows.filter(row => typeof row.crop_id === 'string')
  const calendarRows = Array.isArray(result.calendar)
    ? result.calendar.filter((row): row is Record<string, unknown> => typeof row === 'object' && row !== null)
    : []
  const verifiedMonths = new Set(calendarRows.filter(row => row.crop_id === crop && row.calendar_evidence_status === 'VERIFIED_LOCAL_WINDOW')
    .map(row => Number(row.sowing_month)).filter(month => Number.isInteger(month) && month >= 1 && month <= 12))

  useEffect(() => {
    setAnalysisId(eligibleAnalyses[0]?.id || '')
  }, [areaId, eligibleAnalyses])

  useEffect(() => {
    if (!analysisId) {
      setAnalysisDetail(null)
      return
    }
    const controller = new AbortController()
    setAnalysisDetail(null)
    api.getAnalysis(analysisId, controller.signal)
      .then(detail => { if (!controller.signal.aborted) setAnalysisDetail(detail) })
      .catch(failure => { if (!controller.signal.aborted) setError((failure as Error).message) })
    return () => controller.abort()
  }, [analysisId])

  useEffect(() => {
    const firstCrop = String(cropRows[0]?.crop_id || '')
    if (firstCrop && !cropRows.some(row => row.crop_id === crop)) setCrop(firstCrop)
  }, [analysisDetail])

  const create = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (busy || !selectedAnalysis) return
    setBusy(true); setError(''); setMessage('')
    try {
      await api.createPlan({
        area_id: areaId,
        analysis_id: selectedAnalysis.id,
        crop_code: crop,
        water_regime: selectedWater,
        sowing_month: month,
        sowing_year: year,
        notes: notes.trim(),
        status: 'DRAFT',
      })
      setNotes('')
      setMessage('Đã tạo bản nháp. Chỉ kế hoạch có bằng chứng phù hợp mới có thể được xác nhận.')
      await load()
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  const transition = async (plan: CultivationPlan, status: CultivationPlan['status']) => {
    setBusy(true); setError(''); setMessage('')
    try {
      await api.transitionPlan(plan.id, plan.version, status)
      setMessage(`Đã chuyển trạng thái: ${stateLabels[status]}.`)
      await load()
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  const remove = async (plan: CultivationPlan) => {
    if (!window.confirm('Xóa bản nháp/kế hoạch đã hủy?')) return
    setBusy(true); setError(''); setMessage('')
    try {
      await api.deletePlan(plan.id, plan.version)
      setMessage('Đã xóa kế hoạch.')
      await load()
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  const statusActions = (plan: CultivationPlan) => {
    if (plan.status === 'DRAFT') return <><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'PLANNED')}>Xác nhận kế hoạch</button><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'CANCELLED')}>Hủy</button></>
    if (plan.status === 'PLANNED') return <><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'IN_PROGRESS')}>Bắt đầu</button><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'CANCELLED')}>Hủy</button></>
    if (plan.status === 'IN_PROGRESS') return <><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'COMPLETED')}>Hoàn tất</button><button className="button secondary" disabled={busy} onClick={() => void transition(plan, 'CANCELLED')}>Hủy</button></>
    return null
  }

  return <div className="page-stack">
    <header className="page-heading"><div><p className="eyebrow">KẾ HOẠCH CÁ NHÂN</p><h1>Lịch canh tác và kế hoạch</h1>
      <p>Kế hoạch chỉ dựa trên kết quả phân tích của chính bạn. Bản nháp không đồng nghĩa với khuyến cáo đã được xác nhận.</p>
    </div></header>
    {error && <div className="notice error" role="alert">{error}</div>}
    {message && <div className="notice" role="status">{message}</div>}
    <form className="panel form-stack" onSubmit={create}>
      <h2>Tạo kế hoạch từ kết quả phân tích</h2>
      {!areas.length || !eligibleAnalyses.length
        ? <p className="notice">Cần có một vùng đã lưu và kết quả phân tích của chính vùng đó trước khi lập kế hoạch.</p>
        : <>
          <div className="form-grid">
            <label>Vùng canh tác<select value={areaId} onChange={event => setAreaId(event.target.value)}>{areas.map(area => <option key={area.id} value={area.id}>{area.name}</option>)}</select></label>
            <label>Kết quả phân tích<select value={analysisId} onChange={event => setAnalysisId(event.target.value)}>{eligibleAnalyses.map((row, index) => <option key={row.id} value={row.id}>{new Date(row.created_at).toLocaleString('vi-VN')} · Lần {index + 1}</option>)}</select></label>
          </div>
          <div className="form-grid">
            <label>Cây trồng<select value={crop} onChange={event => setCrop(event.target.value)} disabled={!cropRows.length}>{cropRows.map(row => {
              const code = String(row.crop_id)
              return <option key={code} value={code}>{summary?.supported_crops[code] || code}</option>
            })}</select></label>
            <label>Điều kiện nước<select value={selectedWater} disabled><option value={selectedWater}>{selectedWater === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</option></select></label>
          </div>
          <div className="form-grid">
            <label>Tháng gieo<select value={month} onChange={event => setMonth(Number(event.target.value))}>{Array.from({ length: 12 }, (_, i) => <option key={i + 1} value={i + 1}>
              Tháng {i + 1}{verifiedMonths.has(i + 1) ? ' · cửa sổ xác minh' : ' · chưa xác minh'}
            </option>)}</select></label>
            <label>Năm gieo<input type="number" min="2020" max="2100" value={year} onChange={event => setYear(Number(event.target.value))} required /></label>
          </div>
          <p className="muted">Chỉ tháng có bằng chứng địa phương phù hợp mới có thể xác nhận kế hoạch. Các tháng khác chỉ lưu dưới dạng bản nháp.</p>
          <label>Ghi chú<textarea value={notes} onChange={event => setNotes(event.target.value)} maxLength={2000} rows={3} /></label>
          <button className="button" disabled={busy || !cropRows.length || !selectedAnalysis || !analysisDetail}>{busy ? 'Đang lưu…' : 'Tạo bản nháp'}</button>
        </>}
    </form>
    <section className="page-stack">
      <div className="section-heading"><h2>Kế hoạch đã lưu</h2><span className="badge">{plans.length} trên trang hiện tại</span></div>
      {plans.length ? plans.map(plan => <article className="panel page-stack" key={plan.id}>
        <div className="section-heading"><div><h2>{summary?.supported_crops[String(plan.plan.crop_code)] || 'Cây trồng'} · {stateLabels[plan.status]}</h2>
          <small className="muted">{areaNames.get(plan.area_id) || 'Vùng canh tác đã lưu'}</small></div>
          <div className="inline-actions">{statusActions(plan)}{['DRAFT', 'CANCELLED'].includes(plan.status) && <button className="button danger" disabled={busy} onClick={() => void remove(plan)}>Xóa</button>}</div>
        </div>
        <dl className="details">
          <div><dt>Gieo trồng</dt><dd>Tháng {String(plan.plan.sowing_month || '—')} / {String(plan.plan.sowing_year || '—')}</dd></div>
          <div><dt>Thu hoạch dự kiến</dt><dd>{plan.plan.harvest_month ? `Tháng ${String(plan.plan.harvest_month)} / ${String(plan.plan.harvest_year || '—')}` : 'Chưa có bằng chứng lịch đã xác minh'}</dd></div>
          <div><dt>Bằng chứng lịch</dt><dd>{evidenceLabel(plan.plan.calendar_evidence_status)}</dd></div>
          <div><dt>Đối chiếu kết quả phù hợp</dt><dd>{plan.plan.dss_endorsed === true ? 'Đã đối chiếu' : 'Chưa xác nhận'}</dd></div>
        </dl>
        <p className="muted">Lịch là tham khảo khí hậu, không bảo đảm thời tiết hay sản lượng thực tế.</p>
      </article>) : <div className="panel"><p>Chưa có kế hoạch.</p></div>}
    </section>
  </div>
}
