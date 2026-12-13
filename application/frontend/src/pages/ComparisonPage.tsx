import React, { useEffect, useState } from 'react'
import { ArrowRight, Sprout } from 'lucide-react'
import { api, request, Summary } from '../api/client'

type CropResult = {
  crop_id: string
  dss_actionable_score: number | null
  dss_fao_class: string | null
  score_on_supported_area_only?: number | null
  supported_area_km2?: number | null
  is_crop_hard_n?: boolean
  [key: string]: unknown
}

type AnalysisResult = {
  grid_id?: string
  district_name?: string
  province_name?: string
  water_regime: string
  dss_decision_status: string
  comparison: CropResult[]
  recommendation: Record<string, unknown> | null
  notice: string
  lc_legal_caveat?: string
  data_version?: { id?: string }
}

const decisionLabels: Record<string, string> = {
  RECOMMENDED_WITH_EVIDENCE: 'Có bằng chứng khuyến nghị',
  RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION: 'Hạn chế — cần xác minh hiện trạng đất, không mở rộng',
  EXCLUDED_NO_CROPPING_DATA_OR_SLOPE: 'Loại trừ theo dữ liệu canh tác hoặc độ dốc',
  NO_SUITABLE_CROP_BELOW_THRESHOLD: 'Chưa có cây vượt ngưỡng phù hợp',
}

const cropClass: Record<string, string> = {
  S1: 'Phù hợp cao (S1)',
  S2: 'Phù hợp trung bình (S2)',
  S3: 'Phù hợp thấp (S3)',
  N: 'Không phù hợp (N)',
}

const number = (value: number | null | undefined) => value == null
  ? 'Chưa có dữ liệu'
  : value.toLocaleString('vi-VN', { maximumFractionDigits: 2 })

export default function ComparisonPage() {
  const [summary, setSummary] = useState<Summary | null>(null)
  const [summaryError, setSummaryError] = useState('')
  const [locationType, setLocationType] = useState<'grid' | 'coordinates'>('grid')
  const [water, setWater] = useState('rainfed')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [result, setResult] = useState<AnalysisResult | null>(null)

  useEffect(() => {
    const controller = new AbortController()
    api.getSummary(controller.signal).then(data => {
      if (!controller.signal.aborted) {
        setSummary(data)
        setWater(data.water_regimes[0] || 'rainfed')
      }
    }).catch(failure => {
      if (!controller.signal.aborted) setSummaryError((failure as Error).message)
    })
    return () => controller.abort()
  }, [])

  const submit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (busy) return
    const form = new FormData(event.currentTarget)
    const payload: Record<string, unknown> = {
      crop_code: 'all',
      water_regime: water,
    }
    if (locationType === 'grid') {
      payload.grid_id = String(form.get('grid_id') || '').trim()
    } else {
      const lat = Number(form.get('lat'))
      const lon = Number(form.get('lon'))
      if (!String(form.get('lat') || '').trim() || !String(form.get('lon') || '').trim()
        || !Number.isFinite(lat) || !Number.isFinite(lon)) {
        setError('Nhập tọa độ hợp lệ để tiếp tục.')
        return
      }
      payload.lat = lat
      payload.lon = lon
    }
    const month = String(form.get('sowing_month') || '')
    if (month) payload.sowing_month = Number(month)
    setBusy(true)
    setError('')
    setResult(null)
    try {
      const data = await request<AnalysisResult>('/recommendations', {
        method: 'POST',
        body: JSON.stringify(payload),
        timeout: 30000,
      })
      setResult(data)
    } catch (failure) {
      setError((failure as Error).message)
    } finally {
      setBusy(false)
    }
  }

  return <div className="page-stack">
    <header className="page-heading">
      <div>
        <p className="eyebrow">DSS · SÁU CÂY TRỒNG</p>
        <h1>So sánh cây trồng</h1>
        <p>So sánh mức độ phù hợp của cây trồng theo khu vực và điều kiện nước. Điểm số không phải xác suất thành công hay cam kết năng suất.</p>
      </div>
      <Sprout aria-hidden="true" />
    </header>

    {summaryError && <div className="notice error" role="alert">{summaryError}</div>}
    <form className="panel form-stack comparison-form" onSubmit={submit}>
      <fieldset className="location-methods">
        <legend className="eyebrow">VỊ TRÍ PHÂN TÍCH</legend>
        <label className={'location-method ' + (locationType === 'grid' ? 'selected' : '')}>
          <input type="radio" name="location_type" checked={locationType === 'grid'} onChange={() => setLocationType('grid')} />
          <strong>Mã ô lưới</strong><span>Tra cứu theo mã nghiên cứu GL1K.</span>
        </label>
        <label className={'location-method ' + (locationType === 'coordinates' ? 'selected' : '')}>
          <input type="radio" name="location_type" checked={locationType === 'coordinates'} onChange={() => setLocationType('coordinates')} />
          <strong>Tọa độ nhập tay</strong><span>Chỉ gửi khi bạn chủ động bấm phân tích.</span>
        </label>
      </fieldset>
      {locationType === 'grid'
        ? <label>Mã ô lưới
          <input name="grid_id" required pattern="GL1K_[0-9]{6}" maxLength={11} placeholder="GL1K_000001" aria-describedby="grid-help" />
          <small id="grid-help" className="muted">Dùng mã ô từ kết quả bản đồ hoặc dữ liệu nghiên cứu.</small>
        </label>
        : <div className="form-grid">
          <label>Vĩ độ (latitude)<input name="lat" required type="number" min="-90" max="90" step="any" /></label>
          <label>Kinh độ (longitude)<input name="lon" required type="number" min="-180" max="180" step="any" /></label>
        </div>}
      <div className="form-grid">
        <label>Điều kiện nước
          <select value={water} onChange={event => setWater(event.target.value)} disabled={!summary}>
            {(summary?.water_regimes || []).map(item => <option key={item} value={item}>{item === 'rainfed' ? 'Nhờ mưa' : item === 'irrigated' ? 'Có tưới (giả định)' : item}</option>)}
          </select>
        </label>
        <label>Tháng gieo (tùy chọn)
          <select name="sowing_month" defaultValue="">
            <option value="">Tất cả tháng</option>
            {Array.from({ length: 12 }, (_, index) => <option key={index + 1} value={index + 1}>Tháng {index + 1}</option>)}
          </select>
        </label>
      </div>
      <button className="button" type="submit" disabled={busy || !summary}>
        {busy ? 'Đang lấy kết quả DSS…' : 'So sánh theo dữ liệu DSS'} <ArrowRight size={16} aria-hidden="true" />
      </button>
    </form>

    {error && <div className="notice error" role="alert">{error}</div>}
    {result && <section className="page-stack" aria-live="polite">
      <article className="panel">
        <p className="eyebrow">KẾT QUẢ ĐÁNH GIÁ</p>
        <h2>{result.grid_id ? 'Khu vực đã chọn' : 'Vị trí đã phân tích'}{result.district_name ? ` · ${result.district_name}` : ''}</h2>
        <p className="notice">{decisionLabels[result.dss_decision_status] || 'Chưa đủ căn cứ để đưa ra kết luận chung.'}</p>
        <p className="muted">Điều kiện nước: {result.water_regime === 'rainfed' ? 'Nhờ mưa' : 'Có tưới (giả định)'}</p>
      </article>
      <article className="panel">
        <h2>Kết quả theo cây trồng</h2>
        {result.comparison.length === 0 ? <p>Chưa có kết quả so sánh cho vị trí này.</p> : <div className="table-scroll">
          <table>
            <caption className="sr-only">Điểm và phân hạng phù hợp cho các cây trồng</caption>
            <thead><tr><th>Cây trồng</th><th>Điểm DSS</th><th>Phân hạng</th><th>Diện tích hỗ trợ (km²)</th></tr></thead>
            <tbody>{result.comparison.map(crop => <tr key={crop.crop_id}>
              <td>{summary?.supported_crops[crop.crop_id] || 'Cây trồng khác'}</td>
              <td>{number(crop.dss_actionable_score ?? crop.score_on_supported_area_only)}</td>
              <td>{cropClass[String(crop.dss_fao_class)] || 'Chưa có hạng'}</td>
              <td>{number(crop.supported_area_km2)}</td>
            </tr>)}</tbody>
          </table>
        </div>}
        {result.recommendation && <p className="notice">Cây ưu tiên theo kết quả đánh giá: {summary?.supported_crops[String(result.recommendation.top1_crop)] || 'Chưa đủ căn cứ để chọn cây ưu tiên'}.</p>}
        <p className="muted">{result.notice}</p>
        {result.lc_legal_caveat && <p className="muted">{result.lc_legal_caveat}</p>}
      </article>
    </section>}
  </div>
}
