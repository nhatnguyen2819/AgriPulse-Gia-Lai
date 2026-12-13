import React, { useEffect, useState } from 'react'
import { api, AnalysisRecord, Summary } from '../api/client'

const date = (value: string) => new Date(value).toLocaleString('vi-VN')
const decisions: Record<string, string> = {
  RECOMMENDED_WITH_EVIDENCE: 'Có bằng chứng khuyến nghị',
  RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION: 'Cần xác minh hiện trạng đất',
  EXCLUDED_NO_CROPPING_DATA_OR_SLOPE: 'Không khuyến nghị theo dữ liệu hiện có',
  NO_SUITABLE_CROP_BELOW_THRESHOLD: 'Chưa có cây vượt ngưỡng phù hợp',
}
const cropClass: Record<string, string> = { S1: 'Phù hợp cao', S2: 'Phù hợp trung bình', S3: 'Phù hợp thấp', N: 'Không phù hợp' }

export default function AnalysisHistoryPage() {
  const [rows, setRows] = useState<AnalysisRecord[]>([])
  const [summary, setSummary] = useState<Summary | null>(null)
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [details, setDetails] = useState<Record<string, AnalysisRecord>>({})
  const [error, setError] = useState('')
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)

  const load = async (targetPage = page) => {
    try {
      const result = await api.getAnalysisHistory(targetPage)
      setRows(result.data); setTotal(result.total); setPage(result.page)
    } catch (failure) { setError((failure as Error).message) }
  }

  useEffect(() => {
    void load(1)
    api.getSummary().then(setSummary).catch(failure => setError((failure as Error).message))
  }, [])

  const showDetails = async (id: string) => {
    if (details[id]) {
      setDetails(current => { const next = { ...current }; delete next[id]; return next })
      return
    }
    setBusy(true); setError('')
    try {
      const result = await api.getAnalysis(id)
      setDetails(current => ({ ...current, [id]: result }))
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  const reanalyze = async (row: AnalysisRecord) => {
    setBusy(true); setError(''); setMessage('')
    try {
      await api.reanalyze(row.id, crypto.randomUUID())
      setMessage('Đã tạo kết quả phân tích mới; kết quả cũ được giữ nguyên.')
      await load(1)
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  const remove = async (row: AnalysisRecord) => {
    if (!window.confirm('Xóa kết quả đã lưu này? Kết quả đang được dùng trong kế hoạch có thể chưa xóa được.')) return
    setBusy(true); setError(''); setMessage('')
    try {
      await api.deleteAnalysis(row.id)
      setMessage('Đã xóa kết quả đã lưu.')
      await load()
    } catch (failure) { setError((failure as Error).message) }
    finally { setBusy(false) }
  }

  return <div className="page-stack">
    <header className="page-heading"><div><p className="eyebrow">KHÔNG GIAN CÁ NHÂN</p><h1>Lịch sử phân tích</h1>
      <p>Lịch sử chỉ được tạo khi bạn chủ động lưu kết quả trên bản đồ. Phân tích lại tạo kết quả mới, không ghi đè kết quả cũ.</p>
    </div></header>
    {error && <div className="notice error" role="alert">{error}</div>}
    {message && <div className="notice" role="status">{message}</div>}
    <div className="section-heading"><h2>Kết quả đã lưu</h2><span className="badge">{total.toLocaleString('vi-VN')} bản ghi</span></div>
    {rows.length ? rows.map(row => {
      const detail = details[row.id]
      return <article className="panel page-stack" key={row.id}>
        <div className="section-heading"><div><h2>{row.area_id ? 'Phân tích vùng đã lưu' : 'Phân tích vị trí'}</h2><small className="muted">{date(row.created_at)}</small></div>
          <div className="inline-actions"><button className="button secondary" disabled={busy} onClick={() => void showDetails(row.id)}>{detail ? 'Ẩn kết quả' : 'Xem kết quả'}</button>
            <button className="button secondary" disabled={busy} onClick={() => void reanalyze(row)}>Phân tích lại</button>
            <button className="button danger" disabled={busy} onClick={() => void remove(row)}>Xóa</button></div>
        </div>
        <dl className="details">
          {typeof row.parameters.lat==='number'&&typeof row.parameters.lon==='number'&&<div><dt>Vị trí canh tác</dt><dd>{row.parameters.lat.toFixed(6)}, {row.parameters.lon.toFixed(6)}</dd></div>}
          <div><dt>Cây trồng</dt><dd>{row.parameters.crop_code === 'all' ? 'Ngô và Lạc' : summary?.supported_crops[String(row.parameters.crop_code)] || 'Theo kết quả đã lưu'}</dd></div>
          <div><dt>Điều kiện nước</dt><dd>{row.parameters.water_regime === 'rainfed' ? 'Nhờ mưa' : row.parameters.water_regime === 'irrigated' ? 'Có tưới' : 'Chưa có thông tin'}</dd></div>
        </dl>
        {detail && (() => {
          const result = detail.result || {}
          const comparison = Array.isArray(result.comparison)
            ? result.comparison.filter((item): item is Record<string, unknown> =>
              typeof item === 'object' && item !== null && ['MZE', 'GRD'].includes(String(item.crop_id)))
            : []
          const recommendation = result.recommendation && typeof result.recommendation === 'object'
            ? result.recommendation as Record<string, unknown>
            : null
          const visibleRecommendation = recommendation && ['MZE', 'GRD'].includes(String(recommendation.top1_crop))
            ? recommendation
            : null
          return <div className="result-json">
            <h3>Kết quả đã lưu</h3>
            {typeof result.district_name === 'string' && <p>{result.district_name}</p>}
            <p className="notice">{decisions[String(result.dss_decision_status)] || 'Chưa có kết luận chung cho khu vực này.'}</p>
            {comparison.length > 0 ? <div className="table-scroll"><table><thead><tr><th>Cây trồng</th><th>Phân hạng</th><th>Diện tích hỗ trợ (km²)</th></tr></thead>
              <tbody>{comparison.map((item, index) => {
                const cropCode = String(item.crop_id || '')
                return <tr key={`${cropCode}-${index}`}><td>{summary?.supported_crops[cropCode] || 'Cây trồng khác'}</td>
                  <td>{cropClass[String(item.dss_fao_class)] || 'Chưa có hạng'}</td>
                  <td>{item.supported_area_km2 == null ? 'Chưa có dữ liệu' : Number(item.supported_area_km2).toLocaleString('vi-VN')}</td></tr>
              })}</tbody></table></div> : <p>Chưa đủ dữ liệu để hiển thị kết quả Ngô và Lạc.</p>}
            {visibleRecommendation && <p className="muted">Cây ưu tiên: {summary?.supported_crops[String(visibleRecommendation.top1_crop)]}.</p>}
            {comparison.length > 0 && <p className="muted">Kết quả tham khảo; điểm đánh giá không phải xác suất.</p>}
          </div>
        })()}
      </article>
    }) : <div className="panel"><p>{total ? 'Không có bản ghi trong trang này.' : 'Chưa có lịch sử. Phân tích một vị trí trên bản đồ rồi chọn “Lưu lịch sử phân tích” nếu muốn lưu kết quả.'}</p></div>}
    {total > 20 && <div className="pagination"><button className="button secondary" disabled={busy || page <= 1} onClick={() => void load(page - 1)}>Trước</button>
      <span>Trang {page}</span><button className="button secondary" disabled={busy || page * 20 >= total} onClick={() => void load(page + 1)}>Sau</button></div>}
  </div>
}
