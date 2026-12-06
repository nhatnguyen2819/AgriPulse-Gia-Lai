import React, { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { ArrowUpRight, Grid2X2, Sprout, Droplets, Database, Map, CalendarDays } from 'lucide-react'
import { api, Health, Summary, NewsStatus } from '../api/client'

type Resource<T> = { data?: T; error?: string; loading: boolean }
const pending = { loading: true }
const labels: Record<string, string> = {
  RECOMMENDED_WITH_EVIDENCE: 'Có bằng chứng khuyến nghị',
  RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION: 'Cần xác minh sử dụng đất',
  EXCLUDED_NO_CROPPING_DATA_OR_SLOPE: 'Loại trừ theo dữ liệu canh tác / độ dốc',
  NO_SUITABLE_CROP_BELOW_THRESHOLD: 'Chưa có cây vượt ngưỡng phù hợp',
}
const number = (value: number | null | undefined) => value == null ? 'Chưa có dữ liệu' : value.toLocaleString('vi-VN')
const time = (value?: string | null) => value ? new Date(value).toLocaleString('vi-VN') : 'Chưa có dữ liệu'

export default function DashboardPage() {
  const [health, setHealth] = useState<Resource<Health>>(pending)
  const [summary, setSummary] = useState<Resource<Summary>>(pending)
  const [news, setNews] = useState<Resource<NewsStatus>>(pending)
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    const controller = new AbortController()
    const load = <T,>(call: (signal: AbortSignal) => Promise<T>, set: React.Dispatch<React.SetStateAction<Resource<T>>>) => {
      set({ loading: true })
      call(controller.signal).then(data => { if (!controller.signal.aborted) set({ data, loading: false }) })
        .catch(error => { if (!controller.signal.aborted) set({ error: error.message, loading: false }) })
    }
    load(api.getHealth, setHealth)
    load(api.getSummary, setSummary)
    load(api.getNewsStatus, setNews)
    return () => controller.abort()
  }, [attempt])
  const data = summary.data
  return (
    <div className="page-stack">
      <section className="page-heading"><div><p className="eyebrow">DỮ LIỆU · CANH TÁC · QUYẾT ĐỊNH</p><h1>Tổng quan vùng nghiên cứu</h1><p>Theo dõi dữ liệu và truy cập các công cụ hỗ trợ canh tác từ một không gian làm việc.</p></div><button className="button secondary" onClick={() => setAttempt(value => value + 1)} disabled={health.loading || summary.loading || news.loading}>Kiểm tra lại</button></section>
      {summary.loading ? <div className="panel" role="status" aria-busy="true">Đang tải thống kê từ Backend…</div> : summary.error ? <div className="notice error" role="alert">{summary.error}</div> : data && <>
        <div className="stat-grid">{[
          { label: 'Ô lưới nghiên cứu', value: number(data.total_grid_cells), note: 'Đơn vị không gian trong Serving', icon: Grid2X2 },
          { label: 'Cây trồng được hỗ trợ', value: number(Object.keys(data.supported_crops).length), note: 'Theo danh mục Backend', icon: Sprout },
          { label: 'Chế độ nước', value: number(data.water_regimes.length), note: data.water_regimes.map(item => item === 'rainfed' ? 'Nhờ mưa' : item === 'irrigated' ? 'Có tưới' : item).join(' · '), icon: Droplets },
          { label: 'Kịch bản phù hợp', value: number(data.total_suitability_scenarios), note: 'Số dòng kịch bản, không phải số mô hình', icon: Database },
        ].map(item => <article className="panel stat-card" key={item.label}><div><span>{item.label}</span><item.icon size={20} /></div><strong>{item.value}</strong><small>{item.note}</small></article>)}</div>
        <div className="dashboard-grid">
          <section className="panel"><div className="section-heading"><h2>Cây trồng trong hệ DSS</h2><Sprout size={20} /></div><p className="muted">Đọc từ danh mục sáu cây; không suy ra số cây từ số pipeline hoặc file mô hình.</p><div className="crop-list">{Object.entries(data.supported_crops).map(([code, name]) => <div key={code}><LeafMark /><strong>{name}</strong><span>{code}</span></div>)}</div><Link className="text-link" to="/comparison">Không gian so sánh <ArrowUpRight size={16} /></Link></section>
          <section className="panel"><h2>Phân bố trạng thái quyết định</h2>{Object.keys(data.decision_distribution).length ? <div className="table-scroll"><table><caption className="sr-only">Số ô theo trạng thái DSS từ Backend</caption><thead><tr><th>Trạng thái</th><th>Số ô</th></tr></thead><tbody>{Object.entries(data.decision_distribution).map(([key, count]) => <tr key={key}><td>{labels[key] || key}</td><td>{number(count)}</td></tr>)}</tbody></table></div> : <p>Chưa có phân bố trạng thái.</p>}</section>
        </div>
        <p className="notice">{data.notice}</p>
      </>}
      <div className="dashboard-grid">
        <section className="panel"><h2>Trạng thái dữ liệu</h2>{health.loading ? <p role="status">Đang kiểm tra dịch vụ…</p> : health.error ? <p className="error-text" role="alert">{health.error}</p> : health.data && <dl className="details"><div><dt>Backend</dt><dd>{health.data.status === 'ok' ? 'Đang phục vụ' : health.data.status}</dd></div><div><dt>Ô Serving đã nạp</dt><dd>{number(health.data.serving_cells_loaded)}</dd></div><div><dt>Dự báo thời tiết</dt><dd>{health.data.forecast_status === 'EXPIRED' ? 'Đã quá hạn — cần thận trọng' : health.data.forecast_status}</dd></div><div><dt>Cập nhật dự báo</dt><dd>{time(health.data.forecast_last_updated_utc)}</dd></div></dl>}<p className="muted">Trạng thái API không xác nhận HDFS, HA hoặc toàn bộ nguồn dữ liệu đang sẵn sàng.</p></section>
        <section className="panel"><h2>Nguồn tin trồng trọt</h2>{news.loading ? <p role="status">Đang kiểm tra nguồn tin…</p> : news.error ? <p className="error-text" role="alert">{news.error}</p> : news.data && <dl className="details"><div><dt>Nguồn</dt><dd>{news.data.source_name}</dd></div><div><dt>Trạng thái</dt><dd>{({ FRESH: 'Cache đã cập nhật', STALE: 'Dữ liệu cũ', UNAVAILABLE: 'Chưa có dữ liệu nguồn', UPDATING: 'Đang cập nhật' } as Record<string, string>)[news.data.source_status] || news.data.source_status}</dd></div><div><dt>Bài trong RAM</dt><dd>{number(news.data.article_count)}</dd></div><div><dt>Cập nhật thành công</dt><dd>{time(news.data.last_success_at)}</dd></div><div><dt>Dự kiến tiếp theo</dt><dd>{time(news.data.next_attempt_at)}</dd></div></dl>}<p className="muted">Chỉ hiển thị trạng thái nguồn trong 05A. Không lưu bài viết vào MongoDB.</p></section>
      </div>
      <section className="quick-grid"><Link className="panel quick-link" to="/map"><Map /><div><h2>Bản đồ & phân tích DSS</h2><p>Mở bản đồ, chọn ô lưới và phân tích DSS theo điểm hoặc polygon.</p></div><ArrowUpRight /></Link><Link className="panel quick-link" to="/calendar"><CalendarDays /><div><h2>Lịch & kế hoạch canh tác</h2><p>Route đã chuẩn bị; chưa triển khai giao diện nghiệp vụ.</p></div><ArrowUpRight /></Link></section>
    </div>
  )
}
function LeafMark() { return <Sprout size={20} aria-hidden="true" /> }
