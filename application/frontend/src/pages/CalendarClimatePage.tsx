import React, { useEffect, useState } from 'react'
import {
  BarChart,
  Bar,
  LineChart,
  Line,
  XAxis,
  YAxis,
  Tooltip,
  ResponsiveContainer,
  Legend,
  CartesianGrid,
} from 'recharts'
import { CalendarDays, CloudSunRain, AlertTriangle, Info } from 'lucide-react'
import { api } from '../api/client'

export const CalendarClimatePage: React.FC = () => {
  const [gridId, setGridId] = useState('GL1K_000001')
  const [calData, setCalData] = useState<any>(null)
  const [climData, setClimData] = useState<any>(null)
  const [monthlySummary, setMonthlySummary] = useState<any[]>([])
  const [error, setError] = useState('')

  const loadAll = (gid: string) => {
    setError('')
    Promise.all([api.getCalendar(gid.trim()), api.getClimate(gid.trim()), api.getMapMonthlySummary()])
      .then(([cal, clim, msum]) => {
        setCalData(cal)
        setClimData(clim)
        setMonthlySummary(msum.rows || [])
      })
      .catch((e) => setError(e.message))
  }

  useEffect(() => {
    loadAll(gridId)
  }, [])

  const maizeRows = (calData?.climate_based_ranking || []).filter((r: any) => r.crop_id === 'maize')
  const peanutRows = (calData?.climate_based_ranking || []).filter((r: any) => r.crop_id === 'peanut')
  const calChart = Array.from({ length: 12 }, (_, idx) => {
    const m = idx + 1
    return {
      month: `T${m}`,
      maize: maizeRows.find((r: any) => r.sowing_month === m)?.avg_si_score ?? 0,
      peanut: peanutRows.find((r: any) => r.sowing_month === m)?.avg_si_score ?? 0,
    }
  })

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
        <div>
          <h2 className="text-xl font-extrabold text-[#172b24] flex items-center gap-2">
            <CalendarDays className="w-6 h-6 text-[#176b4b]" />
            Lịch Thời vụ 12 Tháng &amp; Khí tượng Rủi ro
          </h2>
          <p className="text-xs text-[#718078]">
            Đối chiếu kịch bản gieo trồng theo khí hậu lịch sử NASA POWER với lịch khuyến nông chính thức và dự báo ngắn hạn Open-Meteo.
          </p>
        </div>

        <form
          onSubmit={(e) => {
            e.preventDefault()
            loadAll(gridId)
          }}
          className="flex gap-2"
        >
          <input
            type="text"
            value={gridId}
            onChange={(e) => setGridId(e.target.value)}
            placeholder="Mã ô lưới (GL1K_000001)"
            className="border border-[#e5ebe7] rounded-lg px-3 py-1.5 text-sm bg-white"
          />
          <button type="submit" className="px-3.5 py-1.5 bg-[#176b4b] text-white rounded-lg text-sm font-semibold">
            Tra cứu
          </button>
        </form>
      </div>

      {error && <div className="p-3 bg-red-50 border border-red-200 rounded-lg text-sm text-red-700">{error}</div>}

      {calData && climData && (
        <>
          <div className="bg-blue-50 border border-blue-200 rounded-xl p-3.5 text-xs text-blue-950 flex items-start gap-2">
            <Info className="w-4 h-4 text-blue-600 shrink-0 mt-0.5" />
            <span>
              <strong>{calData.district_name} ({calData.province_name}):</strong> {calData.distinction_note}
            </span>
          </div>

          {climData.weather_alerts?.length > 0 && (
            <div className="space-y-2">
              {climData.weather_alerts.map((al: any, idx: number) => (
                <div key={idx} className="p-3 bg-[#fff8e9] border border-[#f3e4c4] rounded-xl flex items-start gap-2.5 text-xs text-[#84622b]">
                  <AlertTriangle className="w-4 h-4 shrink-0 mt-0.5" />
                  <div>
                    <div className="font-bold">{al.title}</div>
                    <div>{al.detail}</div>
                  </div>
                </div>
              ))}
            </div>
          )}

          {/* Biểu đồ Lịch Thời vụ & Khí tượng */}
          <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
            <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
              <h3 className="font-bold text-sm text-[#172b24] mb-3">
                1. Điểm Thời vụ Mô phỏng Khí hậu tại {calData.district_name} (12 tháng)
              </h3>
              <div className="h-64">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={calChart}>
                    <CartesianGrid strokeDasharray="3 3" />
                    <XAxis dataKey="month" />
                    <YAxis domain={[0, 100]} />
                    <Tooltip />
                    <Legend />
                    <Bar dataKey="maize" name="Ngô (SI)" fill="#1b7837" radius={[3, 3, 0, 0]} />
                    <Bar dataKey="peanut" name="Lạc (SI)" fill="#d97706" radius={[3, 3, 0, 0]} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>

            <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
              <div className="flex items-center justify-between mb-3">
                <h3 className="font-bold text-sm text-[#172b24] flex items-center gap-1.5">
                  <CloudSunRain className="w-4 h-4 text-blue-600" />
                  2. Dự báo 7 ngày Open-Meteo ({climData.open_meteo_station})
                </h3>
                <span className={`px-2 py-0.5 rounded text-[11px] font-bold ${climData.forecast_meta?.is_expired ? 'bg-amber-100 text-amber-800' : 'bg-emerald-100 text-emerald-800'}`}>
                  {climData.forecast_meta?.is_expired ? 'QUÁ HẠN (>24h)' : 'CẬP NHẬT MỚI'}
                </span>
              </div>
              <div className="h-64">
                <ResponsiveContainer width="100%" height="100%">
                  <BarChart data={climData.open_meteo_forecast_7d?.daily || []}>
                    <CartesianGrid strokeDasharray="3 3" />
                    <XAxis dataKey="date" tick={{ fontSize: 10 }} />
                    <YAxis />
                    <Tooltip />
                    <Legend />
                    <Bar dataKey="precip_sum_mm" name="Mưa (mm)" fill="#0284c7" />
                    <Bar dataKey="et0_sum_mm" name="ET0 (mm)" fill="#f97316" />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            </div>
          </div>

          <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
            <h3 className="font-bold text-sm text-[#172b24] mb-3">
              3. Chuẩn Khí hậu Dài hạn NASA POWER 2005–2025 ({climData.nasa_power_cell_id})
            </h3>
            <div className="h-60">
              <ResponsiveContainer width="100%" height="100%">
                <LineChart data={climData.nasa_power_monthly_normals || []}>
                  <CartesianGrid strokeDasharray="3 3" />
                  <XAxis dataKey="month" />
                  <YAxis yAxisId="left" />
                  <YAxis yAxisId="right" orientation="right" />
                  <Tooltip />
                  <Legend />
                  <Line yAxisId="left" type="monotone" dataKey="t2m_mean_c" name="Nhiệt TB (°C)" stroke="#dc2626" strokeWidth={2} />
                  <Line yAxisId="right" type="monotone" dataKey="precip_month_mm_est" name="Mưa ước tính tháng (mm)" stroke="#0284c7" strokeWidth={2} />
                </LineChart>
              </ResponsiveContainer>
            </div>
          </div>

          {/* Khung lịch chính thức địa phương */}
          <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4 overflow-x-auto">
            <h3 className="font-bold text-sm text-[#172b24] mb-3">
              4. Khung Lịch Thời vụ Chính thức Sở NN&amp;PTNT ({calData.province_name} — WASI / ASISOV)
            </h3>
            <table className="w-full text-xs text-left border-collapse">
              <thead>
                <tr className="border-b bg-[#f4f7f5]">
                  <th className="p-2">Cây trồng</th>
                  <th className="p-2">Vụ mùa</th>
                  <th className="p-2">Gieo trồng</th>
                  <th className="p-2">Thu hoạch</th>
                  <th className="p-2">Giống khuyến cáo</th>
                  <th className="p-2">Ghi chú kỹ thuật</th>
                </tr>
              </thead>
              <tbody>
                {(calData.official_local_calendar || []).map((r: any, i: number) => (
                  <tr key={i} className="border-b">
                    <td className="p-2 font-semibold">{r.crop_name}</td>
                    <td className="p-2">{r.season_name}</td>
                    <td className="p-2">T{r.sowing_start_month}–T{r.sowing_end_month} (Đỉnh T{r.peak_sowing_month})</td>
                    <td className="p-2">T{r.harvest_start_month}–T{r.harvest_end_month}</td>
                    <td className="p-2">{r.typical_varieties}</td>
                    <td className="p-2 text-[#627269]">{r.agronomy_notes}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>

          {/* Bảng tổng hợp 24 kịch bản toàn tỉnh */}
          {monthlySummary.length > 0 && (
            <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4 overflow-x-auto">
              <h3 className="font-bold text-sm text-[#172b24] mb-3">
                5. Bảng Tổng hợp 531.840 Kịch bản Toàn tỉnh theo Cây trồng &amp; Tháng Gieo (22.160 ô lưới/tháng)
              </h3>
              <table className="w-full text-xs text-left border-collapse">
                <thead>
                  <tr className="border-b bg-[#f4f7f5]">
                    <th className="p-2">Cây trồng</th>
                    <th className="p-2">Tháng</th>
                    <th className="p-2">S1</th>
                    <th className="p-2">S2</th>
                    <th className="p-2">S3</th>
                    <th className="p-2">N</th>
                    <th className="p-2">Mặt nước/NoData</th>
                    <th className="p-2">Điểm TB</th>
                  </tr>
                </thead>
                <tbody>
                  {monthlySummary.map((r: any, i: number) => (
                    <tr key={i} className="border-b hover:bg-[#f9fbfa]">
                      <td className="p-2 font-medium">{r.crop_name}</td>
                      <td className="p-2">Tháng {r.sowing_month}</td>
                      <td className="p-2 font-semibold text-[#1b7837]">{r.S1?.toLocaleString()}</td>
                      <td className="p-2">{r.S2?.toLocaleString()}</td>
                      <td className="p-2">{r.S3?.toLocaleString()}</td>
                      <td className="p-2 text-red-700">{r.N?.toLocaleString()}</td>
                      <td className="p-2 text-[#718078]">{r.missing_or_water}</td>
                      <td className="p-2 font-bold">{r.avg_score}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </div>
  )
}
