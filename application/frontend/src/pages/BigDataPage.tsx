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
import { BarChart3, Database, ArrowRight, CheckCircle2, AlertCircle, Scale } from 'lucide-react'
import { api } from '../api/client'

export const BigDataPage: React.FC = () => {
  const [clusters, setClusters] = useState<any>(null)
  const [sources, setSources] = useState<any>(null)
  const [dq, setDq] = useState<any>(null)
  const [search, setSearch] = useState('')

  useEffect(() => {
    Promise.all([api.getClusters(), api.getDataSources(), api.getDataQuality()]).then(([c, s, q]) => {
      setClusters(c)
      setSources(s)
      setDq(q)
    })
  }, [])

  if (!clusters || !sources || !dq) {
    return <div className="p-8 text-center text-[#718078]">Đang tải dữ liệu phân tích Big Data &amp; MLlib...</div>
  }

  const bmData = (clusters.benchmark_results?.compute_engines || []).map((b: any) => ({
    engine: b.engine,
    median_sec: b.median_sec,
    mean_sec: b.mean_sec,
  }))
  const rfLeak = clusters.ml_audit?.spatial_leakage_comparison || {}
  const catalog = (sources.data_catalog || []).filter((r: any) =>
    `${r.source_name} ${r.category} ${r.file_name}`.toLowerCase().includes(search.toLowerCase())
  )

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-xl font-extrabold text-[#172b24] flex items-center gap-2">
          <BarChart3 className="w-6 h-6 text-[#176b4b]" />
          Phân tích Big Data, Kiến trúc Hadoop/Spark &amp; Machine Learning
        </h2>
        <p className="text-xs text-[#718078] mt-1">
          Tổng hợp số liệu thực nghiệm từ 34 Jupyter Notebooks theo 8 tài liệu học phần (Bài 1 → Bài 7). Toàn bộ số liệu lấy trực tiếp từ Parquet và báo cáo nghiệm thu.
        </p>
      </div>

      {/* Kiến trúc Pipeline */}
      <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
        <h3 className="font-bold text-sm text-[#172b24] mb-3">1. Kiến trúc Xử lý Dữ liệu Lớn 6 Giai đoạn (Hadoop HDFS + Apache Spark)</h3>
        <div className="grid grid-cols-1 md:grid-cols-3 lg:grid-cols-6 gap-3">
          {(sources.pipeline_stages || []).map((st: any, idx: number) => (
            <div key={idx} className="border border-[#e5ebe7] rounded-lg p-3 bg-[#f5f8f6] relative">
              <div className="text-xs font-extrabold text-[#176b4b]">{st.stage}</div>
              <div className="text-[11px] text-[#41564a] mt-1">{st.detail}</div>
              <div className="text-[10px] font-mono text-[#829087] mt-2">{st.notebooks}</div>
              {idx < 5 && <ArrowRight className="hidden lg:block w-4 h-4 text-[#176b4b] absolute -right-2.5 top-1/2 -translate-y-1/2 bg-white rounded-full" />}
            </div>
          ))}
        </div>
      </div>

      {/* Benchmark Spark + Silhouette */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
          <h3 className="font-bold text-sm text-[#172b24] mb-1">
            2. Benchmark Thực nghiệm: RDD vs DataFrame DSL vs SparkSQL (531.840 dòng)
          </h3>
          <p className="text-[11px] text-[#718078] mb-3">
            Cùng dữ liệu, cùng tác vụ, cùng cấu hình Spark `local[*]`; đo lặp 5 lần và báo cáo giá trị Trung vị (Median).
          </p>
          <div className="h-60">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={bmData}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="engine" tick={{ fontSize: 11 }} />
                <YAxis unit="s" />
                <Tooltip />
                <Legend />
                <Bar dataKey="median_sec" name="Trung vị (s)" fill="#176b4b" />
                <Bar dataKey="mean_sec" name="Trung bình (s)" fill="#94a3b8" />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
          <h3 className="font-bold text-sm text-[#172b24] mb-1">
            3. Phân cụm Sinh thái K-Means (Silhouette Score theo K = 3..7)
          </h3>
          <p className="text-[11px] text-[#718078] mb-3">
            K=4 đạt đỉnh Silhouette <b>0.3994</b> (vượt trội Bisecting K-Means: <b>0.2730</b>).
          </p>
          <div className="h-60">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={clusters.kmeans_evaluation?.k_sweep_silhouette || []}>
                <CartesianGrid strokeDasharray="3 3" />
                <XAxis dataKey="k" />
                <YAxis domain={[0.25, 0.45]} />
                <Tooltip />
                <Line type="monotone" dataKey="silhouette" name="Silhouette Score" stroke="#176b4b" strokeWidth={2.5} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      {/* Đánh giá Random Forest & Rò rỉ không gian */}
      <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4 space-y-3">
        <div className="flex items-start gap-2">
          <AlertCircle className="w-5 h-5 text-amber-600 shrink-0 mt-0.5" />
          <div>
            <h3 className="font-bold text-sm text-[#172b24]">
              4. Đánh giá Mô hình Hồi quy &amp; Kiểm chứng Rò rỉ Không gian (Spatial Block Hold-out)
            </h3>
            <p className="text-xs text-[#627269] mt-0.5">{clusters.ml_audit?.rf_role_clarification}</p>
          </div>
        </div>
        <div className="grid grid-cols-1 md:grid-cols-2 gap-4 text-xs">
          {['maize', 'peanut'].map((k) => {
            const item = rfLeak[k]
            if (!item) return null
            return (
              <div key={k} className="border border-[#e5ebe7] rounded-lg p-3 bg-[#f9fbfa] space-y-1">
                <div className="font-bold text-[#172b24]">{k === 'maize' ? 'NGÔ (Xấp xỉ năng suất GAEZ v5)' : 'LẠC (Xấp xỉ năng suất GAEZ v5)'}</div>
                <div>Chia ngẫu nhiên (rò rỉ ô lân cận): R² = <b>{item.random_split_r2}</b> · RMSE = <b>{item.random_split_rmse} kg/ha</b></div>
                <div>Chia khối không gian 6 huyện giữ lại: R² = <b>{item.spatial_block_r2}</b> · RMSE = <b>{item.spatial_block_rmse} kg/ha</b></div>
              </div>
            )
          })}
        </div>
      </div>

      {/* Histograms & Thống kê mô tả */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
          <h3 className="font-bold text-sm text-[#172b24] mb-2">Phân bố Độ cao Địa hình (22.160 ô lưới)</h3>
          <div className="h-52">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={clusters.histograms?.elevation_m || []}>
                <XAxis dataKey="bin" tick={{ fontSize: 9 }} />
                <YAxis />
                <Tooltip />
                <Bar dataKey="count" name="Số ô lưới" fill="#8d5524" />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
        <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
          <h3 className="font-bold text-sm text-[#172b24] mb-2">Phân bố Độ chua pH (Sau Winsorization)</h3>
          <div className="h-52">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={clusters.histograms?.soil_ph || []}>
                <XAxis dataKey="bin" tick={{ fontSize: 10 }} />
                <YAxis />
                <Tooltip />
                <Bar dataKey="count" name="Số ô lưới" fill="#176b4b" />
              </BarChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>

      <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4 overflow-x-auto">
        <h3 className="font-bold text-sm text-[#172b24] mb-3">5. Thống kê Mô tả Ma trận Đặc trưng Gold Layer (22.160 ô × 47 cột)</h3>
        <table className="w-full text-xs text-left border-collapse">
          <thead>
            <tr className="border-b bg-[#f4f7f5]">
              <th className="p-2">Thuộc tính</th>
              <th className="p-2">Mean</th>
              <th className="p-2">Std</th>
              <th className="p-2">Min</th>
              <th className="p-2">Median</th>
              <th className="p-2">Max</th>
            </tr>
          </thead>
          <tbody>
            {(clusters.descriptive_stats || []).map((r: any) => (
              <tr key={r.feature} className="border-b">
                <td className="p-2 font-mono">{r.feature}</td>
                <td className="p-2">{r.mean}</td>
                <td className="p-2">{r.std}</td>
                <td className="p-2">{r.min}</td>
                <td className="p-2 font-bold">{r.median}</td>
                <td className="p-2">{r.max}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      {/* Kiểm thử DSS */}
      <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4">
        <h3 className="font-bold text-sm text-[#172b24] mb-3">6. Kết quả Kiểm thử Tình huống Biên DSS (06_04_KiemThu_DSS)</h3>
        <div className="grid grid-cols-1 md:grid-cols-3 gap-2 text-xs">
          {(dq.dss_edge_case_tests || []).map((tc: any) => (
            <div key={tc.test_case} className="border border-[#e5ebe7] rounded-lg p-2.5 bg-[#f9fbfa] flex items-start gap-2">
              <CheckCircle2 className="w-4 h-4 text-[#176b4b] shrink-0 mt-0.5" />
              <div>
                <div className="font-bold">{tc.test_case}</div>
                <div className="text-[#627269]">{tc.input_condition} → <b>{tc.dss_status}</b> ({tc.fao_class})</div>
              </div>
            </div>
          ))}
        </div>
      </div>

      {/* Giấy phép dữ liệu GIS & Danh mục */}
      <div className="bg-white rounded-xl border border-[#e5ebe7] shadow-sm p-4 space-y-3">
        <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-2">
          <h3 className="font-bold text-sm text-[#172b24] flex items-center gap-1.5">
            <Database className="w-4 h-4 text-[#176b4b]" />
            7. Danh mục Nguồn Dữ liệu &amp; Giấy phép GIS ({catalog.length} tập dữ liệu)
          </h3>
          <input
            type="text"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Lọc nguồn dữ liệu..."
            className="border border-[#e5ebe7] rounded-lg px-3 py-1 text-xs bg-white"
          />
        </div>
        <div className="p-3 bg-[#f5f8f6] border border-[#e5ebe7] rounded-lg text-[11px] text-[#41564a] flex items-start gap-2">
          <Scale className="w-4 h-4 text-[#176b4b] shrink-0 mt-0.5" />
          <span>
            <strong>Giấy phép nguồn dữ liệu GIS:</strong> ISRIC SoilGrids v2.0 (<b>CC BY 4.0</b>); NASA POWER MERRA-2 (<b>Public Domain</b>); Copernicus DEM GLO-30 (<b>Copernicus Open Access</b>); FAO/IIASA GAEZ v5 (<b>CC BY-NC-SA 3.0 IGO</b>); GADM 4.1 &amp; geoBoundaries (<b>Academic / CC BY 4.0</b>); OpenStreetMap (<b>ODbL</b>).
          </span>
        </div>
        <div className="overflow-x-auto max-h-80">
          <table className="w-full text-xs text-left border-collapse">
            <thead className="sticky top-0 bg-[#f4f7f5]">
              <tr>
                <th className="p-2">Tên nguồn dữ liệu</th>
                <th className="p-2">Phân tầng</th>
                <th className="p-2">Độ phân giải</th>
                <th className="p-2">Định dạng</th>
                <th className="p-2">Số bản ghi</th>
                <th className="p-2">Giấy phép</th>
              </tr>
            </thead>
            <tbody>
              {catalog.map((row: any, i: number) => (
                <tr key={i} className="border-b hover:bg-[#f9fbfa]">
                  <td className="p-2 font-medium">{row.source_name}</td>
                  <td className="p-2">{row.category}</td>
                  <td className="p-2">{row.resolution}</td>
                  <td className="p-2">{row.format}</td>
                  <td className="p-2">{row.record_count}</td>
                  <td className="p-2 text-[#627269]">{row.license}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  )
}
