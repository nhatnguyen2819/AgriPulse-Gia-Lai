import React, { useState } from 'react'
import { ShieldCheck, RefreshCw, Lock, LogOut } from 'lucide-react'
import { api } from '../api/client'

export const AdminPage: React.FC = () => {
  const [username, setUsername] = useState('admin')
  const [password, setPassword] = useState('')
  const [token, setToken] = useState<string | null>(null)
  const [statusData, setStatusData] = useState<any>(null)
  const [refreshMsg, setRefreshMsg] = useState('')
  const [error, setError] = useState('')
  const [loading, setLoading] = useState(false)

  const handleLogin = async (e: React.FormEvent) => {
    e.preventDefault()
    setError('')
    setLoading(true)
    try {
      const res = await api.adminLogin(username, password)
      setToken(res.access_token)
      const st = await api.adminStatus(res.access_token)
      setStatusData(st)
      setPassword('')
    } catch (err: any) {
      setError(err.message)
    } finally {
      setLoading(false)
    }
  }

  const handleRefreshWeather = async () => {
    if (!token) return
    setLoading(true)
    setRefreshMsg('')
    try {
      const res = await api.adminRefreshWeather(token)
      setRefreshMsg(res.message || `Trạng thái: ${res.status}`)
      const st = await api.adminStatus(token)
      setStatusData(st)
    } catch (err: any) {
      setError(err.message)
    } finally {
      setLoading(false)
    }
  }

  return (
    <div className="space-y-6 max-w-4xl mx-auto">
      <div>
        <h2 className="text-xl font-bold text-slate-900 flex items-center gap-2">
          <ShieldCheck className="w-6 h-6 text-agri-600" />
          Quản trị Hệ thống &amp; Giám sát Pipeline
        </h2>
        <p className="text-xs text-slate-500">
          Khu vực được bảo vệ bằng xác thực Bearer Token qua biến môi trường. Không công khai mật khẩu hoặc cổng nội bộ Hadoop/Spark.
        </p>
      </div>

      {!token ? (
        <form onSubmit={handleLogin} className="bg-white rounded-xl border border-slate-200 shadow-sm p-6 max-w-md space-y-4">
          <div className="flex items-center gap-2 text-slate-800 font-semibold">
            <Lock className="w-5 h-5 text-agri-600" />
            <span>Đăng nhập Quản trị viên</span>
          </div>
          {error && <div className="p-2.5 bg-red-50 border border-red-200 rounded text-xs text-red-700">{error}</div>}
          <div>
            <label className="block text-xs font-medium text-slate-700 mb-1">Tài khoản</label>
            <input type="text" value={username} onChange={(e) => setUsername(e.target.value)} className="w-full border rounded-lg px-3 py-1.5 text-sm" required />
          </div>
          <div>
            <label className="block text-xs font-medium text-slate-700 mb-1">Mật khẩu (AGRIPULSE_ADMIN_PASSWORD)</label>
            <input type="password" value={password} onChange={(e) => setPassword(e.target.value)} className="w-full border rounded-lg px-3 py-1.5 text-sm" required />
          </div>
          <button type="submit" disabled={loading} className="w-full py-2 bg-agri-600 text-white rounded-lg text-sm font-medium hover:bg-agri-700">
            {loading ? 'Đang xác thực...' : 'Đăng nhập'}
          </button>
        </form>
      ) : (
        <div className="space-y-4">
          <div className="bg-white rounded-xl border border-slate-200 p-4 flex flex-wrap items-center justify-between gap-3">
            <div className="text-sm">
              Đã đăng nhập với quyền: <b className="text-agri-700">{statusData?.authenticated_as}</b> • Phiên bản dữ liệu: <b>v{statusData?.data_version}</b>
            </div>
            <div className="flex gap-2">
              <button
                onClick={handleRefreshWeather}
                disabled={loading}
                className="px-3 py-1.5 bg-blue-600 text-white rounded-lg text-xs font-medium flex items-center gap-1.5 hover:bg-blue-700"
              >
                <RefreshCw className="w-3.5 h-3.5" /> Cập nhật Open-Meteo Forecast
              </button>
              <button
                onClick={() => {
                  setToken(null)
                  setStatusData(null)
                }}
                className="px-3 py-1.5 border rounded-lg text-xs font-medium flex items-center gap-1 text-slate-600 hover:bg-slate-50"
              >
                <LogOut className="w-3.5 h-3.5" /> Đăng xuất
              </button>
            </div>
          </div>

          {refreshMsg && <div className="p-3 bg-emerald-50 border border-emerald-200 rounded-lg text-xs text-emerald-900">{refreshMsg}</div>}
          {error && <div className="p-3 bg-red-50 border border-red-200 rounded-lg text-xs text-red-700">{error}</div>}

          <div className="bg-white rounded-xl border border-slate-200 p-4 space-y-2 text-xs">
            <h3 className="font-semibold text-sm text-slate-800">Trạng thái Hệ thống &amp; Cập nhật Khí tượng</h3>
            <div className="grid grid-cols-1 sm:grid-cols-3 gap-3 bg-slate-50 p-3 rounded-lg">
              <div>Số ô lưới Serving: <b>{statusData?.serving_layer_cells?.toLocaleString()}</b></div>
              <div>Trạng thái Forecast: <b>{statusData?.forecast_status?.overall_status}</b></div>
              <div>Cập nhật thành công: <b>{statusData?.forecast_status?.last_successful_update_utc || 'N/A'}</b></div>
            </div>
            <p className="text-slate-500">{statusData?.security_note}</p>
          </div>

          <div className="bg-slate-900 text-slate-200 rounded-xl p-4 font-mono text-xs space-y-1 max-h-72 overflow-y-auto">
            <div className="text-emerald-400 font-bold mb-2">Nhật ký Weather Updater (logs/weather_updater.log):</div>
            {statusData?.recent_weather_logs?.length ? (
              statusData.recent_weather_logs.map((ln: string, i: number) => <div key={i}>{ln}</div>)
            ) : (
              <div className="text-slate-400">Chưa có bản ghi nhật ký mới.</div>
            )}
          </div>
        </div>
      )}
    </div>
  )
}
