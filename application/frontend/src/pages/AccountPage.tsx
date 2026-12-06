import React, { useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { ShieldCheck, UserRound } from 'lucide-react'
import { api, ApiError } from '../api/client'
import { useAuth } from '../auth'

export default function AccountPage() {
  const { user, login } = useAuth()
  const [mode, setMode] = useState<'login' | 'register'>('login')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [success, setSuccess] = useState('')
  const [admin, setAdmin] = useState(false)
  const [blockedUntil, setBlockedUntil] = useState(0)
  const navigate = useNavigate()
  const location = useLocation()
  const submit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (busy) return
    if (blockedUntil > Date.now()) {
      setError('Vui lòng chờ ' + Math.ceil((blockedUntil - Date.now()) / 1000) + ' giây trước khi gửi lại.')
      return
    }
    const form = new FormData(event.currentTarget)
    const username = String(form.get('username') || '')
    const password = String(form.get('password') || '')
    setBusy(true); setError(''); setSuccess('')
    try {
      if (mode === 'register') {
        await api.register({ username, password, email: String(form.get('email') || ''), display_name: String(form.get('display_name') || '') })
        event.currentTarget?.reset()
        setMode('login'); setAdmin(false)
        setSuccess('Đăng ký thành công. Vui lòng đăng nhập để sử dụng tài khoản.')
      } else {
        await login(username, password, admin)
        const from = (location.state as { from?: string } | null)?.from
        navigate(from && /^\/(map|comparison|calendar|farm-areas|history|admin)$/.test(from) ? from : '/', { replace: true })
      }
    } catch (failure) {
      const err = failure as Error
      setError(err instanceof ApiError && err.status === 401 ? 'Thông tin đăng nhập chưa đúng hoặc tài khoản không có quyền yêu cầu.' : err.message)
      if (err instanceof ApiError && err.status === 429 && err.retryAfter) setBlockedUntil(Date.now() + err.retryAfter * 1000)
    } finally { setBusy(false) }
  }

  if (user) return <div className="page-stack"><div className="page-heading"><div><p className="eyebrow">PHIÊN CỦA BẠN</p><h1>Tài khoản</h1><p>Hồ sơ được xác minh qua API, không lấy quyền từ dữ liệu trình duyệt.</p></div><UserRound /></div><section className="panel account-card"><h2>Thông tin tài khoản</h2><dl className="details"><div><dt>Họ và tên</dt><dd>{user.profile.display_name || 'Chưa cập nhật'}</dd></div><div><dt>Tên đăng nhập</dt><dd>{user.username}</dd></div><div><dt>Email</dt><dd>{user.email}</dd></div><div><dt>Vai trò</dt><dd>{user.role}</dd></div><div><dt>Địa bàn</dt><dd>{user.profile.district || 'Chưa cập nhật'}</dd></div></dl><p className="notice">Token chỉ giữ trong bộ nhớ của trang. Khi tải lại trang, bạn cần đăng nhập lại. Đăng xuất chỉ thu hồi phiên hiện tại.</p></section></div>

  return <div className="auth-grid"><section><p className="eyebrow">KẾT NỐI KHÔNG GIAN CANH TÁC</p><h1>{mode === 'login' ? 'Chào mừng bạn trở lại' : 'Tạo tài khoản AgriPulse'}</h1><p>Truy cập vùng canh tác, lịch sử và kế hoạch của riêng bạn khi các màn hình nghiệp vụ được tích hợp.</p><div className="panel"><ShieldCheck /><h2>Phiên độc lập, dữ liệu riêng</h2><p>Backend xác minh tài khoản và quyền truy cập trên từng yêu cầu. Không chia sẻ mật khẩu hoặc token đăng nhập.</p></div></section><section className="panel account-card"><div className="tabs" aria-label="Hình thức xác thực"><button type="button" className={mode === 'login' ? 'selected' : ''} disabled={busy} onClick={() => { setMode('login'); setError(''); setSuccess('') }}>Đăng nhập</button><button type="button" className={mode === 'register' ? 'selected' : ''} disabled={busy} onClick={() => { setMode('register'); setError(''); setSuccess('') }}>Đăng ký</button></div>
    {error && <div className="notice error" role="alert">{error}</div>}{success && <div className="notice" role="status">{success}</div>}
    <form key={mode} onSubmit={submit} className="form-stack" aria-busy={busy}>
      {mode === 'register' && <><label>Họ và tên<input name="display_name" maxLength={120} autoComplete="name" disabled={busy} /></label><label>Email<input name="email" type="email" required maxLength={254} autoComplete="email" disabled={busy} /></label></>}
      <label>{mode === 'login' ? 'Tên đăng nhập hoặc email' : 'Tên đăng nhập'}<input name="username" required minLength={mode === 'register' ? 3 : 1} maxLength={mode === 'register' ? 64 : 254} pattern={mode === 'register' ? '[a-zA-Z0-9_.-]+' : undefined} autoComplete="username" disabled={busy} /></label>
      <label>Mật khẩu<input name="password" type="password" required minLength={mode === 'register' ? 12 : 1} maxLength={128} autoComplete={mode === 'register' ? 'new-password' : 'current-password'} disabled={busy} /></label>
      {mode === 'register' ? <p className="muted">Mật khẩu từ 12 đến 128 ký tự. Tài khoản mới chỉ có quyền USER.</p> : <label className="check-label"><input type="checkbox" checked={admin} onChange={event => setAdmin(event.target.checked)} disabled={busy} />Đăng nhập với tài khoản ADMIN</label>}
      <button className="button" type="submit" disabled={busy}>{busy ? 'Đang xác minh…' : mode === 'login' ? 'Đăng nhập' : 'Tạo tài khoản'}</button>
    </form><p className="muted">Không có cơ chế refresh token. Tải lại trang hoặc phiên hết hạn cần đăng nhập lại.</p>
  </section></div>
}
