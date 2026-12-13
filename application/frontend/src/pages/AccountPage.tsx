import React, { useEffect, useState } from 'react'
import { useLocation, useNavigate } from 'react-router-dom'
import { Eye, EyeOff, UserRound } from 'lucide-react'
import { api, request, ApiError, UserSession } from '../api/client'
import { useAuth } from '../auth'

export default function AccountPage() {
  const { user, login, updateProfile, logoutAll, clearLocalSession } = useAuth()
  const [mode, setMode] = useState<'login' | 'register'>('login')
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [success, setSuccess] = useState('')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [confirmPassword, setConfirmPassword] = useState('')
  const [showPassword, setShowPassword] = useState(false)
  const [showConfirmPassword, setShowConfirmPassword] = useState(false)
  const [confirmError, setConfirmError] = useState('')
  const [blockedUntil, setBlockedUntil] = useState(0)
  const [profile, setProfile] = useState({ display_name: '', phone: '', district: '' })
  const [sessions, setSessions] = useState<UserSession[]>([])
  const [sessionState,setSessionState]=useState<'loading'|'ready'|'error'>('loading')
  const [currentPassword, setCurrentPassword] = useState('')
  const [newPassword, setNewPassword] = useState('')
  const navigate = useNavigate()
  const location = useLocation()

  useEffect(() => {
    if (!user) return
    setProfile({
      display_name: user.profile.display_name || '',
      phone: user.profile.phone || '',
      district: user.profile.district || '',
    })
    let live=true;setSessionState('loading');setSessions([])
    api.getSessions().then(rows=>{if(live){setSessions(rows);setSessionState('ready')}}).catch(()=>{if(live)setSessionState('error')})
    return()=>{live=false}
  }, [user])

  const submit = async (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    if (busy) return
    if (blockedUntil > Date.now()) {
      setError('Vui lòng thử lại sau.')
      return
    }
    const account = username.trim()
    if (!account) { setError('Vui lòng nhập tài khoản.'); return }
    if (!password) { setError('Vui lòng nhập mật khẩu.'); return }
    if (mode === 'register') {
      if (!confirmPassword) { setConfirmError('Vui lòng nhập lại mật khẩu.'); return }
      if (password !== confirmPassword) { setConfirmError('Mật khẩu nhập lại không khớp'); return }
      if (account.length < 3 || account.length > 64 || !/^[a-zA-Z0-9_.-]+$/.test(account)) {
        setError('Tài khoản chưa hợp lệ.')
        return
      }
      if (password.length < 12 || password.length > 128) {
        setError('Mật khẩu chưa đáp ứng yêu cầu.')
        return
      }
    }
    setBusy(true); setError(''); setSuccess('')
    try {
      if (mode === 'register') {
        await api.register({ username: account, password })
        setUsername(account)
        setPassword('')
        setConfirmPassword('')
        setConfirmError('')
        setShowPassword(false)
        setShowConfirmPassword(false)
        setMode('login')
        setSuccess('Đăng ký thành công.')
      } else {
        const signedInUser = await login(account, password)
        const destination = signedInUser.role === 'ADMIN' ? '/admin' : '/'
        navigate(destination, { replace: true })
      }
    } catch (failure) {
      const err = failure as Error
      if (err instanceof ApiError && err.status === 401) setError('Tài khoản hoặc mật khẩu không đúng.')
      else if (err instanceof ApiError && err.status === 409 && mode === 'register') setError('Tài khoản đã tồn tại.')
      else if (err instanceof ApiError && err.status === 422 && mode === 'register') setError('Mật khẩu chưa đáp ứng yêu cầu.')
      else if (err instanceof ApiError && (err.status === 429 || err.status === 503)) setError('Vui lòng thử lại sau.')
      else setError('Vui lòng thử lại sau.')
      if (err instanceof ApiError && err.status === 429 && err.retryAfter) setBlockedUntil(Date.now() + err.retryAfter * 1000)
    } finally { setBusy(false) }
  }

  if (user) {
    const saveProfile = async (event: React.FormEvent<HTMLFormElement>) => {
      event.preventDefault()
      if (busy) return
      setBusy(true); setError(''); setSuccess('')
      try {
        await updateProfile(profile)
        setSuccess('Đã cập nhật hồ sơ.')
      } catch (failure) { setError((failure as Error).message) }
      finally { setBusy(false) }
    }

    const changePassword = async (event: React.FormEvent<HTMLFormElement>) => {
      event.preventDefault()
      if (busy) return
      setBusy(true); setError(''); setSuccess('')
      try {
        await api.changePassword(currentPassword, newPassword)
        clearLocalSession('Đã đổi mật khẩu và thu hồi các phiên. Vui lòng đăng nhập lại.')
        setCurrentPassword(''); setNewPassword('')
      } catch (failure) { setError((failure as Error).message) }
      finally { setBusy(false) }
    }

    const revokeSession = async (session: UserSession) => {
      if (busy) return
      setBusy(true); setError(''); setSuccess('')
      try {
        await api.revokeSession(session.id)
        if (session.current) clearLocalSession('Đã thu hồi phiên hiện tại.')
        else {
          setSessions(await api.getSessions())
          setSuccess('Đã thu hồi phiên đăng nhập.')
        }
      } catch (failure) { setError((failure as Error).message) }
      finally { setBusy(false) }
    }

    const revokeAll = async () => {
      if (!window.confirm('Đăng xuất tài khoản khỏi tất cả thiết bị?')) return
      setBusy(true); setError('')
      try { await logoutAll() }
      catch (failure) { setError((failure as Error).message) }
      finally { setBusy(false) }
    }

    return <div className="page-stack">
      <div className="page-heading"><div><p className="eyebrow">KHÔNG GIAN CÁ NHÂN</p><h1>Tài khoản</h1>
        <p>Quản lý thông tin cá nhân và các phiên đăng nhập của bạn.</p></div><UserRound aria-hidden="true" /></div>
      {error && <div className="notice error" role="alert">{error}</div>}
      {success && <div className="notice" role="status">{success}</div>}
      <section className="panel page-stack">
        <h2>Thông tin tài khoản</h2>
        <dl className="details"><div><dt>Tên đăng nhập</dt><dd>{user.username}</dd></div>{user.email && <div><dt>Email</dt><dd>{user.email}</dd></div>}<div><dt>Vai trò</dt><dd>{user.role}</dd></div></dl>
        <form className="form-stack" onSubmit={saveProfile}>
          <label>Họ và tên<input value={profile.display_name} onChange={event => setProfile({ ...profile, display_name: event.target.value })} maxLength={120} /></label>
          <label>Số điện thoại<input value={profile.phone} onChange={event => setProfile({ ...profile, phone: event.target.value })} maxLength={32} pattern="[+0-9 ()-]*" /></label>
          <label>Địa bàn<input value={profile.district} onChange={event => setProfile({ ...profile, district: event.target.value })} maxLength={120} /></label>
          <button className="button" disabled={busy}>{busy ? 'Đang lưu…' : 'Cập nhật hồ sơ'}</button>
        </form>
      </section>
      <section className="panel page-stack">
        <div className="section-heading"><h2>Phiên đăng nhập</h2><button className="button danger" disabled={busy} onClick={() => void revokeAll()}>Đăng xuất mọi thiết bị</button></div>
        <p className="muted">Phiên đăng nhập được duy trì khi tải lại trang. Bạn có thể thu hồi từng phiên bên dưới.</p>
        {sessions.map(session => <div className="session-row" key={session.id}>
          <div><strong>{session.current ? 'Phiên hiện tại' : 'Phiên đăng nhập'}</strong><p className="muted">Tạo: {new Date(session.created_at).toLocaleString('vi-VN')}{session.expires_at&&` · Hết hạn: ${new Date(session.expires_at).toLocaleString('vi-VN')}`}</p></div>
          <button className="button secondary" disabled={busy} onClick={() => void revokeSession(session)}>Thu hồi</button>
        </div>)}
        {sessionState==='loading'&&<p role="status">Đang tải phiên đăng nhập…</p>}
        {sessionState==='error'&&<p role="alert">Chưa tải được danh sách phiên. Vui lòng thử lại sau.</p>}
        {sessionState==='ready'&&!sessions.length && <p>Không có phiên hoạt động.</p>}
      </section>
      <section className="panel page-stack">
        <h2>Quyền riêng tư</h2>
        <button type="button" className="text-button" disabled={busy} onClick={async () => {
          setBusy(true); setError(''); setSuccess('')
          try {
            await request('/cultivation-logs/consent/revoke', { method: 'POST', authenticated: true })
            setSuccess('Đã thu hồi đồng ý nghiên cứu cho toàn bộ nhật ký của bạn.')
          } catch { setError('Chưa thu hồi được sự đồng ý. Vui lòng thử lại.') }
          finally { setBusy(false) }
        }}>Thu hồi đồng ý nghiên cứu cho toàn bộ nhật ký của tôi</button>
      </section>
      <section className="panel page-stack">
        <h2>Đổi mật khẩu</h2>
        <form className="form-stack" onSubmit={changePassword}>
          <label>Mật khẩu hiện tại<input type="password" autoComplete="current-password" required maxLength={128} value={currentPassword} onChange={event => setCurrentPassword(event.target.value)} /></label>
          <label>Mật khẩu mới<input type="password" autoComplete="new-password" required minLength={12} maxLength={128} value={newPassword} onChange={event => setNewPassword(event.target.value)} /></label>
          <p className="muted">Đổi mật khẩu sẽ thu hồi toàn bộ phiên và yêu cầu đăng nhập lại.</p>
          <button className="button" disabled={busy}>{busy ? 'Đang cập nhật…' : 'Đổi mật khẩu'}</button>
        </form>
      </section>
    </div>
  }

  return <div className="auth-grid auth-grid-single"><section className="panel account-card">
    <h1>{mode === 'login' ? 'Đăng nhập' : 'Đăng ký'}</h1>
    {error && <div className="notice error" role="alert">{error}</div>}
    {success && <div className="notice" role="status">{success}</div>}
    <form onSubmit={submit} className="form-stack auth-form" aria-busy={busy} noValidate>
      <label htmlFor="auth-username">Tài khoản</label>
      <input id="auth-username" name="username" required value={username} onChange={event => setUsername(event.target.value)}
        minLength={mode === 'register' ? 3 : 1} maxLength={mode === 'register' ? 64 : 254}
        autoComplete="username" disabled={busy} />
      <label htmlFor="auth-password">Mật khẩu</label>
      <div className="auth-password-field">
        <input id="auth-password" name="password" type={showPassword ? 'text' : 'password'} required value={password}
          onChange={event => {
            const value = event.target.value
            setPassword(value)
            if (confirmPassword) setConfirmError(confirmPassword !== value ? 'Mật khẩu nhập lại không khớp' : '')
          }} minLength={mode === 'register' ? 12 : 1}
          maxLength={128} autoComplete={mode === 'register' ? 'new-password' : 'current-password'} disabled={busy} />
        <button type="button" className="auth-password-toggle" aria-label={showPassword ? 'Ẩn mật khẩu' : 'Hiện mật khẩu'}
          aria-pressed={showPassword} onClick={() => setShowPassword(value => !value)} disabled={busy}>
          {showPassword ? <EyeOff aria-hidden="true" /> : <Eye aria-hidden="true" />}
        </button>
      </div>
      {mode === 'register' && <>
        <label htmlFor="auth-confirm-password">Nhập lại mật khẩu</label>
        <div className="auth-password-field">
          <input id="auth-confirm-password" name="confirmPassword" type={showConfirmPassword ? 'text' : 'password'}
            required value={confirmPassword} onChange={event => {
              const value = event.target.value
              setConfirmPassword(value)
              setConfirmError(value && value !== password ? 'Mật khẩu nhập lại không khớp' : '')
            }} maxLength={128} autoComplete="new-password" disabled={busy} aria-invalid={Boolean(confirmError)}
            aria-describedby={confirmError ? 'confirm-password-error' : undefined} />
          <button type="button" className="auth-password-toggle" aria-label={showConfirmPassword ? 'Ẩn mật khẩu' : 'Hiện mật khẩu'}
            aria-pressed={showConfirmPassword} onClick={() => setShowConfirmPassword(value => !value)} disabled={busy}>
            {showConfirmPassword ? <EyeOff aria-hidden="true" /> : <Eye aria-hidden="true" />}
          </button>
        </div>
        {confirmError && <p id="confirm-password-error" className="auth-field-error" role="alert">{confirmError}</p>}
      </>}
      <button className="button" type="submit" disabled={busy}>
        {busy ? 'Đang xử lý…' : mode === 'login' ? 'Đăng nhập' : 'Đăng ký'}
      </button>
    </form>
    <p className="auth-switch"><a href={mode === 'login' ? '#register' : '#login'} onClick={event => {
      event.preventDefault()
      setMode(mode === 'login' ? 'register' : 'login')
      setPassword('')
      setConfirmPassword('')
      setConfirmError('')
      setError('')
      setSuccess('')
    }}>{mode === 'login' ? 'Chưa có tài khoản? Đăng ký' : 'Đã có tài khoản? Đăng nhập'}</a></p>
  </section></div>
}
