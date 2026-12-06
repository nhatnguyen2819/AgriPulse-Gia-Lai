import React, { useState } from 'react'
import { NavLink, useLocation } from 'react-router-dom'
import { LayoutDashboard, Map, Sprout, CalendarDays, Layers, History, Newspaper, UserRound, ShieldCheck, Menu, X, Leaf, LogOut } from 'lucide-react'
import { useAuth } from '../auth'

const navigation = [
  { to: '/', label: 'Tổng quan', icon: LayoutDashboard },
  { to: '/map', label: 'Bản đồ & phân tích DSS', icon: Map },
  { to: '/comparison', label: 'So sánh cây trồng', icon: Sprout },
  { to: '/calendar', label: 'Lịch & kế hoạch canh tác', icon: CalendarDays },
  { to: '/farm-areas', label: 'Vùng canh tác', icon: Layers },
  { to: '/history', label: 'Lịch sử phân tích', icon: History },
  { to: '/news', label: 'Tin tức', icon: Newspaper },
  { to: '/account', label: 'Tài khoản', icon: UserRound },
]

export const Layout: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [open, setOpen] = useState(false)
  const [busy, setBusy] = useState(false)
  const { user, logout, notice } = useAuth()
  const location = useLocation()
  const links = user?.role === 'ADMIN' ? [...navigation, { to: '/admin', label: 'Quản trị', icon: ShieldCheck }] : navigation
  const title = links.find(item => item.to === location.pathname)?.label || 'Không gian làm việc'

  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">Đến nội dung chính</a>
      <header className="app-header">
        <div className="brand"><Leaf aria-hidden="true" /><div><strong>AgriPulse Gia Lai</strong><span>HỆ THỐNG HỖ TRỢ QUYẾT ĐỊNH TRỒNG TRỌT</span></div></div>
        <div className="header-actions"><span className="badge">GIS & DSS · Nội bộ</span><button className="button secondary menu-toggle" aria-label={open ? 'Đóng điều hướng' : 'Mở điều hướng'} aria-expanded={open} aria-controls="main-navigation" onClick={() => setOpen(!open)}>{open ? <X /> : <Menu />}</button></div>
      </header>
      <div className="app-body">
        <aside className={'sidebar ' + (open ? 'is-open' : '')} id="main-navigation" aria-label="Điều hướng chính">
          <p className="eyebrow">KHÔNG GIAN LÀM VIỆC</p>
          <nav>{links.map(item => { const Icon = item.icon; return <NavLink key={item.to} to={item.to} end={item.to === '/'} onClick={() => setOpen(false)} className={({ isActive }) => 'nav-link ' + (isActive ? 'active' : '')}><Icon size={18} aria-hidden="true" />{item.label}</NavLink> })}</nav>
          <div className="sidebar-note"><Leaf size={22} /><strong>Dữ liệu hỗ trợ quyết định</strong><p>Đối chiếu kết quả với điều kiện đất đai và hiện trạng thực tế trước khi áp dụng.</p></div>
        </aside>
        <div className="workspace">
          <div className="workspace-bar"><span>{title}</span><div>{user ? <><span>{user.profile.display_name || user.username} · {user.role}</span><button className="button secondary compact" disabled={busy} onClick={async () => { setBusy(true); try { await logout() } catch { /* Auth provider shows the safe revocation state. */ } finally { setBusy(false) } }}><LogOut size={15} />{busy ? 'Đang đăng xuất…' : 'Đăng xuất'}</button></> : <NavLink to="/account">Đăng nhập</NavLink>}</div></div>
          {notice && <div className="notice" role="status">{notice}</div>}
          <main id="main-content" tabIndex={-1}>{children}</main>
          <footer>AgriPulse Gia Lai · Kết quả DSS mang tính tham khảo, không thay thế khảo sát thực địa. Chưa nghiệm thu production hoặc tải 100 người dùng xác thực.</footer>
        </div>
      </div>
    </div>
  )
}
