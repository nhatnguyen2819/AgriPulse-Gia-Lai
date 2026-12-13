import React, { useEffect, useRef, useState } from 'react'
import { Link, NavLink, useLocation, useNavigate } from 'react-router-dom'
import { LayoutDashboard, Map, CalendarDays, History, Newspaper, UserRound, ShieldCheck, Menu, X, Leaf, LogOut, MessageSquare, LockKeyhole } from 'lucide-react'
import { useAuth } from '../auth'
import { clearLocationState } from './LocationSearch'
import { Bell } from 'lucide-react'
import { api } from '../api/client'

const navigation = [
  { title: 'KHÁM PHÁ', access: 'public', items: [
    { to: '/', label: 'Trang chủ', icon: Leaf },
    { to: '/map', label: 'Bản đồ canh tác', icon: Map },
    { to: '/calendar', label: 'Lịch và nhật ký canh tác', icon: CalendarDays },
    { to: '/news', label: 'Tin nông nghiệp', icon: Newspaper },
  ] },
  { title: 'CÁ NHÂN', access: 'user', items: [
    { to: '/history', label: 'Lịch sử phân tích', icon: History },
    { to: '/feedback', label: 'Phản hồi', icon: MessageSquare },
  ] },
  { title: 'TÀI KHOẢN', access: 'public', items: [
    { to: '/account', label: 'Tài khoản', icon: UserRound },
    { to: '/privacy', label: 'Quyền riêng tư', icon: LockKeyhole },
  ] },
  { title: 'QUẢN TRỊ', access: 'admin', items: [
    { to: '/admin', label: 'Tổng quan', icon: ShieldCheck },
    { to: '/admin/users', label: 'Quản lý tài khoản', icon: UserRound },
  ] },
]

export const Layout: React.FC<{ children: React.ReactNode }> = ({ children }) => {
  const [open, setOpen] = useState(false)
  const [busy, setBusy] = useState(false)
  const { user, logout, notice } = useAuth()
  const notificationMenu=useRef<HTMLDetailsElement>(null)
  const [notifications,setNotifications]=useState<Awaited<ReturnType<typeof api.notifications>>|null>(null)
  const [notificationError,setNotificationError]=useState(false)
  useEffect(()=>{setNotifications(null);if(!user)return;let live=true,pending=false
    let seen:Set<string>|null=null
    const load=async()=>{if(pending||document.hidden)return;pending=true;try{const r=await api.notifications();if(live){const changed=seen?r.data.filter(n=>!seen!.has(n._id)).map(n=>n.feedback_id):[];seen=new Set(r.data.map(n=>n._id));setNotifications(r);setNotificationError(false);if(changed.length)window.dispatchEvent(new CustomEvent('feedback-notifications',{detail:{ids:[...new Set(changed)]}}))}}catch{if(live)setNotificationError(true)}finally{pending=false}}
    void load();const timer=window.setInterval(load,60000);return()=>{live=false;window.clearInterval(timer)}
  },[user?.id])
  const locationOwner=useRef(user?.id)
  useEffect(()=>{
    if(locationOwner.current!==user?.id){
      if(locationOwner.current)try{const prefix=`agripulse-feedback-draft:${locationOwner.current}:`;Object.keys(sessionStorage).filter(k=>k.startsWith(prefix)).forEach(k=>sessionStorage.removeItem(k))}catch{}
      clearLocationState();locationOwner.current=user?.id
    }
  },[user?.id])
  const location = useLocation()
  const navigate = useNavigate()

  useEffect(() => { setOpen(false) }, [location.pathname])
  useEffect(() => {
    if (!open) return
    const closeOnEscape = (event: KeyboardEvent) => { if (event.key === 'Escape') setOpen(false) }
    window.addEventListener('keydown', closeOnEscape)
    return () => window.removeEventListener('keydown', closeOnEscape)
  }, [open])

  const groups = navigation
    .filter(group => group.access !== 'user' || Boolean(user))
    .filter(group => group.access !== 'admin' || user?.role === 'ADMIN')

  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">Đến nội dung chính</a>
      <header className="app-header">
        <Link className="brand" to="/" aria-label="AgriPulse Gia Lai — Trang chủ">
          <Leaf aria-hidden="true" /><div><strong>AgriPulse Gia Lai</strong><span>ĐỒNG HÀNH CÙNG NHÀ NÔNG</span></div>
        </Link>
        <div className="header-actions">
          {user&&<details className="notification-menu" ref={notificationMenu}><summary aria-label="Thông báo"><Bell size={19}/> {notifications?.unread||0}</summary><div className="panel notification-list">{notificationError&&<p>Chưa tải được thông báo.</p>}<button className="button secondary compact" onClick={async()=>{try{await api.readNotifications();setNotifications(await api.notifications())}catch{setNotificationError(true)}}}>Đọc tất cả</button>{notifications?.data.map(n=><button key={n._id} className="button secondary" onClick={async()=>{try{await api.readNotifications(n._id);setNotifications(await api.notifications());if(notificationMenu.current)notificationMenu.current.open=false;navigate('/feedback?id='+encodeURIComponent(n.feedback_id),{state:{notification:n._id,openedAt:Date.now()}})}catch{setNotificationError(true)}}}>{!n.read?'● ':''}{n.message}</button>)}{notifications&&!notifications.data.length&&<p>Chưa có thông báo.</p>}</div></details>}
          <div className="account-control">
            <UserRound size={17} aria-hidden="true" />
            {user
              ? <span className="account-name">{user.profile.display_name || user.username}</span>
              : <Link to="/account">Đăng nhập</Link>}
            {user && <button className="button secondary compact logout-button" disabled={busy} onClick={async () => {
              setBusy(true)
              try { await logout() } catch { /* Auth provider shows the safe revocation state. */ }
              finally { setBusy(false); navigate('/', { replace: true }) }
            }}><LogOut size={15} />{busy ? 'Đang đăng xuất…' : 'Đăng xuất'}</button>}
          </div>
          <button className="button secondary menu-toggle" aria-label={open ? 'Đóng điều hướng' : 'Mở điều hướng'} aria-expanded={open} aria-controls="main-navigation" onClick={() => setOpen(!open)}>{open ? <X /> : <Menu />}</button>
        </div>
      </header>
      <div className="app-body">
        {open && <button className="nav-backdrop" aria-label="Đóng điều hướng" onClick={() => setOpen(false)} />}
        <aside className={'sidebar ' + (open ? 'is-open' : '')} id="main-navigation" aria-label="Điều hướng chính">
          <nav>{groups.map(group => <section className="nav-group" key={group.title}>
            <p className="nav-group-title">{group.title}</p>
            {group.items.map(item => { const Icon = item.icon; return <NavLink key={item.to} to={item.to} end={item.to === '/' || item.to === '/admin'} onClick={() => setOpen(false)} className={({ isActive }) => 'nav-link ' + (isActive ? 'active' : '')}><Icon size={18} aria-hidden="true" />{item.label}</NavLink> })}
          </section>)}</nav>
        </aside>
        <div className="workspace">
          {notice && <div className="notice" role="status">{notice}</div>}
          <main id="main-content" tabIndex={-1}>{children}</main>
          <footer><Link to="/privacy">Quyền riêng tư</Link></footer>
        </div>
      </div>
    </div>
  )
}
