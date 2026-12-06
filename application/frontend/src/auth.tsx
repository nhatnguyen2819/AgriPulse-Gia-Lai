import React, { createContext, useContext, useEffect, useState } from 'react'
import { Navigate, useLocation } from 'react-router-dom'
import { api, onSessionExpired, setSessionToken, User } from './api/client'

const AuthContext = createContext<{
  user: User | null; notice: string
  login: (username: string, password: string, admin: boolean) => Promise<void>
  logout: () => Promise<void>
}>({ user: null, notice: '', login: async () => {}, logout: async () => {} })

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null)
  const [notice, setNotice] = useState('')
  const [expiresAt, setExpiresAt] = useState(0)
  const clear = (message: string) => {
    setSessionToken(null)
    setUser(null)
    setExpiresAt(0)
    setNotice(message)
  }

  useEffect(() => onSessionExpired(() => {
    setUser(null)
    setExpiresAt(0)
    setNotice('Phiên đã hết hạn hoặc không còn hợp lệ. Vui lòng đăng nhập lại.')
  }), [])

  useEffect(() => {
    if (!expiresAt) return
    const timer = window.setTimeout(() => clear('Phiên đã hết hạn. Vui lòng đăng nhập lại.'), Math.max(0, expiresAt - Date.now()))
    return () => window.clearTimeout(timer)
  }, [expiresAt])

  const login = async (username: string, password: string, admin: boolean) => {
    const result = await api.login(username, password, admin)
    setSessionToken(result.access_token)
    try {
      const profile = await api.getMe()
      setUser(profile)
      setNotice('')
      setExpiresAt(Date.now() + result.expires_in_sec * 1000)
    } catch (error) { clear('Không thể xác minh phiên đăng nhập.'); throw error }
  }

  const logout = async () => {
    try {
      await api.logout()
      clear('Đã đăng xuất phiên hiện tại.')
    } catch (error) {
      clear('Đã xóa phiên trên trình duyệt; chưa xác nhận thu hồi trên máy chủ. Vui lòng đăng nhập lại để quản lý phiên.')
      throw error
    }
  }

  return <AuthContext.Provider value={{ user, notice, login, logout }}>{children}</AuthContext.Provider>
}

export const useAuth = () => useContext(AuthContext)

export function ProtectedRoute({ children, admin = false }: { children: React.ReactNode; admin?: boolean }) {
  const { user } = useAuth()
  const location = useLocation()
  if (!user) return <Navigate to="/account" replace state={{ from: location.pathname }} />
  if (admin && user.role !== 'ADMIN') return <section className="panel" role="alert"><h1>Không có quyền truy cập</h1><p>Khu vực này chỉ dành cho ADMIN. Quyền vẫn được kiểm tra tại Backend.</p></section>
  return <>{children}</>
}
