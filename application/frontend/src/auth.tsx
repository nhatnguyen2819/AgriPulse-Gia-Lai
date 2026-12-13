import React, { createContext, useCallback, useContext, useEffect, useRef, useState } from 'react'
import { Navigate, useLocation } from 'react-router-dom'
import { api, ApiError, onSessionExpired, onSessionChanged, setSessionState, User } from './api/client'

const AuthContext = createContext<{
  user: User | null; notice: string
  login: (username: string, password: string) => Promise<User>
  logout: () => Promise<void>
  updateProfile: (payload: { display_name: string; phone: string; district: string }) => Promise<void>
  logoutAll: () => Promise<void>
  clearLocalSession: (message: string) => void
}>({
  user: null, notice: '', login: async () => { throw new Error('AUTH_PROVIDER_UNAVAILABLE') }, logout: async () => {},
  updateProfile: async () => {}, logoutAll: async () => {}, clearLocalSession: () => {},
})

export function AuthProvider({ children }: { children: React.ReactNode }) {
  const [user, setUser] = useState<User | null>(null)
  const [notice, setNotice] = useState('')
  const [checking,setChecking]=useState(true)
  const operation=useRef(0),currentUser=useRef(user),channel=useRef<BroadcastChannel|null>(null)
  const retry=useRef<ReturnType<typeof setTimeout>|null>(null)
  const inFlight=useRef<{epoch:number;promise:Promise<User|null>}|null>(null)
  currentUser.current=user
  const clear = useCallback((message: string) => {
    operation.current++
    setSessionState(null,null,true)
    setUser(null)
    currentUser.current=null
    setChecking(false)
    setNotice(message)
    if(retry.current)clearTimeout(retry.current)
  },[])

  const restore=useCallback(():Promise<User|null>=>{
    const epoch=operation.current
    if(inFlight.current?.epoch===epoch)return inFlight.current.promise
    const promise=(async()=>{
      try{
        const session=await api.getSession()
        if(epoch!==operation.current)return null
        setSessionState(session.user.id,session.csrf_token)
        if(JSON.stringify(currentUser.current)!==JSON.stringify(session.user))setUser(session.user)
        currentUser.current=session.user
        setChecking(false)
        if(retry.current)clearTimeout(retry.current)
        return session.user
      }catch(error){
        if(epoch!==operation.current)return null
        if(error instanceof ApiError&&error.status===401)clear(currentUser.current?'Phiên đăng nhập không còn hợp lệ.':'')
        else{
          if(retry.current)clearTimeout(retry.current)
          retry.current=setTimeout(()=>void restore(),5000)
        }
        return null
      }finally{if(inFlight.current?.epoch===epoch)inFlight.current=null}
    })()
    inFlight.current={epoch,promise}
    return promise
  },[clear])

  useEffect(()=>{
    void restore()
    const stop=onSessionExpired(()=>{clear('Phiên đăng nhập không còn hợp lệ.');channel.current?.postMessage('changed')})
    const resync=()=>{operation.current++;void restore()}
    const stopChanged=onSessionChanged(resync)
    if(typeof BroadcastChannel!=='undefined'){
      channel.current=new BroadcastChannel('agripulse-session')
      channel.current.onmessage=()=>{setChecking(true);setSessionState(null,null,true);resync()}
    }
    const focus=()=>{if(document.visibilityState==='visible')void restore()}
    window.addEventListener('focus',focus);document.addEventListener('visibilitychange',focus)
    const poll=setInterval(focus,60000)
    return()=>{operation.current++;stop();stopChanged();channel.current?.close();channel.current=null;clearInterval(poll);if(retry.current)clearTimeout(retry.current);window.removeEventListener('focus',focus);document.removeEventListener('visibilitychange',focus)}
  },[restore,clear])

  const login = async (username: string, password: string): Promise<User> => {
    operation.current++;setSessionState(null,null,true)
    await api.login(username,password)
    const profile=await restore()
    if(!profile)throw new Error('SESSION_CHECK_PENDING')
    setNotice('');channel.current?.postMessage('changed')
    return profile
  }

  const logout = async () => {
    try {
      await api.logout()
      clear('Đã đăng xuất phiên hiện tại.')
      channel.current?.postMessage('changed')
    } catch (error) {
      setNotice('Chưa đăng xuất được. Vui lòng thử lại.')
      throw error
    }
  }

  const updateProfile = async (payload: { display_name: string; phone: string; district: string }) => {
    const updated = await api.updateProfile(payload)
    setUser(updated)
  }

  const logoutAll = async () => {
    try {
      await api.logoutAll()
      clear('Đã thu hồi tất cả phiên đăng nhập.')
      channel.current?.postMessage('changed')
    } catch (error) {
      setNotice('Chưa thu hồi được các phiên. Vui lòng thử lại.')
      throw error
    }
  }

  return <AuthContext.Provider value={{ user, notice, login, logout, updateProfile, logoutAll, clearLocalSession: message=>{clear(message);channel.current?.postMessage('changed')} }}>{checking?<div className="panel" role="status">Đang kiểm tra phiên…</div>:children}</AuthContext.Provider>
}

export const useAuth = () => useContext(AuthContext)

export function ProtectedRoute({ children, admin = false }: { children: React.ReactNode; admin?: boolean }) {
  const { user } = useAuth()
  const location = useLocation()
  if (!user) return <Navigate to="/account" replace state={{ from: location.pathname }} />
  if (admin && user.role !== 'ADMIN') return <section className="panel" role="alert"><h1>Không có quyền truy cập</h1><p>Khu vực này chỉ dành cho quản trị viên.</p></section>
  return <>{children}</>
}
