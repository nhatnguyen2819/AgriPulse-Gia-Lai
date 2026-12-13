import React,{useEffect,useRef,useState} from 'react'
import {api,AdminUser} from '../api/client'
import {useAuth} from '../auth'

export default function AdminUsersPage(){
 const {user}=useAuth()
 const [rows,setRows]=useState<AdminUser[]>([]),[total,setTotal]=useState(0),[page,setPage]=useState(1)
 const [search,setSearch]=useState(''),[query,setQuery]=useState(''),[role,setRole]=useState(''),[active,setActive]=useState('')
 const [loading,setLoading]=useState(true),[busy,setBusy]=useState(''),[error,setError]=useState(''),[notice,setNotice]=useState(''),[refresh,setRefresh]=useState(0)
 const lock=useRef(false),pages=Math.max(1,Math.ceil(total/10))
 useEffect(()=>{const c=new AbortController();setLoading(true);setError('')
  api.getAdminUsers(page,c.signal,query,role,active).then(r=>{if(c.signal.aborted)return;const last=Math.max(1,Math.ceil(r.total/10));if(page>last){setPage(last);return}setRows(r.data);setTotal(r.total)}).catch(()=>{if(!c.signal.aborted){setRows([]);setError('Chưa tải được danh sách tài khoản. Vui lòng thử lại.')}}).finally(()=>{if(!c.signal.aborted)setLoading(false)})
  return()=>c.abort()
 },[page,query,role,active,refresh])
 const toggle=async(row:AdminUser)=>{
  if(lock.current||row.active&&(row.id===user?.id||row.can_lock===false))return
  if(!window.confirm(`${row.active?'Khóa':'Mở khóa'} tài khoản ${row.username}?`))return
  lock.current=true;setBusy(row.id);setNotice('');setError('')
  try{await api.setUserActive(row.id,!row.active);setNotice(`Đã ${row.active?'khóa':'mở khóa'} tài khoản ${row.username}.`);setRefresh(n=>n+1)}catch{setError('Không thể cập nhật tài khoản. Tài khoản có thể đã thay đổi hoặc đang được bảo vệ.')}finally{lock.current=false;setBusy('')}
 }
 const buttons=Array.from({length:Math.min(5,pages)},(_,i)=>Math.max(1,Math.min(page-2,pages-4))+i)
 return <div className="page-stack admin-users-page"><header className="page-heading"><h1>Quản lý tài khoản</h1></header>
  <form className="panel feedback-actions" onSubmit={e=>{e.preventDefault();setPage(1);setQuery(search.trim())}}>
   <label>Tên tài khoản<input value={search} onChange={e=>setSearch(e.target.value)} maxLength={64}/></label>
   <label>Vai trò<select aria-label="Vai trò" value={role} onChange={e=>{setPage(1);setRole(e.target.value)}}><option value="">Tất cả</option><option value="USER">USER</option><option value="ADMIN">ADMIN</option></select></label>
   <label>Trạng thái<select aria-label="Trạng thái" value={active} onChange={e=>{setPage(1);setActive(e.target.value)}}><option value="">Tất cả</option><option value="true">Hoạt động</option><option value="false">Đã khóa</option></select></label>
   <button className="button" disabled={loading}>Tìm kiếm</button>
  </form>
  {error&&<p className="notice error" role="alert">{error}</p>}{notice&&<p className="notice" role="status">{notice}</p>}
  <section className="panel page-stack"><p>{total.toLocaleString('vi-VN')} tài khoản</p>{loading?<p role="status">Đang tải tài khoản…</p>:<div className="table-scroll"><table><caption className="sr-only">Danh sách tài khoản</caption><thead><tr><th>Tên tài khoản</th><th>Vai trò</th><th>Ngày đăng ký</th><th>Trạng thái</th><th>Thao tác</th></tr></thead><tbody>{rows.map(row=><tr key={row.id} data-user-id={row.id}><td>{row.username}</td><td>{row.role}</td><td>{new Date(row.created_at).toLocaleDateString('vi-VN',{timeZone:'Asia/Ho_Chi_Minh'})}</td><td>{row.active?'Hoạt động':'Đã khóa'}</td><td><button className="button secondary compact" disabled={!!busy||row.active&&(row.id===user?.id||row.can_lock===false)} title={row.active&&(row.id===user?.id||row.can_lock===false)?'Tài khoản quản trị đang được bảo vệ':undefined} onClick={()=>void toggle(row)}>{busy===row.id?'Đang lưu…':row.active?'Khóa':'Mở khóa'}</button></td></tr>)}</tbody></table>{!rows.length&&<p>Không có tài khoản phù hợp.</p>}</div>}
  </section>
  <nav className="feedback-pagination" aria-label="Phân trang tài khoản"><button aria-label="Trang đầu" disabled={page===1||loading} onClick={()=>setPage(1)}>«</button><button aria-label="Trang trước" disabled={page===1||loading} onClick={()=>setPage(page-1)}>‹</button>{buttons.map(n=><button key={n} aria-current={page===n?'page':undefined} disabled={loading} onClick={()=>setPage(n)}>{n}</button>)}<button aria-label="Trang sau" disabled={page>=pages||loading} onClick={()=>setPage(page+1)}>›</button><button aria-label="Trang cuối" disabled={page>=pages||loading} onClick={()=>setPage(pages)}>»</button></nav>
 </div>
}
