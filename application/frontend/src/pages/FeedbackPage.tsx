import React,{useCallback,useEffect,useMemo,useRef,useState} from 'react'
import {api,ApiError,FeedbackRecord} from '../api/client'
import {useAuth} from '../auth'
import {useLocation,useSearchParams} from 'react-router-dom'
const statuses={NEW:'Chưa xử lý',REVIEWING:'Đang xử lý',RESOLVED:'Đã xử lý'}
const categories={BUG:'Báo lỗi',SUGGESTION:'Góp ý',SUPPORT:'Yêu cầu hỗ trợ',OTHER:'Khác'}
function useFeedbackDraft(name:string,initial=''){
 const {user}=useAuth(),key=`agripulse-feedback-draft:${user?.id||'guest'}:${name}`
 const read=()=>{try{return sessionStorage.getItem(key)??initial}catch{return initial}}
 const [stored,setStored]=useState(()=>({key,value:read()}))
 const value=stored.key===key?stored.value:read()
 const set=(next:string)=>{setStored({key,value:next});try{if(next===initial)sessionStorage.removeItem(key);else sessionStorage.setItem(key,next)}catch{}}
 const clear=()=>set(initial)
 return [value,set,clear] as const
}
function FeedbackBox({row,admin,onSave,onDelete}:{row:FeedbackRecord;admin:boolean;onSave:(r:FeedbackRecord)=>void;onDelete:()=>void}){
 const [reply,setReply,clearReply]=useFeedbackDraft('reply:'+row.id),[status,setStatus]=useState(row.status),[busy,setBusy]=useState(false),[error,setError]=useState('')
 const guard=useRef(false)
 useEffect(()=>setStatus(row.status),[row.status])
 const send=async(e:React.FormEvent)=>{e.preventDefault();if(guard.current)return;guard.current=true;setBusy(true);setError('')
 try{const r=admin?await api.updateAdminFeedback(row.id,row.version,status,reply):await api.supplementFeedback(row.id,row.version,reply);onSave({...row,...r});clearReply()}
 catch{setError('Không thể lưu thay đổi. Vui lòng tải lại phản hồi.')}finally{guard.current=false;setBusy(false)}}
 const remove=async()=>{if(guard.current||!window.confirm('Xóa phản hồi này khỏi hộp thư?'))return;guard.current=true;setBusy(true);setError('')
 try{await api.deleteFeedback(row.id,row.version);onDelete()}catch{setError('Không thể xóa phản hồi. Vui lòng thử lại.')}finally{guard.current=false;setBusy(false)}}
 return <article id={'feedback-'+row.id} className="panel page-stack feedback-box">
  <header className="section-heading"><div><strong>{row.sender_name||'Phản hồi của bạn'}</strong><small>{new Date(row.created_at).toLocaleString('vi-VN')}</small></div><span className="badge">{statuses[row.status]}</span></header>
  <small>{categories[row.category as keyof typeof categories]||'Khác'}</small><p>{row.message}</p>
  <div className="feedback-history">{!row.messages?.length&&row.admin_response&&<article><strong>Quản trị viên</strong><p>{row.admin_response}</p></article>}{row.messages?.map((m,i)=><article key={i}><div><strong>{m.role==='ADMIN'?'Quản trị viên':'Người gửi'}</strong><time>{new Date(m.created_at).toLocaleString('vi-VN')}</time></div>{m.message&&<p>{m.message}</p>}{m.status&&<small>{statuses[m.status as keyof typeof statuses]}</small>}</article>)}</div>
  {error&&<p className="notice error" role="alert">{error}</p>}
  <form className="form-stack" onSubmit={send}><label>{admin?'Câu trả lời':'Nội dung bổ sung'}<textarea aria-label={admin?'Câu trả lời cho '+(row.sender_name||row.title||'người gửi'):'Nội dung bổ sung'} value={reply} onChange={e=>setReply(e.target.value)} maxLength={2000} rows={3} required={!admin}/></label><div className="feedback-actions">{admin&&<><button type="button" className="button secondary" disabled={busy} onClick={remove}>Xóa</button><label>Trạng thái<select value={status} onChange={e=>setStatus(e.target.value as FeedbackRecord['status'])}><option value="NEW">Chưa xử lý</option><option value="REVIEWING">Đang xử lý</option><option value="RESOLVED">Đã xử lý</option></select></label></>}<button className="button" disabled={busy||(!reply.trim()&&(!admin||status===row.status))}>{busy?'Đang lưu…':admin?'Gửi trả lời':'Gửi bổ sung'}</button>{reply&&<button type="button" className="button secondary" onClick={clearReply}>Hủy bản nháp</button>}</div></form>
 </article>
}
export default function FeedbackPage(){
 const {user}=useAuth(),admin=user?.role==='ADMIN'
 const [params,setParams]=useSearchParams(),location=useLocation(),targetId=params.get('id')
 const [rows,setRows]=useState<FeedbackRecord[]>([]),[page,setPage]=useState(1),[total,setTotal]=useState(0)
 const [filter,setFilter]=useState(''),[search,setSearch]=useState(''),[query,setQuery]=useState(''),[error,setError]=useState(''),[loading,setLoading]=useState(false)
 const [category,setCategory,clearCategory]=useFeedbackDraft('category','OTHER'),[message,setMessage,clearMessage]=useFeedbackDraft('new'),[busy,setBusy]=useState(false)
 const size=admin?10:20,pages=Math.max(1,Math.ceil(total/size)),generation=useRef(0)
 const [updates,setUpdates]=useState<Record<string,FeedbackRecord>>({}),[unavailable,setUnavailable]=useState<Set<string>>(new Set())
 const controllers=useRef(new Map<string,AbortController>()),sequences=useRef(new Map<string,number>()),serial=useRef(0),focus=useRef<string|null>(null)
 const currentRows=useRef<FeedbackRecord[]>([])
 const refreshDetail=useCallback(async(id:string,shouldFocus=false)=>{
  controllers.current.get(id)?.abort();const c=new AbortController(),seq=++serial.current;controllers.current.set(id,c);sequences.current.set(id,seq)
  await Promise.resolve()
  try{
   const r=await (admin?api.adminFeedbackDetail(id,c.signal):api.feedbackDetail(id,c.signal))
   if(c.signal.aborted||sequences.current.get(id)!==seq)return
   if(shouldFocus)focus.current=id
   setUpdates(previous=>({...previous,[id]:previous[id]&&previous[id].version>r.version?previous[id]:r}))
   setUnavailable(previous=>{const next=new Set(previous);next.delete(id);return next})
   setError('')
  }catch(e){if(c.signal.aborted||sequences.current.get(id)!==seq)return
   if(e instanceof ApiError&&[403,404].includes(e.status)){
    setUnavailable(previous=>new Set(previous).add(id));setError('Phản hồi đã bị xóa hoặc bạn không còn quyền truy cập.')
   }else setError('Chưa tải được nội dung trao đổi mới. Vui lòng thử lại.')
  }finally{if(controllers.current.get(id)===c)controllers.current.delete(id)}
 },[admin,user?.id])
 const visibleRows=useMemo(()=>{
  let result=rows.filter(r=>!unavailable.has(r.id)).map(r=>updates[r.id]&&updates[r.id].version>=r.version?updates[r.id]:r)
  const target=targetId&&!unavailable.has(targetId)?updates[targetId]:null
  if(target&&!result.some(r=>r.id===target.id))result=[target,...result.slice(0,size-1)]
  return result
 },[rows,updates,unavailable,targetId,size])
 currentRows.current=visibleRows
 useEffect(()=>{const id=focus.current;if(!id)return;const box=document.getElementById('feedback-'+id);if(!box)return;focus.current=null;box.scrollIntoView({block:'center',behavior:'smooth'});box.classList.remove('feedback-highlight');void box.offsetWidth;box.classList.add('feedback-highlight');window.setTimeout(()=>box.classList.remove('feedback-highlight'),3000)},[updates,rows])
 useEffect(()=>{setUpdates({});setUnavailable(new Set());return()=>{controllers.current.forEach(c=>c.abort());controllers.current.clear()}},[user?.id,admin])
 useEffect(()=>{
  if(!targetId)return
  void refreshDetail(targetId,true)
  return()=>{controllers.current.get(targetId)?.abort();if(focus.current===targetId)focus.current=null}
 },[targetId,location.key,refreshDetail])
 useEffect(()=>{
  const sync=(event:Event)=>{const ids=(event as CustomEvent<{ids:string[]}>).detail?.ids||[];for(const id of new Set(ids)){if(id===targetId||currentRows.current.some(r=>r.id===id))void refreshDetail(id)}}
  window.addEventListener('feedback-notifications',sync);return()=>window.removeEventListener('feedback-notifications',sync)
 },[targetId,refreshDetail])
 const leaveTarget=()=>{if(targetId)setParams({}, {replace:true})}
 const load=async()=>{const id=++generation.current;setLoading(true);setError('');try{const r=admin?await api.feedbackInbox(page,filter,query):await api.getFeedbacks(page);if(id===generation.current){setRows(r.data);setTotal(r.total)}}catch{if(id===generation.current)setError('Chưa tải được phản hồi.')}finally{if(id===generation.current)setLoading(false)}}
 useEffect(()=>{void load();return()=>{generation.current++}},[page,filter,query,admin])
 const changed=(r:FeedbackRecord)=>{setUpdates(previous=>({...previous,[r.id]:previous[r.id]&&previous[r.id].version>r.version?previous[r.id]:r}));setRows(previous=>previous.map(x=>x.id===r.id?r:x));window.dispatchEvent(new Event('feedback-updated'))}
 const pageButtons=Array.from({length:Math.min(5,pages)},(_,i)=>Math.max(1,Math.min(page-2,pages-4))+i)
 return <div className="page-stack feedback-inbox"><header className="page-heading"><h1>{admin?'Hộp thư hỗ trợ':'Phản hồi của tôi'}</h1></header>
 {error&&<p className="notice error" role="alert">{error}</p>}
 {admin?<form className="panel feedback-actions" onSubmit={e=>{e.preventDefault();leaveTarget();setPage(1);setQuery(search)}}><label>Tìm kiếm<input value={search} onChange={e=>setSearch(e.target.value)} maxLength={160}/></label><label>Trạng thái<select value={filter} onChange={e=>{leaveTarget();setFilter(e.target.value);setPage(1)}}><option value="">Tất cả</option>{Object.entries(statuses).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label><button className="button">Tìm kiếm</button></form>:<form className="panel form-stack" onSubmit={async e=>{e.preventDefault();if(busy)return;setBusy(true);try{await api.createFeedback(message,undefined,category);clearMessage();clearCategory();await load()}catch{setError('Không thể gửi phản hồi.')}finally{setBusy(false)}}}><label>Phân loại<select value={category} onChange={e=>setCategory(e.target.value)}>{Object.entries(categories).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label><label>Nội dung<textarea value={message} onChange={e=>setMessage(e.target.value)} maxLength={4000} required rows={4}/></label><div><button className="button" disabled={busy||!message.trim()}>Gửi phản hồi</button>{(message||category!=='OTHER')&&<button type="button" className="button secondary" onClick={()=>{clearMessage();clearCategory()}}>Hủy bản nháp</button>}</div></form>}
 <p>{total.toLocaleString('vi-VN')} phản hồi</p>
 {loading&&<p role="status">Đang tải…</p>}
 {visibleRows.map(row=><FeedbackBox key={row.id} row={row} admin={admin} onSave={changed} onDelete={()=>{setUnavailable(previous=>new Set(previous).add(row.id));if(targetId===row.id)leaveTarget();window.dispatchEvent(new Event('feedback-updated'));if(rows.length===1&&page>1)setPage(page-1);else void load()}}/>)}
 {!loading&&!visibleRows.length&&<p className="panel">Chưa có phản hồi.</p>}
 <nav className="feedback-pagination" aria-label="Phân trang phản hồi"><button aria-label="Trang đầu" disabled={page===1||loading} onClick={()=>{leaveTarget();setPage(1)}}>«</button><button aria-label="Trang trước" disabled={page===1||loading} onClick={()=>{leaveTarget();setPage(page-1)}}>‹</button>{pageButtons.map(n=><button key={n} aria-current={n===page?'page':undefined} disabled={loading} onClick={()=>{leaveTarget();setPage(n)}}>{n}</button>)}<button aria-label="Trang sau" disabled={page>=pages||loading} onClick={()=>{leaveTarget();setPage(page+1)}}>›</button><button aria-label="Trang cuối" disabled={page>=pages||loading} onClick={()=>{leaveTarget();setPage(pages)}}>»</button></nav>
 </div>
}
