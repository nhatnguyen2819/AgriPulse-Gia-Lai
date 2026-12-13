import React, { useEffect, useMemo, useState } from 'react'
import { ResponsiveContainer, LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, Legend } from 'recharts'
import { api, AdminOverview } from '../api/client'

const number=(value:unknown)=>typeof value==='number'&&Number.isFinite(value)?value.toLocaleString('vi-VN',{maximumFractionDigits:2}):'—'
const date=(value:string|null|undefined)=>value&&!Number.isNaN(Date.parse(value))?new Date(value).toLocaleString('vi-VN',{timeZone:'Asia/Ho_Chi_Minh'}):'Chưa xác định'
const series=[{key:'accounts',name:'Đăng ký mới',color:'#087451'},{key:'analyses',name:'Kết quả phân tích đã lưu',color:'#3b82a0'},{key:'diary',name:'Nhật ký mới',color:'#8b9938'},{key:'feedback',name:'Phản hồi mới',color:'#b47b36'}]

export default function AdminOverviewPage(){
  const [period,setPeriod]=useState('30d')
  const dataMode=(import.meta as ImportMeta & {env:{DEV:boolean}}).env.DEV?'all':'production'
  const [data,setData]=useState<AdminOverview|null>(null),[error,setError]=useState('')
  useEffect(()=>{
    const c=new AbortController();setData(null);setError('')
    let pending=false
    const refresh=()=>{if(pending||document.hidden)return;pending=true
      api.getAdminOverview(c.signal,period,'rainfed',dataMode).then(result=>{if(!c.signal.aborted){setData(result);setError('')}}).catch(()=>{if(!c.signal.aborted){setData(null);setError('Chưa xác định trạng thái. Không thể cập nhật Tổng quan.')}}).finally(()=>{pending=false})}
    refresh();const timer=window.setInterval(refresh,60000)
    return()=>{c.abort();window.clearInterval(timer)}
  },[period,dataMode])
  const trend=useMemo(()=>{
    if(!data)return []
    const sources=[data.accounts?.trend,data.activity?.trend,data.diary?.trend,data.feedback?.trend]
    if(sources.every(rows=>rows==null))return []
    const maps=sources.map(rows=>new Map((rows||[]).map(row=>[row.key,row.value])))
    const keys=[...new Set(sources.flatMap(rows=>(rows||[]).map(row=>row.key).filter((key):key is string=>!!key)))].sort()
    const day=(value:string)=>new Intl.DateTimeFormat('en-CA',{timeZone:'Asia/Ho_Chi_Minh',year:'numeric',month:'2-digit',day:'2-digit'}).format(new Date(value))
    const start=data.period.start?day(data.period.start):keys[0]
    if(!start)return []
    const end=day(data.period.end),cursor=new Date(start.length===7?`${start}-01T12:00:00Z`:`${start}T12:00:00Z`),rows:Record<string,unknown>[]=[]
    while(cursor.toISOString().slice(0,data.period.bucket==='day'?10:7)<=end.slice(0,data.period.bucket==='day'?10:7)){
      const key=cursor.toISOString().slice(0,data.period.bucket==='day'?10:7)
      rows.push({date:key,...Object.fromEntries(series.map((s,i)=>[s.key,sources[i]?maps[i].get(key)||0:null]))})
      if(data.period.bucket==='day')cursor.setUTCDate(cursor.getUTCDate()+1);else cursor.setUTCMonth(cursor.getUTCMonth()+1)
    }
    return rows
  },[data])
  const metrics=(items:[string,unknown][])=>items.map(([label,value])=><div key={label}><dt>{label}</dt><dd>{number(value)}</dd></div>)
  return <div className="page-stack admin-dashboard">
    <header className="page-heading"><div><h1>Tổng quan</h1>{data&&<p>Cập nhật lúc {date(data.checked_at)}</p>}</div><div className="form-row"><label>Thời gian thống kê<select aria-label="Thời gian thống kê" value={period} onChange={e=>setPeriod(e.target.value)}><option value="today">Hôm nay</option><option value="7d">7 ngày</option><option value="30d">30 ngày</option><option value="all">Toàn bộ thời gian</option></select></label></div></header>
    {error?<p className="notice error" role="alert">{error}</p>:!data?<p className="panel" role="status">Đang tải số liệu…</p>:<>
      <section className="stat-grid" aria-label="Chỉ số tổng quan">{[
        {label:'Tổng tài khoản',value:data.accounts?.total,detail:data.accounts?`${number(data.accounts.total-data.accounts.test)} tài khoản sử dụng · ${number(data.accounts.test)} kiểm thử`:null},
        {label:'Kết quả phân tích đã lưu',value:data.activity?.saved_analyses,detail:'Trong khoảng thời gian đã chọn'},
        {label:'Nhật ký canh tác mới',value:data.diary?.total,detail:'Trong khoảng thời gian đã chọn'},
        {label:'Vụ trồng được ghi nhận',value:data.diary?.seasons,detail:'Có nhật ký trong kỳ'},
        {label:'Người đóng góp nghiên cứu',value:data.contribution?.contributors,detail:dataMode==='all'?'Gồm đồng ý giả lập của dữ liệu QA':'Đã đồng ý sử dụng dữ liệu trong kỳ'},
        {label:'Phản hồi chưa xử lý',value:data.feedback?.pending_all,detail:'Trong khoảng thời gian đã chọn'},
      ].map(row=><article className="panel stat-card" key={row.label}><div><span>{row.label}</span></div><strong>{number(row.value)}</strong>{row.detail&&<small>{row.detail}</small>}</article>)}</section>
      <section className="panel page-stack"><h2>Hoạt động website</h2><dl className="admin-metrics">{metrics([['Tài khoản đăng ký mới',data.accounts?.new],['Đang kích hoạt',data.accounts?.active_all],['Bị khóa',data.accounts?.locked_all],['Người đăng nhập trong kỳ',data.accounts?.login_users]])}</dl>
        {trend.length?<figure className="admin-chart"><figcaption className="sr-only">Xu hướng đăng ký, kết quả phân tích đã lưu, nhật ký và phản hồi theo thời gian</figcaption><ResponsiveContainer width="100%" height={280}><LineChart data={trend} margin={{top:10,right:15,left:0,bottom:5}} accessibilityLayer><CartesianGrid strokeDasharray="3 3"/><XAxis dataKey="date" tick={{fontSize:11}} minTickGap={25}/><YAxis allowDecimals={false} width={42} tick={{fontSize:11}}/><Tooltip formatter={(value:number)=>number(value)}/><Legend/>{series.map(row=><Line key={row.key} type="linear" dataKey={row.key} name={row.name} stroke={row.color} strokeWidth={2} dot={false} connectNulls={false} isAnimationActive={false}/>)}</LineChart></ResponsiveContainer></figure>:<p className="admin-empty">Chưa có dữ liệu xu hướng.</p>}
      </section>
      <section className="admin-dashboard-grid"><article className="panel page-stack"><h2>Tình trạng hoạt động</h2><dl className="details">{data.system.map(row=><div key={row.key}><dt>{row.label}{row.updated_at&&<small className="admin-source-time">{date(row.updated_at)}</small>}</dt><dd><span className={`admin-health ${row.state.toLowerCase()}`}>{row.status}</span></dd></div>)}</dl></article><article className="panel page-stack"><h2>Vấn đề cần chú ý</h2><p>{(['critical','warning','action'] as const).map((level,i)=><span key={level}>{i>0?' · ':''}{['Nghiêm trọng','Cảnh báo','Cần xử lý'][i]}: {data.issues.filter(row=>row.severity===level).length}</span>)}</p>{data.issues.length?<ul className="admin-issues">{data.issues.map(row=><li key={row.key}>{row.message}<small className="admin-source-time">{row.kind==='technical'?'Sự cố kỹ thuật':'Công việc quản trị'} · Đang tồn tại · {row.count} lần{row.first_seen&&<> · Phát hiện {date(row.first_seen)}</>} · Gần nhất {date(row.last_seen)}</small></li>)}</ul>:<p>{data.sources_checked?'Hệ thống hoạt động bình thường':'Chưa xác định trạng thái'}</p>}{!data.sources_checked&&data.issues.length>0&&<p className="muted">Một số nguồn chưa được kiểm tra đầy đủ.</p>}</article></section>
    </>}
  </div>
}
