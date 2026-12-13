import React, { useEffect, useMemo, useRef, useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { toLunar } from '@nhatnguyet/am-lich'
import { LocationSearch, SelectedPosition, localPosition, useSelectedPosition, useCultivationPosition, confirmCultivationPosition } from '../components/LocationSearch'
import { api, request, Summary, NearbySite, findNearbyReferences, hasSeasonalCalendar, ApiError } from '../api/client'
import { useAuth } from '../auth'

const stages: Record<string,string> = { PREPARATION: 'Chuẩn bị đất', SOWING: 'Gieo trồng', GROWTH: 'Sinh trưởng', FLOWERING: 'Ra hoa, tạo quả hoặc hạt', CARE: 'Chăm sóc', HARVEST: 'Thu hoạch' }
const conditions: Record<string,string> = { GOOD: 'Phát triển tốt', NORMAL: 'Bình thường', POOR: 'Phát triển kém', PESTS: 'Có dấu hiệu sâu bệnh', WEATHER: 'Bị ảnh hưởng bởi thời tiết', OTHER: 'Tình trạng khác' }
const cares: Record<string,string> = { WATERING: 'Tưới nước', FERTILIZING: 'Bón phân', WEEDING: 'Làm cỏ', SOIL_CARE: 'Chăm sóc đất', OTHER: 'Khác' }
const basis: Record<string,string> = { fresh: 'Tươi', dry: 'Khô', unknown: 'Chưa xác định' }
const iso = (d: Date) => d.toISOString().slice(0,10)
const dateAt = (y:number,m:number,d=1) => new Date(Date.UTC(y,m,d))
const todayVN = () => new Intl.DateTimeFormat('en-CA', { timeZone:'Asia/Ho_Chi_Minh', year:'numeric', month:'2-digit', day:'2-digit' }).format(new Date())
const dateLabel = (d:string) => new Date(d+'T12:00:00Z').toLocaleDateString('vi-VN',{timeZone:'UTC',weekday:'long',day:'numeric',month:'long',year:'numeric'})
const lunarCache = new Map<string, ReturnType<typeof toLunar>>()
function lunar(d:string) {
  if (!lunarCache.has(d)) { if (lunarCache.size>1500) lunarCache.clear(); lunarCache.set(d,toLunar(d,{country:'VN',lang:'vi'})) }
  return lunarCache.get(d)!
}
type Row = Record<string,any>
const seasonalMessages = {
  unselected:'Chọn địa phương để xem mùa vụ đề xuất.',
  loading:'Đang tải mùa vụ…',
  excluded:'Vị trí này không phù hợp canh tác. Hãy chọn địa điểm khác trên bản đồ.',
  outside:'Vị trí nằm ngoài phạm vi nghiên cứu, chưa có dữ liệu mùa vụ.',
  missing:'Chưa có dữ liệu mùa vụ phù hợp tại khu vực này',
  unsuitable:'Chưa có mùa vụ phù hợp với điều kiện nước đã chọn trong phạm vi 10 km.',
  'api-error':'Chưa tải được dữ liệu mùa vụ. Vui lòng thử lại sau.',
  confirm:'',
  ready:'Không có mùa vụ phù hợp cho tháng đang chọn.'
}
async function seasonalCalendar(source:Row,water:string,signal:AbortSignal):Promise<Row> {
  const data=await request<Row>(`/calendar/${source.grid_id}?water_regime=${water}`,{signal})
  return {...source,calendar:data.rows}
}
const blank = (d:string,position:SelectedPosition|null,water:string,crop:string) => ({ request_id:crypto.randomUUID(), season_id:'', season_name:'', recorded_date:d, crop_code:crop, variety:'', latitude:position?.lat??null, longitude:position?.lon??null, location_name:position?.label||'', water_regime:water, stage:'CARE', condition:'NORMAL', care_actions:[] as string[], pest_signs:'', notes:'', harvest_area_m2:'', production_kg:'', mass_basis:'unknown', moisture_pct:'', harvest_notes:'', harvest_round:'', research_consent:false })

export default function CalendarPage() {
  const { user }=useAuth(),navigate=useNavigate()
  const today=todayVN(), [selected,setSelected]=useState(today)
  const [viewDate,setViewDate]=useState(today.slice(0,7)),[mode,setMode]=useState<'month'|'year'>('month')
  const year=Number(viewDate.slice(0,4)),month=Number(viewDate.slice(5,7))-1
  const [position,setPosition]=useSelectedPosition()
  const confirmedPosition=useCultivationPosition()
  const diaryPosition=confirmedPosition?.lat===position?.lat&&confirmedPosition?.lon===position?.lon?confirmedPosition:null
  const [seasonStatus,setSeasonStatus]=useState<keyof typeof seasonalMessages>('unselected')
  const [water,setWater]=useState('rainfed'),[summary,setSummary]=useState<Summary|null>(null)
  const [analysis,setAnalysis]=useState<Row|null>(null),[weather,setWeather]=useState<Row|null>(null)
  const [reference,setReference]=useState<{site:NearbySite;analysis:Row}|null>(null),[referenceConfirmed,setReferenceConfirmed]=useState(false)
  const seasonRequest=useRef<AbortController|null>(null)
  const confirmedSource=useRef<{lat:number;lon:number;grid:string}|null>(null)
  const [logs,setLogs]=useState<Row[]>([]),[seasons,setSeasons]=useState<Row[]>([])
  const [error,setError]=useState(''),[busy,setBusy]=useState(false),[saving,setSaving]=useState(false),[refresh,setRefresh]=useState(0)
  const [form,setForm]=useState<Row|null>(null),[editing,setEditing]=useState<Row|null>(null),[deleting,setDeleting]=useState(false)
  const range=useMemo(()=>{
    if(mode==='year') return {start:`${year}-01-01`,end:`${year}-12-31`}
    const start=dateAt(year,month);start.setUTCDate(1-(start.getUTCDay()+6)%7)
    return {start:iso(start),end:iso(new Date(start.getTime()+41*86400000))}
  },[year,month,mode])
  useEffect(()=>{ const c=new AbortController();api.getSummary(c.signal).then(setSummary).catch(()=>{});return()=>c.abort() },[])
  useEffect(()=>{setForm(null);setEditing(null);confirmedSource.current=null},[user?.id])
  useEffect(()=>{setSelected(d=>d.slice(0,7)===viewDate?d:`${viewDate}-01`)},[viewDate])
  useEffect(()=>{
    const c=new AbortController();setAnalysis(null);setReference(null);setReferenceConfirmed(false);setBusy(false)
    seasonRequest.current=c
    if(!position){setSeasonStatus('unselected');return()=>c.abort()}
    setSeasonStatus('loading')
    setBusy(true);setError('')
    const load=async()=>{
      // An outside-study response must not trigger a search in a different region.
      let actual:Row
      try{actual=await request<Row>('/recommendations',{method:'POST',signal:c.signal,body:JSON.stringify({lat:position.lat,lon:position.lon,crop_code:'all',water_regime:water})})}
      catch(error){
        if(!(error instanceof ApiError)||![404,422].includes(error.status))throw error
        const scope=await localPosition(position.lat,position.lon)
        if(c.signal.aborted)throw error
        if(!scope.in_study_area)throw new Error('OUTSIDE_STUDY_AREA')
        actual={}
      }
      if(actual.dss_decision_status==='RECOMMENDED_WITH_EVIDENCE')actual=await seasonalCalendar(actual,water,c.signal)
      if(hasSeasonalCalendar(actual)){if(!c.signal.aborted){setAnalysis(actual);setSeasonStatus('ready')}return}
      const missing=/UNDETERMINED|MISSING|UNKNOWN/.test(actual.dss_exclusion_status||'')
      const excluded=/VERIFIED_WATER_BODY|BUILTUP|STEEP_SLOPE/.test(actual.dss_exclusion_status||'')||(!missing&&['EXCLUDED_NO_CROPPING_DATA_OR_SLOPE','NO_SUITABLE_CROP_BELOW_THRESHOLD','RESTRICTED_VERIFY_LANDUSE_NO_EXPANSION'].includes(actual.dss_decision_status))
      if(excluded){if(!c.signal.aborted)setSeasonStatus('excluded');return}
      const choices=await findNearbyReferences(position.lat,position.lon,water,actual,c.signal,true)
      const choice=choices[0]
      if(choice&&!c.signal.aborted){
        setReference(choice);setSeasonStatus('confirm')
        const confirmed=confirmedSource.current
        if(confirmed?.lat===position.lat&&confirmed.lon===position.lon&&confirmed.grid===choice.site.grid_id){
          const updated=await seasonalCalendar(choice.analysis,water,c.signal)
          if(!c.signal.aborted&&hasSeasonalCalendar(updated)){setAnalysis(updated);setReferenceConfirmed(true);setSeasonStatus('ready')}
        }
        return
      }
      if(!c.signal.aborted)setSeasonStatus(!actual.grid_id||/UNDETERMINED|MISSING|UNKNOWN/.test(actual.dss_exclusion_status||'')?'missing':'unsuitable')
    }
    void load().catch(failure=>{if(!c.signal.aborted)setSeasonStatus(failure?.message==='OUTSIDE_STUDY_AREA'?'outside':'api-error')}).finally(()=>{if(!c.signal.aborted)setBusy(false)})
    return()=>c.abort()
  },[position?.lat,position?.lon,water])
  const confirmReference=async()=>{
    const c=seasonRequest.current
    if(!reference||!position||busy||!c||c.signal.aborted)return
    setBusy(true);setSeasonStatus('loading')
    try{
      const updated=await seasonalCalendar(reference.analysis,water,c.signal)
      if(c.signal.aborted)return
      if(!hasSeasonalCalendar(updated)){setSeasonStatus('unsuitable');return}
      confirmedSource.current={lat:position.lat,lon:position.lon,grid:reference.site.grid_id}
      setAnalysis(updated);setReferenceConfirmed(true);setSeasonStatus('ready')
    }catch{if(!c.signal.aborted)setSeasonStatus('api-error')}
    finally{if(!c.signal.aborted)setBusy(false)}
  }
  useEffect(()=>{
    const c=new AbortController();setWeather(null)
    if(position)void request<Row>(`/weather?latitude=${position.source==='gps'?Number(position.lat.toFixed(2)):position.lat}&longitude=${position.source==='gps'?Number(position.lon.toFixed(2)):position.lon}`,{signal:c.signal}).then(w=>{if(!c.signal.aborted)setWeather(w)}).catch(()=>{})
    return()=>c.abort()
  },[position?.lat,position?.lon])
  useEffect(()=>{
    const c=new AbortController();setLogs([]);setSeasons([])
    if(!user)return()=>c.abort()
    const query=new URLSearchParams(range)
    const load=async()=>{
      const items:Row[]=[];let page=1,total=1
      while(items.length<total){const data=await request<Row>(`/cultivation-logs?${query}&page=${page++}&limit=500`,{authenticated:true,signal:c.signal});items.push(...data.items);total=data.total}
      const ss=await request<Row>('/cultivation-seasons',{authenticated:true,signal:c.signal})
      if(!c.signal.aborted){setLogs(items);setSeasons(ss.items)}
    }
    void load().catch(()=>{if(!c.signal.aborted)setError('Chưa tải được nhật ký. Vui lòng thử lại.')})
    return()=>c.abort()
  },[user?.id,range.start,range.end,refresh])

  const proposals=useMemo(()=>{
    if(!analysis||analysis.dss_decision_status!=='RECOMMENDED_WITH_EVIDENCE')return []
    const eligible=new Map((analysis.comparison||[]).filter((r:Row)=>r.dss_actionable_score>=45&&!r.is_crop_hard_n&&r.gaez_class_raw!==8).map((r:Row)=>[r.crop_id,r]))
    const windows=(analysis.calendar||[]).filter((r:Row)=>r.calendar_evidence_status==='VERIFIED_LOCAL_WINDOW'&&eligible.has(r.crop_id))
    const events:Row[]=[];let occupiedUntil=-1
    // Stable recurring month-level schedule, independent of the month being viewed.
    for(let y=1900;y<=year+1;y++)for(let m=1;m<=12;m++){
      const index=y*12+m-1;if(index<=occupiedUntil)continue
      const choices=windows.filter((r:Row)=>r.sowing_month===m).sort((a:Row,b:Row)=>b.seasonal_climate_score-a.seasonal_climate_score||Number((eligible.get(b.crop_id) as Row).dss_actionable_score)-Number((eligible.get(a.crop_id) as Row).dss_actionable_score)||a.crop_id.localeCompare(b.crop_id))
      if(!choices.length)continue
      const row=choices[0],end=index+Number(row.cycle_length_months)-1
      if(!Number.isFinite(end)||end<index)continue
      occupiedUntil=end
      if(y>=year-1)events.push({...row,start:index,end,year:y})
    }
    return events
  },[analysis,year])
  const proposalOn=(d:string)=>{const i=Number(d.slice(0,4))*12+Number(d.slice(5,7))-1;return proposals.find(r=>i>=r.start&&i<=r.end)}
  const phase=(p:Row,d:string)=>{const i=Number(d.slice(0,4))*12+Number(d.slice(5,7))-1;return i===p.start?'Gieo (tháng)':i===p.end?'Thu hoạch (tháng)':'Sinh trưởng'}
  const choose=(d:string)=>{setSelected(d);setForm(null);setEditing(null);setDeleting(false)}
  const shift=(amount:number)=>{const d=dateAt(year,month+(mode==='year'?amount*12:amount));if(d.getUTCFullYear()>=1901&&d.getUTCFullYear()<=2099)setViewDate(iso(d).slice(0,7))}
  const edit=(row:Row)=>{setEditing(row);setDeleting(false);setForm({...row,season_id:row.season_id,harvest_area_m2:row.harvest_area_m2??'',production_kg:row.production_kg??'',moisture_pct:row.moisture_pct??'',harvest_round:row.harvest_round??''})}
  const save=async(e:React.FormEvent)=>{
    e.preventDefault();if(!form||saving)return
    if(form.latitude==null||form.longitude==null){setError('Hãy chọn vị trí canh tác trước khi lưu.');return}
    setSaving(true);setError('')
    try{
      const payload:Row={};for(const k of Object.keys(blank(selected,diaryPosition,water,'')))payload[k]=form[k]
      payload.season_id=payload.season_id||null
      for(const key of ['harvest_area_m2','production_kg','moisture_pct','harvest_round'])payload[key]=payload[key]===''||payload[key]==null?null:Number(payload[key])
      if(editing){payload.expected_version=editing.version;payload.is_test=editing.is_test}
      await request(`/cultivation-logs${editing?'/'+editing.id:''}`,{method:editing?'PATCH':'POST',authenticated:true,body:JSON.stringify(payload)})
      setForm(null);setEditing(null);setRefresh(v=>v+1)
    }catch{setError('Chưa lưu được. Kiểm tra vụ trồng, thông tin thu hoạch hoặc tải lại bản ghi nếu đã thay đổi.')}
    finally{setSaving(false)}
  }
  const remove=async()=>{if(!editing||saving)return;setSaving(true);try{await request(`/cultivation-logs/${editing.id}?expected_version=${editing.version}`,{method:'DELETE',authenticated:true});setRefresh(v=>v+1);setForm(null);setEditing(null)}catch{setError('Chưa xóa được bản ghi. Vui lòng tải lại.')}finally{setSaving(false)}}
  const dayLogs=logs.filter(r=>r.recorded_date===selected),activeProposal=proposalOn(selected),selectedLunar=lunar(selected)
  const num=(v:any)=>v==null?'Chưa đủ thông tin':Number(v).toLocaleString('vi-VN',{maximumFractionDigits:2})
  const set=(key:string,value:any)=>setForm(f=>f?{...f,[key]:value}:f)
  const calendarMonth=(y:number,m:number,mini=false)=>{
    const first=dateAt(y,m),start=new Date(first);start.setUTCDate(1-(first.getUTCDay()+6)%7)
    const bars:Row[]=[]
    for(let week=0;week<6;week++){
      let current:Row|null=null
      for(let col=0;col<7;col++){
        const d=new Date(start.getTime()+(week*7+col)*86400000),key=iso(d),p=d.getUTCMonth()===m?proposalOn(key):null
        if(!p){current=null;continue}
        const label=`${summary?.supported_crops[p.crop_id]||p.crop_id} · ${phase(p,key)}`
        if(current&&current.label===label)current.span++
        else{current={week,col,span:1,label,phase:phase(p,key)};bars.push(current)}
      }
    }
    return <div className={'cult-calendar-grid '+(mini?'mini-calendar':'')} role="grid" aria-label={`Tháng ${m+1}/${y}`}>
      {['T2','T3','T4','T5','T6','T7','CN'].map(d=><div className="cult-weekday" key={d}>{d}</div>)}
      {Array.from({length:42},(_,i)=>{
        const d=new Date(start.getTime()+i*86400000),key=iso(d),l=lunar(key),own=d.getUTCMonth()===m,records=logs.filter(r=>r.recorded_date===key),suggested=proposalOn(key),forecast=weather?.available?weather.daily?.find((r:Row)=>r.date===key):null
        return <div role="gridcell" data-date={key} key={key} style={{gridRow:Math.floor(i/7)*2+2,gridColumn:i%7+1}} className={'cult-day '+(!own?'outside-month ':'')+(key===today?'today ':'')+(key===selected?'selected':'')}>
          <button type="button" className="cult-day-select" aria-label={dateLabel(key)} aria-pressed={key===selected} onClick={()=>{choose(key);if(mini){setMode('month');setViewDate(key.slice(0,7))}}}><strong>{d.getUTCDate()}</strong><small>{l.day}{l.day===1?`/${l.month}${l.leap?' nhuận':''}`:''}</small></button>
          {records.slice(0,mini?1:3).map(r=><button type="button" key={r.id} className={'cult-event '+(r.stage==='HARVEST'?'harvest':r.condition==='PESTS'?'pest':r.stage==='CARE'?'care':'actual')} onClick={()=>{setSelected(key);edit(r)}}>{mini?'●':`${summary?.supported_crops[r.crop_code]||r.crop_code} · ${stages[r.stage]}`}</button>)}
          {!mini&&records.length>3&&<span className="muted">+{records.length-3} bản ghi</span>}
          {!mini&&forecast&&<span className="cult-event weather">{num(forecast.min_c)}–{num(forecast.max_c)} °C · {num(forecast.precip_mm)} mm</span>}
        </div>
      })}
      {!mini&&bars.map((bar,i)=><div key={'season-'+i} className={'cult-season-bar '+(String(bar.phase).startsWith('Thu hoạch')?'harvest':'proposed')} style={{gridRow:bar.week*2+3,gridColumn:`${bar.col+1} / span ${bar.span}`}} title={bar.label+' · Đề xuất theo tháng'}>{bar.label}</div>)}
      {mini&&bars.filter((b,i,a)=>a.findIndex(x=>x.label===b.label)===i).map((bar,i)=><div key={'month-season-'+i} className="cult-season-bar proposed" style={{gridColumn:'1 / -1',gridRow:14+i}}>{bar.label}</div>)}
    </div>
  }
  return <div className="page-stack cultivation-page">
    <header className="page-heading"><h1>Lịch và nhật ký canh tác</h1></header>
    <div className="panel cult-location"><LocationSearch onSelect={p=>{setPosition(p);setError('')}} onMap={()=>navigate('/map',{state:{returnTo:'/calendar'}})}/><label>Điều kiện nước<select value={water} onChange={e=>setWater(e.target.value)}><option value="rainfed">Nhờ mưa</option><option value="irrigated">Có tưới</option></select></label>{position&&<p>{position.label} {busy?'· Đang tải mùa vụ…':''}</p>}{reference&&<div className="location-search-actions"><span>Điểm tham chiếu: {[reference.analysis.district_name,reference.analysis.province_name].filter(Boolean).join(', ')} · {reference.site.distanceKm.toLocaleString('vi-VN',{maximumFractionDigits:2})} km</span><button type="button" disabled={busy||referenceConfirmed} onClick={()=>void confirmReference()}>{referenceConfirmed?'Đã xác nhận':'Xác nhận'}</button></div>}</div>
    {error&&<p className="notice error" role="alert">{error}</p>}
    <div className="cult-calendar-toolbar"><button className="button secondary" onClick={()=>{setViewDate(today.slice(0,7));choose(today)}}>Hôm nay</button><button className="button secondary" aria-label="Tháng hoặc năm trước" onClick={()=>shift(-1)}>‹</button><button className="button secondary" aria-label="Tháng hoặc năm sau" onClick={()=>shift(1)}>›</button><label><span className="sr-only">Chọn tháng</span><select aria-label="Chọn tháng" value={month+1} onChange={e=>setViewDate(`${year}-${e.target.value.padStart(2,'0')}`)}>{Array.from({length:12},(_,i)=><option value={i+1} key={i}>Tháng {i+1}</option>)}</select></label><label><span className="sr-only">Chọn năm</span><input aria-label="Chọn năm" type="number" min={1901} max={2099} value={year} onChange={e=>{const n=Number(e.target.value);if(n>=1901&&n<=2099)setViewDate(`${n}-${String(month+1).padStart(2,'0')}`)}}/></label><select aria-label="Chế độ xem" value={mode} onChange={e=>setMode(e.target.value as 'month'|'year')}><option value="month">Tháng</option><option value="year">Năm</option></select></div>
    <div className="cult-legend"><span className="proposed">Đề xuất</span><span className="actual">Nhật ký thực tế</span><span className="care">Chăm sóc</span><span className="harvest">Thu hoạch</span><span className="pest">Sâu bệnh</span><span className="weather">Thời tiết</span></div>
    {mode==='month'?calendarMonth(year,month):<div className="cult-year-grid">{Array.from({length:12},(_,m)=><section key={m}><h2>Tháng {m+1}</h2>{calendarMonth(year,m,true)}</section>)}</div>}
    <section className="panel cult-day-detail"><div className="section-heading"><div><h2>{dateLabel(selected)}</h2><p>Âm lịch: {selectedLunar.day}/{selectedLunar.month}{selectedLunar.leap?' nhuận':''}/{selectedLunar.year}</p></div>{user&&<button className="button" disabled={!summary} onClick={()=>{setEditing(null);setDeleting(false);setForm(blank(selected,diaryPosition,water,Object.keys(summary?.supported_crops||{})[0]||''))}}>Thêm nhật ký</button>}</div>
      {activeProposal?<p>Lịch đề xuất: {summary?.supported_crops[activeProposal.crop_id]} · {phase(activeProposal,selected)}. Tháng gieo {activeProposal.sowing_month}, dự kiến thu hoạch tháng {activeProposal.harvest_month}.</p>:seasonalMessages[seasonStatus]&&<p role="status">{seasonalMessages[seasonStatus]}</p>}
      {(analysis?.rotations||[]).length>0&&<details><summary>Luân canh có căn cứ</summary>{analysis!.rotations.map((r:Row,i:number)=><p key={i}>{summary?.supported_crops[r.crop_1]} (tháng {r.sow_m1}) → {summary?.supported_crops[r.crop_2]} (tháng {r.sow_m2})</p>)}</details>}
      {!user&&<p><button className="text-button" onClick={()=>navigate('/account')}>Đăng nhập</button> để sử dụng nhật ký cá nhân.</p>}
      {dayLogs.map(row=><button className="cult-record button secondary" key={row.id} onClick={()=>edit(row)}>{summary?.supported_crops[row.crop_code]} · {stages[row.stage]} · {conditions[row.condition]}{row.stage==='HARVEST'?` · ${num(row.production_kg)} kg`:''}</button>)}
      {form&&user&&<form className="cult-diary-form" onSubmit={save}><h3>{editing?'Chi tiết nhật ký':'Ghi nhận hoạt động thực tế'}</h3><div className="form-grid">
        <label>Ngày ghi nhận<input type="date" value={form.recorded_date} required onChange={e=>set('recorded_date',e.target.value)}/></label>
        <label>Vụ trồng<select aria-label="Vụ trồng" disabled={!!editing} value={form.season_id} onChange={e=>{const s=seasons.find(x=>x.id===e.target.value);setForm(f=>({...f,season_id:e.target.value,...(s?{season_name:s.name,crop_code:s.crop_code,water_regime:s.water_regime,latitude:s.latitude,longitude:s.longitude,location_name:s.location_name,variety:s.variety}:{} )}))}}><option value="">Tạo vụ mới</option>{seasons.map(s=><option key={s.id} value={s.id}>{s.name||'Vụ đã ghi nhận'} · {summary?.supported_crops[s.crop_code]}</option>)}</select></label>
        {!form.season_id&&<label>Tên vụ (tùy chọn)<input value={form.season_name} maxLength={100} onChange={e=>set('season_name',e.target.value)}/></label>}
        <label>Cây trồng<select aria-label="Cây trồng" value={form.crop_code} disabled={!!form.season_id} onChange={e=>set('crop_code',e.target.value)} required>{Object.entries(summary?.supported_crops||{}).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label>
        <label>Giống cây (tùy chọn)<input value={form.variety} maxLength={100} onChange={e=>set('variety',e.target.value)}/></label>
        <label>Điều kiện nước<select aria-label="Điều kiện nước" value={form.water_regime} disabled={!!form.season_id} onChange={e=>set('water_regime',e.target.value)}><option value="rainfed">Nhờ mưa</option><option value="irrigated">Có tưới</option></select></label>
        <label>Giai đoạn<select aria-label="Giai đoạn" value={form.stage} onChange={e=>set('stage',e.target.value)}>{Object.entries(stages).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label>
        <label>Tình trạng<select aria-label="Tình trạng" value={form.condition} onChange={e=>set('condition',e.target.value)}>{Object.entries(conditions).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label>
      </div>
      <p>Vị trí canh tác: {form.location_name||'Chưa xác nhận'}{form.latitude!=null&&form.longitude!=null&&` · ${Number(form.latitude).toFixed(6)}, ${Number(form.longitude).toFixed(6)}`}</p>{!form.season_id&&<button type="button" className="text-button" disabled={!position} onClick={()=>{if(position){confirmCultivationPosition(position);setForm(f=>({...f,latitude:position.lat,longitude:position.lon,location_name:position.label||''}))}}}>Xác nhận vị trí canh tác</button>}
      <fieldset><legend>Hoạt động chăm sóc (tùy chọn)</legend>{Object.entries(cares).map(([k,v])=><label className="check-label" key={k}><input type="checkbox" checked={form.care_actions.includes(k)} onChange={e=>set('care_actions',e.target.checked?[...form.care_actions,k]:form.care_actions.filter((x:string)=>x!==k))}/>{v}</label>)}</fieldset>
      {(form.condition==='PESTS'||form.stage==='CARE')&&<label>Dấu hiệu sâu bệnh (tùy chọn)<input value={form.pest_signs} maxLength={500} onChange={e=>set('pest_signs',e.target.value)}/></label>}
      {form.stage==='HARVEST'&&<fieldset><legend>Kết quả thu hoạch thực tế</legend><div className="form-grid"><label>Diện tích thu hoạch của vụ (m²)<input type="number" min="0.01" step="any" value={form.harvest_area_m2} onChange={e=>set('harvest_area_m2',e.target.value)}/></label><label>Sản lượng lần này (kg)<input type="number" min="0" step="any" value={form.production_kg} onChange={e=>set('production_kg',e.target.value)}/></label><label>Trạng thái sản phẩm<select aria-label="Trạng thái sản phẩm" value={form.mass_basis} onChange={e=>set('mass_basis',e.target.value)}>{Object.entries(basis).map(([k,v])=><option key={k} value={k}>{v}</option>)}</select></label><label>Độ ẩm (%) nếu biết<input type="number" min="0" max="100" step="any" value={form.moisture_pct} onChange={e=>set('moisture_pct',e.target.value)}/></label><label>Lần thu hoạch (để trống để tự đánh số)<input type="number" min="1" value={form.harvest_round} onChange={e=>set('harvest_round',e.target.value)}/></label></div><label>Ghi chú thu hoạch<input value={form.harvest_notes} maxLength={500} onChange={e=>set('harvest_notes',e.target.value)}/></label><p>Năng suất lần này: {form.production_kg!==''&&Number(form.harvest_area_m2)>0?num(Number(form.production_kg)*10/Number(form.harvest_area_m2)):'Chưa đủ thông tin'} tấn/ha · {basis[form.mass_basis]}. Không phải năng suất tiềm năng.</p>{editing?.quality_flags?.length>0&&<p className="notice">Bản ghi cần kiểm tra chất lượng; số liệu gốc được giữ nguyên.</p>}<p className="muted">Nếu thu nhiều lần trên cùng diện tích, dùng cùng diện tích vụ; không ghi lại sản lượng đã ghi trước đó.</p></fieldset>}
      <label>Ghi chú thực tế (tùy chọn)<textarea value={form.notes} maxLength={1000} onChange={e=>set('notes',e.target.value)}/></label>
      <label className="check-label"><input type="checkbox" checked={form.research_consent} onChange={e=>set('research_consent',e.target.checked)}/>Tôi đồng ý đóng góp bản ghi này cho nghiên cứu trong tương lai. Có thể thu hồi; không ảnh hưởng nhật ký cá nhân.</label>
      <div className="gis-actions"><button className="button" disabled={saving}>{saving?'Đang lưu…':'Lưu nhật ký'}</button><button type="button" className="button secondary" onClick={()=>{setForm(null);setEditing(null)}}>Đóng</button>{editing&&!deleting&&<button type="button" className="button danger" onClick={()=>setDeleting(true)}>Xóa bản ghi</button>}{deleting&&<button type="button" className="button danger" disabled={saving} onClick={()=>void remove()}>Xác nhận xóa bản ghi</button>}</div>
      </form>}
    </section>
  </div>
}
