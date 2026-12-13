export interface User {
  id: string
  email?: string | null
  username: string
  role: 'USER' | 'ADMIN'
  profile: { display_name?: string; phone?: string; district?: string }
}

export interface Health {
  status: string
  serving_cells_loaded: number
  forecast_status: string
  forecast_last_updated_utc: string | null
  dss_data_version?: string | null
}

export interface Summary {
  scope: string
  supported_crops: Record<string, string>
  water_regimes: string[]
  total_grid_cells: number
  total_suitability_scenarios: number
  decision_distribution: Record<string, number>
  notice: string
}

export interface NewsStatus {
  source_name: string
  feed_url?: string
  terms_url?: string
  source_status: string
  article_count: number
  last_success_at: string | null
  next_attempt_at: string | null
  refresh_interval_minutes: number
  last_error: string | null
  updating?: boolean
  source_latest_published_at?: string | null
}

export interface ApiPage<T> {
  data: T[]
  total: number
  page: number
  limit: number
}

export interface FarmArea {
  id: string
  name: string
  geometry: { type: string; coordinates: unknown }
  notes: string
  version: number
  created_at: string
  updated_at: string
}

export interface AnalysisRecord {
  id: string
  area_id?: string | null
  parameters: Record<string, unknown>
  result?: Record<string, unknown>
  data_version: Record<string, unknown>
  created_at: string
}

export interface CultivationPlan {
  id: string
  area_id: string
  analysis_id: string
  plan: Record<string, unknown>
  status: 'DRAFT' | 'PLANNED' | 'IN_PROGRESS' | 'COMPLETED' | 'CANCELLED'
  version: number
  created_at: string
  updated_at: string
}

export interface FeedbackRecord {
  title?: string
  category?: string
  sender_name?: string
  messages?: {role:string;message:string;created_at:string;status?:string}[]
  id: string
  user_id?: string
  message: string
  status: 'NEW' | 'REVIEWING' | 'RESOLVED'
  response?: string
  admin_response?: string
  version: number
  created_at: string
}

export interface NewsArticle {
  id: string
  title: string
  summary: string | null
  source_name: string
  source_url: string
  image_url: string | null
  category: string
  published_at: string | null
}

export interface NewsPage {
  articles: NewsArticle[]
  total: number
  page: number
  limit: number
  categories: string[]
  status: NewsStatus
}

export interface UserSession {
  id: string
  created_at: string
  expires_at: string | null
  current: boolean
}

export interface AdminUser {
  can_lock?: boolean
  id: string
  email?: string | null
  username: string
  role: 'USER' | 'ADMIN'
  active: boolean
  created_at: string
}

export interface AdminOverview {
  counts: Record<string, number>
  active_users: number | null
  active_sessions: number | null
  mongodb_ping: number | null
  hdfs_status: string
  serving_loaded: number | null
  data_version: Record<string, unknown>
  quality: Record<string, number>
  supported_crops: Record<string,string>
  period: {key:string;start:string|null;end:string;bucket:'day'|'month';timezone:string}
  accounts: {total:number;test:number;active:number;locked:number;active_all:number;locked_all:number;new:number;login_users:number;trend:AdminBucket[]}|null
  activity: {saved_analyses:number;total_analysis_requests:null;trend:AdminBucket[];regions:AdminBucket[];crops:AdminBucket[]}|null
  diary: {total:number;participants:number;seasons:number;harvests:number;pests:number;quality_all:number;incomplete_all:number;stages:AdminBucket[];conditions:AdminBucket[];by_crop:AdminBucket[];trend:AdminBucket[]}|null
  contribution: {consented:number;contributors:number;quality:number;incomplete:number;yield_review:number;production:AdminHarvest[];yields:AdminHarvest[]}|null
  feedback: {total:number;pending_all:number;statuses:AdminBucket[];trend:AdminBucket[];categories:null}|null
  research: {cells:number;crops:Record<string,string>;water_regime:string;provinces:string[];districts:number;suitability:Record<string,any>[];recommended:AdminBucket[];cell_states:Record<string,number>;updated_at:string|null;version:string}|null
  system: {key:string;label:string;state:string;status:string;updated_at:string|null}[]
  issues: {key:string;message:string;severity:'critical'|'warning'|'action';kind:string;function:string;first_seen:string|null;last_seen:string;state:string;count:number}[]
  sources_checked:boolean
  checked_at:string
}
export type AdminBucket={key:string|null;value:number}
export type AdminHarvest={crop:string;basis:string;moisture?:number|null;kg:number;records?:number;area_m2?:number;seasons?:number;yield_t_ha?:number}

interface Authentication {
  access_token: string | null
  expires_in_sec: number
  user?: User
}

const BASE = '/api'
let sessionUser: string | null = null
let csrfToken: string | null = null
let generation = 0
const expired = new Set<() => void>()
const changed = new Set<() => void>()
export function onSessionChanged(listener:()=>void){changed.add(listener);return()=>{changed.delete(listener)}}
const cache = new Map<string, { value: unknown; expires: number; etag?: string }>()
const pending = new Map<string, { controller: AbortController; promise: Promise<unknown>; users: number }>()
const cooldown = new Map<string, number>()
const readable = new Set(['/health', '/summary', '/news/status', '/map/grid.geojson'])

const messages: Record<number, string> = {
  401: 'Phiên không hợp lệ hoặc đã hết hạn. Vui lòng đăng nhập lại.',
  403: 'Bạn không có quyền thực hiện thao tác này.',
  404: 'Không tìm thấy tài nguyên được yêu cầu.',
  409: 'Thông tin đã được sử dụng hoặc dữ liệu có xung đột.',
  422: 'Dữ liệu chưa hợp lệ. Vui lòng kiểm tra các trường đã nhập.',
  429: 'Quá nhiều yêu cầu. Vui lòng đợi trước khi thử lại.',
  500: 'Đã xảy ra sự cố khi xử lý yêu cầu. Vui lòng thử lại sau.',
  502: 'Dịch vụ tạm thời gián đoạn. Vui lòng thử lại sau.',
  504: 'Yêu cầu mất nhiều thời gian hơn dự kiến. Vui lòng thử lại sau.',
  503: 'Dịch vụ tạm thời không khả dụng. Vui lòng thử lại sau.',
}

export class ApiError extends Error {
  constructor(public status: number, public code: string, public retryAfter = 0) {
    super(code==='CURRENT_PASSWORD_INVALID'?'Mật khẩu hiện tại không đúng.':code==='SESSION_CHANGED'||code==='CSRF_TOKEN_INVALID'?'Phiên đăng nhập đã thay đổi. Vui lòng thử lại.':status === 0 ? (code === 'TIMEOUT' ? 'Yêu cầu quá thời gian chờ.' : 'Không thể kết nối dịch vụ.')
      : messages[status] || 'Không thể hoàn thành yêu cầu.')
  }
}

export function setSessionState(userId: string | null, csrf: string | null = null, force = false) {
  if(!force&&sessionUser===userId&&csrfToken===csrf)return
  sessionUser = userId
  csrfToken = csrf
  generation += 1
  cache.clear()
  cooldown.clear()
  for (const [key, entry] of pending) {
    if (key.startsWith('private:')||key.endsWith(':/auth/session')) { entry.controller.abort(); pending.delete(key) }
  }
}

export function onSessionExpired(listener: () => void) {
  expired.add(listener)
  return () => { expired.delete(listener) }
}

type Options = RequestInit & { authenticated?: boolean; timeout?: number }

export async function request<T>(path: string, options: Options = {}): Promise<T> {
  const { authenticated = false, timeout = 20000, signal, ...init } = options
  const method = init.method || 'GET'
  const epoch = generation
  const key = (authenticated ? 'private:' + epoch : 'public:') + method + ':' + path
  if (signal?.aborted) throw new DOMException('Aborted', 'AbortError')
  if (authenticated && !sessionUser) throw new ApiError(401, 'AUTH_REQUIRED')
  if ((cooldown.get(key) || 0) > Date.now())
    throw new ApiError(429, 'RATE_LIMITED', Math.ceil((cooldown.get(key)! - Date.now()) / 1000))

  const canCache = !authenticated && method === 'GET' && readable.has(path.split('?')[0])
  const previous = canCache ? cache.get(key) : undefined
  if (previous && previous.expires > Date.now()) return previous.value as T
  let entry = method === 'GET' ? pending.get(key) : undefined
  if (!entry) {
    const controller = new AbortController()
    const headers = new Headers(init.headers)
    if (init.body) headers.set('Content-Type', 'application/json')
    if (method!=='GET'&&method!=='HEAD') headers.set('X-AgriPulse-Client','web')
    if (authenticated) {
      headers.set('X-Session-User',sessionUser!)
      if(csrfToken)headers.set('X-CSRF-Token',csrfToken)
    }
    if (previous?.etag) headers.set('If-None-Match', previous.etag)
    let timedOut = false
    const timer = window.setTimeout(() => { timedOut = true; controller.abort() }, timeout)
    const promise = (async () => {
      try {
        const res = await fetch(BASE + path, { ...init, method, headers, signal: controller.signal, credentials: 'include' })
        if (authenticated && epoch !== generation) throw new DOMException('Aborted', 'AbortError')
        if (!res.ok && res.status !== 304) {
          let code = 'HTTP_' + res.status
          try {
            const body = await res.json()
            if (typeof body.detail === 'string' && /^[A-Z][A-Z0-9_]{1,80}$/.test(body.detail)) code = body.detail
          } catch { /* Never expose raw provider or validation payloads. */ }
          if(res.status===401&&authenticated&&['SESSION_INVALID','ACCOUNT_UNAVAILABLE','AUTH_REQUIRED'].includes(code)){
            setSessionState(null)
            expired.forEach(listener=>listener())
          }
          if(authenticated&&['SESSION_CHANGED','CSRF_TOKEN_INVALID'].includes(code))changed.forEach(listener=>listener())
          const retry = res.headers.get('Retry-After')
          const seconds = retry ? (/^\d+$/.test(retry) ? Number(retry) : Math.max(0, Math.ceil((Date.parse(retry) - Date.now()) / 1000))) : 0
          const wait = Number.isFinite(seconds) ? Math.max(0, seconds) : 0
          if (res.status === 429 && wait) cooldown.set(key, Date.now() + wait * 1000)
          throw new ApiError(res.status, code, wait)
        }
        const value = res.status === 304 && previous ? previous.value : await res.json()
        if (canCache) {
          if (cache.size >= 20 && !cache.has(key)) cache.delete(cache.keys().next().value!)
          cache.set(key, { value, expires: Date.now() + 30000, etag: res.headers.get('ETag') || previous?.etag })
        }
        return value
      } catch (error) {
        if (timedOut) throw new ApiError(0, 'TIMEOUT')
        if (error instanceof ApiError || (error instanceof DOMException && error.name === 'AbortError')) throw error
        throw new ApiError(0, 'NETWORK_ERROR')
      } finally { window.clearTimeout(timer) }
    })()
    entry = { controller, promise, users: 0 }
    if (method === 'GET') {
      pending.set(key, entry)
      const owned = entry
      promise.finally(() => { if (pending.get(key) === owned) pending.delete(key) }).catch(() => {})
    }
  }
  const shared = entry
  shared.users += 1
  return new Promise<T>((resolve, reject) => {
    let done = false
    const finish = (action: () => void) => {
      if (done) return
      done = true
      signal?.removeEventListener('abort', abort)
      shared.users -= 1
      queueMicrotask(() => {
        if (shared.users === 0) {
          shared.controller.abort()
          if (pending.get(key) === shared) pending.delete(key)
        }
      })
      action()
    }
    const abort = () => finish(() => reject(new DOMException('Aborted', 'AbortError')))
    signal?.addEventListener('abort', abort, { once: true })
    shared.promise.then(value => finish(() => resolve(value as T)), error => finish(() => reject(error)))
  })
}

export type NearbySite = { grid_id: string; lat: number; lon: number; distanceKm: number; label?:string; crops: Record<string, { score: number; suitability: string }> }
export const distanceKm = (lat1:number,lon1:number,lat2:number,lon2:number) => {
  const r=(v:number)=>v*Math.PI/180
  const a=Math.sin(r(lat2-lat1)/2)**2+Math.cos(r(lat1))*Math.cos(r(lat2))*Math.sin(r(lon2-lon1)/2)**2
  return 6371*2*Math.atan2(Math.sqrt(a),Math.sqrt(Math.max(0,1-a)))
}
// Shared candidate retrieval for the map and the cultivation calendar. Coordinates are never snapped.
export async function nearbyCultivationSites(lat:number,lon:number,water:string,radius:number,signal:AbortSignal):Promise<NearbySite[]> {
  const dy=radius/110.5,dx=radius/(110.5*Math.cos(lat*Math.PI/180))
  const grouped=new Map<string,NearbySite>()
  await Promise.all(['MZE','GRD'].map(async crop=>{
    let page=1,total=Infinity,seen=0
    while(seen<total){
      const params=new URLSearchParams({water_regime:water,crop_code:crop,min_lat:String(lat-dy),max_lat:String(lat+dy),min_lon:String(lon-dx),max_lon:String(lon+dx),limit:'500',page:String(page++)})
      const result=await request<any>(`/grid?${params}`,{signal});total=result.total;seen+=result.data.length
      if(!result.data.length)break
      for(const row of result.data){
        const labels:Record<string,string>={S1:'Phù hợp cao',S2:'Phù hợp trung bình',S3:'Phù hợp thấp'}
        const distance=distanceKm(lat,lon,Number(row.centroid_lat),Number(row.centroid_lon))
        if(row.dss_decision_status!=='RECOMMENDED_WITH_EVIDENCE'||typeof row.dss_actionable_score!=='number'||row.dss_actionable_score<45||!labels[row.dss_fao_class]||!Number.isFinite(distance)||distance>radius)continue
        const site:NearbySite=grouped.get(row.grid_id)||{grid_id:row.grid_id,lat:Number(row.centroid_lat),lon:Number(row.centroid_lon),distanceKm:distance,crops:{}}
        site.crops[crop]={score:row.dss_actionable_score,suitability:labels[row.dss_fao_class]};grouped.set(row.grid_id,site)
      }
    }
  }))
  return [...grouped.values()].sort((a,b)=>a.distanceKm-b.distanceKm)
}
export function hasSeasonalCalendar(result:any):boolean {
  if(result?.dss_decision_status!=='RECOMMENDED_WITH_EVIDENCE')return false
  const crops=new Set((result.comparison||[]).filter((r:any)=>['MZE','GRD'].includes(r.crop_id)&&r.dss_actionable_score>=45&&!r.is_crop_hard_n&&r.gaez_class_raw!==8).map((r:any)=>r.crop_id))
  return (result.calendar||[]).some((r:any)=>crops.has(r.crop_id)&&r.calendar_evidence_status==='VERIFIED_LOCAL_WINDOW'&&Number.isInteger(r.sowing_month)&&r.cycle_length_months>0)
}

export async function findNearbyReferences(lat:number,lon:number,water:string,actual:any,signal:AbortSignal,seasonal=false):Promise<{site:NearbySite;analysis:any}[]> {
  const checked=new Set<string>([actual.grid_id])
  for(const radius of [1,3,5,10]){
    const sites=await nearbyCultivationSites(lat,lon,water,radius,signal)
    const fresh=sites.filter(site=>!checked.has(site.grid_id)),valid:{site:NearbySite;analysis:any}[]=[]
    for(let i=0;i<fresh.length;i+=4){
      await Promise.all(fresh.slice(i,i+4).map(async site=>{
        checked.add(site.grid_id)
        const candidate=await request<any>(`/grid/${site.grid_id}?water_regime=${water}`,{signal})
        site.label=[candidate.district_name,candidate.province_name].filter(Boolean).join(', ')
        if(candidate.dss_decision_status==='RECOMMENDED_WITH_EVIDENCE'&&(!seasonal||hasSeasonalCalendar(candidate)))valid.push({site,analysis:candidate})
      }))
    }
    if(valid.length){
      const mismatch=(candidate:any)=>{
        const a=actual.environment||{},b=candidate.environment||{}
        return ['climate_cell_id',...(!a.is_soil_imputed&&!b.is_soil_imputed?['usda_texture_0_15cm']:[])].reduce((n,key)=>n+(a[key]!=null&&b[key]!=null&&a[key]!==b[key]?1:0),0)
      }
      const bestClass=Math.min(...valid.map(v=>mismatch(v.analysis)))
      const comparable=valid.filter(v=>mismatch(v.analysis)===bestClass)
      const dominates=(left:any,right:any)=>{
        const origin=actual.environment||{},a=left.environment||{},b=right.environment||{}
        const fields=[...(!origin.is_dem_imputed&&!a.is_dem_imputed&&!b.is_dem_imputed?['slope_mean_deg','elevation_mean_m']:[]),...(!origin.is_soil_imputed&&!a.is_soil_imputed&&!b.is_soil_imputed?['phh2o_0_15cm_pH','sand_0_15cm_pct','clay_0_15cm_pct']:[])].filter(k=>[origin[k],a[k],b[k]].every(v=>typeof v==='number'&&Number.isFinite(v)))
        // Only prefer an alternative if all comparable conditions are at least as close.
        return fields.length>=3&&fields.every(k=>Math.abs(a[k]-origin[k])<=Math.abs(b[k]-origin[k]))&&fields.some(k=>Math.abs(a[k]-origin[k])<Math.abs(b[k]-origin[k]))
      }
      const similar=comparable.filter(v=>!comparable.some(other=>other!==v&&dominates(other.analysis,v.analysis)))
      similar.sort((a,b)=>a.site.distanceKm-b.site.distanceKm)
      return similar
    }
  }
  return []
}

export const api = {
  getSession: () => request<{user:User;csrf_token:string;expires_at:string|null}>('/auth/session'),
  touchSession: () => request<{expires_at:string|null}>('/auth/activity',{method:'POST',authenticated:true}),
  getHealth: (signal?: AbortSignal) => request<Health>('/health', { signal }),
  getSummary: (signal?: AbortSignal) => request<Summary>('/summary', { signal }),
  getNewsStatus: (signal?: AbortSignal) => request<NewsStatus>('/news/status', { signal }),
  getNews: (params: { q?: string; category?: string; page?: number; limit?: number }, signal?: AbortSignal) => {
    const query = new URLSearchParams()
    if (params.q) query.set('q', params.q)
    if (params.category) query.set('category', params.category)
    query.set('page', String(params.page || 1))
    query.set('limit', String(params.limit || 15))
    return request<NewsPage>('/news?' + query.toString(), { signal })
  },
  register: (payload: { username: string; password: string }) =>
    request<User>('/auth/register', { method: 'POST', body: JSON.stringify(payload) }),
  login: (username: string, password: string) =>
    request<Authentication>('/auth/login', { method: 'POST', body: JSON.stringify({ username, password }) }),
  getMe: (signal?: AbortSignal) => request<User>('/auth/me', { authenticated: true, signal }),
  updateProfile: (payload: { display_name: string; phone: string; district: string }) =>
    request<User>('/auth/me', { method: 'PATCH', authenticated: true, body: JSON.stringify(payload) }),
  logout: () => request<{ status: string }>('/auth/logout', { method: 'POST', authenticated: true }),
  logoutAll: () => request<{ status: string }>('/auth/logout-all', { method: 'POST', authenticated: true }),
  changePassword: (current_password: string, new_password: string) =>
    request<{ status: string; reauthentication_required?: boolean }>('/auth/change-password', {
      method: 'POST', authenticated: true, body: JSON.stringify({ current_password, new_password }),
    }),
  getSessions: (signal?: AbortSignal) => request<UserSession[]>('/auth/sessions', { authenticated: true, signal }),
  revokeSession: (id: string) => request<{ status: string }>('/auth/sessions/' + encodeURIComponent(id), {
    method: 'DELETE', authenticated: true,
  }),
  // Retain legacy page imports; these pages are not mounted in the 05A navigation.
  getRegions: () => request<any>('/regions'),
  getMapGridGeoJSON: () => request<any>('/map/grid.geojson'),
  getMapDetails: () => request<any>('/map/details.json'),
  getMapMonthlySummary: () => request<any>('/map/monthly-summary'),
  getGridDetail: (id: string) => request<any>('/grid/' + encodeURIComponent(id)),
  getClimate: (id: string) => request<any>('/climate/' + encodeURIComponent(id)),
  getSuitability: (id: string) => request<any>('/suitability/' + encodeURIComponent(id)),
  getCalendar: (id: string) => request<any>('/calendar/' + encodeURIComponent(id)),
  getClusters: () => request<any>('/clusters'),
  getDataQuality: () => request<any>('/data-quality'),
  getDataSources: () => request<any>('/data-sources'),
  postRecommendation: (payload: any) => request<any>('/recommendations', { method: 'POST', body: JSON.stringify(payload) }),
  analyzePolygon: (payload: any) => request<any>('/analyze-polygon', { method: 'POST', body: JSON.stringify(payload) }),
  adminLogin: (username: string, password: string) =>
    request<Authentication>('/admin/login', { method: 'POST', body: JSON.stringify({ username, password }) }),
  adminStatus: (_legacyToken?: string | null) => request<any>('/admin/status', { authenticated: true }),
  adminRefreshWeather: (_legacyToken?: string) => request<any>('/admin/refresh-weather', { method: 'POST', authenticated: true }),
  getFarmAreas: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<FarmArea>>('/farm-areas?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  createFarmArea: (payload: { name: string; geometry: FarmArea['geometry']; notes: string }) =>
    request<FarmArea>('/farm-areas', { method: 'POST', authenticated: true, body: JSON.stringify(payload) }),
  updateFarmArea: (id: string, payload: { expected_version: number; name?: string; notes?: string }) =>
    request<FarmArea>('/farm-areas/' + encodeURIComponent(id), { method: 'PATCH', authenticated: true, body: JSON.stringify(payload) }),
  deleteFarmArea: (id: string, expectedVersion: number) =>
    request<{ status: string }>('/farm-areas/' + encodeURIComponent(id) + '?expected_version=' + expectedVersion, { method: 'DELETE', authenticated: true }),
  saveAnalysis: (payload: { request_id: string; area_id?: string; parameters: Record<string, unknown> }) =>
    request<AnalysisRecord>('/analysis-history', { method: 'POST', authenticated: true, body: JSON.stringify(payload) }),
  getAnalysisHistory: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<AnalysisRecord>>('/analysis-history?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  getAnalysis: (id: string, signal?: AbortSignal) =>
    request<AnalysisRecord>('/analysis-history/' + encodeURIComponent(id), { authenticated: true, signal }),
  deleteAnalysis: (id: string) =>
    request<{ status: string }>('/analysis-history/' + encodeURIComponent(id), { method: 'DELETE', authenticated: true }),
  reanalyze: (id: string, request_id: string) =>
    request<AnalysisRecord>('/analysis-history/' + encodeURIComponent(id) + '/reanalyze', {
      method: 'POST', authenticated: true, body: JSON.stringify({ request_id }),
    }),
  getPlans: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<CultivationPlan>>('/cultivation-plans?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  createPlan: (payload: Record<string, unknown>) =>
    request<CultivationPlan>('/cultivation-plans', { method: 'POST', authenticated: true, body: JSON.stringify(payload) }),
  transitionPlan: (id: string, expected_version: number, status: CultivationPlan['status']) =>
    request<CultivationPlan>('/cultivation-plans/' + encodeURIComponent(id) + '/status', {
      method: 'PATCH', authenticated: true, body: JSON.stringify({ expected_version, status }),
    }),
  deletePlan: (id: string, expectedVersion: number) =>
    request<{ status: string }>('/cultivation-plans/' + encodeURIComponent(id) + '?expected_version=' + expectedVersion, {
      method: 'DELETE', authenticated: true,
    }),
  getFeedbacks: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<FeedbackRecord>>('/feedbacks?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  createFeedback: (message: string, analysis_id?: string, category='OTHER') =>
    request<FeedbackRecord>('/feedbacks', { method: 'POST', authenticated: true, body: JSON.stringify({ message, analysis_id,category }) }),
  feedbackDetail:(id:string,signal?:AbortSignal)=>request<FeedbackRecord>('/feedbacks/'+encodeURIComponent(id),{authenticated:true,signal,cache:'no-store'}),
  adminFeedbackDetail:(id:string,signal?:AbortSignal)=>request<FeedbackRecord>('/admin/feedbacks/'+encodeURIComponent(id),{authenticated:true,signal,cache:'no-store'}).then(r=>({...r,id:r.id||(r as unknown as {_id:string})._id})),
  supplementFeedback:(id:string,expected_version:number,message:string)=>request<FeedbackRecord>('/feedbacks/'+encodeURIComponent(id)+'/messages',{method:'POST',authenticated:true,body:JSON.stringify({expected_version,message})}),
  feedbackInbox:(page:number,status='',search='')=>request<ApiPage<FeedbackRecord>>('/admin/feedbacks?'+new URLSearchParams({page:String(page),limit:'10',...(status?{status}:{}),search}),{authenticated:true}),
  deleteFeedback:(id:string,version:number)=>request('/admin/feedbacks/'+encodeURIComponent(id)+'?expected_version='+version,{method:'DELETE',authenticated:true}),
  notifications:()=>request<{data:{_id:string;feedback_id:string;message:string;read:boolean}[];unread:number}>('/notifications',{authenticated:true}),
  readNotifications:(key?:string)=>request('/notifications/read'+(key?'?key='+encodeURIComponent(key):''),{method:'POST',authenticated:true}),
  getAdminOverview: (signal?: AbortSignal,period='30d',water='rainfed',dataMode:'production'|'qa100'|'all'='production') => request<AdminOverview>('/admin/overview?'+new URLSearchParams({period,water_regime:water,data_mode:dataMode}), { authenticated: true, signal }),
  getAdminUsers: (page = 1, signal?: AbortSignal, search='', role='', active='') =>
    request<ApiPage<AdminUser>>('/admin/users?' + new URLSearchParams({ page: String(page), limit: '10',search,...(role?{role}:{}),...(active?{active}:{}) }), { authenticated: true, signal }),
  setUserActive: (id: string, active: boolean) =>
    request<{ id: string; active: boolean }>('/admin/users/' + encodeURIComponent(id) + '/status', {
      method: 'PATCH', authenticated: true, body: JSON.stringify({ active }),
    }),
  getAdminFeedbacks: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<FeedbackRecord>>('/admin/feedbacks?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  updateAdminFeedback: (id: string, expected_version: number, status: FeedbackRecord['status'], response: string) =>
    request<FeedbackRecord>('/admin/feedbacks/' + encodeURIComponent(id), {
      method: 'PATCH', authenticated: true, body: JSON.stringify({ expected_version, status, response }),
    }),
  getAdminAuditLogs: (page = 1, signal?: AbortSignal) =>
    request<ApiPage<Record<string, unknown>>>('/admin/audit-logs?' + new URLSearchParams({ page: String(page), limit: '20' }), { authenticated: true, signal }),
  refreshNews: () => request<{ result: string; status: NewsStatus }>('/admin/news/refresh', {
    method: 'POST', authenticated: true, body: JSON.stringify({}),
  }),
}
