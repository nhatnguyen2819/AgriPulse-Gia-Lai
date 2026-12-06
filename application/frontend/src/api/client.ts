export interface User {
  id: string
  email: string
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
  source_status: string
  article_count: number
  last_success_at: string | null
  next_attempt_at: string | null
  refresh_interval_minutes: number
  last_error: string | null
}

interface Authentication {
  access_token: string
  expires_in_sec: number
  user?: User
}

const env = (import.meta as ImportMeta & { env: Record<string, string | undefined> }).env
const BASE = (env.VITE_API_BASE_URL || '/api').replace(/\/$/, '')
let token: string | null = null
let generation = 0
const expired = new Set<() => void>()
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
  500: 'Backend hoặc proxy trả lỗi HTTP 500. Vui lòng kiểm tra dịch vụ API.',
  502: 'Proxy không kết nối được Backend (HTTP 502).',
  504: 'Proxy chờ Backend quá hạn (HTTP 504).',
  503: 'Dịch vụ tạm thời không khả dụng. Vui lòng thử lại sau.',
}

export class ApiError extends Error {
  constructor(public status: number, public code: string, public retryAfter = 0) {
    super(status === 0 ? (code === 'TIMEOUT' ? 'Yêu cầu quá thời gian chờ.' : 'Không thể kết nối dịch vụ.')
      : messages[status] || 'Không thể hoàn thành yêu cầu.')
  }
}

export function setSessionToken(value: string | null) {
  token = value
  generation += 1
  cache.clear()
  cooldown.clear()
  for (const [key, entry] of pending) {
    if (key.startsWith('private:')) { entry.controller.abort(); pending.delete(key) }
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
  if (authenticated && !token) throw new ApiError(401, 'AUTH_REQUIRED')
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
    if (authenticated) headers.set('Authorization', 'Bearer ' + token)
    if (previous?.etag) headers.set('If-None-Match', previous.etag)
    let timedOut = false
    const timer = window.setTimeout(() => { timedOut = true; controller.abort() }, timeout)
    const promise = (async () => {
      try {
        const res = await fetch(BASE + path, { ...init, method, headers, signal: controller.signal, credentials: 'omit' })
        if (authenticated && epoch !== generation) throw new DOMException('Aborted', 'AbortError')
        if (res.status === 401 && authenticated) {
          setSessionToken(null)
          expired.forEach(listener => listener())
        }
        if (!res.ok && res.status !== 304) {
          let code = 'HTTP_' + res.status
          try {
            const body = await res.json()
            if (typeof body.detail === 'string' && /^[A-Z][A-Z0-9_]{1,80}$/.test(body.detail)) code = body.detail
          } catch { /* Never expose raw provider or validation payloads. */ }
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

export const api = {
  getHealth: (signal?: AbortSignal) => request<Health>('/health', { signal }),
  getSummary: (signal?: AbortSignal) => request<Summary>('/summary', { signal }),
  getNewsStatus: (signal?: AbortSignal) => request<NewsStatus>('/news/status', { signal }),
  register: (payload: { email: string; username: string; password: string; display_name: string }) =>
    request<User>('/auth/register', { method: 'POST', body: JSON.stringify(payload) }),
  login: (username: string, password: string, admin = false) =>
    request<Authentication>(admin ? '/admin/login' : '/auth/login', { method: 'POST', body: JSON.stringify({ username, password }) }),
  getMe: (signal?: AbortSignal) => request<User>('/auth/me', { authenticated: true, signal }),
  logout: () => request<{ status: string }>('/auth/logout', { method: 'POST', authenticated: true }),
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
  adminLogin: (username: string, password: string) => api.login(username, password, true),
  adminStatus: (_legacyToken?: string) => request<any>('/admin/status', { authenticated: true }),
  adminRefreshWeather: (_legacyToken?: string) => request<any>('/admin/refresh-weather', { method: 'POST', authenticated: true }),
}
