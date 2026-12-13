import React, { useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { ArrowRight, CloudRain, Map, MapPin, Search, Sprout, Thermometer, Droplets, Sun, Moon, CloudSun, Cloud, CloudFog, CloudLightning, Snowflake, Wind } from 'lucide-react'
import { api, NewsPage, request } from '../api/client'
import { LocationSearch, useSelectedPosition } from '../components/LocationSearch'


type Weather = { available: boolean; updated_at?: string; current?: { time: string; temperature_c: number; humidity_pct: number; wind_kmh: number; weather_code: number; is_day: number }; daily?: { date: string; weather_code: number; max_c: number; min_c: number; precip_mm: number }[] }
const pendingWeather = new globalThis.Map<string, Promise<Weather>>()
const loadWeather = (lat: number, lon: number) => {
  const url = `/weather?latitude=${lat}&longitude=${lon}`
  if (!pendingWeather.has(url)) pendingWeather.set(url, request<Weather>(url).finally(() => pendingWeather.delete(url)))
  return pendingWeather.get(url)!
}
const weatherCondition = (code: number, isDay = 1) => {
  if (code === 0) return { Icon: isDay ? Sun : Moon, label: isDay ? 'Trời quang' : 'Đêm quang' }
  if (code <= 2) return { Icon: CloudSun, label: 'Ít mây' }
  if (code === 3) return { Icon: Cloud, label: 'Nhiều mây' }
  if (code === 45 || code === 48) return { Icon: CloudFog, label: 'Sương mù' }
  if (code >= 95) return { Icon: CloudLightning, label: 'Mưa dông' }
  if ((code >= 71 && code <= 77) || code === 85 || code === 86) return { Icon: Snowflake, label: 'Tuyết' }
  return { Icon: CloudRain, label: 'Mưa' }
}
const vietnamDate = (value: Date | string, withTime = false) => new Intl.DateTimeFormat('vi-VN', { timeZone: 'Asia/Ho_Chi_Minh', day: '2-digit', month: '2-digit', year: 'numeric', ...(withTime ? { hour: '2-digit', minute: '2-digit' } as const : {}) }).format(typeof value === 'string' ? new Date(value) : value)
const format = (value: number | null, unit: string) => value == null ? 'Chưa có dữ liệu' : `${value.toLocaleString('vi-VN', { maximumFractionDigits: 1 })} ${unit}`
const published = (value: string | null) => value && !Number.isNaN(Date.parse(value)) ? new Date(value).toLocaleDateString('vi-VN') : 'Chưa có ngày đăng'

export default function DashboardPage() {
  const navigate = useNavigate()
  const [selectedPosition, setPosition] = useSelectedPosition()
  const position = selectedPosition || { lat: 13.9833, lon: 108.0, label: 'Pleiku, Gia Lai', source: 'manual' }
  const [weather, setWeather] = useState<Weather | null>(null)
  const [now, setNow] = useState(new Date())
  const [news, setNews] = useState<NewsPage | null>(null)
  const [newsError, setNewsError] = useState(false)
  const [category, setCategory] = useState('')
  useEffect(() => {
    const controller = new AbortController()
    api.getNews({ limit: 6, category }, controller.signal).then(data => { if (!controller.signal.aborted) setNews(data) })
      .catch(() => { if (!controller.signal.aborted) setNewsError(true) })
    return () => controller.abort()
  }, [category])
  useEffect(() => {
    let cancelled = false, busy = false
    setWeather(null)
    const refresh = async () => {
      if (busy || document.visibilityState === 'hidden') return
      busy = true
      try {
        const data = await loadWeather(position.source === 'gps' ? Number(position.lat.toFixed(2)) : position.lat, position.source === 'gps' ? Number(position.lon.toFixed(2)) : position.lon)
        if (!cancelled) { setWeather(data); setNow(new Date()) }
      } catch { if (!cancelled) { setWeather(null); setNow(new Date()) } }
      finally { busy = false }
    }
    void refresh()
    const timer = window.setInterval(() => { void refresh() }, 15 * 60 * 1000)
    const visible = () => { if (document.visibilityState === 'visible') void refresh() }
    document.addEventListener('visibilitychange', visible)
    return () => { cancelled = true; clearInterval(timer); document.removeEventListener('visibilitychange', visible) }
  }, [position.lat, position.lon])
  const current = weather?.available ? weather.current : null
  const daily = weather?.available ? weather.daily || [] : []
  const condition = current ? weatherCondition(current.weather_code, current.is_day) : null
  return <div className="page-stack home-page">
    <section className="dashboard-hero home-hero" aria-label="Tra cứu canh tác và khí hậu">
      <div className="hero-copy">
        <h1>Chọn đúng cây trồng.<br /><em>Đúng nơi, đúng thời vụ.</em></h1>
        <LocationSearch onSelect={setPosition} onMap={() => { if (!selectedPosition) setPosition({ ...position, source: 'manual' }); navigate('/map') }} />

      </div>
      <div className="home-climate">
        <div className="section-heading"><div><h2>Thời tiết hôm nay</h2><p className="home-weather-location">{position.label}</p><time>{vietnamDate(now)}</time></div>{condition && <condition.Icon size={36} aria-label={condition.label} />}</div>
        {current ? <>
          <div className="home-weather-current"><strong>{format(current.temperature_c, '°C')}</strong><span>{condition?.label}</span><small>Cao nhất {format(daily[0]?.max_c ?? null, '°C')} · Thấp nhất {format(daily[0]?.min_c ?? null, '°C')}</small></div>
          <div className="home-climate-metrics">
            <div><Droplets size={20} /><strong>{format(current.humidity_pct, '%')}</strong><span>Độ ẩm</span></div>
            <div><CloudRain size={20} /><strong>{format(daily[0]?.precip_mm ?? null, 'mm')}</strong><span>Lượng mưa trong ngày</span></div>
            <div><Wind size={20} /><strong>{format(current.wind_kmh, 'km/h')}</strong><span>Tốc độ gió</span></div>
          </div>
          <div className="home-forecast"><h3>Dự báo thời tiết 7 ngày</h3><div className="home-forecast-days">{daily.map(row => { const { Icon, label } = weatherCondition(row.weather_code); return <div key={row.date}><time dateTime={row.date}>{vietnamDate(row.date + 'T00:00:00+07:00').slice(0, 5)}</time><Icon size={20} aria-label={label} /><span>{format(row.max_c, '°')} / {format(row.min_c, '°')}</span><small>{format(row.precip_mm, 'mm')}</small></div> })}</div></div>
          <p className="home-climate-source">Cập nhật {weather?.updated_at && vietnamDate(weather.updated_at, true)}</p>
        </> : <p className="home-weather-empty" role="status">Chưa có thông tin thời tiết</p>}
        <a className="home-climate-source" href="https://open-meteo.com/" target="_blank" rel="noopener noreferrer">Nguồn: Open-Meteo</a>
      </div>
    </section>
    <section className="home-news" aria-labelledby="home-news-heading">
      <div className="section-heading"><h2 id="home-news-heading">Tin tức nông nghiệp</h2><Link className="text-link" to="/news">Xem tất cả<ArrowRight size={16} /></Link></div>
      {(news?.categories.length || 0) > 1 && <div className="home-news-filters" aria-label="Lọc tin tức">{['', ...(news?.categories || [])].map(item => <button type="button" className={'button ' + (category === item ? '' : 'secondary')} key={item} aria-pressed={category === item} onClick={() => { setNewsError(false); setCategory(item) }}>{item || 'Tất cả'}</button>)}</div>}
      {newsError ? <p role="status">Chưa tải được tin tức. Vui lòng quay lại sau.</p> : !news ? <p role="status">Đang tải tin tức…</p> : news.articles.length ? <div className="home-news-grid">{news.articles.map(article => <article className="panel home-news-card" key={article.id}>
        <div className="home-news-art" aria-hidden="true">{article.image_url && <img key={article.image_url} src={article.image_url} alt="" loading="lazy" decoding="async" width={640} height={360} referrerPolicy="no-referrer" onError={event => { event.currentTarget.style.display = 'none' }} />}<Sprout size={58} strokeWidth={1.3} /></div>
        <div className="home-news-copy"><div className="section-heading"><span className="badge">{article.category}</span><time dateTime={article.published_at || undefined}>{published(article.published_at)}</time></div><h3>{article.title}</h3>{article.summary && <p>{article.summary}</p>}<div className="home-news-footer"><small>{article.source_name}</small><a className="text-link" href={article.source_url} target="_blank" rel="noopener noreferrer">Đọc tiếp<ArrowRight size={15} /></a></div></div>
      </article>)}</div> : <p>Chưa có tin tức mới.</p>}
    </section>
  </div>
}
