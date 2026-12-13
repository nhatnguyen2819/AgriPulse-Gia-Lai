import React, { FormEvent, useEffect, useState } from 'react'
import { ExternalLink, Newspaper, Sprout } from 'lucide-react'
import { api, NewsPage as NewsPayload } from '../api/client'

const date = (value: string | null) => value
  ? new Intl.DateTimeFormat('vi-VN', { dateStyle: 'medium', timeStyle: 'short', timeZone: 'Asia/Ho_Chi_Minh' }).format(new Date(value))
  : 'Nguồn không cung cấp thời gian đăng'

export default function NewsPage() {
  const [query, setQuery] = useState('')
  const [category, setCategory] = useState('')
  const [page, setPage] = useState<NewsPayload | null>(null)
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [pageNumber, setPageNumber] = useState(1)

  const load = async (nextPage: number, search = query, selectedCategory = category, signal?: AbortSignal) => {
    setBusy(true)
    setError('')
    try {
      const data = await api.getNews({ q: search.trim(), category: selectedCategory, page: nextPage, limit: 15 }, signal)
      if (!signal?.aborted) {
        setPage(data)
        setPageNumber(nextPage)
      }
    } catch (failure) {
      if (!signal?.aborted) setError((failure as Error).message)
    } finally {
      if (!signal?.aborted) setBusy(false)
    }
  }

  useEffect(() => {
    const controller = new AbortController()
    void load(1, '', '', controller.signal)
    return () => controller.abort()
  }, [])

  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    void load(1)
  }

  return <div className="page-stack">
    <header className="page-heading">
      <h1>Tin tức trồng trọt</h1>
      <Newspaper aria-hidden="true" />
    </header>
    <form className="panel form-grid" onSubmit={submit}>
      <label>Tìm trong tiêu đề và tóm tắt<input value={query} onChange={event => setQuery(event.target.value)} maxLength={120} /></label>
      <label>Chuyên mục<select value={category} onChange={event => setCategory(event.target.value)}>
        <option value="">Tất cả chuyên mục</option>
        {(page?.categories || []).map(item => <option key={item} value={item}>{item}</option>)}
      </select></label>
      <button className="button" type="submit" disabled={busy}>{busy ? 'Đang tải…' : 'Lọc tin'}</button>
    </form>
    {error && <div className="notice error" role="alert">{error}</div>}
    {page && <section className="page-stack">
      <div className="section-heading"><h2>Kết quả từ nguồn</h2><span className="badge">{page.total.toLocaleString('vi-VN')} bài phù hợp</span></div>
      {page.articles.length ? page.articles.map(article => <article className="panel news-card" key={article.id}>
        <div className="home-news-art" aria-hidden="true">{article.image_url && <img key={article.image_url} src={article.image_url} alt="" loading="lazy" decoding="async" width={640} height={360} referrerPolicy="no-referrer" onError={event => { event.currentTarget.style.display = 'none' }} />}<Sprout size={58} strokeWidth={1.3} /></div>
        <div className="news-card-body">
        <div className="section-heading"><span className="badge">{article.category}</span><time dateTime={article.published_at || undefined}>{date(article.published_at)}</time></div>
        <h2>{article.title}</h2>
        {article.summary && <p>{article.summary}</p>}
        <div className="section-heading"><span className="muted">{article.source_name}</span>
          <a className="text-link" href={article.source_url} target="_blank" rel="noopener noreferrer">Mở bài gốc <ExternalLink size={15} aria-hidden="true" /></a>
        </div>
        </div>
      </article>) : <div className="panel"><p>Chưa có bài phù hợp. Hãy thử từ khóa khác hoặc quay lại sau.</p></div>}
      <div className="pagination">
        <button className="button secondary" disabled={busy || pageNumber <= 1} onClick={() => void load(pageNumber - 1)}>Trước</button>
        <span>Trang {pageNumber}</span>
        <button className="button secondary" disabled={busy || pageNumber * page.limit >= page.total} onClick={() => void load(pageNumber + 1)}>Sau</button>
      </div>
    </section>}
  </div>
}
