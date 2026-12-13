# -*- coding: utf-8 -*-
"""RSS chính thống: cache RAM hữu hạn, không ghi bài viết vào database hoặc đĩa."""

import hashlib
import json
import re
import threading
import time
import unicodedata
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from html import unescape
from html.parser import HTMLParser
from typing import List, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit, urljoin

import requests
from fastapi import APIRouter, Body, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from .auth import require_admin
from .config import NEWS_MAX_ARTICLES, NEWS_REFRESH_INTERVAL_MINUTES

SOURCE_NAME = "Báo Nông nghiệp và Môi trường"
SOURCE_URL = "https://nongnghiepmoitruong.vn"
FEED_URL = SOURCE_URL + "/trong-trot.rss"
TERMS_URL = SOURCE_URL + "/main-rss.html"
CATEGORY = "Trồng trọt"
MAX_FEED_BYTES = 2 * 1024 * 1024
router = APIRouter(prefix="/api", tags=["News"])


class Article(BaseModel):
    id: str
    title: str
    summary: Optional[str]
    source_name: str
    source_url: str
    image_url: Optional[str]
    category: str
    published_at: Optional[datetime]


class NewsStatus(BaseModel):
    source_name: str
    feed_url: str
    terms_url: str
    source_status: str
    article_count: int
    last_attempt_at: Optional[datetime]
    last_success_at: Optional[datetime]
    next_attempt_at: Optional[datetime]
    last_error: Optional[str]
    updating: bool
    refresh_interval_minutes: int
    max_articles: int
    cache_scope: str = "process"
    source_latest_published_at: Optional[datetime]


class NewsRefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NewsRefresh(BaseModel):
    result: str
    status: NewsStatus


class NewsPage(BaseModel):
    articles: List[Article]
    total: int
    page: int
    limit: int
    categories: List[str]
    status: NewsStatus


class FeedFailure(Exception):
    def __init__(self, code, retry_after=None):
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.hidden = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.hidden += 1

    def handle_endtag(self, tag):
        if tag in ("script", "style") and self.hidden:
            self.hidden -= 1

    def handle_data(self, data):
        if not self.hidden:
            self.parts.append(data)


def plain_text(value, limit):
    text = value or ""
    for _ in range(3):
        decoded = unescape(text)
        if decoded == text:
            break
        text = decoded
    parser = PlainText()
    parser.feed(text)
    text = unicodedata.normalize("NFC", " ".join(" ".join(parser.parts).split()))
    text = "".join(c for c in text if not unicodedata.category(c).startswith("C"))
    return text[:limit].replace("<", "‹").replace(">", "›") or None


def article_url(value):
    try:
        value = (value or "").strip()
        if any(ord(c) < 32 for c in value) or "\\" in value:
            return None
        url = urlsplit(value)
        if url.scheme not in ("https", "http") or url.hostname not in (
                "nongnghiepmoitruong.vn", "www.nongnghiepmoitruong.vn"):
            return None
        if url.username or url.password or url.port not in (None, 80, 443):
            return None
        if not url.path.endswith(".html"):
            return None
        query = [(k, v) for k, v in parse_qsl(url.query, keep_blank_values=True)
            if not k.lower().startswith("utm_") and k.lower() not in ("fbclid", "gclid")]
        return urlunsplit(("https", "nongnghiepmoitruong.vn", url.path, urlencode(sorted(query)), ""))
    except ValueError:
        return None


def rss_image_url(value, base_url):
    """Only publisher/CDN thumbnails supplied in RSS, not arbitrary remote images."""
    try:
        value = unescape((value or '').strip())
        if not value or '\\' in value or any(ord(c) < 32 for c in value):
            return None
        url = urlsplit(urljoin(base_url, value))
        if url.scheme not in ('http', 'https') or url.username or url.password or url.port not in (None, 80, 443):
            return None
        own_host = url.hostname in ('nongnghiepmoitruong.vn', 'www.nongnghiepmoitruong.vn')
        own_cdn = url.hostname == 't.ex-cdn.com' and url.path.startswith('/nongnghiepmoitruong.vn/')
        if not (own_host or own_cdn) or not re.search(r'\.(?:jpe?g|png|webp|gif|avif)$', url.path, re.I):
            return None
        return urlunsplit(('https', url.netloc, url.path, url.query, ''))
    except ValueError:
        return None


class RssImages(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.urls = []

    def handle_starttag(self, tag, attrs):
        if tag == 'img':
            attributes = dict(attrs)
            for key in ('src', 'data-src'):
                if attributes.get(key):
                    self.urls.append(attributes[key])


def rss_image(item, base_url):
    media = '{http://search.yahoo.com/mrss/}'
    candidates = []
    for tag in ('content', 'thumbnail'):
        for node in item.iter(media + tag):
            if node.get('medium', 'image') == 'image' and node.get('type', 'image/').startswith('image/'):
                candidates.append(node.get('url'))
    for node in item.findall('enclosure'):
        if node.get('type', '').startswith('image/'):
            candidates.append(node.get('url'))
    parser = RssImages()
    for text in (item.findtext('{http://purl.org/rss/1.0/modules/content/}encoded'), item.findtext('description')):
        parser.feed(unescape(text or ''))
    candidates.extend(parser.urls)
    return next((url for value in candidates if (url := rss_image_url(value, base_url))), None)


def parse_feed(payload):
    if len(payload) > MAX_FEED_BYTES:
        raise FeedFailure("INVALID_FEED")
    try:
        text = payload.decode("utf-8-sig")
        if "\x00" in text or re.search(r"<!\s*(DOCTYPE|ENTITY)", text, re.I):
            raise FeedFailure("INVALID_FEED")
        root = ET.fromstring(text)
        channel = root.find("channel") if root.tag == "rss" else None
        if channel is None:
            raise FeedFailure("INVALID_FEED")
        records = {}
        for item in channel.findall("item")[:1000]:
            title = plain_text(item.findtext("title"), 300)
            url = article_url(item.findtext("link"))
            if not title or not url:
                continue
            published = None
            raw_date = item.findtext("pubDate")
            if raw_date:
                try:
                    date = parsedate_to_datetime(raw_date.strip())
                    if date.tzinfo is not None:
                        published = date.astimezone(timezone.utc).isoformat()
                except (ValueError, TypeError, OverflowError):
                    pass
            record = {"id": hashlib.sha256(url.encode("utf-8")).hexdigest(), "title": title,
                "summary": plain_text(item.findtext("description"), 400), "source_name": SOURCE_NAME,
                "source_url": url, "image_url": rss_image(item, url), "category": CATEGORY, "published_at": published}
            if url not in records or (published or "") > (records[url]["published_at"] or ""):
                records[url] = record
        if not records:
            raise FeedFailure("EMPTY_OR_INVALID_FEED")
        return sorted(records.values(), key=lambda r: (r["published_at"] is not None,
            r["published_at"] or "", r["source_url"]), reverse=True)
    except (ET.ParseError, RecursionError, UnicodeError):
        raise FeedFailure("INVALID_FEED")


def fetch_feed():
    # requests không retry mặc định; không theo redirect hoặc dùng cookie/credentials.
    with requests.Session() as session:
        session.trust_env = False
        with session.get(FEED_URL, timeout=(3, 8), stream=True, allow_redirects=False,
                headers={"User-Agent": "AgriPulse-GiaLai/1.0 RSS Reader",
                    "Accept": "application/rss+xml, application/xml, text/xml"}) as response:
            if response.status_code != 200:
                retry_after = None
                if response.status_code == 429:
                    value = response.headers.get("Retry-After", "")
                    try:
                        retry_after = max(0, int(value))
                    except ValueError:
                        try:
                            retry_after = max(0, (parsedate_to_datetime(value) - datetime.now(timezone.utc)).total_seconds())
                        except (ValueError, TypeError, OverflowError):
                            pass
                code = "SOURCE_RATE_LIMITED" if response.status_code == 429 else "SOURCE_HTTP_ERROR"
                raise FeedFailure(code, retry_after)
            if not any(t in response.headers.get("Content-Type", "").lower() for t in ("xml", "rss")):
                raise FeedFailure("INVALID_CONTENT_TYPE")
            body = bytearray()
            started = time.monotonic()
            for chunk in response.iter_content(16384):
                if time.monotonic() - started > 15:
                    raise FeedFailure("SOURCE_TIMEOUT")
                if len(body) + len(chunk) > MAX_FEED_BYTES:
                    raise FeedFailure("FEED_TOO_LARGE")
                body.extend(chunk)
            return parse_feed(bytes(body))


class NewsFeedService:
    def __init__(self):
        self._lock = threading.Lock()
        self._refresh_lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = None
        self._articles = []
        self._last_attempt = None
        self._last_success = None
        self._next_attempt = None
        self._last_error = None
        self._updating = False

    def start(self):
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = threading.Thread(target=self._run, name="agripulse-news", daemon=True)
            self._thread.start()

    def stop(self):
        self._stop.set()
        with self._lock:
            thread = self._thread
        if thread is not None:
            thread.join(timeout=25)

    def _run(self):
        while not self._stop.is_set():
            self.refresh()
            with self._lock:
                due = self._next_attempt
            wait = max(1, (due - datetime.now(timezone.utc)).total_seconds()) if due else 60
            if self._stop.wait(wait):
                break

    def refresh(self):
        if not self._refresh_lock.acquire(blocking=False):
            return {"result": "IN_PROGRESS", "status": self.status()}
        try:
            now = datetime.now(timezone.utc)
            with self._lock:
                if self._next_attempt and now < self._next_attempt:
                    return {"result": "COOLDOWN", "status": self._status(now)}
                self._last_attempt = now
                self._next_attempt = now + timedelta(minutes=NEWS_REFRESH_INTERVAL_MINUTES)
                self._updating = True
            outcome, failure = "UPDATED", None
            try:
                records = fetch_feed()
                # Kiểm tra trước khi thay snapshot RAM; không giữ HTML hoặc body RSS.
                checked = [Article.model_validate(row).model_dump(mode="json") for row in records[:NEWS_MAX_ARTICLES]]
                if not checked:
                    raise FeedFailure("EMPTY_OR_INVALID_FEED")
                with self._lock:
                    self._articles = checked
                    self._last_success = datetime.now(timezone.utc)
                    self._last_error = None
            except requests.Timeout:
                failure = FeedFailure("SOURCE_TIMEOUT")
            except requests.RequestException:
                failure = FeedFailure("SOURCE_NETWORK_ERROR")
            except FeedFailure as error:
                failure = error
            except Exception:
                # Không đưa URL lỗi, nội dung nguồn hoặc thông tin môi trường vào response.
                failure = FeedFailure("INVALID_FEED")
            finally:
                with self._lock:
                    if failure is not None:
                        self._last_error = failure.code
                        if failure.retry_after is not None:
                            seconds = max(NEWS_REFRESH_INTERVAL_MINUTES * 60, min(failure.retry_after, 86400))
                            self._next_attempt = datetime.now(timezone.utc) + timedelta(seconds=seconds)
                        outcome = "FAILED"
                    self._updating = False
            return {"result": outcome, "status": self.status()}
        finally:
            self._refresh_lock.release()

    def _status(self, now):
        if not self._articles:
            state = "UPDATING" if self._updating else "UNAVAILABLE"
        elif self._last_error or not self._last_success or (now - self._last_success).total_seconds() >= NEWS_REFRESH_INTERVAL_MINUTES * 60:
            state = "STALE"
        else:
            state = "FRESH"
        dates = [row["published_at"] for row in self._articles if row["published_at"]]
        return {"source_name": SOURCE_NAME, "feed_url": FEED_URL, "terms_url": TERMS_URL,
            "source_status": state, "article_count": len(self._articles),
            "last_attempt_at": self._last_attempt, "last_success_at": self._last_success,
            "next_attempt_at": self._next_attempt, "last_error": self._last_error,
            "updating": self._updating, "refresh_interval_minutes": NEWS_REFRESH_INTERVAL_MINUTES,
            "max_articles": NEWS_MAX_ARTICLES, "cache_scope": "process",
            "source_latest_published_at": max(dates) if dates else None}

    def status(self):
        with self._lock:
            return self._status(datetime.now(timezone.utc))

    def page(self, q, category, page, limit):
        with self._lock:
            records = list(self._articles)
            status = self._status(datetime.now(timezone.utc))
        categories = sorted({row["category"] for row in records})
        search = unicodedata.normalize("NFC", q).casefold().strip()
        records = [r for r in records if (not category or r["category"] == category) and
            (not search or search in (r["title"] + " " + (r["summary"] or "")).casefold())]
        return {"articles": records[(page - 1) * limit:page * limit], "total": len(records),
            "page": page, "limit": limit, "categories": categories, "status": status}


news_service = NewsFeedService()


@router.get("/news", response_model=NewsPage)
def get_news(q: str = Query("", max_length=120), category: Optional[str] = Query(None, max_length=120),
        page: int = Query(1, ge=1, le=10000), limit: int = Query(15, ge=1, le=15)):
    result = news_service.page(q, category, page, limit)
    from .config import PUBLIC_MODE
    if PUBLIC_MODE:
        result = {**result, 'articles': [{**article, 'image_url': None} for article in result['articles']]}
    if result["status"]["source_status"] in ("UNAVAILABLE", "UPDATING"):
        return JSONResponse(status_code=503, content=json.loads(NewsPage.model_validate(result).model_dump_json()),
            headers={"Retry-After": "60"})
    return result


@router.get("/news/status", response_model=NewsStatus)
def get_news_status():
    return news_service.status()


@router.post("/admin/news/refresh", response_model=NewsRefresh)
def refresh_news(body: NewsRefreshRequest = Body(default=NewsRefreshRequest()),
        admin_user: str = Depends(require_admin)):
    result = news_service.refresh()
    if result["result"] == "IN_PROGRESS":
        raise HTTPException(status_code=409, detail="NEWS_REFRESH_IN_PROGRESS")
    return result

