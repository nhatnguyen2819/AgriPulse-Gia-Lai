"""Bounded process-local operational observations; never records request data."""
import os
import json
import logging
import re
import time
from uuid import uuid4
from collections import defaultdict, deque
from datetime import datetime, timezone
from threading import RLock

WINDOW = max(60, int(os.getenv('MONITOR_WINDOW_SEC', '900')))
MIN_SAMPLES = max(5, int(os.getenv('MONITOR_MIN_SAMPLES', '20')))
ERROR_RATIO = float(os.getenv('MONITOR_ERROR_RATIO', '0.2'))
SLOW_SEC = float(os.getenv('MONITOR_SLOW_SEC', '3'))
_lock = RLock()
_samples = defaultdict(lambda: deque(maxlen=1000))
_issues = {}
_logger=logging.getLogger('agripulse.requests')
if not _logger.handlers:
    handler=logging.StreamHandler()
    handler.setFormatter(logging.Formatter('%(message)s'))
    _logger.addHandler(handler)
_logger.setLevel(logging.INFO)
_logger.propagate=False
LABELS = {'search':'Tìm kiếm địa danh', 'dss':'Phân tích DSS', 'calendar':'Lịch mùa vụ',
    'save':'Lưu dữ liệu canh tác', 'auth':'Xác thực và phân quyền', 'api':'Dịch vụ API'}

def category(path):
    if 'geocod' in path or 'location' in path or path.endswith(('/search','/locate')): return 'search'
    if 'calendar' in path: return 'calendar'
    if 'analysis-history' in path or 'cultivation-logs' in path: return 'save'
    if 'recommend' in path or 'grid' in path: return 'dss'
    if '/auth/' in path or '/admin/' in path: return 'auth'
    return 'api'

def observe(key, failed, severity, message, known=True, occurrences=None):
    with _lock:
        if not known: return
        now = datetime.now(timezone.utc).isoformat()
        old = _issues.get(key)
        if failed:
            if not old or old['state'] == 'RESOLVED':
                old = dict(key=key, first_seen=now, count=0)
            old.update(message=message, severity=severity, function=message.split(':')[0],
                last_seen=now, state='ACTIVE', kind='administrative' if severity=='action' else 'technical')
            old['count'] = occurrences if occurrences is not None else old['count'] + 1
            _issues[key] = old
        elif old:
            old.update(state='RESOLVED', last_seen=now)

def record(group, status, elapsed, qa=False):
    if qa: return
    with _lock:
        now=time.monotonic(); rows=_samples[group]
        rows.append((now,status,elapsed))
        while rows and rows[0][0]<now-WINDOW: rows.popleft()
        if len(rows)<MIN_SAMPLES: return
        errors=sum(s>=500 for _,s,_ in rows)
        slow=sum(t>SLOW_SEC for _,_,t in rows)
        denied=sum(s in (401,403,429) for _,s,_ in rows)
        for suffix, bad, count, message in (
            ('errors',errors/len(rows)>=ERROR_RATIO,errors,'Tỷ lệ lỗi tăng cao'),
            ('slow',slow/len(rows)>=ERROR_RATIO,slow,'Phản hồi chậm'),
            ('access',group=='auth' and denied>=MIN_SAMPLES and denied/len(rows)>=0.8,denied,'Nhiều yêu cầu xác thực bị từ chối')):
            observe(group+':'+suffix,bad,'warning',LABELS[group]+': '+message,occurrences=count)

def active():
    with _lock:
        return sorted([dict(v) for v in _issues.values() if v['state']=='ACTIVE'],
            key=lambda x: ({'critical':0,'warning':1,'action':2}[x['severity']],x['first_seen']))

class MonitoringMiddleware:
    def __init__(self, app): self.app=app
    async def __call__(self, scope, receive, send):
        if scope['type']!='http': return await self.app(scope,receive,send)
        start=time.monotonic(); status=500; request_id=uuid4().hex; exception_type=None
        scope.setdefault('state',{})['request_id']=request_id
        async def wrapped(message):
            nonlocal status
            if message['type']=='http.response.start':
                status=message['status']
                headers=[(k,v) for k,v in message.get('headers',[]) if k.lower()!=b'x-request-id']
                message={**message,'headers':headers+[(b'x-request-id',request_id.encode())]}
            await send(message)
        try: await self.app(scope,receive,wrapped)
        except Exception as error:
            exception_type=type(error).__name__
            raise
        finally:
            user=scope.get('state',{}).get('monitor_qa',False)
            elapsed=time.monotonic()-start
            record(category(scope.get('path','')),status,elapsed,user)
            exception_type=scope.get('state',{}).get('monitor_exception',exception_type)
            if exception_type and not re.fullmatch(r'[A-Za-z0-9_]{1,80}',exception_type):exception_type='UnknownError'
            route=getattr(scope.get('route'),'path',None) or '/unmatched'
            _logger.log(logging.ERROR if status>=500 else logging.INFO,json.dumps({
                'timestamp':datetime.now(timezone.utc).isoformat(),'request_id':request_id,
                'method':scope.get('method'),'endpoint':route,'status':status,
                'duration_ms':round(elapsed*1000,2),'exception_type':exception_type,'qa':bool(user)},ensure_ascii=True))
