"""Fail-closed public release surface; no scientific artifact is approved yet."""
PUBLIC_PREFIXES = (
    '/api/auth', '/api/feedbacks', '/api/notifications',
    '/api/admin/users', '/api/admin/feedbacks', '/api/admin/overview',
    '/api/admin/audit-logs', '/api/admin/news/refresh',
    '/api/cultivation-logs', '/api/cultivation-seasons', '/api/admin/cultivation-summary',
    '/api/news', '/api/geocoding',
)
PUBLIC_EXACT = {'/api/health', '/api/summary', '/api/weather', '/api/capabilities',
    '/api/docs', '/api/docs/oauth2-redirect', '/api/redoc', '/api/openapi.json'}

def public_route_allowed(path):
    return path in PUBLIC_EXACT or any(path == prefix or path.startswith(prefix + '/')
        for prefix in PUBLIC_PREFIXES)
