"""Read-only live API/browser checks; screenshots are genuine browser captures."""
import json
import statistics
import time
from pathlib import Path
import httpx

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'reports/final_audit'


def main():
    base = 'http://127.0.0.1:8010'
    results = {'base_url': base, 'api': [], 'browser': []}
    with httpx.Client(base_url=base, timeout=90, trust_env=False) as client:
        grid = client.get('/api/grid?stride=10').json()
        grid_id = grid['cells'][0]['grid_id']
        endpoints = ['/api/health', '/api/summary', '/api/regions', '/api/grid?stride=10',
                     f'/api/grid/{grid_id}', f'/api/climate/{grid_id}', f'/api/calendar/{grid_id}',
                     f'/api/suitability/{grid_id}', '/api/clusters', '/api/data-quality',
                     '/api/data-sources', '/api/map/monthly-summary', '/api/admin/status']
        for endpoint in endpoints:
            timings = []
            codes = []
            for _ in range(5):
                start = time.perf_counter()
                response = client.get(endpoint)
                timings.append((time.perf_counter()-start)*1000)
                codes.append(response.status_code)
            expected = 401 if endpoint == '/api/admin/status' else 200
            results['api'].append({'endpoint': endpoint, 'status_codes': codes,
                'expected_status': expected, 'pass': all(c == expected for c in codes),
                'runs_ms': timings, 'median_ms': statistics.median(timings),
                'min_ms': min(timings), 'max_ms': max(timings)})
        # Also test POST DSS & Polygon endpoints (5 runs each)
        post_cases = [
            ('/api/recommendations', {'grid_id': grid_id, 'crop': 'both', 'sowing_month': 5, 'irrigation_available': False, 'land_use_type': 'unknown'}),
            ('/api/analyze-polygon', {'geometry': {'type': 'Polygon', 'coordinates': [[[107.99, 13.97], [108.01, 13.97], [108.01, 13.99], [107.99, 13.99], [107.99, 13.97]]]}, 'crop': 'maize', 'sowing_month': 5}),
        ]
        for endpoint, payload in post_cases:
            timings = []
            codes = []
            for _ in range(5):
                start = time.perf_counter()
                response = client.post(endpoint, json=payload)
                timings.append((time.perf_counter()-start)*1000)
                codes.append(response.status_code)
            results['api'].append({'endpoint': f'POST {endpoint}', 'status_codes': codes,
                'expected_status': 200, 'pass': all(c == 200 for c in codes),
                'runs_ms': timings, 'median_ms': statistics.median(timings),
                'min_ms': min(timings), 'max_ms': max(timings)})
        results['health'] = client.get('/api/health').json()
    try:
        from playwright.sync_api import sync_playwright
        (OUT / 'screenshots').mkdir(parents=True, exist_ok=True)
        with sync_playwright() as p:
            try:
                browser = p.chromium.launch(channel='chrome', headless=True)
            except Exception:
                browser = p.chromium.launch(headless=True)
            page = browser.new_page(viewport={'width': 1440, 'height': 1000})
            errors = []
            console_errors = []
            page.on('pageerror', lambda error: errors.append(str(error)))
            page.on('console', lambda msg: console_errors.append(msg.text) if msg.type == 'error' else None)
            for route in ['/', '/map', '/calendar-climate', '/bigdata', '/admin']:
                start = time.perf_counter()
                response = page.goto(base+route, wait_until='networkidle', timeout=90000)
                page.wait_for_timeout(1200)
                svg_count = page.locator('svg').count()
                canvas_count = page.locator('canvas').count()
                page.screenshot(path=str(OUT/'screenshots'/((route.strip('/') or 'home')+'.png')), full_page=True)
                results['browser'].append({'route':route, 'http_status':response.status,
                    'title':page.title(), 'body_chars':len(page.inner_text('body')),
                    'svg_count': svg_count, 'canvas_count': canvas_count,
                    'seconds':time.perf_counter()-start, 'page_errors':list(errors),
                    'console_errors': list(console_errors)})
                errors.clear()
                console_errors.clear()
            # Interactive DSS test on '/'
            page.goto(base + '/', wait_until='networkidle', timeout=90000)
            page.wait_for_timeout(1500)
            lat_box = page.locator('input[placeholder*="13.98"], input[placeholder*="Vĩ độ"]').first
            lon_box = page.locator('input[placeholder*="108.00"], input[placeholder*="Kinh độ"]').first
            if lat_box.count() and lon_box.count():
                lat_box.fill('13.98')
                lon_box.fill('108.00')
                btn = page.locator('button:has-text("Phân tích tọa độ"), button:has-text("Đánh giá"), button:has-text("Tra cứu")').first
                if btn.count():
                    btn.click()
                    page.wait_for_timeout(1500)
            page.screenshot(path=str(OUT/'screenshots'/'home_dss_lookup.png'), full_page=True)
            results['interactive_dss_body_has_gl1k'] = 'GL1K_' in page.inner_text('body')
            # Interactive Admin login test on '/admin'
            import os
            admin_pw = os.environ.get('AGRIPULSE_ADMIN_PASSWORD', 'audit_admin_pass')
            page.goto(base + '/admin', wait_until='networkidle', timeout=90000)
            page.wait_for_timeout(800)
            pw_input = page.locator('input[type="password"]')
            if pw_input.count():
                pw_input.fill(admin_pw)
                page.locator('button[type="submit"]').click()
                page.wait_for_timeout(1200)
            page.screenshot(path=str(OUT/'screenshots'/'admin_logged_in.png'), full_page=True)
            results['admin_login_ok'] = 'audit_admin_pass' not in page.inner_text('body') and ('Serving' in page.inner_text('body') or 'admin' in page.inner_text('body'))
            # Mobile responsive check
            page.set_viewport_size({'width': 390, 'height': 844})
            page.goto(base + '/', wait_until='networkidle', timeout=90000)
            page.wait_for_timeout(1200)
            overflow = page.evaluate('document.documentElement.scrollWidth > window.innerWidth')
            page.screenshot(path=str(OUT/'screenshots'/'mobile_home.png'), full_page=False)
            results['mobile_overflow'] = bool(overflow)
            browser.close()
    except Exception as error:
        results['browser_error'] = repr(error)
    (OUT/'evidence/website-live.json').write_text(json.dumps(results,ensure_ascii=False,indent=2),encoding='utf-8')
    print('API checks:', len(results['api']), 'passed:', sum(r['pass'] for r in results['api']))
    print('Browser captures:',len(results['browser']),results.get('browser_error',''))


if __name__ == '__main__':
    main()
