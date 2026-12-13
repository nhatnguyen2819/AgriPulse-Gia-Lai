# AgriPulse Gia Lai V1.0 — deployment handoff

Status: local preparation only. No commit, push, public deployment, production database initialization or ADMIN creation has been performed.

## Source and services

- Repository: https://github.com/nhatnguyen2819/AgriPulse-Gia-Lai ; branch `main`.
- Vercel Root Directory: `application/frontend`; Framework: Vite; Node.js: `24.x`; Install: `npm ci`; Build: `npm run build`; Output: `dist`.
- Render service: `agripulse-api`, Docker, Singapore, branch `main`, Root Directory empty, Dockerfile `deployment/Dockerfile`, build context repository root (`.`).
- Health Check Path: `/api/health`. Docker listens on `0.0.0.0:$PORT`, one worker. Render's service name alone does not verify its assigned public URL.
- `application/frontend/vercel.json` contains external `/api/:path*` rewrite and SPA fallback. Replace `https://agripulse-render.example.invalid` with the verified Render URL before deployment. No frontend API environment variable or secret is required.
- Existing VPS/docker-compose instructions are a different deployment topology; do not use their Caddy/frontend arrangement for this Vercel deployment.

## Render environment variables

Enter these explicitly in Render; never commit secret values:

| Variable | Production configuration |
|---|---|
| `AGRIPULSE_ENV` | `production` |
| `MONGODB_URI` | Secret Atlas connection string, using a dedicated database-scoped service account |
| `MONGODB_DATABASE` | `agripulse_prod` |
| `CORS_ORIGINS` | Exact HTTPS Vercel production origin and approved custom origins, comma separated, no trailing slash or wildcard |
| `AGRIPULSE_ALLOWED_HOSTS` | Verified Render hostname, plus any actual backend custom hostname, comma separated; no scheme/path/wildcard |
| `AGRIPULSE_BOOTSTRAP_ADMIN` | `false` |
| `AGRIPULSE_COOKIE_SECURE` | `true` |

Render provides `PORT`; do not replace it with a fixed port. `AGRIPULSE_ROOT=/app` is already set by Docker.

Optional variables: `FORWARDED_ALLOW_IPS` (only verified trusted proxy IPs/CIDRs; default loopback, never blindly `*`), `FORECAST_EXPIRE_HOURS` (24), `NEWS_REFRESH_INTERVAL_MINUTES` (60 minimum), `NEWS_MAX_ARTICLES` (15 maximum), `AGRIPULSE_GEOCODING_ENABLED` (`true` only after provider policy/contact setup), `AGRIPULSE_GEOCODING_CONTACT` (valid operator contact), `AGRIPULSE_GEOCODING_URL` (approved compatible provider), `MONITOR_WINDOW_SEC` (900), `MONITOR_MIN_SAMPLES` (20), `MONITOR_ERROR_RATIO` (0.2), `MONITOR_SLOW_SEC` (3).

Leave `AGRIPULSE_BOOTSTRAP_ADMIN_USERNAME`, `AGRIPULSE_BOOTSTRAP_ADMIN_PASSWORD`, `AGRIPULSE_BOOTSTRAP_ADMIN_EMAIL` and `AGRIPULSE_HDFS_WEB_URL` unset on the running service. No `VITE_` variable may contain credentials.

## Database isolation and initialization

`MONGODB_DATABASE` selects the database; it is no longer fixed to `agripulse`. Development defaults to `agripulse`. Preview/production require an explicit connection and database; they reject the development database. Development/preview reject reserved `agripulse_prod`. In hosted environments local `.env` and `atlas-credentials.env` are not read. Process environment wins in development, followed by root/deployment `.env`, then the local Atlas fallback.

Create a dedicated Atlas principal restricted to the production database and allow the verified Render outbound network addresses. Do not copy development users, sessions, QA fixtures or business collections. Existing `initialize_database()` creates the validators and indexes on an empty database, with persistent sessions and no session TTL deletion policy. Its execution against real production is deferred until approval.

ADMIN creation requires a separately approved, one-shot operator process using `initialize_database()` then `auth.bootstrap_admin()`, with credentials injected privately into that process only. This uses the existing scrypt mechanism. The production web server rejects `AGRIPULSE_BOOTSTRAP_ADMIN=true` at startup. No ADMIN or password was changed during preparation.

Use a separate Render preview service/database (for example `agripulse_preview`) and exact preview origins. Do not connect preview to production. Public production statistics reject QA/all data modes regardless of frontend requests; QA research exclusion remains intact.

## Proxy and session checks before release

All browser API calls use same-origin `/api`; Vite retains its localhost development proxy. Cookies remain HttpOnly, SameSite=Lax, Secure under hosted HTTPS, scoped to `/api`, without a cross-domain Domain attribute. CSRF checks use explicitly allowed frontend origins. Request logs contain UTC timestamp, generated request ID, route template, method, status, elapsed milliseconds and exception class; no query, body, credentials or precise coordinates.

Vercel API responses specify private/no-store, CDN no-store and rewrite caching disabled. Validate actual Set-Cookie propagation, Origin/Host headers, CSRF rejection, cookie restoration/logout/revocation and client-IP/rate-limit behavior through the real Vercel→Render chain after authorized staging deployment. Local simulation cannot certify the hosting proxy chain. Do not disable rate limits or trust arbitrary forwarded headers to make the test pass.

## Artifacts, rights and release blockers

The backend image includes the existing four Serving Parquet datasets, grid geometry, district geometry, six report CSVs, three model metadata/metrics files, forecast snapshot/status and data catalog. No Hadoop, Spark, HDFS, notebooks, training runtime, raw GIS raster or Windows/WSL mount is required.

**A clean Git checkout currently lacks `data/serving/grid_1km_web.geojson.gz`.** It is deliberately ignored because of the source boundary license; a local Docker build can use it, but GitHub→Render cannot reproduce that build yet. Do not force-add it. Obtain redistribution permission for GADM-derived geometry/Serving products or an approved lawful artifact-delivery arrangement before public deployment. Do not alter research data to bypass this blocker.

The tracked maize CSV is a Git LFS pointer (working file about 123 MiB); peanut CSV and raw landcover TIFF are about 91 and 90 MiB. No historical Git blob above 100 MiB was found. These research files are excluded from the Docker context, not deleted. Review LFS availability and existing unrelated research changes before selecting commits; never `git add .`.

Attribution in the existing UI must remain. OSM tiles require attribution, caching and a valid referrer; Nominatim has a maximum one request/second policy and no client autocomplete. Open-Meteo free service is for non-commercial use with attribution and request limits; commercial use requires an appropriate agreement. Publisher RSS/image availability does not itself grant redistribution rights; permission for public article thumbnails has not been established. Dataset/imagery rights remain a release decision for the owner.

References: [Render Docker](https://render.com/docs/docker), [Render web services](https://render.com/docs/web-services), [Vercel rewrites](https://vercel.com/docs/routing/rewrites), [Vercel Node versions](https://vercel.com/docs/functions/runtimes/node-js/node-js-versions), [GADM license](https://gadm.org/license.html), [OSM tiles](https://operations.osmfoundation.org/policies/tiles/), [Nominatim](https://operations.osmfoundation.org/policies/nominatim/), [Open-Meteo terms](https://open-meteo.com/en/terms).

## Files for a reviewed release commit

Deployment changes: `.gitignore`, `.dockerignore`, `deployment/Dockerfile`, `deployment/.env.example`, this handoff, `application/frontend/vercel.json`, `application/frontend/package.json`, `application/frontend/package-lock.json`, `application/frontend/src/api/client.ts`, `application/backend/config.py`, `mongodb.py`, `auth.py`, `main.py`, `business.py`, `monitoring.py`.

The accepted website itself has additional uncommitted frontend/backend files from earlier work. Include those runtime changes (including new ADMIN/feedback/notification/location components) after reviewing their diff; committing only the deployment files would omit accepted features. Keep private CSVs, local env files, logs, QA generation outputs and unrelated research deletions out. Required scientific runtime artifacts must be reviewed separately for both version consistency and redistribution rights.

Additional accepted runtime files to include in that review:

```
application/backend/cultivation.py
application/backend/geocoding.py
application/backend/multicrop.py
application/backend/news.py
application/backend/schemas.py
application/frontend/src/App.tsx
application/frontend/src/api/locationPolicy.ts
application/frontend/src/auth.tsx
application/frontend/src/components/Layout.tsx
application/frontend/src/components/LocationSearch.tsx
application/frontend/src/components/MapLocationTools.tsx
application/frontend/src/index.css
application/frontend/src/pages/AccountPage.tsx
application/frontend/src/pages/AdminOverviewPage.tsx
application/frontend/src/pages/AdminUsersPage.tsx
application/frontend/src/pages/AnalysisHistoryPage.tsx
application/frontend/src/pages/BigDataOverviewPage.tsx
application/frontend/src/pages/CalendarPage.tsx
application/frontend/src/pages/DashboardPage.tsx
application/frontend/src/pages/FeedbackPage.tsx
application/frontend/src/pages/MapWorkspacePage.tsx
application/frontend/src/pages/NewsPage.tsx
application/frontend/src/pages/PrivacyPage.tsx
scripts/update_open_meteo_forecast.py
tests/test_api_and_dss.py
```

Unreferenced old comparison/farm-area/plan page files and QA seeding scripts are not prerequisites for the accepted runtime release. Do not restore their routes.

## Local measurements and checks

Measured locally on 2026-12-13 (single worker, Linux amd64):

- Frontend production build: PASS, once (`tsc && vite build`).
- Docker production build: PASS, local tag `agripulse-backend:v1-local`; image size 808,764,119 bytes (771.30 MiB, local uncompressed image).
- Docker build context transferred about 7.63 MB. Runtime data/model/report payload approximately 7.09 MiB; Serving about 6.67 MiB on disk. These sizes are not memory requirements.
- **512 MB container failed during Serving startup: OOMKilled=true, exit 137. Render Free 512 MB is insufficient for the unchanged accepted runtime.**
- At 1.5 GiB memory limit without swap, startup completed. After map/DSS calls cgroup memory was 1,285,742,592 bytes (about 1.20 GiB), peak 1,325,121,536 bytes (1,263.73 MiB). Plan at least 2 GB for initial headroom; concurrency/cold-start behavior still needs hosting validation. No plan upgrade was purchased.
- A later process measurement reported VmRSS 1,292,388 KiB and VmHWM 1,328,068 KiB (about 1.27 GiB peak resident memory). The earlier cgroup reading was taken before this later sample.
- `/api/health`: HTTP 200, 22,160 Serving cells, Docker health `healthy`; `/api/summary` exposes exactly MZE/GRD; both DSS requests HTTP 200; map GeoJSON HTTP 200 (15,066,824-byte response).
- Container ran with no host bind mount, no HDFS/research service and an isolated local MongoDB container. That disposable database initialized nine collections, zero users/sessions, zero session TTL indexes. Real Atlas production was not contacted or written.
- Configuration guards: development/production/preview isolation PASS. In-memory HTTPS/proxy-style authentication checks: HttpOnly/Secure/SameSite, cookie restore, session rotation, CSRF rejection, logout/revocation and Host rejection PASS. Allowed/disallowed CORS origins PASS against Docker. Structured 503 diagnostics preserve request ID/exception class and omit private test values PASS.
- The packaged historical forecast snapshot reports EXPIRED (last success 2026-12-04); it is not presented as fresh live weather. Verify current-weather access and cache refresh on the approved hosting network before release.
- Localhost frontend 5173/backend 8000 remained HTTP 200. Production checks used separate port 18000 and isolated database, not the development server's existing process.
- SHA-256 comparison confirmed all Backend Python files inside the built image match the latest workspace. Diagnostic-pattern scanning of runtime source/deployment files found no embedded MongoDB credentials, GitHub tokens or private keys; this is a scoped check, not a claim of an exhaustive audit. The temporary smoke containers were stopped afterward; their isolated data was not merged into Atlas.

Not release-ready yet: insufficient selected Render RAM, missing licensed grid artifact in Git, unverified Render/Vercel domains and real proxy chain, Atlas production setup/ADMIN approval, and public data/image rights. Current deployment configuration and frontend build are ready for review; a GitHub push alone will not resolve those blockers.

## Follow-up: RAM and map artifact blockers (2026-12-13)

This section supersedes the original memory estimate above for the optimized code. Only `application/backend/multicrop.py`, the three categorical aggregations in `application/backend/main.py`, and this handoff changed in this follow-up. No frontend/build, DSS formula, scientific value, source dataset or dependency version changed.

### Memory findings and changes

The dominant allocation was Parquet/string materialization, followed by pandas validation/indexing and final-row dictionaries, not ML inference or the spatial trees. The process does not import sklearn, PySpark, TensorFlow or PyTorch. `df_grid` aliases `final`, and the inherited legacy static-data loader is not executed; these are not duplicate loads. WGS84 and projected geometries serve different exact coordinate/intersection operations and were retained. Existing singleton locking and bounded caches (128 row/calendar/rotation entries, two map representations) were retained.

The loader now reads repeated strings as Arrow dictionary arrays and pandas categorical columns, sequentially with split numeric blocks. All four tables, all six underlying research crops, all columns/rows and float precision remain intact. Grouping explicitly uses observed categories, so categorical storage cannot invent unobserved administrative/month combinations.

Stage measurements below are process RSS in MiB, using the same Linux image dependencies and identical data. Measurements vary with allocator retention; cgroup measurements below are the relevant container limit evidence.

| Stage | Original | Optimized |
|---|---:|---:|
| Python | 20 | 20 |
| numpy/pandas/Arrow/GIS imported | 119 | 119 |
| FastAPI app initialized | 159 | 159 |
| Serving tables loaded | 849 | 509 |
| DataFrame validation/indices prepared | 1,131 | 670 |
| Spatial geometries loaded | 1,181 | 711 |
| Spatial indices built | 1,181 | 712 |
| Serving ready | 1,134 | 712 |
| DSS and row caches exercised | 1,129 | 630 |
| Four map variants exercised, bounded cache | 1,135 | 663 |
| Four concurrent workers, 20 mixed direct operations | 1,158 | 681 |

Deep memory of the four DataFrames fell from about 412.8 MiB to 108.3 MiB. The original and optimized runs produced identical full-table value fingerprints, identical 128 sampled DSS results (64 grids × two water regimes) and byte-identical map responses for MZE/GRD × rainfed/irrigated. The direct concurrent test included two scrypt operations without creating users or sessions.

**512 MiB:** optimized production container, no swap, still failed at startup (`OOMKilled=true`, exit 137). It therefore cannot safely serve the accepted feature set on Render Free. Further reduction was stopped rather than remove scientific data/functions or claim that an idle measurement meets the limit.

**2 GiB:** optimized production Docker started successfully against the existing isolated local smoke MongoDB. Health loaded 22,160 cells; health, summary, regions, monthly summary, clusters, grid detail, calendar, map and DSS passed. First 36 HTTP requests with four workers all returned 200 (median 0.448 s, maximum 4.044 s), followed by 16 mixed map/DSS HTTP requests, also all 200. Final measured cgroup peak was 863,670,272 bytes (823.66 MiB), versus the earlier original HTTP smoke peak of 1,325,121,536 bytes (1,263.73 MiB). No OOM/restart occurred at 2 GiB. This supports 2 GiB for the tested moderate concurrency, not an unlimited-load or long-duration guarantee. No Render plan was upgraded.

Detailed diagnostic scripts/results are outside the repository in the operator's private Codex directory; no QA or real business records were generated. Production database/ADMIN initialization remains deferred.

### Artifact provenance and lawful options

`src/decision_engine/export_serving.py:export_web_grid_geojson` rounds/compresses the existing `data/raw/grid/gialai_grid_1km_wgs84.geojson`; it does not create an independent openly licensed dataset. The grid notebook clips 1 km UTM cells against the collected boundary. Catalog provenance labels the output `GADM Academic + Internal Grid`; the boundary notebook records the actual cached GADM source, while geoBoundaries was only an optional cross-check. There are 22,160 grid features; 1,079 have partial coverage. Regenerating from the same restricted source during Docker build would not remove its licensing restrictions.

The artifact supplies exact point-in-grid lookup, study-area membership, nearby reference candidates, polygon intersections/areas and rendered grid geometry. Home/map/calendar location workflows therefore depend on it. A controlled in-memory missing-file test confirmed that current Serving initialization, hence backend startup, fails without it. It is not an optional decorative layer. The district geometry used by geocoding/region labels also requires provenance/rights review.

GADM permits academic/noncommercial use but requires prior permission for redistribution/commercial use: https://gadm.org/license.html . No permission evidence was found in the relevant project provenance. No artifact was uploaded, force-added, relicensed or distributed through another hosting mechanism.

Two lawful paths:

1. Obtain explicit permission covering the existing derived grid/district artifacts and the proposed public web service. After permission, the existing Docker COPY mechanism can package the exact accepted artifacts; verify checksums and the rights grant before any Git/artifact transfer. This preserves current scientific behavior.
2. Rebuild an independent GIS layer from a source whose exact release/license permits the intended use, then separately validate grid coverage, IDs, district assignments and compatibility with research outputs. This is a scientific/GIS migration and was not applied under the requirement to preserve the accepted mapping.

A concrete alternative was checked in memory without saving or replacing data: geoBoundaries VNM ADM1 `VNM-ADM1-63759600`, metadata license Public Domain, reference year **2008**, contains the two former provinces. Its union differs from the current boundary by about **1,042.27 km²** (symmetric difference); **735** existing Serving centroids fall outside it. Thus it is not a drop-in replacement. The available ADM2 metadata instead identifies a **2020**, CC BY 3.0 IGO source. Neither constitutes verified current administrative alignment for this project. Reconstructing arbitrary full squares from centroids would also lose clipped-cell boundaries and alter coordinate/polygon results; it is not an acceptable substitute.

Sources: https://www.geoboundaries.org/api/current/gbOpen/VNM/ADM1/ ; https://www.geoboundaries.org/api/current/gbOpen/VNM/ADM2/ ; https://www.geoboundaries.org/ . Pin and check the exact release/source license rather than infer rights from the provider name.

Remaining blockers: Render's selected 512 MB plan, and missing redistribution permission for the exact map artifacts. A 2 GB configuration passed the scoped local checks. No build-time download/regeneration workaround was added because it would neither grant rights nor preserve the accepted study coverage with the alternative tested.
