# AgriPulse V1.0 — local Docker + protected Quick Tunnel

Prepared 2026-12-13. This replaces the Render/Vercel hosting topology for the proposed academic demonstration. It does not publish the site. **No tunnel has been started and no public HTTPS URL exists.**

## Current local environment

- Demo: http://127.0.0.1:8080 ; React production assets and FastAPI share one origin and relative `/api`.
- Existing development servers remain on 5173 and 8000.
- Base: tested `agripulse-backend:v1-memory`, with the RAM optimization; demo image `agripulse-demo:v1-local` adds the existing production frontend build. No frontend source/build was changed for this topology.
- Demo container memory limit: 2 GiB without swap. The failed 512 MiB finding still applies. This uses the local computer, not paid hosting.
- Database: isolated Docker MongoDB database `agripulse_demo`, persistent named volume `agripulse-demo_demo-mongo`, authenticated single-node replica set `demo-rs`. The application principal has readWrite/dbAdmin only on this database. MongoDB has no published host port and lives on an internal Docker network; only the web container has outbound access.
- Database credentials and replica key are outside Git, at `C:\Users\DELL\.codex\private\agripulse-demo.env` and `C:\Users\DELL\.codex\private\agripulse-demo-mongo-key`. Windows ACLs allow the current user and SYSTEM. Do not share these files, print `docker compose config`, or export full container inspection output.
- Zero website users, sessions, saved analyses, journals or feedback were imported or created. No development/QA data or account credentials were copied. No website ADMIN was created. An authorized demo-account setup is still needed before login-based acceptance testing.

`cloudflared` was installed per-user through WinGet, installer hash verified: version **2026.12.0**. The CLI's `tunnel --help` confirms `--allowed-mail`. Restart PowerShell to refresh PATH, or use:

```powershell
$cf = "$env:LOCALAPPDATA\Microsoft\WinGet\Packages\Cloudflare.cloudflared_Microsoft.Winget.Source_8wekyb3d8bbwe\cloudflared.exe"
& $cf --version
```

Cloudflare documentation now supports email-protected Quick Tunnels with version 2026.9.2 or newer: https://developers.cloudflare.com/tunnel/get-started/quick-tunnels/ . Visitors authenticate with a one-time email PIN; this does not replace the website's own login/roles. Exact email addresses must be supplied by the owner; no domain/email wildcards are proposed. Quick Tunnel hostnames change on each run and have no uptime guarantee.

## Start and stop the local demonstration

From the repository root, with Docker Desktop running (the full executable path can be used if `docker` is not on PATH):

```powershell
$docker = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin\docker.exe"
$demoEnv = 'C:\Users\DELL\.codex\private\agripulse-demo.env'
& $docker compose --env-file $demoEnv -f deployment/compose.demo.yaml up -d
```

If rebuilding is needed, first build the tested base and then the demo. Do not rebuild the frontend unless its source has changed:

```powershell
& $docker build -f deployment/Dockerfile -t agripulse-backend:v1-memory .
& $docker compose --env-file $demoEnv -f deployment/compose.demo.yaml up -d --build
```

Stop only the demo, preserving its database:

```powershell
& $docker compose --env-file $demoEnv -f deployment/compose.demo.yaml stop
```

Do not use `down -v`, remove the named volume, change demo passwords for an existing volume, or stop the development servers. The initialization scripts do not reset existing data. The replica initializer is repeatable and waits for a writable primary before the website starts.

## Rights gate — unresolved

The accepted grid/district artifacts are derived from GADM. Relevant project provenance and the source license do not establish permission to redistribute them through this public web service: https://gadm.org/license.html . A private/temporary/email-protected tunnel does not itself grant data rights. Local compression, Docker packaging or build-time regeneration from the same source does not grant a new license.

Before starting any Internet tunnel, obtain and review evidence permitting the intended web access/distribution for the exact derived artifacts, or separately approve and validate a lawful replacement. The existing geoBoundaries comparison was not compatible with the accepted coverage (735 existing centroids outside the alternative), so no substitute has been deployed. See the artifact investigation in `VERCEL_RENDER_V1.md`. Previously identified publisher/image rights also remain applicable to public use.

Until then, keep the environment loopback-only. Do not run a tunnel merely to obtain a URL.

## HTTPS and access configuration after the gate is resolved

Current local-only settings are explicit hosts `127.0.0.1,localhost` and trusted origin `https://localhost:8080`. The HTTP loopback page is a local preview, not proof of public HTTPS authentication. Production Secure-cookie/CSRF settings have deliberately not been relaxed to enable HTTP login.

When rights are confirmed, exact allowed visitor emails are provided, and demo accounts are authorized:

1. Keep the website's current localhost-only Host allowlist while starting the **protected** tunnel in a dedicated PowerShell window. Replace the example emails with the approved exact addresses:

   ```powershell
   & $cf tunnel --url http://127.0.0.1:8080 --allowed-mail 'teacher@example.edu,member@example.edu'
   ```

2. Record the exact generated HTTPS URL. At this point the application still rejects that unapproved Host; do not override Host to `localhost` and do not use a wildcard.
3. Edit only the following non-secret fields in the private demo environment file:

   ```text
   DEMO_ALLOWED_HOSTS=127.0.0.1,localhost,ACTUAL-HOST.trycloudflare.com
   DEMO_TRUSTED_ORIGINS=https://ACTUAL-HOST.trycloudflare.com
   ```

   Replace the whole hostname with the one actually printed. Do not use `*.trycloudflare.com`, `*`, or arbitrary Origin reflection. Do not change the database or credentials.
4. Recreate only the demo web service to load that exact hostname/origin:

   ```powershell
   & $docker compose --env-file $demoEnv -f deployment/compose.demo.yaml up -d --no-deps web
   ```

5. Verify email PIN protection with an allowed browser and rejection of an unapproved email. Then test homepage, HTTPS GPS on the actual device, MZE/GRD DSS, calendar, authenticated journal/feedback, and ADMIN Dashboard. Also check Host/Origin rejection, CSRF, cookie persistence/logout/revocation and no-store responses through the real tunnel. None of those external checks has been claimed as completed locally.

To close Internet access, press **Ctrl+C in the cloudflared window**. The temporary URL expires when that process stops; the local demo and development servers remain available. Revert the two private host/origin fields to local-only values and recreate the demo web service afterward. Do not kill unrelated processes or install a background cloudflared service.

The cloudflared→Docker hop is HTTP bound only to loopback; Cloudflare terminates visitor HTTPS. Cookies remain HttpOnly, SameSite=Lax, Secure and path `/api`, with no cross-domain Domain attribute. The demo uses `agripulse_demo_session`, isolated from the development cookie even on the same local hostname. Existing deployments retain the default `agripulse_session`. No token/password is put in browser storage or `VITE_` variables. Existing CSRF, account-state checks, rate limits and session revocation remain enabled; arbitrary forwarded proxies are not trusted.

## Local validation completed

- Demo health HTTP 200, 22,160 Serving cells; production environment/database selection verified.
- Frontend index, assets and SPA deep links are served from port 8080; missing API route returns 404 rather than HTML. An HTML response for `/admin` is only the protected SPA shell, not authenticated access.
- MZE/GRD are the public supported crops. No research/data changes were made.
- Unapproved tunnel Host returns 400; unapproved login Origin returns 403.
- Session endpoint returns 401 with Secure/HttpOnly/SameSite=Lax demo-cookie clearing and no-store; a development-cookie placeholder is not accepted or cleared.
- Authenticated MongoDB read transaction passed; database contains zero users, sessions, analyses, journals and feedback. No development accounts or sessions were modified.
- No cloudflared tunnel process is running. No public URL was generated. Development 5173/8000 remain HTTP 200.

Files changed for this preparation: `.dockerignore`, `application/backend/auth.py` (optional validated cookie-name setting only), `deployment/Dockerfile.demo`, `deployment/compose.demo.yaml`, `deployment/init-demo-mongo.js`, `deployment/init-demo-replica.js`, and this document. No commit/push, paid service, new domain or public deployment was performed.
