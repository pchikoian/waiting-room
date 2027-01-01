# Waiting Room — read this first

A virtual waiting room ("traffic guardian") that sits between nginx and the
ticket system(s). One deployment serves **multiple sites**, each with its own
upstream, limits and queue. It protects each site from traffic spikes (for example,
sale openings) by letting a limited number of users in and queueing the rest
fairly (FIFO).

**Status:** v1 implemented and tested (unit + miniredis + end-to-end through nginx in the dev stack). Next ideas: see "Known limits".

## Agreed decisions (2026-12-15)

| Topic | Decision |
|---|---|
| Language | Go 1.27, run **only inside the `golang:1.27` container** through docker compose (see Development). Don't use the host's Go. |
| nginx integration | **Proxy in front**: nginx → waiting-room → ticket system. The waiting room reverse-proxies admitted users to the ticket system's upstream (the address nginx used in `proxy_pass` before). |
| Admission model | **Both**: at most `MAX_ACTIVE` users inside at once, and admit at most `ADMIT_RATE_PER_MIN` (token bucket with `ADMIT_BURST`). |
| Deployment | **Several instances + Redis**: all shared state lives in Redis, so instances are stateless and the queue survives restarts. |
| Activation | **Auto when full**: users pass straight through while there's spare capacity and the queue is empty. A queue only forms when limits are reached. |
| Multi-site | **Required**. One deployment serves many sites, picked by `Host` header. Each site is fully isolated: own upstream, limits, queue, cookies and Redis keys. |
| Metrics | **Prometheus**, labelled by `site`, served on a separate port that is not exposed through nginx. |

## Sites

- Sites are defined in a config file (`CONFIG_FILE`, YAML), not env vars:

  ```yaml
  sites:
    - id: tickets-a              # [a-z0-9-], used in Redis keys, cookies, metrics labels
      hosts: [tickets-a.example.com]
      upstream: http://10.0.0.10:8080
      max_active: 2000
      admit_rate_per_min: 600
      admit_burst: 50
      paused: false            # true = admit nobody, everyone waits in line
      session_idle_ttl: 10m
      session_max_ttl: 60m
      queue_abandon_ttl: 60s
      session_expire_rules:      # optional: shorten/expire session on matching 2xx/3xx URLs
        - pattern: '^/update\?finish(&|$)'
          methods: [GET, POST]   # optional; omitted/empty = all methods
          grace: 15s             # optional; default 0s (immediate expire)
      waiting_page:              # optional per-site branding
        title: "Tickets A"
  ```

- The site is chosen by matching the request `Host` (port stripped,
  case-insensitive). Unknown host → `404`. Never fall back to another site.
- A host belongs to exactly one site. Config validation rejects duplicates.
- **The sites file is the only source of truth** for all settings, including
  `paused`. There is deliberately **no API that changes settings**. Don't add
  one. To change a setting: edit the file, give every instance the same copy,
  then do a rolling restart. Restarts are safe because the queue and sessions
  live in Redis.

## Request flow

1. Request arrives with a valid, signed `wr_session` cookie and the session is
   active in Redis → refresh its expiry and proxy to the ticket system.
2. No valid session:
   - Queue empty, a slot free and a rate token available → admit now (set
     `wr_session`, proxy).
   - Otherwise, for an HTML navigation (GET/HEAD accepting `text/html`) → give
     a signed `wr_ticket` cookie, add to the queue, and either serve the
     built-in waiting page with `waiting_page.status` (default **429**;
     429/503/200 allowed), or, if `waiting_page.redirect_url` is set, `302` to
     the site's own custom page with `site`, `reason`, `position`,
     `eta_seconds` and `return` query params. All with `Cache-Control: no-store`.
   - Otherwise (API/non-GET, no cookie; plain `curl` sends `Accept: */*` and
     counts as this) → `429` `{"status":"full"}` + `Retry-After`, **not**
     queued, so bots and API calls can't flood the queue. API calls are never
     redirected and use `waiting_page.status` too. Non-HTML JSON
     `status` is `queued` (with `position`, `eta_seconds`), `full`, `paused` or
     `unavailable`.
3. Waiting page polls `GET /__wr/status` every ~5 s → `{position, eta_seconds, admitted}`.
   When admitted, the response sets `wr_session` and the page reloads the
   original URL.

The path prefix `/__wr/` is reserved for the waiting room and never proxied.

## Session rules

- Active session expires after `SESSION_IDLE_TTL` without requests, and always
  after `SESSION_MAX_TTL` from admission, whichever comes first. Expiry frees a slot.
- Optional per-site `session_expire_rules` match `r.URL.RequestURI()` with Go RE2
  regexes (and optional `methods`). On upstream `2xx`/`3xx`, `grace: 0s` removes
  the session immediately and `grace > 0s` monotonically caps it in
  `wr:{site}:active` and `wr:{site}:active:cap` (shortest matching rule wins).
- Queue tickets not polled for `QUEUE_ABANDON_TTL` are dropped (user left).
- Cookies are HMAC-signed with `COOKIE_SECRET` (shared by all instances).
  `wr_session` carries its max-expiry time so it can be checked without Redis.
- Cookie names are per site (`wr_session_<site>`, `wr_ticket_<site>`), and the
  site id is part of the signed payload, so a cookie from one site is rejected
  on another even when sites share a parent domain.
- `wr_ticket` carries its enqueue time (used for the wait-time metric).

## Redis layout

Every key is namespaced by site with a hash tag, `wr:{<site>}:...`, so one
site's keys stay together if Redis Cluster is used later.

- `wr:{site}:active`: ZSET, member = session id, score = expiry time (unix ms)
- `wr:{site}:active:cap`: ZSET, member = session id, score = grace-period hard cap (unix ms)
- `wr:{site}:queue`: ZSET, member = ticket id, score = sequence from `INCR wr:{site}:seq` (FIFO)
- `wr:{site}:queue:seen`: ZSET, ticket id → last poll time (for abandoning)
- `wr:{site}:rate`: HASH token bucket `{tokens, ts}`

All admit/enqueue/touch/cleanup logic runs in **Lua scripts** so it stays
atomic across instances. A script only touches one site's keys. Scripts return
how many sessions or tickets they expired, so those counts can feed metrics.

## Custom waiting page (redirect_url)

- The custom page must send users back to `return` more often than
  `queue_abandon_ttl`, or they lose their place. Each return re-polls: admit,
  or redirect again with an updated position.
- `redirect_url` on one of the site's own hosts is rejected at config load
  (it would be gated again: redirect loop).
- `return` is built as `scheme://Host + RequestURI`. The scheme comes from TLS
  or a trusted `X-Forwarded-Proto`, so nginx must pass `Host` with any
  non-standard port (dev uses `$http_host` for `:8080`).
- Example page: `deploy/dev/custom-wait/index.html`, served by dev nginx at
  `wait.localhost:8080`; site-b redirects there.

## Redis failure mode

Users with a validly signed, unexpired `wr_session` cookie keep passing (checked
locally). New users get the built-in page or JSON with status `503` (an
outage, not "too many requests"), or the custom-page redirect (302) with
`reason=unavailable`. Never let unlimited new
traffic through to the ticket system when Redis is down.

## Endpoints

Public listener (`LISTEN_ADDR`, behind nginx):

- `GET /__wr/status`: `{status, admitted, queued, position, eta_seconds, paused}`
  for the waiting page's polling. **Report-only:** it never admits a new
  visitor or creates a queue entry, because that would let plain curl use up
  slots and rate tokens. The one exception: a dropped ticket re-joins the back
  of the queue. Codes: `200 admitted`, `200 open` (no cookie, site has room:
  load the site), `429 queued|paused|full` + `Retry-After`, `503 unavailable`.
  "429" is `waiting_page.status`. `eta_seconds` is `null` when not queued, when
  paused, or when the site has no admission rate.
  Any other `/__wr/*` path → 404.
- `/healthz`, `/readyz` only for unknown hosts (LB checks by IP). On a site's
  host they are proxied like any path.

Internal listener (`METRICS_ADDR`, e.g. `:9090`; never expose through nginx).
The admin API lives **only** here, not on the public listener:

- `GET /__wr/admin/sites`, `GET /__wr/admin/sites/{site}/stats`: **read-only**
  stats (active, queued, limits from the file), protected by the `ADMIN_TOKEN`
  bearer header. Disabled if `ADMIN_TOKEN` is empty. Any other method → 405.
- `GET /healthz` (process up), `GET /readyz` (Redis reachable)
- `GET /metrics`

## Prometheus metrics

Library: `github.com/prometheus/client_golang`. Prefix `waiting_room_`. Labels are
kept low-cardinality: `site`, plus a small fixed set (`via`, `code` class,
`op`). Never label by path, user, session or ticket.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `waiting_room_active_sessions` | gauge | site | Users currently inside (read from Redis at scrape time) |
| `waiting_room_queue_length` | gauge | site | Users waiting (read from Redis at scrape time) |
| `waiting_room_max_active` / `waiting_room_admit_rate_per_min` | gauge | site | Limits from the sites file |
| `waiting_room_paused` | gauge | site | 1 if admission is paused |
| `waiting_room_admitted_total` | counter | site, via=`direct`\|`queue` | Admissions |
| `waiting_room_enqueued_total` | counter | site | Users who had to queue |
| `waiting_room_abandoned_total` | counter | site | Queue tickets dropped for not polling |
| `waiting_room_sessions_expired_total` | counter | site | Active sessions expired (slot freed) |
| `waiting_room_session_early_expires_total` | counter | site | Active sessions shortened or expired early by a URL expire rule |
| `waiting_room_wait_seconds` | histogram | site | Time from enqueue to admission |
| `waiting_room_proxy_requests_total` | counter | site, code=`2xx`..`5xx` | Requests proxied to upstream |
| `waiting_room_proxy_duration_seconds` | histogram | site | Upstream response time |
| `waiting_room_upstream_errors_total` | counter | site | Upstream unreachable/timeouts (proxy error handler) |
| `waiting_room_rejected_total` | counter | site, reason=`queued`\|`full`\|`paused`\|`unavailable`\|`unknown_host` | Requests served the waiting page / 503 / 404 instead of proxied |
| `waiting_room_redis_errors_total` | counter | op | Failed Redis calls |
| `waiting_room_redis_duration_seconds` | histogram | op | Redis/Lua call latency |
| plus Go runtime and process collectors | | | |

Notes:
- Gauges read from Redis report the same value on every instance. Use
  `max by (site)` in queries and dashboards, not `sum`. Counters are per
  instance, so use `sum by (site)`.
- Cache the scrape-time Redis reads for a few seconds so frequent scrapes don't
  load Redis.
- Unknown-host requests are counted with `site="unknown"`, never with the raw host.

## Configuration (env vars)

Process-wide settings (secrets stay in env, never in the sites file):
`LISTEN_ADDR`, `METRICS_ADDR`, `CONFIG_FILE`, `REDIS_ADDR`, `REDIS_PASSWORD`,
`COOKIE_SECRET`, `ADMIN_TOKEN`, `TRUSTED_PROXIES`

Per-site settings (upstream, limits, TTLs, branding) live in `CONFIG_FILE`.

## Layout

```
cmd/waiting-room/main.go      entrypoint, config, graceful shutdown
internal/config/              env + sites YAML parsing and validation
internal/store/               Redis store + Lua scripts
internal/token/               signed cookie encode/verify
internal/site/                site registry: Host → site, per-site proxy + limits
internal/metrics/             Prometheus collectors (scrape-time Redis gauges + counters)
internal/server/              HTTP handlers, middleware, reverse proxy
internal/server/web/          embedded waiting page (HTML/JS)
deploy/dev/sites.yaml         dev site config (2 sites)
deploy/nginx/                 nginx configs (dev.conf; production example later)
deploy/nginx/production.example.conf  production nginx example (TLS, headers)
deploy/prometheus/            scrape config + alerts.yml (loaded in dev Prometheus)
Dockerfile                    production image (static binary on distroless, ~23 MB)
docker-compose.yml            dev stack: go toolbox + 2× waiting-room + redis + nginx + 2 fake upstreams + prometheus
docker-compose.image.yml      image test stack: built image ×2 + redis + nginx + 2 fake upstreams
scripts/verify-image.sh       smoke test for a built image (local and CI)
.github/workflows/ghcr-publish.yml  CI: test → build → smoke test → push ghcr.io/pchikoian/waiting-room (main only)
Makefile                      wrappers that run go commands in the container
```

Libraries: `github.com/redis/go-redis/v9`, `github.com/prometheus/client_golang`,
`gopkg.in/yaml.v3`, and `github.com/alicebob/miniredis/v2` for tests. Use the standard library for everything else (`net/http`,
`httputil.ReverseProxy`, `log/slog`).

## nginx notes

- nginx `proxy_pass` points at a waiting-room upstream (all instances), not the
  ticket system. Every site's `server` block can use the same upstream. The
  waiting room routes by `Host`, so nginx must pass the original `Host`
  (`proxy_set_header Host $host;`).
- Pass `Host`, `X-Forwarded-For`, `X-Forwarded-Proto`, and the WebSocket upgrade
  headers. The waiting room forwards them to the ticket system.
- Load balancing doesn't need sticky sessions (state is in Redis).

## Implementation notes

- Lua scripts use Redis `TIME`, so all instances share one clock.
- Direct entry requires an **empty** queue (FIFO fairness). From the queue,
  only the first `free slots` people in line can be admitted, one rate token each.
- Cleanup (expired sessions, abandoned tickets) runs inside every Enter/Poll
  script, bounded to 500 tickets per call.
- Upstream never sees `wr_*` cookies. `X-Forwarded-*` from `TRUSTED_PROXIES`
  are kept, otherwise replaced. `preserve_host` (default true) sends the
  original Host upstream.
- Limit scenarios: `internal/server/limit_test.go` runs two instances on one
  miniredis: over-limit users get the waiting room, a concurrent burst admits
  exactly `max_active`, and the queue drains front-first.
- Test fake data: `internal/config/testdata/sites.yaml` (3 fake sites) and
  `testdata/invalid/*.yaml` (each must fail validation; add a file per new rule).
- Tests: miniredis's `FastForward` does **not** move Lua `TIME`. Use
  `SetTime` (see the `clock` helper in `internal/store/store_test.go`).

## Known limits / out of scope (for now)

- No `SIGHUP` reload of the sites file yet (restart needed).
- ETA is estimated from the admission rate only (none when the rate is 0).

- One person can hold several queue places with several browsers or devices.
  No bot protection yet.

## Development (docker compose)

All Go commands run in the `golang:1.27` image. Don't use the host Go
(it's an old 1.22 via goenv). Source is bind-mounted at `/src`, and the Go
module and build caches live in the Docker volume `go-cache` (on Docker's disk
`/opt2`, because the root disk is small). The one-shot `cache-init` service
chowns it for your UID. Containers run as your
UID/GID, so created files stay owned by you.

| Task | Command |
|---|---|
| Run any go command | `docker compose run --rm dev go <args>` |
| Tests / race / coverage / vet / fmt / tidy | `make test`, `make race`, `make cover`, `make lint`, `make fmt`, `make tidy` |
| Shell in the Go container | `make shell` |
| List all targets | `make` (default goal is `help`) |
| Start full stack | `make up` (`docker compose up -d`) |
| Follow service logs | `make logs` |
| Restart instances after code changes | `make restart` |
| Build production image | `make image` |
| Smoke-test an image (local build or GHCR) | `WR_IMAGE=waiting-room:dev make verify-image` (default `ghcr.io/pchikoian/waiting-room:latest`; `make down` first, same ports) |
| Watch users hit the limit live | `make simulate` (`USERS=8 SITE=site-b make simulate`) |
| Stop | `make down` |

Stack (`docker-compose.yml`):

- `dev`: Go toolbox (profile `tools`, only for `run`)
- `wr1`, `wr2`: two waiting-room instances (`go run ./cmd/waiting-room`), to
  exercise the multi-instance logic. Also reachable directly, bypassing nginx,
  on **localhost only**: gate `wr1 :8081`, `wr2 :8082`; internal API
  (`/metrics`, admin, health) `wr1 :9081`, `wr2 :9082`. Keep them bound to
  `127.0.0.1`: the internal port carries the admin API. Restart them after code changes:
  `docker compose restart wr1 wr2`.
- `redis`: `redis:8-alpine`, published on host `:6379`
- `upstream-a`, `upstream-b`: `traefik/whoami` fake ticket systems
- `nginx`: `http://site-a.localhost:8080`, `http://site-b.localhost:8080`
  (`deploy/nginx/dev.conf`)
- `prometheus`: `http://localhost:9091`, scrapes `wr1:9090` and `wr2:9090`

Dev files: `deploy/dev/sites.yaml` (site-a has `max_active: 2`, so the queue
is easy to trigger), `deploy/nginx/dev.conf`, `deploy/prometheus/prometheus.yml`.
Dev secrets are set in `docker-compose.yml` and are for local use only.

## Working conventions

- Go skills from `samber/cc-skills-golang` are installed in `~/.claude/skills`.
  Use them (`golang-how-to` picks the relevant ones).
- Keep this file up to date when a design decision changes.
