# Waiting Room

A multi-site virtual waiting room that protects ticket systems from traffic
spikes. It sits behind nginx and in front of the ticket systems:

```
browser → nginx → waiting-room (wr1, wr2, …) → ticket system(s)
                        ↕
                      Redis
```

nginx sends every protected site's traffic to the waiting room, and the waiting
room picks the site by the `Host` header. While a site has room, users go
straight through. When it reaches its limit, new users get a waiting page
(HTTP 429 by default) that shows their place in line and an estimated wait, or
are redirected to **your own waiting page**. They're let in automatically, in
arrival order, as slots free up.

- Two limits per site: **max users inside at once** and **max admissions per minute**
- Several instances share state in Redis (no sticky sessions needed)
- One YAML file is the only source of truth for settings (read-only stats API)
- Prometheus metrics and alert rules

## 1. Try it locally

You only need Docker. All Go commands run in the `golang:1.27` container.

```bash
make            # list all commands
make up         # start nginx, 2 waiting-room instances, Redis, 2 fake ticket systems, Prometheus
make simulate   # send 6 users at site-a (limit 2): 2 get in, 4 get the waiting room
make logs       # follow the waiting-room logs
make down       # stop everything
```

**In a browser:** open `http://site-a.localhost:8080` in a few private windows.
Once 2 are inside, the next ones get the waiting page. They get in after an
earlier session has been idle for 2 minutes.

**With curl:** act like a browser, or you're treated as an API call and turned
away with `{"status":"full"}`:

```bash
curl -c jar.txt -b jar.txt -H 'Host: site-a.localhost' -H 'Accept: text/html' localhost:8080/ >/dev/null
curl -c jar.txt -b jar.txt -H 'Host: site-a.localhost' localhost:8080/__wr/status
```

| What | Where |
|---|---|
| Sites | `http://site-a.localhost:8080` (built-in 429 page), `http://site-b.localhost:8080` (redirects to a custom page) |
| Example custom waiting page | `http://wait.localhost:8080` ([`deploy/dev/custom-wait/index.html`](deploy/dev/custom-wait/index.html)) |
| Prometheus | `http://localhost:9091` |
| wr1 directly (bypassing nginx) | gate `http://site-a.localhost:8081`, internal `http://localhost:9081` |
| wr2 directly (bypassing nginx) | gate `http://site-a.localhost:8082`, internal `http://localhost:9082` |
| Dev site config | `deploy/dev/sites.yaml` |

## 2. Configure your sites

Each protected site is one entry in a YAML file (`CONFIG_FILE`):

```yaml
sites:
  - id: concert-hall                  # lowercase, used in metrics, cookies, Redis keys
    hosts: [tickets.concert-hall.com] # Host headers that belong to this site
    upstream: http://10.0.0.11:8080   # the ticket system (what nginx used to proxy_pass to)
    max_active: 1500                  # most users inside at once
    admit_rate_per_min: 300           # most users let in per minute (0 = no rate limit)
    admit_burst: 50                   # optional, default = rate/6
    paused: false                     # true = hold everyone in line, admit nobody
    session_idle_ttl: 10m             # inside user idle this long → slot freed
    session_max_ttl: 60m              # inside user always ends after this
    queue_abandon_ttl: 60s            # waiting page closed this long → loses their place
    preserve_host: true               # send original Host to the ticket system (default)
    waiting_page:
      title: "Concert Hall tickets"
      message: "High demand right now. Keep this page open."
      status: 429                     # 429 (default), 503 or 200
      # redirect_url: https://wait.concert-hall.com/queue   # optional: your own page
```

- **`max_active`:** set it to what the ticket system can comfortably handle.
- **`admit_rate_per_min`:** stops a flood of users the moment slots open, and
  drives the estimated wait.
- **`session_expire_rules` (optional):** free slots early when an admitted user
  hits a completion URL and the ticket system responds with `2xx`/`3xx`. Rules
  use Go regexes matched against `path?query`, with optional `methods` and
  `grace` (default `0s` = immediate expiry; e.g. `15s` lets follow-up assets or
  redirects finish without extending the session):

  ```yaml
  session_expire_rules:
    - pattern: '^/update\?finish(&|$)'
      methods: [GET, POST]   # optional
      grace: 15s             # optional; default 0s
  ```

- A host can belong to only one site. Requests for unknown hosts get a 404.

### Waiting page: built-in or your own

**Built-in (default):** users get the built-in waiting page with
`waiting_page.status` (**429** by default, or 503 / 200). It shows place in line
and estimated wait, updates itself, and lets the user in automatically. API
calls get JSON with the same status, for example `429 {"status":"full"}`.

**Your own page:** set `waiting_page.redirect_url`. Waiting browsers get a
`302` to that URL with these query parameters added:

| Parameter | Value |
|---|---|
| `site` | site id |
| `reason` | `queued`, `paused` or `unavailable` (Redis down) |
| `position` | place in line (`0` if unknown) |
| `eta_seconds` | estimated wait in seconds (empty if unknown) |
| `return` | the URL the user asked for |

Example: `https://wait.concert-hall.com/queue?site=concert-hall&reason=queued&position=12&eta_seconds=3&return=https%3A%2F%2Ftickets.concert-hall.com%2Fevent%2F42`

Rules for your page:

- **Send the user back to `return`** to retry, **more often than
  `queue_abandon_ttl`** (default 60s; every 15–20s is good). Going back either
  lets them in or redirects them to your page again with an updated position.
  If they don't come back in time, they lose their place.
- Host it on a **different host** from the site (a CDN, a static site). A
  redirect to the site's own host is rejected at startup, because it would loop.
- Only follow `return` if it starts with `http://` or `https://`.
- API calls are never redirected; they get JSON with `waiting_page.status`.

A ready-to-copy example is in
[`deploy/dev/custom-wait/index.html`](deploy/dev/custom-wait/index.html).

## 3. Change limits during a sale

`sites.yaml` is the **only** source of truth. There is no API that changes
settings. To change a limit or pause a site:

1. Edit `sites.yaml`, for example `max_active: 2000`, `admit_rate_per_min: 600`
   or `paused: true` (holds everyone in line; they keep their place).
2. Give **every instance the same file**.
3. Restart the instances **one at a time** (rolling restart). In dev:
   `make restart`.

Nobody loses their place or their session during a restart: the queue and
sessions live in Redis, and cookies stay valid because every instance uses the
same `COOKIE_SECRET`. During the roll, instances with the old and new file
briefly apply different limits.

To **watch** a site, use the read-only stats API on the internal port (9090,
never through nginx):

```bash
T='Authorization: Bearer <ADMIN_TOKEN>'
curl -H "$T" http://<instance>:9090/__wr/admin/sites                     # all sites: active, queued, limits
curl -H "$T" http://<instance>:9090/__wr/admin/sites/concert-hall/stats  # one site
```

In dev, each instance's internal port is published on localhost:

```bash
curl -s -H 'Authorization: Bearer dev-admin-token' localhost:9081/__wr/admin/sites   # wr1
curl -s localhost:9082/metrics | grep '^waiting_room_'                              # wr2
```

**Typical sale-day loop:**

1. Watch the queue length and the ticket system's error rate (stats API or Prometheus).
2. If the ticket system is healthy, raise `max_active` or the rate in
   `sites.yaml` and roll the instances.
3. If it struggles, lower them, or set `paused: true`, and roll.

## 4. Deploy to production

1. **Get the image:** every push to `main` is tested and published by
   [`.github/workflows/ghcr-publish.yml`](.github/workflows/ghcr-publish.yml) as
   `ghcr.io/pchikoian/waiting-room` (public, `linux/amd64`), tagged `latest`,
   `main` and `sha-<commit>`. Deploy a `sha-*` tag so rollbacks are exact.
   To build it yourself: `make image` builds `waiting-room:dev` (about 23 MB).
   Smoke-test any image with `WR_IMAGE=<image> make verify-image`.
2. **Run 2 or more instances** with a shared Redis and these environment variables:

   | Variable | Example | Notes |
   |---|---|---|
   | `CONFIG_FILE` | `/etc/waiting-room/sites.yaml` | your sites |
   | `REDIS_ADDR` / `REDIS_PASSWORD` / `REDIS_DB` | `redis:6379` | shared by all instances |
   | `COOKIE_SECRET` | 32+ random chars | **same on every instance** |
   | `ADMIN_TOKEN` | random | for the read-only stats API; empty = off |
   | `TRUSTED_PROXIES` | `10.0.0.0/8` | your nginx addresses |
   | `LISTEN_ADDR` / `METRICS_ADDR` | `:8080` / `:9090` | public / internal ports |

3. **Change nginx:** point `proxy_pass` at the waiting-room instances instead of
   the ticket system, and keep `proxy_set_header Host $host;`. See
   [`deploy/nginx/production.example.conf`](deploy/nginx/production.example.conf).
   **Never expose port 9090 publicly.**
4. **Monitoring:**
   - Scrape `:9090/metrics` on each instance.
   - Load the alert rules from [`deploy/prometheus/alerts.yml`](deploy/prometheus/alerts.yml).
   - For users inside and queue length, use `max by (site)`. For counters, use
     `sum by (site)`.
   - Health checks: `/healthz` (process up) and `/readyz` (Redis reachable).

### Key metrics

| Metric | Meaning |
|---|---|
| `waiting_room_active_sessions` | users inside, per site |
| `waiting_room_queue_length` | users waiting, per site |
| `waiting_room_admitted_total{via="direct\|queue"}` | admissions |
| `waiting_room_session_early_expires_total` | sessions shortened or expired early by `session_expire_rules` |
| `waiting_room_wait_seconds` | time from joining the queue to admission |
| `waiting_room_rejected_total{reason}` | waiting page / turned away (`queued`, `full`, `paused`, `unavailable`, `unknown_host`) |
| `waiting_room_proxy_requests_total{code}` | ticket system responses by status class |
| `waiting_room_upstream_errors_total` | ticket system unreachable |
| `waiting_room_redis_errors_total` | Redis failures |

## 5. Good to know

- **Redis goes down:** users already inside keep access. New users get a 503
  "please wait" page. The ticket system is never left unprotected.
- **API calls without cookies** (including plain curl) are turned away when the
  site is full (`429 {"status":"full"}`), not queued. That keeps bots out of the line.
- **`/__wr/status`** only reports and never lets anyone in:

  | HTTP | `status` | Meaning |
  |---|---|---|
  | 200 | `admitted` | you're inside |
  | 429 | `queued` | in line (`position`, `eta_seconds`); keep polling per `Retry-After` |
  | 429 | `paused` | admission paused; you keep your place |
  | 429 | `full` | no cookie and no room: load the site as a browser to join the line |
  | 200 | `open` | no cookie but there's room: load the site to get in |
  | 503 | `unavailable` | Redis down |
- **Estimated wait** is `null` when the site has no admission rate, or when
  it's paused.
- **`sites.yaml` changes** need a restart. Restart instances one at a time;
  `make restart` in dev.
- **Not built yet:** one person can hold several places with several browsers,
  and there's no bot protection.

## Development

```bash
make test | make race | make cover   # tests (all run in the golang:1.27 container)
make fmt  | make lint  | make tidy
make restart                          # pick up code changes in the running stack
```

| Path | What |
|---|---|
| `cmd/waiting-room/` | entrypoint |
| `internal/config/` | env + sites YAML parsing and validation |
| `internal/store/` | Redis state and Lua scripts (atomic admit/queue logic) |
| `internal/site/` | host → site lookup, effective limits |
| `internal/server/` | gate, reverse proxy, waiting page, read-only stats API |
| `internal/metrics/` | Prometheus metrics |
| `internal/token/` | signed cookies |
| `deploy/` | dev and production nginx, Prometheus configs |

Design decisions and working rules are in [`CLAUDE.md`](CLAUDE.md).
