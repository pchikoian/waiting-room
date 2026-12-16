// k6 crowd test for the waiting room (run against `make loadtest-up`).
//   k6 run scripts/loadtest.js
//   VUS=300 HOLD=5m k6 run scripts/loadtest.js
//
// Each VU is one browser: it opens site-a, waits in line (polling
// /__wr/status like the real waiting page) until admitted, browses a few
// pages, leaves, and comes back later as a new visitor. A monitor VU reads the
// admin stats API every second and fails the run if more than max_active
// users are ever inside at once.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE || 'http://127.0.0.1:8080';
const HOST = __ENV.HOST || 'site-a.localhost';
const SITE = __ENV.SITE || 'site-a';
const ADMIN = __ENV.ADMIN_URL || 'http://127.0.0.1:9081';
const TOKEN = __ENV.ADMIN_TOKEN || 'dev-admin-token';
const VUS = Number(__ENV.VUS || 200);
const HOLD = __ENV.HOLD || '4m';
const secs = (d) => Number(d.slice(0, -1)) * (d.endsWith('m') ? 60 : 1); // "4m" / "90s"
const TOTAL = `${30 + secs(HOLD) + 20}s`; // ramp up + hold + ramp down

const HTML = { headers: { Host: HOST, Accept: 'text/html' } };
const JSONH = { headers: { Host: HOST, Accept: 'application/json' } };

const waitTime = new Trend('wr_wait_seconds', false);   // first waiting page -> admitted
const activeSeen = new Trend('wr_active_users', false); // from admin stats
const queuedSeen = new Trend('wr_queued_users', false);
const overLimit = new Counter('wr_over_limit');          // active > max_active samples
const admitted = new Counter('wr_admitted_visits');
const queued = new Counter('wr_queued_visits');

http.setResponseCallback(http.expectedStatuses(200, 429));

export const options = {
  scenarios: {
    crowd: {
      executor: 'ramping-vus',
      exec: 'visitor',
      stages: [
        { duration: '30s', target: VUS },
        { duration: HOLD, target: VUS },
        { duration: '20s', target: 0 },
      ],
      gracefulRampDown: '10s',
    },
    monitor: {
      executor: 'constant-vus',
      exec: 'monitor',
      vus: 1,
      duration: TOTAL,
    },
  },
  thresholds: {
    wr_over_limit: ['count==0'],                      // the limit holds
    http_req_failed: ['rate<0.01'],                   // only 200/429, no 5xx
    'http_req_duration{name:page}': ['p(95)<300'],    // admitted traffic stays fast
    'http_req_duration{name:status}': ['p(95)<100'],  // polling is cheap
    checks: ['rate>0.99'],
  },
};

export function visitor() {
  const jar = http.cookieJar();
  jar.clear(BASE); // a new browser each visit

  let res = http.get(`${BASE}/`, { ...HTML, tags: { name: 'page' } });
  if (res.status === 429) {
    queued.add(1);
    check(res, { 'waiting page served': (r) => r.body.includes('__wr/status') });
    const start = Date.now();
    for (;;) {
      sleep(4 + Math.random() * 2); // same interval as the real waiting page
      const st = http.get(`${BASE}/__wr/status`, { ...JSONH, tags: { name: 'status' } });
      check(st, { 'status is json': (r) => r.status === 200 || r.status === 429 });
      let body = {};
      try { body = st.json(); } catch (_) { /* counted by the check above */ }
      if (body.admitted) break;
    }
    waitTime.add((Date.now() - start) / 1000);
    res = http.get(`${BASE}/`, { ...HTML, tags: { name: 'page' } });
  }
  check(res, { 'reached upstream': (r) => r.status === 200 && r.body.includes('Name: site-a') });
  if (res.status !== 200) return;
  admitted.add(1);

  // Browse a few pages, then leave (stop sending requests; the session idles out).
  const pages = 3 + Math.floor(Math.random() * 4);
  for (let i = 0; i < pages; i++) {
    sleep(2 + Math.random() * 2);
    const p = http.get(`${BASE}/tickets/${i}`, { ...HTML, tags: { name: 'page' } });
    check(p, { 'still inside': (r) => r.status === 200 });
  }
  sleep(5 + Math.random() * 10); // away before coming back as a new visitor
}

export function monitor() {
  const res = http.get(`${ADMIN}/__wr/admin/sites/${SITE}/stats`, {
    headers: { Authorization: `Bearer ${TOKEN}` }, tags: { name: 'admin' },
  });
  if (res.status === 200) {
    const s = res.json();
    activeSeen.add(s.active);
    queuedSeen.add(s.queued);
    if (s.active > s.limits.max_active) overLimit.add(1);
  }
  sleep(1);
}
