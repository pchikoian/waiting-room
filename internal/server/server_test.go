package server

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"

	"waitingroom/internal/config"
	"waitingroom/internal/metrics"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
	"waitingroom/internal/token"
)

type env struct {
	srv      *Server
	public   *httptest.Server
	internal *httptest.Server
	mr       *miniredis.Miniredis
	upstream chan *http.Request
}

func setup(t *testing.T) *env {
	t.Helper()
	got := make(chan *http.Request, 100)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Clone(r.Context())
		_, _ = io.WriteString(w, "upstream:"+r.Host)
	}))
	t.Cleanup(up.Close)

	sites, err := config.ParseSites([]byte(`
sites:
  - id: site-a
    hosts: [a.test]
    upstream: ` + up.URL + `
    max_active: 1
  - id: site-b
    hosts: [b.test]
    upstream: ` + up.URL + `
    max_active: 1
    waiting_page:
      status: 503
  - id: site-c
    hosts: [c.test]
    upstream: ` + up.URL + `
    max_active: 1
    admit_rate_per_min: 60
    waiting_page:
      redirect_url: https://wait.example.test/queue?brand=c
  - id: site-d
    hosts: [d.test]
    upstream: ` + up.URL + `
    max_active: 5
    paused: true
`))
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	mr.SetTime(time.Now())
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	m := metrics.New()
	st := store.New(rdb, m)
	s := New(Options{
		Registry: site.NewRegistry(sites), Store: st, Signer: token.NewSigner(strings.Repeat("k", 32)),
		Metrics: m, Log: slog.New(slog.DiscardHandler), AdminToken: "secret",
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
	})
	m.RegisterSiteGauges(s.Snapshot, 0)
	pub := httptest.NewServer(s.Public())
	in := httptest.NewServer(s.Internal())
	t.Cleanup(pub.Close)
	t.Cleanup(in.Close)
	return &env{srv: s, public: pub, internal: in, mr: mr, upstream: got}
}

// browser is a client with its own cookie jar that sends a fixed Host.
type browser struct {
	t    *testing.T
	c    *http.Client
	base string
	host string
}

func (e *env) browser(t *testing.T, host string) *browser {
	jar, _ := cookiejar.New(nil)
	return &browser{t: t, c: &http.Client{Jar: jar}, base: e.public.URL, host: host}
}

func (b *browser) get(path, accept string) (*http.Response, string) {
	b.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, b.base+path, nil)
	req.Host = b.host
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	// cookiejar keys on URL host, so map cookies manually by the fake Host.
	u, _ := url.Parse("http://" + b.host + path)
	for _, c := range b.c.Jar.Cookies(u) {
		req.AddCookie(c)
	}
	jar := b.c.Jar
	b.c.Jar = nil
	resp, err := b.c.Do(req)
	b.c.Jar = jar
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	jar.SetCookies(u, resp.Cookies())
	return resp, string(body)
}

const html = "text/html"

func TestAdmitThenQueueThenAdmit(t *testing.T) {
	e := setup(t)
	alice, bob := e.browser(t, "a.test"), e.browser(t, "a.test")

	resp, body := alice.get("/", html)
	if resp.StatusCode != 200 || body != "upstream:a.test" {
		t.Fatalf("alice: %d %q", resp.StatusCode, body)
	}
	up := <-e.upstream
	if strings.Contains(up.Header.Get("Cookie"), "wr_") {
		t.Errorf("wr_ cookies leaked upstream: %q", up.Header.Get("Cookie"))
	}

	// Alice keeps access on later requests.
	if _, body := alice.get("/page", html); body != "upstream:a.test" {
		t.Fatalf("alice second request: %q", body)
	}
	<-e.upstream

	// Site is full: Bob gets the waiting page at position 1.
	resp, body = bob.get("/", html)
	if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(body, "/__wr/status") {
		t.Fatalf("bob should see waiting page, got %d %q", resp.StatusCode, body[:min(80, len(body))])
	}
	var st struct {
		Admitted bool  `json:"admitted"`
		Position int64 `json:"position"`
	}
	_, body = bob.get("/__wr/status", "application/json")
	if err := json.Unmarshal([]byte(body), &st); err != nil || st.Admitted || st.Position != 1 {
		t.Fatalf("bob status: %s", body)
	}

	// Alice idles out (default idle TTL 10m); Bob's next poll admits him.
	e.mr.SetTime(time.Now().Add(11 * time.Minute)) // Lua TIME follows SetTime
	_, body = bob.get("/__wr/status", "application/json")
	if err := json.Unmarshal([]byte(body), &st); err != nil || !st.Admitted {
		t.Fatalf("bob status after slot freed: %s", body)
	}
	if _, body := bob.get("/", html); body != "upstream:a.test" {
		t.Fatalf("bob after admission: %q", body)
	}
	<-e.upstream
}

func TestAPIRequestsDontEnqueue(t *testing.T) {
	e := setup(t)
	e.browser(t, "a.test").get("/", html) // fill the site
	<-e.upstream
	api := e.browser(t, "a.test")
	resp, body := api.get("/api/x", "application/json")
	if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" {
		t.Fatalf("api: %d %s", resp.StatusCode, body)
	}
	// Not queued, so no misleading position/eta: just "full".
	if strings.TrimSpace(body) != `{"status":"full"}` {
		t.Fatalf("api body = %s", body)
	}
	if _, q, _ := e.srv.Store.Stats(t.Context(), "site-a"); q != 0 {
		t.Fatalf("API call joined the queue: %d", q)
	}
}

func TestStatusWithoutTicketDoesNotEnqueue(t *testing.T) {
	e := setup(t)
	e.browser(t, "a.test").get("/", html) // fill the site
	<-e.upstream
	for range 3 {
		resp, body := e.browser(t, "a.test").get("/__wr/status", "application/json")
		if resp.StatusCode != http.StatusTooManyRequests || resp.Header.Get("Retry-After") == "" ||
			!strings.Contains(body, `"status":"full"`) || !strings.Contains(body, `"queued":false`) ||
			strings.Contains(body, "position") {
			t.Fatalf("status without ticket = %d %s", resp.StatusCode, body)
		}
	}
	if _, q, _ := e.srv.Store.Stats(t.Context(), "site-a"); q != 0 {
		t.Fatalf("status polling without a ticket created %d queue entries", q)
	}

	// A queued API client (has a ticket) gets its place and an estimate.
	b := e.browser(t, "a.test")
	b.get("/", html) // joins the queue as a browser
	resp, body := b.get("/api/x", "application/json")
	if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(body, `"position":1`) ||
		!strings.Contains(body, `"status":"queued"`) {
		t.Fatalf("queued api client = %d %s", resp.StatusCode, body)
	}
}

func TestSitesIsolatedAndCookiesNotPortable(t *testing.T) {
	e := setup(t)
	alice := e.browser(t, "a.test")
	alice.get("/", html)
	<-e.upstream

	// site-b has its own capacity.
	if _, body := e.browser(t, "b.test").get("/", html); body != "upstream:b.test" {
		t.Fatalf("site-b blocked by site-a: %q", body)
	}
	<-e.upstream

	// Alice's site-a session cookie, renamed for site-b, must be rejected.
	u, _ := url.Parse("http://a.test/")
	var sess string
	for _, c := range alice.c.Jar.Cookies(u) {
		if c.Name == "wr_session_site-a" {
			sess = c.Value
		}
	}
	req, _ := http.NewRequest(http.MethodGet, e.public.URL+"/", nil)
	req.Host = "b.test"
	req.Header.Set("Accept", html)
	req.AddCookie(&http.Cookie{Name: "wr_session_site-b", Value: sess})
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if strings.HasPrefix(string(body), "upstream:") {
		t.Fatal("site-a cookie accepted on site-b")
	}
}

func TestUnknownHostAndReservedPaths(t *testing.T) {
	e := setup(t)
	if resp, _ := e.browser(t, "evil.test").get("/", html); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown host: %d", resp.StatusCode)
	}
	if resp, _ := e.browser(t, "evil.test").get("/healthz", ""); resp.StatusCode != 200 {
		t.Fatalf("healthz: %d", resp.StatusCode)
	}
	if resp, _ := e.browser(t, "a.test").get("/__wr/admin/sites", ""); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("admin reachable on public listener: %d", resp.StatusCode)
	}
}

func TestRedisDownKeepsSessionsBlocksNewcomers(t *testing.T) {
	e := setup(t)
	alice := e.browser(t, "a.test")
	alice.get("/", html)
	<-e.upstream
	e.mr.Close()

	if _, body := alice.get("/", html); body != "upstream:a.test" {
		t.Fatalf("admitted user blocked during Redis outage: %q", body)
	}
	<-e.upstream
	if resp, _ := e.browser(t, "a.test").get("/", html); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("newcomer during outage: %d", resp.StatusCode)
	}
}

func TestAdminAndMetrics(t *testing.T) {
	e := setup(t)
	do := func(method, path, body, tok string) (int, string) {
		req, _ := http.NewRequest(method, e.internal.URL+path, strings.NewReader(body))
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := do("GET", "/__wr/admin/sites", "", "wrong"); code != 401 {
		t.Fatalf("bad token: %d", code)
	}
	if code, body := do("GET", "/__wr/admin/sites/site-a/stats", "", "secret"); code != 200 ||
		!strings.Contains(body, `"max_active":1`) {
		t.Fatalf("stats: %d %s", code, body)
	}
	if code, _ := do("GET", "/__wr/admin/sites/nope/stats", "", "secret"); code != 404 {
		t.Fatalf("unknown site: %d", code)
	}
	// Settings can't be changed over HTTP: the sites file is the only truth.
	for _, m := range []string{"PUT", "POST", "PATCH", "DELETE"} {
		if code, _ := do(m, "/__wr/admin/sites/site-a/config", `{"max_active":99}`, "secret"); code != 404 && code != 405 {
			t.Fatalf("%s config: %d, want 404/405", m, code)
		}
		if code, _ := do(m, "/__wr/admin/sites/site-a/stats", `{}`, "secret"); code != 405 {
			t.Fatalf("%s stats: %d, want 405", m, code)
		}
	}

	// paused: true in the file holds a newcomer even though there is capacity.
	resp, body := e.browser(t, "d.test").get("/", html)
	if resp.StatusCode != http.StatusTooManyRequests || !strings.Contains(body, "paused") {
		t.Fatalf("paused site let user in: %d %q", resp.StatusCode, body[:min(100, len(body))])
	}

	_, body = do("GET", "/metrics", "", "")
	for _, want := range []string{
		`waiting_room_rejected_total{reason="paused",site="site-d"} 1`,
		`waiting_room_enqueued_total{site="site-d"} 1`,
		`waiting_room_queue_length{site="site-d"} 1`,
		`waiting_room_paused{site="site-d"} 1`,
		`waiting_room_max_active{site="site-b"} 1`,
		`waiting_room_redis_duration_seconds_bucket`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %s", want)
		}
	}
}

// Polling status without cookies must never admit anyone: otherwise anyone
// could use up capacity and admission tokens with plain curl.
func TestStatusNeverAdmitsNewVisitors(t *testing.T) {
	e := setup(t)
	for range 5 {
		resp, body := e.browser(t, "a.test").get("/__wr/status", "application/json")
		if resp.StatusCode != http.StatusOK || !strings.Contains(body, `"status":"open"`) ||
			!strings.Contains(body, `"admitted":false`) {
			t.Fatalf("status on an open site = %d %s", resp.StatusCode, body)
		}
		for _, c := range resp.Cookies() {
			if strings.HasPrefix(c.Name, "wr_") {
				t.Fatalf("status set cookie %s", c.Name)
			}
		}
	}
	if a, q, _ := e.srv.Store.Stats(t.Context(), "site-a"); a != 0 || q != 0 {
		t.Fatalf("status polling took slots: active=%d queued=%d", a, q)
	}

	// Inside: 200 admitted. Queued: 429 with position.
	alice, bob := e.browser(t, "a.test"), e.browser(t, "a.test")
	alice.get("/", html)
	<-e.upstream
	if resp, body := alice.get("/__wr/status", "application/json"); resp.StatusCode != 200 ||
		!strings.Contains(body, `"status":"admitted"`) {
		t.Fatalf("admitted status = %d %s", resp.StatusCode, body)
	}
	bob.get("/", html)
	if resp, body := bob.get("/__wr/status", "application/json"); resp.StatusCode != http.StatusTooManyRequests ||
		!strings.Contains(body, `"status":"queued"`) || !strings.Contains(body, `"position":1`) {
		t.Fatalf("queued status = %d %s", resp.StatusCode, body)
	}
}

func TestCustomStatus(t *testing.T) {
	e := setup(t)
	e.browser(t, "b.test").get("/", html) // fill site-b (status: 503)
	<-e.upstream
	if resp, _ := e.browser(t, "b.test").get("/", html); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("site-b waiting page status = %d, want 503", resp.StatusCode)
	}
	if resp, _ := e.browser(t, "b.test").get("/api", "application/json"); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("site-b api status = %d, want 503", resp.StatusCode)
	}
}

func TestRedirectToCustomWaitingPage(t *testing.T) {
	e := setup(t)
	e.browser(t, "c.test").get("/", html) // fill site-c
	<-e.upstream

	bob := e.browser(t, "c.test")
	bob.c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, _ := bob.get("/event/42?seat=A1", html)
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("status = %d, want 302", resp.StatusCode)
	}
	loc, err := url.Parse(resp.Header.Get("Location"))
	if err != nil {
		t.Fatal(err)
	}
	q := loc.Query()
	if loc.Host != "wait.example.test" || loc.Path != "/queue" || q.Get("brand") != "c" {
		t.Fatalf("redirect target = %s", loc)
	}
	want := map[string]string{
		"site": "site-c", "reason": "queued", "position": "1", "eta_seconds": "1",
		"return": "http://c.test/event/42?seat=A1",
	}
	for k, v := range want {
		if q.Get(k) != v {
			t.Errorf("%s = %q, want %q", k, q.Get(k), v)
		}
	}
	if resp.Header.Get("Cache-Control") != "no-store" {
		t.Error("redirect must not be cached")
	}

	// The ticket cookie came with the redirect; retrying "return" later gets in.
	e.mr.SetTime(time.Now().Add(11 * time.Minute)) // first user idles out
	resp, body := bob.get("/event/42?seat=A1", html)
	if resp.StatusCode != 200 || body != "upstream:c.test" {
		t.Fatalf("retry after slot freed: %d %q", resp.StatusCode, body)
	}
	<-e.upstream

	// API calls are never redirected (bob is inside, so the site is full).
	if resp, _ := e.browser(t, "c.test").get("/api", "application/json"); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("api status = %d, want 429", resp.StatusCode)
	}
}

func TestStripOwnCookies(t *testing.T) {
	r, _ := http.NewRequest("GET", "/", nil)
	r.Header.Add("Cookie", "a=1; wr_session_x=zzz; b=2")
	r.Header.Add("Cookie", "wr_ticket_x=y")
	stripOwnCookies(r)
	if got := r.Header.Get("Cookie"); got != "a=1; b=2" {
		t.Fatalf("cookie = %q", got)
	}
}

type expireEnv struct {
	*env
	upServer *httptest.Server
	upStatus *atomic.Int32
	signer   *token.Signer
}

func setupExpire(t *testing.T, extraYAML string) *expireEnv {
	t.Helper()
	var upStatus atomic.Int32
	upStatus.Store(http.StatusOK)
	got := make(chan *http.Request, 100)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Clone(r.Context())
		code := int(upStatus.Load())
		if code == http.StatusFound {
			w.Header().Set("Location", "/done")
		}
		w.WriteHeader(code)
		_, _ = io.WriteString(w, "upstream:"+r.Host)
	}))
	t.Cleanup(up.Close)

	sites, err := config.ParseSites([]byte(`
sites:
  - id: site-e
    hosts: [e.test]
    upstream: ` + up.URL + `
    max_active: 1
    session_idle_ttl: 10m
    session_max_ttl: 60m
    session_expire_rules:
      - pattern: '^/update\?finish(&|$)'
        grace: 0s
      - pattern: '^/checkout\?done(&|$)'
        grace: 15s
      - pattern: '^/orders/[0-9]+/submit$'
        methods: [POST]
        grace: 0s
` + extraYAML))
	if err != nil {
		t.Fatal(err)
	}
	mr := miniredis.RunT(t)
	mr.SetTime(time.Now())
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	m := metrics.New()
	st := store.New(rdb, m)
	signer := token.NewSigner(strings.Repeat("k", 32))
	s := New(Options{
		Registry: site.NewRegistry(sites), Store: st, Signer: signer,
		Metrics: m, Log: slog.New(slog.DiscardHandler), AdminToken: "secret",
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
	})
	pub := httptest.NewServer(s.Public())
	in := httptest.NewServer(s.Internal())
	t.Cleanup(pub.Close)
	t.Cleanup(in.Close)
	return &expireEnv{
		env:      &env{srv: s, public: pub, internal: in, mr: mr, upstream: got},
		upServer: up,
		upStatus: &upStatus,
		signer:   signer,
	}
}

func (b *browser) do(method, path, accept string, hdr http.Header) (*http.Response, string) {
	b.t.Helper()
	req, _ := http.NewRequest(method, b.base+path, nil)
	req.Host = b.host
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	for k, vals := range hdr {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	scheme := "http"
	if strings.EqualFold(req.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	u, _ := url.Parse(scheme + "://" + b.host + path)
	for _, c := range b.c.Jar.Cookies(u) {
		req.AddCookie(c)
	}
	jar := b.c.Jar
	b.c.Jar = nil
	resp, err := b.c.Do(req)
	b.c.Jar = jar
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	jar.SetCookies(u, resp.Cookies())
	return resp, string(body)
}

func sessionSetCookies(resp *http.Response, name string) []*http.Cookie {
	var out []*http.Cookie
	for _, c := range resp.Cookies() {
		if c.Name == name {
			out = append(out, c)
		}
	}
	return out
}

func cookieValue(t *testing.T, b *browser, host, name string) string {
	t.Helper()
	u, _ := url.Parse("http://" + host + "/")
	for _, c := range b.c.Jar.Cookies(u) {
		if c.Name == name {
			return c.Value
		}
	}
	t.Fatalf("cookie %s not found for %s", name, host)
	return ""
}

func TestSessionExpireRuleImmediate(t *testing.T) {
	e := setupExpire(t, "")
	alice, bob := e.browser(t, "e.test"), e.browser(t, "e.test")

	resp, _ := alice.get("/", html)
	if resp.StatusCode != 200 {
		t.Fatalf("alice enter: %d", resp.StatusCode)
	}
	<-e.upstream
	oldSess := cookieValue(t, alice, "e.test", "wr_session_site-e")

	resp, body := alice.get("/update?finish", html)
	if resp.StatusCode != 200 || body != "upstream:e.test" {
		t.Fatalf("alice finish: %d %q", resp.StatusCode, body)
	}
	<-e.upstream
	scs := sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || scs[0].MaxAge >= 0 {
		t.Fatalf("finish Set-Cookie = %+v; want single deletion cookie", scs)
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionsExpired.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("sessions_expired_total = %v, want 1", v)
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("session_early_expires_total = %v, want 1", v)
	}

	// Slot is free immediately: Bob enters right away.
	if resp, body := bob.get("/", html); resp.StatusCode != 200 || body != "upstream:e.test" {
		t.Fatalf("bob enter after alice finish: %d %q", resp.StatusCode, body)
	}
	<-e.upstream

	// Replaying Alice's old cookie is rejected while Bob holds the slot.
	replay := e.browser(t, "e.test")
	u, _ := url.Parse("http://e.test/")
	replay.c.Jar.SetCookies(u, []*http.Cookie{{Name: "wr_session_site-e", Value: oldSess}})
	if resp, _ := replay.get("/browse", html); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("replay old cookie = %d, want 429", resp.StatusCode)
	}
}

func TestSessionExpireRuleGraceAndOldCookieConcurrency(t *testing.T) {
	e := setupExpire(t, "")
	base := time.Now().Truncate(time.Second)
	e.mr.SetTime(base)

	alice, bob := e.browser(t, "e.test"), e.browser(t, "e.test")
	alice.c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	alice.get("/", html)
	<-e.upstream
	oldSess := cookieValue(t, alice, "e.test", "wr_session_site-e")

	e.upStatus.Store(http.StatusFound)
	resp, _ := alice.get("/checkout?done", html)
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("checkout status = %d, want 302", resp.StatusCode)
	}
	<-e.upstream
	scs := sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || scs[0].MaxAge != 15 {
		t.Fatalf("grace Set-Cookie = %+v; want single cookie with MaxAge=15", scs)
	}
	tok, err := e.signer.Decode(scs[0].Value, token.Session, "site-e")
	if err != nil {
		t.Fatalf("decode shortened cookie: %v", err)
	}
	if !tok.Time.Equal(base.Add(15 * time.Second)) {
		t.Fatalf("shortened token Time = %v, want %v", tok.Time, base.Add(15*time.Second))
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("early expires = %v, want 1", v)
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionsExpired.WithLabelValues("site-e")); v != 0 {
		t.Fatalf("sessions expired = %v, want 0 during grace", v)
	}

	// Replay the old cookie 5s later (simulating concurrent sub-resource request).
	e.mr.SetTime(base.Add(5 * time.Second))
	e.upStatus.Store(http.StatusOK)
	replay := e.browser(t, "e.test")
	u, _ := url.Parse("http://e.test/")
	replay.c.Jar.SetCookies(u, []*http.Cookie{{Name: "wr_session_site-e", Value: oldSess}})
	if resp, _ := replay.get("/app.css", "text/css"); resp.StatusCode != 200 {
		t.Fatalf("old cookie during grace = %d, want 200", resp.StatusCode)
	}
	<-e.upstream

	// Hit /checkout?done again during grace: monotonic, counter stays 1.
	if resp, _ := alice.get("/checkout?done", html); resp.StatusCode != 200 {
		t.Fatalf("second checkout hit = %d, want 200", resp.StatusCode)
	}
	<-e.upstream
	if v := testutil.ToFloat64(e.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("early expires after repeat = %v, want 1", v)
	}

	// Advance past 15s grace: old cookie fails and Bob gets in.
	e.mr.SetTime(base.Add(16 * time.Second))
	if resp, _ := bob.get("/", html); resp.StatusCode != 200 {
		t.Fatalf("bob enter after grace = %d, want 200", resp.StatusCode)
	}
	<-e.upstream
	if v := testutil.ToFloat64(e.srv.Metrics.SessionsExpired.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("sessions expired after grace = %v, want 1", v)
	}
	if resp, _ := replay.get("/page", html); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("old cookie after grace = %d, want 429", resp.StatusCode)
	}
	if resp, _ := alice.get("/page", html); resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("new cookie after grace = %d, want 429", resp.StatusCode)
	}
}

func TestSessionExpireRuleIgnoresNonSuccessAndMethodMismatch(t *testing.T) {
	e := setupExpire(t, "")
	alice := e.browser(t, "e.test")
	alice.get("/", html)
	<-e.upstream

	for _, code := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		e.upStatus.Store(int32(code))
		resp, _ := alice.get("/update?finish", html)
		<-e.upstream
		if resp.StatusCode != code {
			t.Fatalf("status = %d, want %d", resp.StatusCode, code)
		}
		if scs := sessionSetCookies(resp, "wr_session_site-e"); len(scs) != 0 {
			t.Fatalf("status %d must not modify session cookie: %+v", code, scs)
		}
	}

	// Upstream unreachable -> 502 must not expire session.
	e.upServer.Close()
	if resp, _ := alice.get("/update?finish", html); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("closed upstream = %d, want 502", resp.StatusCode)
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 0 {
		t.Fatalf("early expires after 4xx/5xx/502 = %v, want 0", v)
	}
	active, _, err := e.srv.Store.Stats(t.Context(), "site-e")
	if err != nil || active != 1 {
		t.Fatalf("active after failed responses = %d, %v; want 1", active, err)
	}

	// Method mismatch does not expire; POST does.
	e2 := setupExpire(t, `
  - id: site-star
    hosts: [star.test]
    upstream: http://127.0.0.1:1
    max_active: 1
    session_expire_rules:
      - pattern: '.*'
        grace: 0s
`)
	user := e2.browser(t, "e.test")
	user.get("/", html)
	<-e2.upstream
	if resp, _ := user.do(http.MethodGet, "/orders/42/submit", html, nil); resp.StatusCode != 200 {
		t.Fatalf("GET orders submit = %d", resp.StatusCode)
	}
	<-e2.upstream
	if v := testutil.ToFloat64(e2.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 0 {
		t.Fatalf("method mismatch triggered early expire: %v", v)
	}
	if resp, _ := user.do(http.MethodPost, "/orders/42/submit", html, nil); resp.StatusCode != 200 {
		t.Fatalf("POST orders submit = %d", resp.StatusCode)
	}
	<-e2.upstream
	if v := testutil.ToFloat64(e2.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("POST submit did not trigger early expire: %v", v)
	}

	// /__wr/status must never trigger even a catch-all '.*' rule.
	star := e2.browser(t, "star.test")
	if resp, _ := star.get("/__wr/status", "application/json"); resp.StatusCode != 200 {
		t.Fatalf("status on site-star = %d", resp.StatusCode)
	}
	if v := testutil.ToFloat64(e2.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-star")); v != 0 {
		t.Fatalf("/__wr/status triggered early expire: %v", v)
	}
}

func TestSessionExpireRuleDirectAdmitNoDuplicateSetCookie(t *testing.T) {
	e := setupExpire(t, "")

	// grace: 0s on first request -> zero wr_session_site-e Set-Cookie headers, slot freed.
	v1 := e.browser(t, "e.test")
	resp, _ := v1.get("/update?finish", html)
	if resp.StatusCode != 200 {
		t.Fatalf("direct immediate = %d", resp.StatusCode)
	}
	<-e.upstream
	if scs := sessionSetCookies(resp, "wr_session_site-e"); len(scs) != 0 {
		t.Fatalf("direct immediate Set-Cookie = %+v; want none", scs)
	}
	if active, _, _ := e.srv.Store.Stats(t.Context(), "site-e"); active != 0 {
		t.Fatalf("active after direct immediate = %d, want 0", active)
	}

	// grace: 15s on first request -> exactly one shortened Set-Cookie header.
	v2 := e.browser(t, "e.test")
	resp, _ = v2.get("/checkout?done", html)
	if resp.StatusCode != 200 {
		t.Fatalf("direct grace = %d", resp.StatusCode)
	}
	<-e.upstream
	scs := sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || scs[0].MaxAge != 15 {
		t.Fatalf("direct grace Set-Cookie = %+v; want exactly 1 cookie with MaxAge=15", scs)
	}
}

func TestSessionExpireRuleRedisDownDoesNot502(t *testing.T) {
	e := setupExpire(t, "")
	alice := e.browser(t, "e.test")
	alice.get("/", html)
	<-e.upstream

	// Close Redis while Alice already holds a valid signed session cookie.
	e.mr.Close()

	before := time.Now()
	resp, body := alice.get("/checkout?done", html)
	if resp.StatusCode != 200 || body != "upstream:e.test" {
		t.Fatalf("grace during redis outage = %d %q; want 200", resp.StatusCode, body)
	}
	<-e.upstream
	scs := sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || scs[0].MaxAge > 16 || scs[0].MaxAge <= 0 {
		t.Fatalf("grace redis-down Set-Cookie = %+v; want shortened cookie", scs)
	}
	tok, err := e.signer.Decode(scs[0].Value, token.Session, "site-e")
	if err != nil || tok.Time.After(before.Add(17*time.Second)) {
		t.Fatalf("grace redis-down token = %+v, %v", tok, err)
	}

	resp, body = alice.get("/update?finish", html)
	if resp.StatusCode != 200 || body != "upstream:e.test" {
		t.Fatalf("immediate during redis outage = %d %q; want 200", resp.StatusCode, body)
	}
	<-e.upstream
	scs = sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || scs[0].MaxAge >= 0 {
		t.Fatalf("immediate redis-down Set-Cookie = %+v; want deletion cookie", scs)
	}
}

func TestSessionExpireRulePreservesSecureCookieBehindProxy(t *testing.T) {
	e := setupExpire(t, "")
	alice := e.browser(t, "e.test")
	httpsHdr := http.Header{"X-Forwarded-Proto": []string{"https"}}
	if resp, _ := alice.do(http.MethodGet, "/", html, httpsHdr); resp.StatusCode != 200 {
		t.Fatalf("alice enter over https = %d", resp.StatusCode)
	}
	<-e.upstream

	resp, _ := alice.do(http.MethodGet, "/checkout?done", html, httpsHdr)
	if resp.StatusCode != 200 {
		t.Fatalf("checkout over https = %d", resp.StatusCode)
	}
	<-e.upstream
	scs := sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || !scs[0].Secure {
		t.Fatalf("grace behind https proxy Set-Cookie = %+v; want Secure=true", scs)
	}

	resp, _ = alice.do(http.MethodGet, "/update?finish", html, httpsHdr)
	if resp.StatusCode != 200 {
		t.Fatalf("finish over https = %d", resp.StatusCode)
	}
	<-e.upstream
	scs = sessionSetCookies(resp, "wr_session_site-e")
	if len(scs) != 1 || !scs[0].Secure || scs[0].MaxAge >= 0 {
		t.Fatalf("immediate behind https proxy Set-Cookie = %+v; want Secure=true deletion", scs)
	}
}

type cancelAfterResponseRT struct {
	base http.RoundTripper
}

func (rt cancelAfterResponseRT) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := rt.base.RoundTrip(r)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(resp.Request.Context())
	cancel() // simulate client disconnecting right as upstream sends 2xx headers
	resp.Request = resp.Request.WithContext(ctx)
	return resp, nil
}

func TestSessionExpireRuleCompletesAfterClientCancel(t *testing.T) {
	e := setupExpire(t, "")
	e.srv.Transport = cancelAfterResponseRT{base: http.DefaultTransport}
	// Rebuild proxies with the custom Transport.
	for _, st := range e.srv.Registry.All() {
		e.srv.proxies[st.ID()] = e.srv.newProxy(st)
	}

	alice, bob := e.browser(t, "e.test"), e.browser(t, "e.test")
	if resp, _ := alice.get("/", html); resp.StatusCode != 200 {
		t.Fatalf("alice enter = %d", resp.StatusCode)
	}
	<-e.upstream

	if resp, _ := alice.get("/update?finish", html); resp.StatusCode != 200 {
		t.Fatalf("alice finish = %d", resp.StatusCode)
	}
	<-e.upstream

	if v := testutil.ToFloat64(e.srv.Metrics.RedisErrors.WithLabelValues("expire")); v != 0 {
		t.Fatalf("redis expire errors = %v, want 0", v)
	}
	if v := testutil.ToFloat64(e.srv.Metrics.SessionEarlyExpires.WithLabelValues("site-e")); v != 1 {
		t.Fatalf("session_early_expires_total = %v, want 1", v)
	}
	if resp, _ := bob.get("/", html); resp.StatusCode != 200 {
		t.Fatalf("bob enter after canceled finish = %d, want 200", resp.StatusCode)
	}
	<-e.upstream
}
