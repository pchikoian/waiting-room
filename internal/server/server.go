// Package server is the waiting room's HTTP layer: the per-site gate in front
// of each upstream, the waiting page, and the internal admin/metrics API.
package server

import (
	"context"
	"embed"
	"encoding/json"
	"html/template"
	"log/slog"
	"math"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"waitingroom/internal/metrics"
	"waitingroom/internal/site"
	"waitingroom/internal/store"
	"waitingroom/internal/token"
)

// Prefix is reserved for the waiting room and never proxied.
const Prefix = "/__wr/"

const ticketCookieTTL = 6 * time.Hour

//go:embed web/waiting.html
var webFS embed.FS

var pageTmpl = template.Must(template.ParseFS(webFS, "web/waiting.html"))

// Options configures a Server.
type Options struct {
	Registry       *site.Registry
	Store          *store.Store
	Signer         *token.Signer
	Metrics        *metrics.Metrics
	Log            *slog.Logger
	AdminToken     string
	TrustedProxies []netip.Prefix
	// Transport for upstream requests; nil uses a tuned default.
	Transport http.RoundTripper
}

// Server serves the public gate and the internal API.
type Server struct {
	Options
	proxies map[string]*httputil.ReverseProxy
}

// New builds a Server with one reverse proxy per site.
func New(o Options) *Server {
	s := &Server{Options: o, proxies: map[string]*httputil.ReverseProxy{}}
	if s.Transport == nil {
		s.Transport = defaultTransport()
	}
	for _, st := range o.Registry.All() {
		s.proxies[st.ID()] = s.newProxy(st)
		o.Metrics.InitSite(st.ID())
	}
	return s
}

// Public returns the handler nginx proxies to.
func (s *Server) Public() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		st := s.Registry.ByHost(r.Host)
		if st == nil {
			// Health checks by IP or an unknown host. Site hosts keep their
			// own /healthz, which is proxied like any other path.
			if r.URL.Path == "/healthz" || r.URL.Path == "/readyz" {
				s.health(w, r)
				return
			}
			s.Metrics.Rejected.WithLabelValues("unknown", "unknown_host").Inc()
			http.Error(w, "unknown site", http.StatusNotFound)
			return
		}
		if strings.HasPrefix(r.URL.Path, Prefix) {
			if r.URL.Path == Prefix+"status" {
				s.status(w, r, st)
				return
			}
			http.NotFound(w, r)
			return
		}
		s.gate(w, r, st)
	})
}

// Internal returns the handler for the internal listener: metrics, health and admin.
func (s *Server) Internal() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.Metrics.Registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.health)
	if s.AdminToken != "" {
		s.adminRoutes(mux)
	}
	return mux
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/readyz" {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if err := s.Store.Ping(ctx); err != nil {
			http.Error(w, "redis unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	w.Header().Set("Content-Type", "text/plain")
	_, _ = w.Write([]byte("ok\n"))
}

// outcome of deciding what to do with a visitor.
type outcome struct {
	admitted bool
	position int64 // 0 = not queued
	redisErr bool
}

// gate decides whether a request reaches the upstream.
func (s *Server) gate(w http.ResponseWriter, r *http.Request, st *site.Site) {
	nv := enterOnly
	if wantsHTML(r) {
		nv = enterAndQueue
	}
	o := s.decide(w, r, st, nv)
	switch {
	case o.admitted:
		s.proxy(w, r, st)
	case o.redisErr:
		s.reject(w, r, st, "redis_down", 0)
	case st.Limits().Paused:
		s.reject(w, r, st, "paused", o.position)
	case o.position > 0:
		s.reject(w, r, st, "queued", o.position)
	default: // full, and this request was not allowed to join the queue
		s.reject(w, r, st, "full", 0)
	}
}

// newVisitor says what decide may do for a visitor with no valid session or
// queued ticket.
type newVisitor int

const (
	enterAndQueue newVisitor = iota // HTML navigation: admit if there's room, else queue
	enterOnly                       // API call: admit if there's room, never queue
	reportOnly                      // status polling: never admit, never queue
)

// decide runs the session → ticket → new visitor flow and sets cookies.
// Only HTML navigations may create a queue ticket, so bots and API calls
// without cookies can't flood the queue.
func (s *Server) decide(w http.ResponseWriter, r *http.Request, st *site.Site, nv newVisitor) outcome {
	ctx, id := r.Context(), st.ID()
	p := st.Params()

	// 1. Active session.
	if tok, ok := s.readToken(r, sessionCookie(id), token.Session, id); ok && tok.Time.After(time.Now()) {
		alive, err := s.Store.Touch(ctx, id, tok.ID, p.IdleTTL, tok.Time)
		if err != nil {
			// Redis down: a validly signed, unexpired session keeps working.
			s.Log.Warn("touch failed, trusting signed session", "site", id, "err", err)
			return outcome{admitted: true}
		}
		if alive {
			return outcome{admitted: true}
		}
		s.clearCookie(w, r, sessionCookie(id))
	}

	// 2. Already queued.
	if tok, ok := s.readToken(r, ticketCookie(id), token.Ticket, id); ok {
		sid := token.NewID()
		res, err := s.Store.Poll(ctx, id, p, sid, tok.ID)
		if err != nil {
			s.Log.Error("poll failed", "site", id, "err", err)
			return outcome{redisErr: true}
		}
		s.countCleanup(id, res)
		if res.Admitted {
			s.Metrics.Admitted.WithLabelValues(id, "queue").Inc()
			s.Metrics.Wait.WithLabelValues(id).Observe(res.Now.Sub(tok.Time).Seconds())
			s.clearCookie(w, r, ticketCookie(id))
			s.setSession(w, r, st, sid, res.Now)
			return outcome{admitted: true}
		}
		if !res.Unknown {
			return outcome{position: res.Position}
		}
		// Ticket was dropped (abandoned): treat as a new visitor.
	}

	// 3. New visitor.
	if nv == reportOnly {
		return outcome{}
	}
	sid, tid := token.NewID(), token.NewID()
	res, err := s.Store.Enter(ctx, id, p, sid, tid, nv == enterAndQueue)
	if err != nil {
		s.Log.Error("enter failed", "site", id, "err", err)
		return outcome{redisErr: true}
	}
	s.countCleanup(id, res)
	if res.Admitted {
		s.Metrics.Admitted.WithLabelValues(id, "direct").Inc()
		s.clearCookie(w, r, ticketCookie(id))
		s.setSession(w, r, st, sid, res.Now)
		return outcome{admitted: true}
	}
	if res.Position > 0 {
		s.Metrics.Enqueued.WithLabelValues(id).Inc()
		s.setCookie(w, r, ticketCookie(id), s.Signer.Encode(token.Token{
			Kind: token.Ticket, Site: id, ID: tid, Time: res.Now,
		}), ticketCookieTTL)
	}
	return outcome{position: res.Position}
}

func (s *Server) countCleanup(site string, res store.Result) {
	if res.Expired > 0 {
		s.Metrics.SessionsExpired.WithLabelValues(site).Add(float64(res.Expired))
	}
	if res.Abandoned > 0 {
		s.Metrics.Abandoned.WithLabelValues(site).Add(float64(res.Abandoned))
	}
}

// status is polled by the waiting page. It only reports: it never admits a
// new visitor or creates a queue entry (that would let anyone polling it use
// up capacity). The one exception: a request holding a ticket that was
// dropped (abandoned) re-joins the back of the queue.
//
//	200 admitted | 429 queued, paused, full | 200 open | 503 unavailable
//
// "429" is the site's waiting_page.status (default 429).
func (s *Server) status(w http.ResponseWriter, r *http.Request, st *site.Site) {
	nv := reportOnly
	if _, ok := s.readToken(r, ticketCookie(st.ID()), token.Ticket, st.ID()); ok {
		nv = enterAndQueue
	}
	o := s.decide(w, r, st, nv)
	l := st.Limits()
	resp := struct {
		Status     string `json:"status"`
		Admitted   bool   `json:"admitted"`
		Queued     bool   `json:"queued"`
		Position   int64  `json:"position,omitempty"`
		ETASeconds *int64 `json:"eta_seconds"`
		Paused     bool   `json:"paused,omitempty"`
		Error      string `json:"error,omitempty"`
	}{Admitted: o.admitted, Queued: o.position > 0, Position: o.position, Paused: l.Paused}

	code := st.Cfg.WaitingPage.Status
	switch {
	case o.redisErr:
		code, resp.Status, resp.Error = http.StatusServiceUnavailable, "unavailable", "unavailable"
	case o.admitted:
		code, resp.Status = http.StatusOK, "admitted"
	case o.position > 0:
		resp.Status, resp.ETASeconds = "queued", eta(o.position, l)
		if l.Paused {
			resp.Status = "paused"
		}
	default: // no place in line: is there room right now?
		active, queued, err := s.Store.Stats(r.Context(), st.ID())
		switch {
		case err != nil:
			code, resp.Status, resp.Error = http.StatusServiceUnavailable, "unavailable", "unavailable"
		case l.Paused:
			resp.Status = "paused"
		case queued > 0 || active >= int64(l.MaxActive):
			resp.Status = "full"
		default:
			code, resp.Status = http.StatusOK, "open" // load the site to get in
		}
	}
	if code != http.StatusOK {
		w.Header().Set("Retry-After", "5")
	}
	writeJSON(w, code, resp)
}

// reject answers a request that can't reach the upstream yet: a redirect to
// the site's custom waiting page, the built-in waiting page (HTML), or JSON.
// The status is the site's waiting_page.status (default 429); a Redis outage
// is always 503.
func (s *Server) reject(w http.ResponseWriter, r *http.Request, st *site.Site, reason string, pos int64) {
	s.Metrics.Rejected.WithLabelValues(st.ID(), reason).Inc()
	l := st.Limits()
	code := st.Cfg.WaitingPage.Status
	if reason == "redis_down" {
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Retry-After", "5")
	if wantsHTML(r) && st.Cfg.WaitingPage.Redirect != nil {
		http.Redirect(w, r, s.redirectURL(r, st, reason, pos, eta(pos, l)), http.StatusFound)
		return
	}
	if !wantsHTML(r) {
		// status: queued | full (not queued) | paused | unavailable (Redis down)
		body := map[string]any{"status": reason}
		if reason == "redis_down" {
			body["status"] = "unavailable"
		}
		if pos > 0 {
			body["position"], body["eta_seconds"] = pos, eta(pos, l)
		}
		writeJSON(w, code, body)
		return
	}
	data := struct {
		Title, Message, ETA string
		Position            int64
		Paused              bool
	}{st.Cfg.WaitingPage.Title, st.Cfg.WaitingPage.Message, fmtETA(eta(pos, l)), pos, l.Paused}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(code)
	if r.Method != http.MethodHead {
		if err := pageTmpl.Execute(w, data); err != nil {
			s.Log.Error("render waiting page", "err", err)
		}
	}
}

// redirectURL builds the custom waiting page URL. "return" is the URL the
// user asked for; the custom page sends them back there to retry (their
// ticket cookie is already set on this site's host).
func (s *Server) redirectURL(r *http.Request, st *site.Site, reason string, pos int64, etaSec *int64) string {
	u := *st.Cfg.WaitingPage.Redirect
	scheme := "http"
	if s.isHTTPS(r) {
		scheme = "https"
	}
	if reason == "redis_down" {
		reason = "unavailable"
	}
	q := u.Query()
	q.Set("site", st.ID())
	q.Set("reason", reason)
	q.Set("position", strconv.FormatInt(pos, 10))
	q.Set("eta_seconds", "")
	if etaSec != nil {
		q.Set("eta_seconds", strconv.FormatInt(*etaSec, 10))
	}
	q.Set("return", scheme+"://"+r.Host+r.URL.RequestURI())
	u.RawQuery = q.Encode()
	return u.String()
}

// eta estimates seconds until admission from the admission rate.
func eta(pos int64, l store.Limits) *int64 {
	if pos <= 0 || l.AdmitRatePerMin <= 0 || l.Paused {
		return nil
	}
	v := int64(math.Ceil(float64(pos) / (l.AdmitRatePerMin / 60)))
	return &v
}

func fmtETA(s *int64) string {
	switch {
	case s == nil:
		return "—"
	case *s < 60:
		return "< 1 min"
	default:
		return (time.Duration(*s) * time.Second).Round(time.Minute).String()
	}
}

func wantsHTML(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	a := r.Header.Get("Accept")
	return a == "" || strings.Contains(a, "text/html")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// --- cookies ---

func sessionCookie(site string) string { return "wr_session_" + site }
func ticketCookie(site string) string  { return "wr_ticket_" + site }

func (s *Server) readToken(r *http.Request, name string, kind token.Kind, site string) (token.Token, bool) {
	c, err := r.Cookie(name)
	if err != nil {
		return token.Token{}, false
	}
	t, err := s.Signer.Decode(c.Value, kind, site)
	return t, err == nil
}

func (s *Server) setSession(w http.ResponseWriter, r *http.Request, st *site.Site, sid string, now time.Time) {
	maxTTL := time.Duration(st.Cfg.SessionMaxTTL)
	v := s.Signer.Encode(token.Token{Kind: token.Session, Site: st.ID(), ID: sid, Time: now.Add(maxTTL)})
	s.setCookie(w, r, sessionCookie(st.ID()), v, maxTTL)
}

func (s *Server) setCookie(w http.ResponseWriter, r *http.Request, name, value string, ttl time.Duration) {
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: value, Path: "/", MaxAge: int(ttl.Seconds()),
		HttpOnly: true, Secure: s.isHTTPS(r), SameSite: http.SameSiteLaxMode,
	})
}

func (s *Server) clearCookie(w http.ResponseWriter, r *http.Request, name string) {
	if _, err := r.Cookie(name); err != nil {
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name: name, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, Secure: s.isHTTPS(r), SameSite: http.SameSiteLaxMode,
	})
}
